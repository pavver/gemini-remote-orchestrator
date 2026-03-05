use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        ConnectInfo,
        State,
    },
    response::Response,
    routing::get,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    net::IpAddr,
    sync::{Arc, atomic::{AtomicU16, Ordering}},
    time::{Duration, Instant},
};
use tokio::{
    process::Child,
    sync::{mpsc, Mutex},
};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message as TungsteniteMessage};
use uuid::Uuid;

#[derive(Serialize, Deserialize, Debug, Clone)]
struct OrchestratorConfig {
    login: String,
    password: String,
}

#[allow(non_camel_case_types)]
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "action")]
enum ClientCommand {
    AUTH { login: String, password: String },
    LIST_SESSIONS,
    START_SESSION { dir: String },
    STOP_SESSION { session_id: String },
    CONNECT_SESSION { session_id: String },
    DISCONNECT_SESSION { session_id: String },
    CLI_COMMAND { session_id: String, payload: serde_json::Value },
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct SessionInfo {
    id: String,
    dir: String,
}

#[allow(non_camel_case_types)]
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type")]
enum OrchestratorResponse {
    AUTH_OK,
    AUTH_FAILED { message: String },
    SESSION_LIST { sessions: Vec<SessionInfo> },
    SESSION_STARTED { session_id: String, dir: String },
    SESSION_STOPPED { session_id: String },
    ERROR { message: String },
    PROXY_MESSAGE { session_id: String, message: serde_json::Value },
    PONG,
}

struct Session {
    #[allow(dead_code)]
    child: Child,
    #[allow(dead_code)]
    port: u16,
    dir: String,
    cli_tx: mpsc::Sender<String>,
    subscribers: Arc<Mutex<Vec<mpsc::Sender<String>>>>,
}

struct AppStateInner {
    config: OrchestratorConfig,
    sessions: HashMap<String, Session>,
    clients: Vec<mpsc::Sender<String>>,
    failed_attempts: HashMap<IpAddr, Instant>,
    next_port: AtomicU16,
}

type AppState = Arc<Mutex<AppStateInner>>;

#[tokio::main]
async fn main() {
    let config_str = std::fs::read_to_string("config.json").expect("Failed to read config.json");
    let config: OrchestratorConfig = serde_json::from_str(&config_str).expect("Failed to parse config.json");

    let state: AppState = Arc::new(Mutex::new(AppStateInner {
        config,
        sessions: HashMap::new(),
        clients: Vec::new(),
        failed_attempts: HashMap::new(),
        next_port: AtomicU16::new(8100),
    }));

    let app = Router::new()
        .route("/ws", get(ws_handler))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    println!("Orchestrator running on ws://0.0.0.0:8000/ws");
    axum::serve(listener, app.into_make_service_with_connect_info::<std::net::SocketAddr>()).await.unwrap();
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    State(state): State<AppState>,
) -> Response {
    ws.on_upgrade(move |socket| handle_socket(socket, state, addr.ip()))
}

async fn broadcast_global(state: &AppState, msg: OrchestratorResponse) {
    let msg_str = serde_json::to_string(&msg).unwrap();
    let mut st = state.lock().await;
    let mut to_remove = Vec::new();
    for (i, client) in st.clients.iter().enumerate() {
        if client.send(msg_str.clone()).await.is_err() {
            to_remove.push(i);
        }
    }
    for i in to_remove.into_iter().rev() {
        st.clients.remove(i);
    }
}

async fn handle_socket(socket: WebSocket, state: AppState, ip: IpAddr) {
    let (mut sender, mut receiver) = socket.split();
    let (client_tx, mut client_rx) = mpsc::channel::<String>(100);

    // Check if IP is blocked (simple rate limiting: 5 seconds delay after failure)
    {
        let st = state.lock().await;
        if let Some(last_fail) = st.failed_attempts.get(&ip) {
            let elapsed = last_fail.elapsed();
            if elapsed < Duration::from_secs(5) {
                let wait_time = 5 - elapsed.as_secs();
                let resp = OrchestratorResponse::AUTH_FAILED { 
                    message: format!("Too many attempts. Please wait {} seconds.", wait_time) 
                };
                let _ = sender.send(Message::Text(serde_json::to_string(&resp).unwrap().into())).await;
                return;
            }
        }
    }

    {
        let mut st = state.lock().await;
        st.clients.push(client_tx.clone());
    }

    // Heartbeat task: Send PONG every 20 seconds to keep connection alive
    let heartbeat_tx = client_tx.clone();
    let heartbeat_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(20));
        loop {
            interval.tick().await;
            let ping = serde_json::to_string(&OrchestratorResponse::PONG).unwrap();
            if heartbeat_tx.send(ping).await.is_err() {
                break;
            }
        }
    });

    let send_task = tokio::spawn(async move {
        while let Some(msg) = client_rx.recv().await {
            if sender.send(Message::Text(msg.into())).await.is_err() {
                break;
            }
        }
    });

    let state_clone = state.clone();
    let client_tx_clone = client_tx.clone();
    let connected_sessions = Arc::new(Mutex::new(Vec::<String>::new()));
    let connected_sessions_clone = connected_sessions.clone();

    let recv_task = tokio::spawn(async move {
        let mut authenticated = false;

        while let Some(Ok(Message::Text(text))) = receiver.next().await {
            let command: Result<ClientCommand, _> = serde_json::from_str(text.as_str());
            
            if !authenticated {
                match command {
                    Ok(ClientCommand::AUTH { login, password }) => {
                        let st = state_clone.lock().await;
                        if login == st.config.login && password == st.config.password {
                            authenticated = true;
                            let resp = OrchestratorResponse::AUTH_OK;
                            let _ = client_tx_clone.send(serde_json::to_string(&resp).unwrap()).await;
                            continue;
                        } else {
                            let resp = OrchestratorResponse::AUTH_FAILED { message: "Invalid credentials".to_string() };
                            let _ = client_tx_clone.send(serde_json::to_string(&resp).unwrap()).await;
                            drop(st);
                            let mut st_fail = state_clone.lock().await;
                            st_fail.failed_attempts.insert(ip, Instant::now());
                            return;
                        }
                    }
                    _ => {
                        let resp = OrchestratorResponse::AUTH_FAILED { message: "Authentication required".to_string() };
                        let _ = client_tx_clone.send(serde_json::to_string(&resp).unwrap()).await;
                        return;
                    }
                }
            }

            match command {
                Ok(ClientCommand::LIST_SESSIONS) => {
                    let st = state_clone.lock().await;
                    let sessions: Vec<SessionInfo> = st.sessions.iter()
                        .map(|(id, s)| SessionInfo { id: id.clone(), dir: s.dir.clone() })
                        .collect();
                    let resp = OrchestratorResponse::SESSION_LIST { sessions };
                    let _ = client_tx_clone.send(serde_json::to_string(&resp).unwrap()).await;
                }
                Ok(ClientCommand::START_SESSION { dir }) => {
                    let session_id = Uuid::new_v4().to_string();
                    let port = {
                        let st = state_clone.lock().await;
                        st.next_port.fetch_add(1, Ordering::SeqCst)
                    };

                    let tmux_session_name = format!("gemini-{}", &session_id[..8]);
                    let _ = tokio::process::Command::new("/usr/bin/tmux")
                        .args(["new-session", "-d", "-s", &tmux_session_name, "-c", &dir])
                        .spawn().unwrap().wait().await;

                    let run_cmd = format!(
                        "/usr/bin/node /home/radxa/gemini/gemini-cli/packages/cli/dist/index.js --remote --remote-port {}",
                        port
                    );

                    let _ = tokio::process::Command::new("/usr/bin/tmux")
                        .args(["send-keys", "-t", &tmux_session_name, &run_cmd, "C-m"])
                        .spawn().unwrap().wait().await;

                    let ws_url = format!("ws://localhost:{}/remote", port);
                    let mut cli_ws_stream = None;
                    for _ in 0..30 {
                        if let Ok((s, _)) = connect_async(&ws_url).await {
                            cli_ws_stream = Some(s);
                            break;
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }

                    if let Some(cli_ws_stream) = cli_ws_stream {
                        let (mut cli_write, mut cli_read) = cli_ws_stream.split();
                        let (cli_tx, mut cli_rx) = mpsc::channel::<String>(100);
                        let subscribers: Arc<Mutex<Vec<mpsc::Sender<String>>>> = Arc::new(Mutex::new(Vec::new()));
                        
                        tokio::spawn(async move {
                            while let Some(msg) = cli_rx.recv().await {
                                if cli_write.send(TungsteniteMessage::Text(msg.into())).await.is_err() {
                                    break;
                                }
                            }
                        });

                        let subscribers_inner = subscribers.clone();
                        let session_id_inner = session_id.clone();
                        tokio::spawn(async move {
                            while let Some(Ok(TungsteniteMessage::Text(msg))) = cli_read.next().await {
                                let msg_str = msg.to_string();
                                if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&msg_str) {
                                    let wrapper = OrchestratorResponse::PROXY_MESSAGE {
                                        session_id: session_id_inner.clone(),
                                        message: parsed,
                                    };
                                    if let Ok(wrapper_str) = serde_json::to_string(&wrapper) {
                                        let mut subs = subscribers_inner.lock().await;
                                        let mut to_remove = Vec::new();
                                        for (i, sub) in subs.iter().enumerate() {
                                            if sub.send(wrapper_str.clone()).await.is_err() {
                                                to_remove.push(i);
                                            }
                                        }
                                        for i in to_remove.into_iter().rev() {
                                            subs.remove(i);
                                        }
                                    }
                                }
                            }
                        });

                        let dummy_child = tokio::process::Command::new("true").spawn().unwrap();
                        state_clone.lock().await.sessions.insert(session_id.clone(), Session {
                            child: dummy_child,
                            port,
                            dir: dir.clone(),
                            cli_tx,
                            subscribers,
                        });

                        broadcast_global(&state_clone, OrchestratorResponse::SESSION_STARTED { session_id, dir }).await;
                    }
                }
                Ok(ClientCommand::STOP_SESSION { session_id }) => {
                    let mut st = state_clone.lock().await;
                    if let Some(_) = st.sessions.remove(&session_id) {
                        let tmux_session_name = format!("gemini-{}", &session_id[..8]);
                        let _ = tokio::process::Command::new("/usr/bin/tmux")
                            .args(["kill-session", "-t", &tmux_session_name]).spawn();
                        drop(st);
                        broadcast_global(&state_clone, OrchestratorResponse::SESSION_STOPPED { session_id }).await;
                    }
                }
                Ok(ClientCommand::CONNECT_SESSION { session_id }) => {
                    let st = state_clone.lock().await;
                    if let Some(session) = st.sessions.get(&session_id) {
                        let mut subs = session.subscribers.lock().await;
                        if !subs.iter().any(|tx| tx.same_channel(&client_tx_clone)) {
                            subs.push(client_tx_clone.clone());
                            connected_sessions_clone.lock().await.push(session_id.clone());
                        }
                    }
                }
                Ok(ClientCommand::CLI_COMMAND { session_id, payload }) => {
                    let st = state_clone.lock().await;
                    if let Some(session) = st.sessions.get(&session_id) {
                        if let Ok(msg_str) = serde_json::to_string(&payload) {
                            let _ = session.cli_tx.send(msg_str).await;
                        }
                    }
                }
                _ => {}
            }
        }
    });

    tokio::select! {
        _ = send_task => (),
        _ = recv_task => (),
        _ = heartbeat_task => (),
    };
}

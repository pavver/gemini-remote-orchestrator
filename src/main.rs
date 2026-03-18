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
    sync::{mpsc, Mutex},
    signal::unix::{signal, SignalKind},
    io::AsyncWriteExt,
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
    SESSION_CONNECTED { session_id: String },
    ERROR { message: String },
    PROXY_MESSAGE { session_id: String, message: serde_json::Value },
    PONG,
}

#[derive(Clone)]
struct Session {
    port: u16,
    dir: String,
    token: String,
}

struct AppStateInner {
    config: OrchestratorConfig,
    sessions: HashMap<String, Session>,
    clients: Vec<mpsc::Sender<String>>,
    failed_attempts: HashMap<IpAddr, Instant>,
    next_port: AtomicU16,
}

type AppState = Arc<Mutex<AppStateInner>>;

async fn kill_all_sessions(state: &AppState) {
    let st = state.lock().await;
    for (id, _) in st.sessions.iter() {
        let tmux_session_name = format!("gemini-{}", &id[..8]);
        let _ = tokio::process::Command::new("/usr/bin/tmux")
            .args(["kill-session", "-t", &tmux_session_name])
            .spawn();
    }
}

async fn log_traffic(direction: &str, session_id: &str, message: &str) {
    let timestamp = chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f");
    let log_line = format!("[{}] [{}] Session: {} | {}\n", timestamp, direction, &session_id[..8], message);
    print!("{}", log_line);
    
    if let Ok(mut file) = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open("proxy.log")
        .await 
    {
        let _ = file.write_all(log_line.as_bytes()).await;
    }
}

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
        .with_state(state.clone());

    let state_for_shutdown = state.clone();
    tokio::spawn(async move {
        let mut sigint = signal(SignalKind::interrupt()).unwrap();
        let mut sigterm = signal(SignalKind::terminate()).unwrap();
        tokio::select! {
            _ = sigint.recv() => (),
            _ = sigterm.recv() => (),
        };
        kill_all_sessions(&state_for_shutdown).await;
        std::process::exit(0);
    });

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

async fn handle_socket(socket: WebSocket, state: AppState, _ip: IpAddr) {
    let (mut sender, mut receiver) = socket.split();
    let (client_tx, mut client_rx) = mpsc::channel::<String>(100);

    {
        let mut st = state.lock().await;
        st.clients.push(client_tx.clone());
    }

    let heartbeat_tx = client_tx.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(20));
        loop {
            interval.tick().await;
            let _ = heartbeat_tx.send(serde_json::to_string(&OrchestratorResponse::PONG).unwrap()).await;
        }
    });

    let send_task = tokio::spawn(async move {
        while let Some(msg) = client_rx.recv().await {
            if sender.send(Message::Text(msg.into())).await.is_err() { break; }
        }
    });

    let state_clone = state.clone();
    let client_tx_clone = client_tx.clone();

    let recv_task = tokio::spawn(async move {
        let mut authenticated = false;
        let active_proxies: Arc<Mutex<HashMap<String, mpsc::Sender<String>>>> = Arc::new(Mutex::new(HashMap::new()));

        while let Some(Ok(Message::Text(text))) = receiver.next().await {
            let command: Result<ClientCommand, _> = serde_json::from_str(text.as_str());
            
            if !authenticated {
                match command {
                    Ok(ClientCommand::AUTH { login, password }) => {
                        let st = state_clone.lock().await;
                        if login == st.config.login && password == st.config.password {
                            authenticated = true;
                            let _ = client_tx_clone.send(serde_json::to_string(&OrchestratorResponse::AUTH_OK).unwrap()).await;
                            continue;
                        } else {
                            let _ = client_tx_clone.send(serde_json::to_string(&OrchestratorResponse::AUTH_FAILED { message: "Invalid".into() }).unwrap()).await;
                            return;
                        }
                    }
                    _ => continue,
                }
            }

            match command {
                Ok(ClientCommand::LIST_SESSIONS) => {
                    let st = state_clone.lock().await;
                    let sessions: Vec<SessionInfo> = st.sessions.iter()
                        .map(|(id, s)| SessionInfo { id: id.clone(), dir: s.dir.clone() })
                        .collect();
                    let _ = client_tx_clone.send(serde_json::to_string(&OrchestratorResponse::SESSION_LIST { sessions }).unwrap()).await;
                }
                Ok(ClientCommand::START_SESSION { dir }) => {
                    let session_id = Uuid::new_v4().to_string();
                    let port = state_clone.lock().await.next_port.fetch_add(1, Ordering::SeqCst);
                    let token = Uuid::new_v4().to_string();

                    let tmux_name = format!("gemini-{}", &session_id[..8]);
                    let _ = tokio::process::Command::new("/usr/bin/tmux")
                        .args(["new-session", "-d", "-s", &tmux_name, "-c", &dir])
                        .spawn().unwrap().wait().await;

                    let cmd = format!("/usr/bin/node /home/radxa/gemini/gemini-cli/packages/cli/dist/index.js --remote --remote-port {} --remote-token {}", port, token);
                    let _ = tokio::process::Command::new("/usr/bin/tmux").args(["send-keys", "-t", &tmux_name, &cmd, "C-m"]).spawn().unwrap().wait().await;

                    state_clone.lock().await.sessions.insert(session_id.clone(), Session { port, dir: dir.clone(), token });
                    
                    let msg = OrchestratorResponse::SESSION_STARTED { session_id, dir };
                    let msg_str = serde_json::to_string(&msg).unwrap();
                    let st = state_clone.lock().await;
                    for client in st.clients.iter() { let _ = client.send(msg_str.clone()).await; }
                }
                Ok(ClientCommand::STOP_SESSION { session_id }) => {
                    if state_clone.lock().await.sessions.remove(&session_id).is_some() {
                        let _ = tokio::process::Command::new("/usr/bin/tmux").args(["kill-session", "-t", &format!("gemini-{}", &session_id[..8])]).spawn();
                        active_proxies.lock().await.remove(&session_id);
                        let msg = OrchestratorResponse::SESSION_STOPPED { session_id };
                        let msg_str = serde_json::to_string(&msg).unwrap();
                        let st = state_clone.lock().await;
                        for client in st.clients.iter() { let _ = client.send(msg_str.clone()).await; }
                    }
                }
                Ok(ClientCommand::CONNECT_SESSION { session_id }) => {
                    if active_proxies.lock().await.contains_key(&session_id) {
                        let _ = client_tx_clone.send(serde_json::to_string(&OrchestratorResponse::SESSION_CONNECTED { session_id }).unwrap()).await;
                        continue;
                    }
                    
                    let session_data = state_clone.lock().await.sessions.get(&session_id).cloned();
                    if let Some(s) = session_data {
                        let tx = client_tx_clone.clone();
                        let sid = session_id.clone();
                        let active_proxies_clone = active_proxies.clone();
                        
                        tokio::spawn(async move {
                            let mut ws_stream_opt = None;
                            for _ in 0..60 { 
                                if let Ok((ws, _)) = connect_async(format!("ws://127.0.0.1:{}", s.port)).await {
                                    ws_stream_opt = Some(ws);
                                    break;
                                }
                                tokio::time::sleep(Duration::from_millis(500)).await;
                            }

                            if let Some(ws_stream) = ws_stream_opt {
                                let (mut cli_write, mut cli_read) = ws_stream.split();
                                
                                let auth_payload = serde_json::json!({"action": "auth", "token": s.token, "version": 1});
                                let _ = cli_write.send(TungsteniteMessage::Text(auth_payload.to_string().into())).await;

                                let mut authenticated_cli = false;
                                for _ in 0..10 {
                                    if let Some(Ok(TungsteniteMessage::Text(msg))) = cli_read.next().await {
                                        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&msg.to_string()) {
                                            if parsed.get("type").and_then(|t| t.as_str()) == Some("auth_ok") {
                                                authenticated_cli = true;
                                                break;
                                            }
                                        }
                                    }
                                }

                                if !authenticated_cli { return; }

                                let (cli_tx, mut cli_rx) = mpsc::channel::<String>(100);
                                active_proxies_clone.lock().await.insert(sid.clone(), cli_tx);

                                let _ = tx.send(serde_json::to_string(&OrchestratorResponse::SESSION_CONNECTED { session_id: sid.clone() }).unwrap()).await;

                                // Proxy: Web -> CLI
                                let sid_for_web = sid.clone();
                                tokio::spawn(async move {
                                    while let Some(msg) = cli_rx.recv().await {
                                        log_traffic("WEB -> CLI", &sid_for_web, &msg).await;
                                        if cli_write.send(TungsteniteMessage::Text(msg.into())).await.is_err() { break; }
                                    }
                                });

                                // Proxy: CLI -> Web
                                let tx_inner = tx.clone();
                                let sid_inner = sid.clone();
                                while let Some(Ok(TungsteniteMessage::Text(msg))) = cli_read.next().await {
                                    let msg_str = msg.to_string();
                                    log_traffic("CLI -> WEB", &sid_inner, &msg_str).await;
                                    if let Ok(message_json) = serde_json::from_str::<serde_json::Value>(&msg_str) {
                                        let wrapper = OrchestratorResponse::PROXY_MESSAGE { session_id: sid_inner.clone(), message: message_json };
                                        if let Ok(wrapper_str) = serde_json::to_string(&wrapper) {
                                            if tx_inner.send(wrapper_str).await.is_err() { break; }
                                        }
                                    }
                                }
                                active_proxies_clone.lock().await.remove(&sid_inner);
                            }
                        });
                    }
                }
                Ok(ClientCommand::CLI_COMMAND { session_id, payload }) => {
                    let proxies = active_proxies.lock().await;
                    if let Some(tx) = proxies.get(&session_id) {
                        let _ = tx.send(payload.to_string()).await;
                    }
                }
                _ => {}
            }
        }
    });

    tokio::select! {
        _ = send_task => (),
        _ = recv_task => (),
    };
}

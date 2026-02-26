use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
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
    sync::Arc,
    time::Duration,
};
use tokio::{
    process::Child,
    sync::{mpsc, Mutex},
};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message as TungsteniteMessage};
use uuid::Uuid;

#[allow(non_camel_case_types)]
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "action")]
enum ClientCommand {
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
    SESSION_LIST { sessions: Vec<SessionInfo> },
    SESSION_STARTED { session_id: String, dir: String },
    SESSION_STOPPED { session_id: String },
    ERROR { message: String },
    PROXY_MESSAGE { session_id: String, message: serde_json::Value },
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
    sessions: HashMap<String, Session>,
    clients: Vec<mpsc::Sender<String>>,
}

type AppState = Arc<Mutex<AppStateInner>>;

#[tokio::main]
async fn main() {
    let state: AppState = Arc::new(Mutex::new(AppStateInner {
        sessions: HashMap::new(),
        clients: Vec::new(),
    }));

    let app = Router::new()
        .route("/ws", get(ws_handler))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    println!("Orchestrator running on ws://0.0.0.0:8000/ws");
    axum::serve(listener, app).await.unwrap();
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> Response {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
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

async fn handle_socket(socket: WebSocket, state: AppState) {
    let (mut sender, mut receiver) = socket.split();
    let (client_tx, mut client_rx) = mpsc::channel::<String>(100);

    {
        let mut st = state.lock().await;
        st.clients.push(client_tx.clone());
    }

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
        let mut next_port = 8100;

        while let Some(Ok(Message::Text(text))) = receiver.next().await {
            let command: Result<ClientCommand, _> = serde_json::from_str(text.as_str());
            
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
                    let port = next_port;
                    next_port += 1;

                    let tmux_session_name = format!("gemini-{}", &session_id[..8]);
                    let _ = tokio::process::Command::new("/usr/bin/tmux")
                        .args(["new-session", "-d", "-s", &tmux_session_name, "-c", &dir])
                        .spawn().unwrap().wait().await;

                    let run_cmd = format!(
                        "export GEMINI_REMOTE_ENABLED=true; export GEMINI_REMOTE_PORT={}; /usr/bin/node /home/radxa/gemini/gemini-cli/packages/cli/dist/index.js",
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
                                        let subs = subscribers_inner.lock().await;
                                        for sub in subs.iter() {
                                            let _ = sub.send(wrapper_str.clone()).await;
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
    };
}

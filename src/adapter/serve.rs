use std::sync::Arc;

use serde_json::Value;
use tokio::io::{AsyncBufRead, BufReader};
use tokio::sync::{Mutex as TokioMutex, RwLock as TokioRwLock, mpsc};

use super::daemon_client::DaemonConnection;
use super::mcp_stdio::{
    FramedMessage, MCP_READ_LIMITS, json_rpc_error, read_mcp_message, write_mcp_message,
};
use crate::daemon::SessionReplayHints;
use crate::domain::{McpHubError, SessionOptions};

mod handler;
mod request_tasks;
mod response_writer;
mod session_context;

use request_tasks::{
    abort_request_tasks, cancel_request_task, new_request_tasks, spawn_request_task,
};
use response_writer::ResponseWriter;
use session_context::{
    RootsNotificationAction, clear_pending_roots_request, consume_pending_roots_response,
    ensure_pending_roots_request, handle_notification, new_pending_roots_state,
    preprocess_request_state,
};

const ADAPTER_WRITE_QUEUE_LIMIT: usize = 16;

pub async fn run_serve(session_options: SessionOptions) -> anyhow::Result<()> {
    session_options
        .validate_limits()
        .map_err(anyhow::Error::msg)?;
    let state = Arc::new(TokioMutex::new(ServeState::new(session_options)));

    let request_tasks = new_request_tasks();
    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);
    let pending_roots_request = new_pending_roots_state();
    let (write_tx, mut write_rx) = mpsc::channel::<FramedMessage>(ADAPTER_WRITE_QUEUE_LIMIT);
    let response_writer = ResponseWriter::new(write_tx);
    let writer_task = tokio::spawn(async move {
        let mut writer = stdout;
        while let Some(message) = write_rx.recv().await {
            write_mcp_message(&mut writer, &message).await?;
        }
        anyhow::Ok(())
    });

    let mut serve_error = None;
    loop {
        let inbound = match read_next_message(&mut reader).await {
            ReadLoopEvent::Message(message) => message,
            ReadLoopEvent::Eof => break,
            ReadLoopEvent::Error(err) => {
                if err.close_connection {
                    clear_pending_roots_request(&pending_roots_request).await;
                }
                let response = json_rpc_error(&Value::Null, -32700, &err.error.message);
                if response_writer
                    .for_read_error(&err)
                    .send(response)
                    .await
                    .is_err()
                {
                    break;
                }
                if err.close_connection {
                    break;
                }
                continue;
            }
        };
        let response_sink = response_writer.for_inbound(&inbound);
        let message = inbound.value;
        if consume_pending_roots_response(state.clone(), &pending_roots_request, &message).await {
            continue;
        }
        if let Some(error_id) = invalid_method_error_id(&message) {
            let response = json_rpc_error(
                &error_id,
                -32600,
                "JSON-RPC request method must be a non-empty string",
            );
            if response_sink.send(response).await.is_err() {
                break;
            }
            continue;
        }
        let id = message.get("id").cloned();
        let method = request_method(&message).map(str::to_string);
        let Some(id_value) = id else {
            let method = method.unwrap_or_default();
            if method == "notifications/cancelled" {
                cancel_request_task(request_tasks.clone(), &message).await;
                continue;
            }
            let roots_action = handle_notification(state.clone(), &method, &message).await;
            if roots_action == RootsNotificationAction::RequestClientRoots
                && let Err(error) = ensure_pending_roots_request(
                    state.clone(),
                    &response_sink,
                    &pending_roots_request,
                )
                .await
            {
                serve_error = Some(error);
                break;
            }
            continue;
        };
        let Some(method) = method else {
            if !is_json_rpc_response(&message) {
                let response = json_rpc_error(
                    &id_value,
                    -32600,
                    "JSON-RPC request method must be a non-empty string",
                );
                if response_sink.send(response).await.is_err() {
                    break;
                }
            }
            continue;
        };
        spawn_request_task(
            state.clone(),
            request_tasks.clone(),
            response_sink,
            id_value,
            method,
            message,
        )
        .await;
    }

    abort_request_tasks(&request_tasks).await;
    let daemon = state.lock().await.daemon.take();
    if let Some(daemon) = daemon {
        daemon.close().await;
    }
    drop(response_writer);
    writer_task.await??;
    if let Some(error) = serve_error {
        return Err(error);
    }
    Ok(())
}

struct ServeState {
    session_options: SessionOptions,
    daemon: Option<DaemonConnection>,
    daemon_connect_lock: Arc<TokioMutex<()>>,
    session_context_lock: Arc<TokioRwLock<()>>,
    session_hints: SessionReplayHints,
    client_supports_roots: bool,
    next_client_request_id: u64,
}

impl ServeState {
    fn new(session_options: SessionOptions) -> Self {
        Self {
            session_options,
            daemon: None,
            daemon_connect_lock: Arc::new(TokioMutex::new(())),
            session_context_lock: Arc::new(TokioRwLock::new(())),
            session_hints: SessionReplayHints::default(),
            client_supports_roots: false,
            next_client_request_id: 1,
        }
    }
}

async fn ensure_daemon_for_state(
    state: &Arc<TokioMutex<ServeState>>,
) -> Result<DaemonConnection, McpHubError> {
    if let Some(daemon) = current_ready_daemon(state).await {
        return Ok(daemon);
    }

    let connect_lock = state.lock().await.daemon_connect_lock.clone();
    let connect_guard = connect_lock.lock().await;

    if let Some(daemon) = current_ready_daemon(state).await {
        return Ok(daemon);
    }

    let (session_options, session_hints) = {
        let state = state.lock().await;
        (state.session_options.clone(), state.session_hints.clone())
    };
    let connection =
        DaemonConnection::connect_or_start_with_hints(&session_options, session_hints).await?;

    {
        let mut state = state.lock().await;
        state.daemon = Some(connection.clone());
    }
    drop(connect_guard);
    Ok(connection)
}

async fn ready_daemon_snapshot(
    state: &Arc<TokioMutex<ServeState>>,
) -> Option<(DaemonConnection, Vec<std::path::PathBuf>)> {
    let (daemon, client_roots) = {
        let state = state.lock().await;
        let daemon = state
            .daemon
            .as_ref()
            .filter(|connection| connection.session_id.is_some())?
            .clone();
        (daemon, state.session_options.client_roots.clone())
    };

    if daemon.is_closed().await {
        clear_daemon_if_matches(state, &daemon).await;
        return None;
    }

    Some((daemon, client_roots))
}

async fn current_ready_daemon(state: &Arc<TokioMutex<ServeState>>) -> Option<DaemonConnection> {
    ready_daemon_snapshot(state).await.map(|(daemon, _)| daemon)
}

async fn clear_daemon_if_matches(state: &Arc<TokioMutex<ServeState>>, daemon: &DaemonConnection) {
    let mut state = state.lock().await;
    if state
        .daemon
        .as_ref()
        .is_some_and(|current| current.same_connection(daemon))
    {
        state.daemon = None;
    }
}

enum ReadLoopEvent {
    Message(FramedMessage),
    Eof,
    Error(super::mcp_stdio::McpReadError),
}

async fn read_next_message<R>(reader: &mut R) -> ReadLoopEvent
where
    R: AsyncBufRead + Unpin,
{
    match read_mcp_message(reader, MCP_READ_LIMITS).await {
        Ok(Some(message)) => ReadLoopEvent::Message(message),
        Ok(None) => ReadLoopEvent::Eof,
        Err(err) => ReadLoopEvent::Error(err),
    }
}

fn request_method(message: &Value) -> Option<&str> {
    message
        .get("method")
        .and_then(Value::as_str)
        .filter(|method| !method.is_empty())
}

fn invalid_method_error_id(message: &Value) -> Option<Value> {
    if request_method(message).is_none() && !is_json_rpc_response(message) {
        return Some(request_error_id(message));
    }
    None
}

fn request_error_id(message: &Value) -> Value {
    message
        .get("id")
        .filter(|id| request_tasks::request_id_key(id).is_some())
        .cloned()
        .unwrap_or(Value::Null)
}

fn is_json_rpc_response(message: &Value) -> bool {
    message.get("result").is_some() || message.get("error").is_some()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;
    use tokio::net::UnixStream;
    use tokio::time::{Duration as TokioDuration, sleep};

    use super::*;
    use crate::adapter::mcp_stdio::McpStdioFraming;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_PROFILE, DEFAULT_SEARCH_LIMIT, IsolationMode,
        MCP_PROTOCOL_VERSION, ProfileId, SessionId, WorkspaceConfigMode,
    };

    #[test]
    fn request_id_key_distinguishes_json_rpc_id_types() {
        assert_eq!(
            request_tasks::request_id_key(&json!("1")),
            Some("s:1".to_string())
        );
        assert_eq!(
            request_tasks::request_id_key(&json!(1)),
            Some("n:1".to_string())
        );
        assert_eq!(
            request_tasks::request_id_key(&Value::Null),
            Some("null".to_string())
        );
        assert_eq!(request_tasks::request_id_key(&json!({ "id": 1 })), None);
        assert_eq!(request_tasks::request_id_key(&json!(true)), None);
    }

    #[test]
    fn request_method_requires_non_empty_string_for_requests() {
        assert_eq!(request_method(&json!({ "method": "ping" })), Some("ping"));
        assert_eq!(request_method(&json!({ "method": "" })), None);
        assert_eq!(request_method(&json!({ "method": 1 })), None);
        assert_eq!(request_method(&json!({})), None);
        assert!(is_json_rpc_response(&json!({ "id": 1, "result": {} })));
        assert!(is_json_rpc_response(&json!({ "id": 1, "error": {} })));
    }

    #[test]
    fn malformed_notification_without_method_gets_invalid_request_error_id() {
        assert_eq!(invalid_method_error_id(&json!({})), Some(Value::Null));
        assert_eq!(invalid_method_error_id(&json!({ "id": 1 })), Some(json!(1)));
        assert_eq!(
            invalid_method_error_id(&json!({ "id": {"bad": true}, "method": "" })),
            Some(Value::Null)
        );
        assert_eq!(
            invalid_method_error_id(&json!({ "method": "" })),
            Some(Value::Null)
        );
        assert_eq!(
            invalid_method_error_id(&json!({ "method": 1 })),
            Some(Value::Null)
        );
        assert_eq!(invalid_method_error_id(&json!({ "method": "ping" })), None);
        assert_eq!(invalid_method_error_id(&json!({ "result": {} })), None);
    }

    #[tokio::test]
    async fn invalid_request_id_type_returns_null_error_id() {
        let state = test_state();
        let request_tasks = new_request_tasks();
        let (write_tx, mut write_rx) = mpsc::channel(8);

        spawn_request_task(
            state,
            request_tasks,
            content_length_sink(write_tx),
            json!({"bad": true}),
            "ping".to_string(),
            json!({"jsonrpc": "2.0", "id": {"bad": true}, "method": "ping"}),
        )
        .await;

        let response = recv_value(&mut write_rx).await;
        assert_eq!(response["id"], Value::Null);
        assert_eq!(response["error"]["code"], -32600);
    }

    #[tokio::test]
    async fn invalid_initialize_id_does_not_update_roots_state() {
        let state = test_state();
        let request_tasks = new_request_tasks();
        let (write_tx, mut write_rx) = mpsc::channel(8);

        spawn_request_task(
            state.clone(),
            request_tasks,
            content_length_sink(write_tx),
            json!({"bad": true}),
            "initialize".to_string(),
            json!({
                "jsonrpc": "2.0",
                "id": {"bad": true},
                "method": "initialize",
                "params": {
                    "capabilities": {"roots": {"listChanged": true}},
                    "roots": [{"uri": "file:///tmp", "name": "tmp"}]
                }
            }),
        )
        .await;

        let response = recv_value(&mut write_rx).await;
        assert_eq!(response["id"], Value::Null);
        let state = state.lock().await;
        assert!(!state.client_supports_roots);
        assert!(state.session_options.client_roots.is_empty());
    }

    #[tokio::test]
    async fn current_ready_daemon_skips_closed_connection() {
        let state = test_state();
        let (client, server) = UnixStream::pair().unwrap();
        let connection = DaemonConnection::test_from_stream(
            client,
            Some(SessionId::new("s1")),
            Default::default(),
        );
        {
            let mut state_guard = state.lock().await;
            state_guard.daemon = Some(connection.clone());
        }
        drop(server);

        for _ in 0..50 {
            if connection.is_closed().await {
                break;
            }
            sleep(TokioDuration::from_millis(10)).await;
        }
        assert!(connection.is_closed().await);

        assert!(current_ready_daemon(&state).await.is_none());
        assert!(state.lock().await.daemon.is_none());
    }

    #[tokio::test]
    async fn initialize_returns_supported_protocol_version() {
        let state = test_state();
        let request_tasks = new_request_tasks();
        let (write_tx, mut write_rx) = mpsc::channel(8);

        spawn_request_task(
            state,
            request_tasks,
            content_length_sink(write_tx),
            json!(1),
            "initialize".to_string(),
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "9999-99-99"}})
        )
        .await;

        let response = recv_value(&mut write_rx).await;
        assert_eq!(response["result"]["protocolVersion"], MCP_PROTOCOL_VERSION);
    }

    #[tokio::test]
    async fn tools_call_invalid_params_returns_json_rpc_invalid_params() {
        let state = test_state();
        let request_tasks = new_request_tasks();
        let (write_tx, mut write_rx) = mpsc::channel(8);

        spawn_request_task(
            state,
            request_tasks,
            content_length_sink(write_tx),
            json!(1),
            "tools/call".to_string(),
            json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": null}),
        )
        .await;

        let response = recv_value(&mut write_rx).await;
        assert_eq!(response["id"], 1);
        assert_eq!(response["error"]["code"], -32602);
    }

    #[tokio::test]
    async fn unknown_method_returns_json_rpc_method_not_found() {
        let state = test_state();
        let request_tasks = new_request_tasks();
        let (write_tx, mut write_rx) = mpsc::channel(8);

        spawn_request_task(
            state,
            request_tasks,
            content_length_sink(write_tx),
            json!(1),
            "unknown/method".to_string(),
            json!({"jsonrpc": "2.0", "id": 1, "method": "unknown/method"}),
        )
        .await;

        let response = recv_value(&mut write_rx).await;
        assert_eq!(response["id"], 1);
        assert_eq!(response["error"]["code"], -32601);
    }

    #[tokio::test]
    async fn bounded_write_queue_applies_backpressure_to_request_tasks() {
        let state = test_state();
        let request_tasks = new_request_tasks();
        let (write_tx, mut write_rx) = mpsc::channel(1);
        assert!(
            content_length_sink(write_tx.clone())
                .send(json!({"queued": true}))
                .await
                .is_ok()
        );

        spawn_request_task(
            state,
            request_tasks.clone(),
            content_length_sink(write_tx),
            json!(1),
            "ping".to_string(),
            json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
        )
        .await;

        for _ in 0..20 {
            if request_tasks.lock().await.len() == 1 {
                break;
            }
            sleep(TokioDuration::from_millis(5)).await;
        }
        assert_eq!(request_tasks.lock().await.len(), 1);

        assert_eq!(recv_value(&mut write_rx).await["queued"], true);
        let response = recv_value(&mut write_rx).await;
        assert_eq!(response["id"], 1);
        assert_eq!(response["result"], json!({}));

        for _ in 0..20 {
            if request_tasks.lock().await.is_empty() {
                break;
            }
            sleep(TokioDuration::from_millis(5)).await;
        }
        assert!(request_tasks.lock().await.is_empty());
    }

    #[tokio::test]
    async fn duplicate_request_id_is_rejected_without_overwriting_original_task() {
        let state = test_state();
        let request_tasks = new_request_tasks();
        let (write_tx, mut write_rx) = mpsc::channel(8);
        let state_guard = state.lock().await;

        spawn_request_task(
            state.clone(),
            request_tasks.clone(),
            content_length_sink(write_tx.clone()),
            json!(1),
            "ping".to_string(),
            json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
        )
        .await;
        assert_eq!(request_tasks.lock().await.len(), 1);

        spawn_request_task(
            state.clone(),
            request_tasks.clone(),
            content_length_sink(write_tx),
            json!(1),
            "ping".to_string(),
            json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
        )
        .await;

        let duplicate = recv_value(&mut write_rx).await;
        assert_eq!(duplicate["error"]["code"], -32600);
        assert_eq!(
            duplicate["error"]["message"],
            "duplicate JSON-RPC request id"
        );
        assert_eq!(request_tasks.lock().await.len(), 1);

        drop(state_guard);
        let original = recv_value(&mut write_rx).await;
        assert_eq!(original["id"], 1);
        assert_eq!(original["result"], json!({}));
    }

    fn content_length_sink(write_tx: mpsc::Sender<FramedMessage>) -> response_writer::ResponseSink {
        ResponseWriter::new(write_tx).for_framing_for_tests(McpStdioFraming::ContentLength)
    }

    async fn recv_value(rx: &mut mpsc::Receiver<FramedMessage>) -> Value {
        rx.recv().await.unwrap().value
    }

    fn test_state() -> Arc<TokioMutex<ServeState>> {
        Arc::new(TokioMutex::new(ServeState::new(test_session_options())))
    }

    fn test_session_options() -> SessionOptions {
        SessionOptions {
            profile: ProfileId::new(DEFAULT_PROFILE).unwrap(),
            explicit_configs: Vec::new(),
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: std::env::current_dir().unwrap(),
            env: BTreeMap::new(),
            client_roots: Vec::new(),
        }
    }
}

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Mutex as TokioMutex;
use tokio::time::{Instant, sleep_until};

use super::{DaemonConnection, ServeState, response_writer::ResponseSink};
use crate::file_uri::file_uri_to_path;

const ROOTS_LIST_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) struct PendingRootsRequest {
    pub(super) request_id: String,
}

pub(super) type PendingRootsState = Arc<TokioMutex<Option<PendingRootsRequest>>>;

pub(super) fn new_pending_roots_state() -> PendingRootsState {
    Arc::new(TokioMutex::new(None))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RootsNotificationAction {
    None,
    RequestClientRoots,
}

async fn sync_session_context_locked(state: &Arc<TokioMutex<ServeState>>) {
    let Some((daemon, client_roots)) = current_daemon_context(state).await else {
        return;
    };

    let session_hints = match daemon.update_session_context(client_roots).await {
        Ok(()) => Some(daemon.session_hints().await),
        Err(_) => None,
    };

    let mut state = state.lock().await;
    let current_matches = state
        .daemon
        .as_ref()
        .is_some_and(|current| current.same_connection(&daemon));
    if !current_matches {
        return;
    }
    if let Some(session_hints) = session_hints {
        state.session_hints = session_hints;
    } else {
        state.daemon = None;
    }
}

async fn replace_client_roots_and_sync(state: Arc<TokioMutex<ServeState>>, roots: Vec<PathBuf>) {
    let context_lock = state.lock().await.session_context_lock.clone();
    let _context_guard = context_lock.write().await;
    if replace_client_roots(&state, roots).await {
        sync_session_context_locked(&state).await;
    }
}

pub(super) async fn handle_notification(
    state: Arc<TokioMutex<ServeState>>,
    method: &str,
    message: &Value,
) -> RootsNotificationAction {
    if let Some(roots) = extract_roots(message.get("params")) {
        replace_client_roots_and_sync(state, roots).await;
        return RootsNotificationAction::None;
    }

    // Keep downstream startup one-way: some MCP clients treat server-to-client
    // requests during initialized/tools-list startup as readiness blockers.  Roots
    // learned from initialize params are used immediately; otherwise launch_cwd is
    // the startup fallback until the client announces a roots change.
    if method != "notifications/roots/list_changed" {
        return RootsNotificationAction::None;
    }

    let state = state.lock().await;
    if state.client_supports_roots {
        RootsNotificationAction::RequestClientRoots
    } else {
        RootsNotificationAction::None
    }
}

pub(super) async fn preprocess_request_state(
    state: Arc<TokioMutex<ServeState>>,
    method: &str,
    message: &Value,
) {
    if method != "initialize" {
        return;
    }
    let Some(params) = message.get("params") else {
        return;
    };
    let context_lock = state.lock().await.session_context_lock.clone();
    let _context_guard = context_lock.write().await;
    let roots_changed = {
        let mut state = state.lock().await;
        let roots = extract_roots(Some(params));
        let roots_changed = roots
            .as_ref()
            .is_some_and(|roots| state.session_options.client_roots != *roots);
        state.client_supports_roots = client_supports_roots(params);
        if let Some(roots) = roots {
            state.session_options.client_roots = roots;
        }
        roots_changed
    };
    if roots_changed {
        sync_session_context_locked(&state).await;
    }
}

pub(super) async fn ensure_pending_roots_request(
    state: Arc<TokioMutex<ServeState>>,
    responses: &ResponseSink,
    pending_roots_request: &PendingRootsState,
) -> anyhow::Result<()> {
    if pending_roots_request.lock().await.is_some() {
        return Ok(());
    }

    let request_id = {
        let mut state = state.lock().await;
        if !state.client_supports_roots {
            return Ok(());
        }
        let request_id = format!("mcphub-roots-{}", state.next_client_request_id);
        state.next_client_request_id += 1;
        request_id
    };
    responses
        .send(json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "roots/list",
            "params": {},
        }))
        .await
        .map_err(|err| anyhow::anyhow!("failed to enqueue downstream roots/list request: {err}"))?;

    let deadline = Instant::now() + ROOTS_LIST_TIMEOUT;
    *pending_roots_request.lock().await = Some(PendingRootsRequest {
        request_id: request_id.clone(),
    });
    spawn_pending_roots_timeout(pending_roots_request.clone(), request_id, deadline);
    Ok(())
}

pub(super) async fn consume_pending_roots_response(
    state: Arc<TokioMutex<ServeState>>,
    pending_roots_request: &PendingRootsState,
    message: &Value,
) -> bool {
    let Some(id) = message.get("id").and_then(Value::as_str) else {
        return false;
    };
    if super::request_method(message).is_some() || !super::is_json_rpc_response(message) {
        return false;
    }

    {
        let mut pending = pending_roots_request.lock().await;
        let Some(current) = pending.as_ref() else {
            return false;
        };
        if id != current.request_id {
            return false;
        }
        *pending = None;
    }

    if let Some(roots) = extract_roots(message.get("result")) {
        replace_client_roots_and_sync(state, roots).await;
    }
    true
}

pub(super) async fn clear_pending_roots_request(pending_roots_request: &PendingRootsState) -> bool {
    pending_roots_request.lock().await.take().is_some()
}

fn spawn_pending_roots_timeout(
    pending_roots_request: PendingRootsState,
    request_id: String,
    deadline: Instant,
) {
    tokio::spawn(async move {
        sleep_until(deadline).await;
        let mut pending = pending_roots_request.lock().await;
        if pending
            .as_ref()
            .is_some_and(|current| current.request_id == request_id)
        {
            *pending = None;
        }
    });
}

async fn current_daemon_context(
    state: &Arc<TokioMutex<ServeState>>,
) -> Option<(DaemonConnection, Vec<PathBuf>)> {
    super::ready_daemon_snapshot(state).await
}

async fn replace_client_roots(state: &Arc<TokioMutex<ServeState>>, roots: Vec<PathBuf>) -> bool {
    let mut state = state.lock().await;
    if state.session_options.client_roots == roots {
        return false;
    }
    state.session_options.client_roots = roots;
    true
}

fn client_supports_roots(params: &Value) -> bool {
    params
        .get("capabilities")
        .and_then(|capabilities| capabilities.get("roots"))
        .is_some()
}

fn extract_roots(params: Option<&Value>) -> Option<Vec<PathBuf>> {
    let roots = params?.get("roots").and_then(Value::as_array)?;
    let paths: Vec<_> = roots
        .iter()
        .filter_map(|root| root.get("uri").and_then(Value::as_str))
        .filter_map(|uri| file_uri_to_path(uri).ok())
        .filter(|path| path.exists() && path.is_dir())
        .collect();
    Some(paths)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::Arc;

    use serde_json::json;
    use tempfile::tempdir;
    use tokio::net::UnixStream;
    use tokio::sync::{Mutex as TokioMutex, mpsc};
    use tokio::time::sleep;

    use super::super::response_writer::ResponseWriter;
    use super::*;
    use crate::adapter::mcp_stdio::McpStdioFraming;
    use crate::daemon::SessionReplayHints;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_PROFILE, DEFAULT_SEARCH_LIMIT, IsolationMode,
        ProfileId, SessionOptions, WorkspaceConfigMode,
    };

    #[tokio::test]
    async fn preprocess_initialize_captures_roots_and_support_flag() {
        let state = test_state();
        let workspace_root = tempdir().unwrap();
        let workspace_path = workspace_root.path().to_path_buf();

        preprocess_request_state(
            state.clone(),
            "initialize",
            &json!({
                "params": {
                    "capabilities": { "roots": { "listChanged": true } },
                    "roots": [{ "uri": crate::file_uri::path_to_file_uri(&workspace_path), "name": "tmp" }]
                }
            }),
        )
        .await;

        let state = state.lock().await;
        assert!(state.client_supports_roots);
        assert_eq!(state.session_options.client_roots, vec![workspace_path]);
    }

    #[tokio::test]
    async fn preprocess_initialize_ignores_invalid_and_non_directory_roots() {
        let state = test_state();
        let workspace_root = tempdir().unwrap();
        let workspace_path = workspace_root.path().to_path_buf();
        let missing_path = workspace_path.join("missing");
        let file_path = workspace_path.join("not-a-directory.txt");
        std::fs::write(&file_path, b"not a directory").unwrap();

        preprocess_request_state(
            state.clone(),
            "initialize",
            &json!({
                "params": {
                    "capabilities": { "roots": { "listChanged": true } },
                    "roots": [
                        { "uri": "https://example.com/not-local" },
                        { "uri": crate::file_uri::path_to_file_uri(&missing_path) },
                        { "uri": crate::file_uri::path_to_file_uri(&file_path) },
                        { "uri": crate::file_uri::path_to_file_uri(&workspace_path) }
                    ]
                }
            }),
        )
        .await;

        let state = state.lock().await;
        assert_eq!(state.session_options.client_roots, vec![workspace_path]);
    }

    #[tokio::test]
    async fn initialized_notification_does_not_request_client_roots() {
        let state = test_state();
        state.lock().await.client_supports_roots = true;

        let action =
            handle_notification(state, "notifications/initialized", &json!({ "params": {} })).await;

        assert_eq!(action, RootsNotificationAction::None);
    }

    #[tokio::test]
    async fn roots_list_changed_requests_client_roots_when_supported() {
        let state = test_state();
        state.lock().await.client_supports_roots = true;

        let action = handle_notification(
            state,
            "notifications/roots/list_changed",
            &json!({ "params": {} }),
        )
        .await;

        assert_eq!(action, RootsNotificationAction::RequestClientRoots);
    }

    #[tokio::test]
    async fn replace_client_roots_reports_when_value_is_unchanged() {
        let state = test_state();
        let roots = vec![PathBuf::from("/tmp")];

        assert!(replace_client_roots(&state, roots.clone()).await);
        assert!(!replace_client_roots(&state, roots.clone()).await);
    }

    #[tokio::test]
    async fn consume_pending_roots_response_updates_state_and_clears_pending_request() {
        let state = test_state();
        let workspace_root = tempdir().unwrap();
        let workspace_path = workspace_root.path().to_path_buf();
        let pending = new_pending_roots_state();
        *pending.lock().await = Some(PendingRootsRequest {
            request_id: "mcphub-roots-1".to_string(),
        });

        let consumed = consume_pending_roots_response(
            state.clone(),
            &pending,
            &json!({
                "jsonrpc": "2.0",
                "id": "mcphub-roots-1",
                "result": {
                    "roots": [{ "uri": crate::file_uri::path_to_file_uri(&workspace_path) }]
                }
            }),
        )
        .await;

        assert!(consumed);
        assert!(pending.lock().await.is_none());
        assert_eq!(
            state.lock().await.session_options.client_roots,
            vec![workspace_path]
        );
    }

    #[tokio::test]
    async fn consume_pending_roots_response_clears_all_invalid_roots() {
        let state = test_state();
        let workspace_root = tempdir().unwrap();
        let workspace_path = workspace_root.path().to_path_buf();
        let missing_path = workspace_path.join("missing");
        let file_path = workspace_path.join("not-a-directory.txt");
        std::fs::write(&file_path, b"not a directory").unwrap();
        state.lock().await.session_options.client_roots = vec![workspace_path.clone()];
        let pending = new_pending_roots_state();
        *pending.lock().await = Some(PendingRootsRequest {
            request_id: "mcphub-roots-1".to_string(),
        });

        let consumed = consume_pending_roots_response(
            state.clone(),
            &pending,
            &json!({
                "jsonrpc": "2.0",
                "id": "mcphub-roots-1",
                "result": {
                    "roots": [
                        { "uri": "https://example.com/not-local" },
                        { "uri": crate::file_uri::path_to_file_uri(&missing_path) },
                        { "uri": crate::file_uri::path_to_file_uri(&file_path) }
                    ]
                }
            }),
        )
        .await;

        assert!(consumed);
        assert!(pending.lock().await.is_none());
        assert!(state.lock().await.session_options.client_roots.is_empty());
    }

    #[tokio::test]
    async fn pending_roots_timeout_task_clears_silent_request() {
        let pending = new_pending_roots_state();
        let deadline = Instant::now() + Duration::from_millis(20);
        *pending.lock().await = Some(PendingRootsRequest {
            request_id: "mcphub-roots-timeout".to_string(),
        });

        spawn_pending_roots_timeout(
            pending.clone(),
            "mcphub-roots-timeout".to_string(),
            deadline,
        );
        sleep(Duration::from_millis(80)).await;

        assert!(pending.lock().await.is_none());
    }

    #[tokio::test]
    async fn ensure_pending_roots_request_reports_closed_response_sink() {
        let state = test_state();
        state.lock().await.client_supports_roots = true;
        let pending = new_pending_roots_state();
        let (write_tx, write_rx) = mpsc::channel(1);
        drop(write_rx);
        let responses =
            ResponseWriter::new(write_tx).for_framing_for_tests(McpStdioFraming::ContentLength);

        let error = ensure_pending_roots_request(state, &responses, &pending)
            .await
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("failed to enqueue downstream roots/list request"),
            "unexpected error: {error}"
        );
        assert!(pending.lock().await.is_none());
    }

    #[tokio::test]
    async fn current_daemon_context_returns_roots_for_live_connections() {
        let state = test_state();
        let (client, _server) = UnixStream::pair().unwrap();
        let connection = DaemonConnection::test_from_stream(
            client,
            Some(crate::domain::SessionId::new("s1")),
            Default::default(),
        );
        let roots = vec![PathBuf::from("/workspace")];
        {
            let mut state_guard = state.lock().await;
            state_guard.daemon = Some(connection.clone());
            state_guard.session_options.client_roots = roots.clone();
        }

        let (returned_connection, returned_roots) = current_daemon_context(&state)
            .await
            .expect("expected live daemon context");

        assert_eq!(
            returned_connection
                .session_id
                .as_ref()
                .map(|id| id.as_str()),
            Some("s1")
        );
        assert_eq!(returned_roots, roots);
    }

    #[tokio::test]
    async fn current_daemon_context_skips_closed_connections() {
        let state = test_state();
        let (client, server) = UnixStream::pair().unwrap();
        let connection = DaemonConnection::test_from_stream(
            client,
            Some(crate::domain::SessionId::new("s1")),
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
            sleep(Duration::from_millis(10)).await;
        }
        assert!(connection.is_closed().await);

        assert!(current_daemon_context(&state).await.is_none());
        assert!(state.lock().await.daemon.is_none());
    }

    fn test_state() -> Arc<TokioMutex<ServeState>> {
        Arc::new(TokioMutex::new(ServeState {
            session_options: test_session_options(),
            daemon: None,
            daemon_connect_lock: Arc::new(TokioMutex::new(())),
            session_context_lock: Arc::new(tokio::sync::RwLock::new(())),
            session_hints: SessionReplayHints::default(),
            client_supports_roots: false,
            next_client_request_id: 1,
        }))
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

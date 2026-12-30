use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::Mutex as TokioMutex;

use super::{ServeState, ensure_daemon_for_state};
use crate::adapter::daemon_client::{
    DaemonConnection, daemon_wait_timeout, render_daemon_retry_failure,
};
use crate::domain::{ErrorCategory, ErrorCode, MCP_PROTOCOL_VERSION, McpHubError, McpOpRequest};
use crate::result::{generated_error_bounded, mcp_tool_definition};

async fn invoke_with_state(state: Arc<TokioMutex<ServeState>>, request: McpOpRequest) -> Value {
    let context_lock = state.lock().await.session_context_lock.clone();
    let _context_guard = context_lock.read().await;
    let retryable_op = request.op.is_retryable_after_daemon_error();
    let session_options = state.lock().await.session_options.clone();
    let context = RequestContext {
        inline_response_limit: session_options.inline_response_limit,
        wait_timeout: daemon_wait_timeout(&session_options, &request),
    };
    let first_daemon = ensure_daemon_for_state(&state).await;
    let mut failed_daemon = None;
    let first = match first_daemon {
        Ok(daemon) => {
            let result =
                invoke_daemon_with_state(&state, &daemon, request.clone(), context.wait_timeout)
                    .await;
            if result.is_err() {
                failed_daemon = Some(daemon);
            }
            result
        }
        Err(error) => Err(error),
    };

    if let Some(failed_daemon) = failed_daemon.as_ref() {
        super::clear_daemon_if_matches(&state, failed_daemon).await;
    }

    match first {
        Ok(value) => value,
        Err(error) if retryable_op && error.category == ErrorCategory::Daemon => {
            let retry_daemon = ensure_daemon_for_state(&state).await;
            let retry = match retry_daemon {
                Ok(daemon) => {
                    invoke_daemon_with_state(&state, &daemon, request, context.wait_timeout).await
                }
                Err(error) => Err(error),
            };
            retry.unwrap_or_else(|error| {
                render_daemon_retry_failure(error, context.inline_response_limit)
            })
        }
        Err(error) => generated_error_bounded(error, context.inline_response_limit),
    }
}

async fn invoke_daemon_with_state(
    state: &Arc<TokioMutex<ServeState>>,
    daemon: &DaemonConnection,
    request: McpOpRequest,
    wait_timeout: std::time::Duration,
) -> Result<Value, McpHubError> {
    let result = daemon.invoke(request, wait_timeout).await;
    if result.is_ok() {
        record_daemon_session_hints(state, daemon).await;
    }
    result
}

async fn record_daemon_session_hints(
    state: &Arc<TokioMutex<ServeState>>,
    daemon: &DaemonConnection,
) {
    let session_hints = daemon.session_hints().await;
    state.lock().await.session_hints = session_hints;
}

struct RequestContext {
    inline_response_limit: usize,
    wait_timeout: std::time::Duration,
}

async fn generated_error_for_state(
    state: &Arc<TokioMutex<ServeState>>,
    error: McpHubError,
) -> Value {
    let inline_response_limit = state.lock().await.session_options.inline_response_limit;
    generated_error_bounded(error, inline_response_limit)
}

pub(super) async fn handle_request(
    state: Arc<TokioMutex<ServeState>>,
    id: &Value,
    method: &str,
    message: &Value,
) -> Result<Value, McpHubError> {
    match method {
        "initialize" => Ok(json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "mcphub", "version": env!("CARGO_PKG_VERSION") }
        })),
        "tools/list" => Ok(json!({ "tools": [mcp_tool_definition()] })),
        "tools/call" => {
            let Some(params) = message.get("params").and_then(Value::as_object) else {
                return Err(McpHubError::facade_argument(
                    ErrorCode::InvalidArgsType,
                    "tools/call params must be an object",
                ));
            };
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if name != "mcp" {
                return Ok(generated_error_for_state(
                    &state,
                    McpHubError::facade_argument(
                        ErrorCode::UnknownOp,
                        format!("unknown tool: {name}"),
                    ),
                )
                .await);
            }
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let request = match McpOpRequest::from_value(arguments) {
                Ok(request) => request,
                Err(error) => return Ok(generated_error_for_state(&state, error).await),
            };
            Ok(invoke_with_state(state, request).await)
        }
        "ping" => Ok(json!({})),
        _ => Err(McpHubError::facade_argument(
            ErrorCode::UnknownOp,
            format!("unknown MCP method for request {id}: {method}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::Arc;

    use serde_json::Value;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;
    use tokio::sync::{Mutex as TokioMutex, oneshot};

    use super::*;
    use crate::daemon::DaemonResponse;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, ErrorCode, IsolationMode, McpHubError,
        McpOp, McpOpRequest, ProfileId, SessionId, SessionOptions, WorkspaceConfigMode,
    };

    #[tokio::test]
    async fn daemon_error_clears_matching_connection_even_if_open() {
        let temp = tempfile::tempdir().unwrap();
        let state = Arc::new(TokioMutex::new(ServeState::new(test_session_options(
            temp.path().to_path_buf(),
        ))));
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

        let (finish_tx, finish_rx) = oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            let (read_half, mut write_half) = server.into_split();
            let mut reader = BufReader::new(read_half);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let request: Value = serde_json::from_str(line.trim_end()).unwrap();
            assert_eq!(request["type"], "op");
            let response = DaemonResponse::Error {
                id: None,
                error: McpHubError::daemon(
                    ErrorCode::DaemonUnavailable,
                    "daemon is temporarily unavailable",
                ),
            };
            let response_line = serde_json::to_string(&response).unwrap();
            write_half
                .write_all(response_line.as_bytes())
                .await
                .unwrap();
            write_half.write_all(b"\n").await.unwrap();
            write_half.flush().await.unwrap();
            let _ = finish_rx.await;
        });

        let result = invoke_with_state(state.clone(), McpOpRequest::new(McpOp::Call)).await;

        assert_eq!(result["isError"], true);
        assert!(state.lock().await.daemon.is_none());
        let _ = finish_tx.send(());
        server_task.await.unwrap();
    }

    fn test_session_options(launch_cwd: PathBuf) -> SessionOptions {
        SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: Vec::new(),
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd,
            env: BTreeMap::new(),
            client_roots: Vec::new(),
        }
    }
}

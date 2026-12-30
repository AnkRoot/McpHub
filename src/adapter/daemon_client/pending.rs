use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::io::BufReader;
use tokio::net::unix::OwnedReadHalf;
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::daemon::DaemonResponse;
use crate::domain::{ErrorCode, McpHubError, McpOp};

use super::errors::unknown_call_outcome_error;
use super::wire::read_daemon_response;
use super::{DaemonConnection, DaemonConnectionInner, DaemonRequestId};

pub struct PendingDaemonRequest {
    connection: DaemonConnection,
    id: DaemonRequestId,
    op: McpOp,
    wait_timeout: Duration,
    rx: oneshot::Receiver<Result<DaemonResponse, McpHubError>>,
    completed: bool,
}

impl PendingDaemonRequest {
    pub(super) fn new(
        connection: DaemonConnection,
        id: DaemonRequestId,
        op: McpOp,
        wait_timeout: Duration,
        rx: oneshot::Receiver<Result<DaemonResponse, McpHubError>>,
    ) -> Self {
        Self {
            connection,
            id,
            op,
            wait_timeout,
            rx,
            completed: false,
        }
    }

    #[cfg(test)]
    pub(super) fn id(&self) -> DaemonRequestId {
        self.id
    }

    pub async fn wait(mut self) -> Result<Value, McpHubError> {
        match self.wait_inner().await {
            WaitOutcome::Completed(result) => {
                self.completed = true;
                result
            }
            WaitOutcome::TimedOut(error) => Err(error),
        }
    }

    async fn wait_inner(&mut self) -> WaitOutcome {
        let response = match timeout(self.wait_timeout, &mut self.rx).await {
            Ok(response) => response.map_err(|_| {
                McpHubError::daemon(ErrorCode::DaemonUnavailable, "daemon connection closed")
            }),
            Err(_) => return WaitOutcome::TimedOut(self.timeout_error()),
        };
        let response = match response {
            Ok(response) => response,
            Err(error) => return WaitOutcome::Completed(Err(error)),
        };
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                return WaitOutcome::Completed(Err(if self.op == McpOp::Call {
                    unknown_call_outcome_error("daemon request", &error)
                } else {
                    error
                }));
            }
        };
        self.connection
            .record_response_session_hints(&response)
            .await;
        let result = response.into_expected_result(self.id.as_u64(), |other| {
            McpHubError::daemon(
                ErrorCode::DaemonUnavailable,
                format!("unexpected daemon response: {other:?}"),
            )
        });
        WaitOutcome::Completed(result)
    }

    fn timeout_error(&self) -> McpHubError {
        let cause = McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("daemon response timed out after {:?}", self.wait_timeout),
        )
        .retryable(self.op.is_retryable_after_daemon_error());
        if self.op == McpOp::Call {
            unknown_call_outcome_error("daemon response timeout", &cause)
        } else {
            cause
        }
    }
}

enum WaitOutcome {
    Completed(Result<Value, McpHubError>),
    TimedOut(McpHubError),
}
impl Drop for PendingDaemonRequest {
    fn drop(&mut self) {
        if !self.completed {
            let connection = self.connection.clone();
            let id = self.id;
            tokio::spawn(async move {
                let _ = connection.cancel_request(id).await;
            });
        }
    }
}

pub(super) fn spawn_daemon_reader(
    mut reader: BufReader<OwnedReadHalf>,
    inner: Arc<DaemonConnectionInner>,
) {
    tokio::spawn(async move {
        loop {
            let response = read_daemon_response(&mut reader).await;
            match response {
                Ok(DaemonResponse::Error { id: None, error }) | Err(error) => {
                    fail_connection(&inner, error).await;
                    break;
                }
                Ok(response) => {
                    if let Some(id) = response.id()
                        && let Some(tx) = inner.state.lock().await.pending.remove(&id)
                    {
                        let _ = tx.send(Ok(response));
                    }
                }
            }
        }
    });
}

async fn fail_connection(inner: &DaemonConnectionInner, error: McpHubError) {
    let mut state = inner.state.lock().await;
    if state.closed_error.is_none() {
        state.closed_error = Some(error.clone());
    }
    for (_, tx) in state.pending.drain() {
        let _ = tx.send(Err(error.clone()));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;
    use tokio::net::UnixStream;
    use tokio::sync::oneshot;

    use crate::daemon::{DaemonResponse, SessionReplayHints};
    use crate::domain::{ErrorCategory, SessionId};

    use super::*;

    fn test_connection() -> (DaemonConnection, UnixStream) {
        let (client, server) = UnixStream::pair().unwrap();
        (
            DaemonConnection::from_stream(
                client,
                Some(SessionId::new("s1")),
                SessionReplayHints::default(),
            ),
            server,
        )
    }

    #[tokio::test]
    async fn wait_timeout_is_retryable_daemon_error_for_non_call_ops() {
        let (connection, _server) = test_connection();
        let (_tx, rx) = oneshot::channel();
        let pending = PendingDaemonRequest::new(
            connection,
            DaemonRequestId(7),
            McpOp::Status,
            Duration::from_millis(10),
            rx,
        );

        let error = pending.wait().await.unwrap_err();

        assert_eq!(error.category, ErrorCategory::Daemon);
        assert_eq!(error.code, ErrorCode::DaemonUnavailable);
        assert!(error.retryable);
        assert!(error.message.contains("timed out"));
    }

    #[tokio::test]
    async fn wait_timeout_preserves_unknown_call_outcome_semantics() {
        let (connection, _server) = test_connection();
        let (_tx, rx) = oneshot::channel();
        let pending = PendingDaemonRequest::new(
            connection,
            DaemonRequestId(8),
            McpOp::Call,
            Duration::from_millis(10),
            rx,
        );

        let error = pending.wait().await.unwrap_err();

        assert_eq!(error.category, ErrorCategory::Transport);
        assert_eq!(error.code, ErrorCode::TransportUnknown);
        assert!(!error.retryable);
        assert!(error.message.contains("outcome is unknown"));
    }

    #[tokio::test]
    async fn wait_rejects_unexpected_response_id() {
        let (connection, _server) = test_connection();
        let (tx, rx) = oneshot::channel();
        let pending = PendingDaemonRequest::new(
            connection,
            DaemonRequestId(9),
            McpOp::Status,
            Duration::from_secs(1),
            rx,
        );
        tx.send(Ok(DaemonResponse::OpResult {
            id: 10,
            result: json!({"ok": true}),
            session_hints: None,
        }))
        .unwrap();

        let error = pending.wait().await.unwrap_err();

        assert_eq!(error.category, ErrorCategory::Daemon);
        assert_eq!(error.code, ErrorCode::DaemonUnavailable);
        assert!(error.message.contains("unexpected daemon response"));
    }
}

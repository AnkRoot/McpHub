use serde_json::Value;

use crate::domain::{ErrorCategory, ErrorCode, McpHubError};
use crate::result::generated_error_bounded;

#[derive(Debug)]
pub(super) enum StartRequestError {
    BeforeWrite(McpHubError),
    DuringWrite(McpHubError),
}

impl StartRequestError {
    pub(super) fn into_error(self) -> McpHubError {
        match self {
            Self::BeforeWrite(error) | Self::DuringWrite(error) => error,
        }
    }

    pub(super) fn into_call_start_error(self) -> McpHubError {
        match self {
            Self::BeforeWrite(error) => error,
            Self::DuringWrite(error) => unknown_call_outcome_error("daemon request write", &error),
        }
    }
}

pub(in crate::adapter::daemon_client) fn unknown_call_outcome_error(
    phase: &str,
    cause: &McpHubError,
) -> McpHubError {
    McpHubError::transport(
        ErrorCode::TransportUnknown,
        format!(
            "daemon connection failed during call {phase}; upstream outcome is unknown: {cause}"
        ),
    )
    .phase("call")
    .retryable(false)
}

pub(in crate::adapter) fn daemon_reconnect_failed_error(cause: &McpHubError) -> McpHubError {
    McpHubError::daemon(
        ErrorCode::DaemonReconnectFailed,
        format!("failed to reconnect to daemon and replay session request: {cause}"),
    )
    .retryable(true)
}

pub(in crate::adapter) fn render_daemon_retry_failure(
    error: McpHubError,
    inline_response_limit: usize,
) -> Value {
    let error = if error.category == ErrorCategory::Daemon {
        daemon_reconnect_failed_error(&error)
    } else {
        error
    };
    generated_error_bounded(error, inline_response_limit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::ErrorCategory;

    #[test]
    fn call_write_failure_is_reported_as_unknown_outcome() {
        let error = StartRequestError::DuringWrite(McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            "broken pipe while writing request",
        ))
        .into_call_start_error();

        assert_eq!(error.category, ErrorCategory::Transport);
        assert_eq!(error.code, ErrorCode::TransportUnknown);
        assert!(!error.retryable);
        assert!(error.message.contains("outcome is unknown"));
    }

    #[test]
    fn call_encode_failure_is_not_reported_as_unknown_outcome() {
        let error = StartRequestError::BeforeWrite(McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            "failed to encode daemon request",
        ))
        .into_call_start_error();

        assert_eq!(error.category, ErrorCategory::Daemon);
        assert_eq!(error.code, ErrorCode::DaemonUnavailable);
    }

    #[test]
    fn daemon_reconnect_failure_has_stable_code() {
        let cause = McpHubError::daemon(ErrorCode::DaemonUnavailable, "daemon connection closed");
        let error = daemon_reconnect_failed_error(&cause);

        assert_eq!(error.category, ErrorCategory::Daemon);
        assert_eq!(error.code, ErrorCode::DaemonReconnectFailed);
        assert!(error.retryable);
        assert!(error.message.contains("daemon connection closed"));
    }
}

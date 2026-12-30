use crate::domain::{ErrorCategory, ErrorCode, McpHubError};

#[derive(Debug, Clone)]
pub struct RuntimeFailure {
    pub category: ErrorCategory,
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    pub non_reusable: bool,
    pub server: Option<String>,
}

impl RuntimeFailure {
    pub fn transport(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            category: ErrorCategory::Transport,
            code,
            message: message.into(),
            retryable: false,
            non_reusable: true,
            server: None,
        }
    }

    pub fn timeout(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            category: ErrorCategory::Timeout,
            code,
            message: message.into(),
            retryable: code != ErrorCode::TimeoutUnknown,
            non_reusable: true,
            server: None,
        }
    }

    pub fn oversized(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            category: ErrorCategory::Oversized,
            code,
            message: message.into(),
            retryable: false,
            non_reusable: true,
            server: None,
        }
    }

    pub fn runtime(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            category: ErrorCategory::Runtime,
            code,
            message: message.into(),
            retryable: true,
            non_reusable: false,
            server: None,
        }
    }

    pub fn runtime_non_reusable(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            category: ErrorCategory::Runtime,
            code,
            message: message.into(),
            retryable: true,
            non_reusable: true,
            server: None,
        }
    }

    pub fn resource_budget(message: impl Into<String>) -> Self {
        Self {
            category: ErrorCategory::Runtime,
            code: ErrorCode::ResourceBudgetExceeded,
            message: message.into(),
            retryable: true,
            non_reusable: false,
            server: None,
        }
    }

    #[must_use]
    pub fn with_server(mut self, server: impl Into<String>) -> Self {
        self.server = Some(server.into());
        self
    }

    pub fn into_mcp_error(self, phase: impl Into<String>) -> McpHubError {
        let mut error = match self.category {
            ErrorCategory::Transport => McpHubError::transport(self.code, self.message),
            ErrorCategory::Timeout => McpHubError::timeout(self.code, self.message),
            ErrorCategory::Oversized => McpHubError::oversized(self.code, self.message),
            _ => McpHubError::runtime(self.code, self.message),
        }
        .phase(phase)
        .retryable(self.retryable);
        if let Some(server) = self.server {
            error = error.server(server);
        }
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeout_unknown_is_not_retryable() {
        let failure = RuntimeFailure::timeout(
            ErrorCode::TimeoutUnknown,
            "request may have been sent before timeout",
        );

        assert!(!failure.retryable);
    }

    #[test]
    fn known_phase_timeouts_remain_retryable() {
        let failure = RuntimeFailure::timeout(ErrorCode::CallTimeout, "queued call timed out");

        assert!(failure.retryable);
    }
}

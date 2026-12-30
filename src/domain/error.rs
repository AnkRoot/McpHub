use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ValidationError {
    #[error("invalid profile id: {0}")]
    InvalidProfileId(String),
    #[error("invalid server id: {0}")]
    InvalidServerId(String),
    #[error("invalid byte size: {0}")]
    InvalidByteSize(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Diagnostic {
    pub category: String,
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

impl Diagnostic {
    pub fn new(
        category: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            category: category.into(),
            code: code.into(),
            message: message.into(),
            server: None,
            path: None,
        }
    }

    pub fn config_invalid(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::ConfigInvalid.as_str(), code, message)
    }

    pub fn config_source(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new("config_source", code, message)
    }

    pub fn workspace(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Workspace.as_str(), code, message)
    }

    pub fn metadata(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Metadata.as_str(), code, message)
    }

    pub fn oversized(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Oversized.as_str(), code, message)
    }

    #[must_use]
    pub fn server(mut self, server: impl Into<String>) -> Self {
        self.server = Some(server.into());
        self
    }

    #[must_use]
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = Some(path.into());
        self
    }
}

pub const DIAGNOSTIC_CODE_UNSUPPORTED_FIELD: &str = "unsupported_field";
pub const DIAGNOSTIC_CODE_SERVER_DISABLED: &str = "server_disabled";
pub const DIAGNOSTIC_CODE_CONFIG_SOURCE_MISSING_SKIPPED: &str = "config_source_missing_skipped";
pub const DIAGNOSTIC_CODE_DUPLICATE_CONFIG_SOURCE: &str = "duplicate_config_source";
pub const DIAGNOSTIC_CODE_DIAGNOSTICS_TRUNCATED: &str = "diagnostics_truncated";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCategory {
    FacadeArgument,
    ConfigInvalid,
    Misconfigured,
    Workspace,
    Metadata,
    Transport,
    Timeout,
    Oversized,
    Daemon,
    Runtime,
    UpstreamTool,
}

impl ErrorCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FacadeArgument => "facade_argument",
            Self::ConfigInvalid => "config_invalid",
            Self::Misconfigured => "misconfigured",
            Self::Workspace => "workspace",
            Self::Metadata => "metadata",
            Self::Transport => "transport",
            Self::Timeout => "timeout",
            Self::Oversized => "oversized",
            Self::Daemon => "daemon",
            Self::Runtime => "runtime",
            Self::UpstreamTool => "upstream_tool",
        }
    }
}

impl fmt::Display for ErrorCategory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    UnknownOp,
    MissingRequiredField,
    InvalidArgsType,
    InvalidConfigShape,
    InvalidServerId,
    TransportConflict,
    UnsupportedTransport,
    SelfReferenceServer,
    MissingEnv,
    MissingCwd,
    CommandNotFound,
    CwdNotFound,
    CwdNotDirectory,
    WorkspaceUnavailable,
    WorkspaceConfigSkipped,
    MetadataUnavailable,
    StaleToolCard,
    SchemaHashUnavailable,
    SchemaOversized,
    TransportUnknown,
    BrokenPipe,
    SpawnFailed,
    HttpError,
    InitializeTimeout,
    CallTimeout,
    TimeoutUnknown,
    OversizedResponse,
    OversizedMetadata,
    DaemonUnavailable,
    DaemonReconnectFailed,
    RpcVersionMismatch,
    DaemonStopped,
    RuntimeBusy,
    ResourceBudgetExceeded,
}

impl ErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnknownOp => "unknown_op",
            Self::MissingRequiredField => "missing_required_field",
            Self::InvalidArgsType => "invalid_args_type",
            Self::InvalidConfigShape => "invalid_config_shape",
            Self::InvalidServerId => "invalid_server_id",
            Self::TransportConflict => "transport_conflict",
            Self::UnsupportedTransport => "unsupported_transport",
            Self::SelfReferenceServer => "self_reference_server",
            Self::MissingEnv => "missing_env",
            Self::MissingCwd => "missing_cwd",
            Self::CommandNotFound => "command_not_found",
            Self::CwdNotFound => "cwd_not_found",
            Self::CwdNotDirectory => "cwd_not_directory",
            Self::WorkspaceUnavailable => "workspace_unavailable",
            Self::WorkspaceConfigSkipped => "workspace_config_skipped",
            Self::MetadataUnavailable => "metadata_unavailable",
            Self::StaleToolCard => "stale_tool_card",
            Self::SchemaHashUnavailable => "schema_hash_unavailable",
            Self::SchemaOversized => "schema_oversized",
            Self::TransportUnknown => "transport_unknown",
            Self::BrokenPipe => "broken_pipe",
            Self::SpawnFailed => "spawn_failed",
            Self::HttpError => "http_error",
            Self::InitializeTimeout => "initialize_timeout",
            Self::CallTimeout => "call_timeout",
            Self::TimeoutUnknown => "timeout_unknown",
            Self::OversizedResponse => "oversized_response",
            Self::OversizedMetadata => "oversized_metadata",
            Self::DaemonUnavailable => "daemon_unavailable",
            Self::DaemonReconnectFailed => "daemon_reconnect_failed",
            Self::RpcVersionMismatch => "rpc_version_mismatch",
            Self::DaemonStopped => "daemon_stopped",
            Self::RuntimeBusy => "runtime_busy",
            Self::ResourceBudgetExceeded => "resource_budget_exceeded",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpHubError(Box<McpHubErrorData>);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpHubErrorData {
    pub category: ErrorCategory,
    pub code: ErrorCode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    pub retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery: Option<String>,
    pub message: String,
}

impl std::ops::Deref for McpHubError {
    type Target = McpHubErrorData;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for McpHubError {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl fmt::Display for McpHubError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}: {}", self.category, self.code, self.message)
    }
}

impl std::error::Error for McpHubError {}

impl McpHubError {
    pub fn new(category: ErrorCategory, code: ErrorCode, message: impl Into<String>) -> Self {
        Self(Box::new(McpHubErrorData {
            category,
            code,
            phase: None,
            retryable: false,
            server: None,
            tool: None,
            workspace: None,
            recovery: None,
            message: message.into(),
        }))
    }

    pub fn facade_argument(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::FacadeArgument, code, message)
    }

    pub fn daemon(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Daemon, code, message)
    }

    pub fn runtime(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Runtime, code, message)
    }

    pub fn transport(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Transport, code, message)
    }

    pub fn timeout(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Timeout, code, message)
    }

    pub fn metadata(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Metadata, code, message)
    }

    pub fn config_invalid(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::ConfigInvalid, code, message)
    }

    pub fn misconfigured(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Misconfigured, code, message)
    }

    pub fn workspace(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Workspace, code, message)
    }

    pub fn oversized(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(ErrorCategory::Oversized, code, message)
    }

    #[must_use]
    pub fn phase(mut self, phase: impl Into<String>) -> Self {
        self.phase = Some(phase.into());
        self
    }

    #[must_use]
    pub fn retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }

    #[must_use]
    pub fn server(mut self, server: impl Into<String>) -> Self {
        self.server = Some(server.into());
        self
    }

    #[must_use]
    pub fn tool(mut self, tool: impl Into<String>) -> Self {
        self.tool = Some(tool.into());
        self
    }

    #[must_use]
    pub fn workspace_path(mut self, workspace: impl Into<String>) -> Self {
        self.workspace = Some(workspace.into());
        self
    }

    #[must_use]
    pub fn recovery(mut self, recovery: impl Into<String>) -> Self {
        self.recovery = Some(recovery.into());
        self
    }
}

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::{
    DAEMON_PROTOCOL_VERSION, ErrorCode, McpHubError, McpOpRequest, SessionId, SessionOptions,
};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionReplayHints {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_workspace: Option<PathBuf>,
    #[serde(default)]
    pub last_used_servers: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DaemonRequest {
    Hello {
        protocol_version: u32,
        client_pid: u32,
        session_options: SessionOptions,
        #[serde(default)]
        session_hints: SessionReplayHints,
    },
    Op {
        id: u64,
        request: McpOpRequest,
    },
    Cancel {
        id: u64,
        target_id: u64,
    },
    UpdateSessionContext {
        id: u64,
        client_roots: Vec<PathBuf>,
    },
    Shutdown {
        id: u64,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DaemonResponse {
    Hello {
        protocol_version: u32,
        session_id: SessionId,
    },
    OpResult {
        id: u64,
        result: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_hints: Option<SessionReplayHints>,
    },
    Error {
        id: Option<u64>,
        error: McpHubError,
    },
}

impl DaemonResponse {
    pub(crate) fn id(&self) -> Option<u64> {
        match self {
            Self::OpResult { id, .. } => Some(*id),
            Self::Error { id, .. } => *id,
            Self::Hello { .. } => None,
        }
    }

    pub(crate) fn into_hello_session_id(self) -> Result<SessionId, McpHubError> {
        match self {
            Self::Hello {
                protocol_version,
                session_id,
            } => {
                if protocol_version != DAEMON_PROTOCOL_VERSION {
                    return Err(McpHubError::daemon(
                        ErrorCode::RpcVersionMismatch,
                        format!(
                            "daemon protocol {protocol_version} != adapter protocol {DAEMON_PROTOCOL_VERSION}"
                        ),
                    ));
                }
                Ok(session_id)
            }
            Self::Error { error, .. } => Err(error),
            other => Err(McpHubError::daemon(
                ErrorCode::DaemonUnavailable,
                format!("unexpected daemon hello response: {other:?}"),
            )),
        }
    }

    pub(crate) fn into_expected_result(
        self,
        expected_id: u64,
        unexpected: impl FnOnce(DaemonResponse) -> McpHubError,
    ) -> Result<Value, McpHubError> {
        match self {
            Self::OpResult { id, result, .. } if id == expected_id => Ok(result),
            Self::Error { error, .. } => Err(error),
            other => Err(unexpected(other)),
        }
    }
}

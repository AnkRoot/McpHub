use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::{ConnectionId, McpHubError, SessionId, SessionOptions};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SessionSnapshot {
    pub(crate) id: SessionId,
    pub(crate) connection_id: ConnectionId,
    pub(crate) options: SessionOptions,
    pub(crate) last_workspace: Option<PathBuf>,
    pub(crate) last_used_servers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WorkspaceSource {
    RequestCwd,
    SessionLastWorkspace,
    ClientRoot,
    LaunchCwd,
    NoWorkspace,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct SessionUpdate {
    pub(crate) last_workspace: Option<(PathBuf, WorkspaceSource)>,
    pub(crate) last_used_servers: Vec<String>,
}

#[derive(Debug)]
pub(crate) struct OperationResult {
    pub(crate) value: Value,
    pub(crate) session_update: SessionUpdate,
}

#[derive(Debug)]
pub(crate) struct OperationFailure {
    pub(crate) error: McpHubError,
    pub(crate) session_update: SessionUpdate,
}

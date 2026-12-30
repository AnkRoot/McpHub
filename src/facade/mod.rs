use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::config::{ConfigLoadResult, ServerConfig, load_merged_config};
use crate::core::{OperationFailure, OperationResult, SessionSnapshot, SessionUpdate};
use crate::domain::{
    Diagnostic, ErrorCode, IsolationMode, IsolationScope, McpHubError, McpOp, McpOpRequest,
    RuntimeLimits,
};
use crate::metadata::MetadataStore;
use crate::runtime::RuntimePool;
use crate::workspace::resolve_workspace;

mod call;
mod metadata_refresh;
mod refresh;
mod search;
mod selection;
mod status;
mod validation;

#[derive(Debug, Clone)]
pub(crate) struct OperationServices {
    pub(super) metadata: Arc<MetadataStore>,
    pub(super) runtimes: Arc<RuntimePool>,
    pub(super) idle_ttl_secs: u64,
    pub(super) max_open_runtimes: usize,
}

impl OperationServices {
    pub(crate) fn new(
        metadata: Arc<MetadataStore>,
        runtimes: Arc<RuntimePool>,
        idle_ttl_secs: u64,
        max_open_runtimes: usize,
    ) -> Self {
        Self {
            metadata,
            runtimes,
            idle_ttl_secs,
            max_open_runtimes,
        }
    }
}

pub(super) async fn dispatch_operation(
    services: &OperationServices,
    snapshot: &SessionSnapshot,
    request: McpOpRequest,
) -> Result<OperationResult, OperationFailure> {
    let operation = match request.op.clone() {
        McpOp::Unknown(other) => {
            return Err(OperationFailure {
                error: McpHubError::facade_argument(
                    ErrorCode::UnknownOp,
                    format!("unknown mcp op: {other}"),
                ),
                session_update: SessionUpdate::default(),
            });
        }
        _ => operation_context(services, snapshot, &request).await?,
    };
    let result = match request.op {
        McpOp::Search => search::search(&operation, request).await,
        McpOp::Call => call::call(&operation, request).await,
        McpOp::Status => status::status(&operation).await,
        McpOp::Refresh => refresh::refresh(&operation, request).await,
        McpOp::Unknown(_) => unreachable!("unknown operations return before dispatch"),
    };
    result.map_err(|error| OperationFailure {
        error,
        session_update: operation.session_update.clone(),
    })
}

pub(super) struct OperationContext {
    pub(super) services: OperationServices,
    pub(super) snapshot: SessionSnapshot,
    pub(super) workspace: crate::workspace::WorkspaceContext,
    pub(super) config: ConfigLoadResult,
    pub(super) scope: IsolationScope,
    pub(super) limits: RuntimeLimits,
    pub(super) session_update: SessionUpdate,
}

impl OperationContext {
    pub(super) fn inline_response_limit(&self) -> usize {
        self.snapshot.options.inline_response_limit
    }

    pub(super) fn result(&self, value: Value, last_used_servers: Vec<String>) -> OperationResult {
        let mut session_update = self.session_update.clone();
        session_update.last_used_servers = last_used_servers;
        OperationResult {
            value,
            session_update,
        }
    }
}

pub(super) async fn operation_context(
    services: &OperationServices,
    snapshot: &SessionSnapshot,
    request: &McpOpRequest,
) -> Result<OperationContext, OperationFailure> {
    let workspace = resolve_workspace(
        request.cwd.as_deref(),
        &snapshot.options,
        snapshot.last_workspace.clone(),
    )
    .map_err(|error| OperationFailure {
        error,
        session_update: SessionUpdate::default(),
    })?;
    let session_update = workspace
        .workspace_root
        .clone()
        .map(|root| SessionUpdate {
            last_workspace: Some((root, workspace.source.clone())),
            ..SessionUpdate::default()
        })
        .unwrap_or_default();
    let config_options = snapshot.options.clone();
    let config_workspace = workspace.clone();
    let config =
        tokio::task::spawn_blocking(move || load_merged_config(&config_options, &config_workspace))
            .await
            .map_err(|err| {
                McpHubError::daemon(
                    ErrorCode::DaemonUnavailable,
                    format!("config load task failed: {err}"),
                )
            })
            .and_then(|result| result)
            .map_err(|error| OperationFailure {
                error,
                session_update: session_update.clone(),
            })?;
    let scope = match snapshot.options.isolate {
        IsolationMode::Workspace => IsolationScope::workspace(&workspace.workspace_id),
        IsolationMode::Connection => {
            IsolationScope::connection(&snapshot.connection_id, &workspace.workspace_id)
        }
    };
    let limits = RuntimeLimits::for_session(&snapshot.options);
    Ok(OperationContext {
        services: services.clone(),
        snapshot: snapshot.clone(),
        workspace,
        config,
        scope,
        limits,
        session_update,
    })
}

pub(super) fn workspace_payload(workspace: &crate::workspace::WorkspaceContext) -> Value {
    json!({
        "root": workspace.display_root(),
        "workspace_id": workspace.workspace_id,
        "execution_cwd": workspace.execution_cwd.to_string_lossy(),
        "source": workspace.source,
    })
}

pub(super) fn error_as_diagnostic(error: &McpHubError) -> Diagnostic {
    let mut diagnostic = Diagnostic::new(
        error.category.as_str(),
        error.code.as_str(),
        error.message.clone(),
    );
    if let Some(server) = &error.server {
        diagnostic = diagnostic.server(server);
    }
    diagnostic
}

pub(super) fn source_path_diagnostic(path: &Path, mut diagnostic: Diagnostic) -> Diagnostic {
    if diagnostic.path.is_none() {
        diagnostic.path = Some(path.to_string_lossy().to_string());
    }
    diagnostic
}

pub(super) fn server_diagnostic(server: &ServerConfig, diagnostic: Diagnostic) -> Diagnostic {
    let diagnostic = if diagnostic.server.is_some() {
        diagnostic
    } else {
        diagnostic.server(server.id.as_str())
    };
    source_path_diagnostic(&server.source_path, diagnostic)
}

pub(super) fn server_error_as_diagnostic(server: &ServerConfig, error: &McpHubError) -> Diagnostic {
    server_diagnostic(server, error_as_diagnostic(error))
}

pub(super) fn schema_oversized_diagnostic(server: &str, tool: &str) -> Diagnostic {
    Diagnostic::metadata(
        ErrorCode::SchemaOversized.as_str(),
        format!(
            "schema for {server}/{tool} exceeded the raw schema limit; raw schema omitted and local validation disabled"
        ),
    )
    .server(server)
}

#[cfg(test)]
mod tests;

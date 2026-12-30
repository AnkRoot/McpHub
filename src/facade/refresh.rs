use serde::Serialize;
use serde_json::Value;

use super::metadata_refresh::{PendingMetadataRefresh, refresh_metadata_batch};
use super::selection::{ensure_exact_server_exists, omitted_server_ids, select_candidates};
use super::{
    OperationContext, OperationResult, OperationServices, error_as_diagnostic,
    schema_oversized_diagnostic, server_diagnostic, server_error_as_diagnostic,
    source_path_diagnostic, workspace_payload,
};
use crate::config::{
    EffectiveServerConfig, EffectiveServerResolution, ServerConfig, resolve_effective_server,
};
use crate::domain::{
    DEFAULT_COLD_REFRESH_LIMIT, Diagnostic, McpHubError, McpOpRequest, RefreshMode,
};
use crate::result::generated_success_bounded_typed;

pub(super) async fn refresh(
    operation: &OperationContext,
    request: McpOpRequest,
) -> Result<OperationResult, McpHubError> {
    let mut diagnostics = operation.config.diagnostics.clone();
    let exact_server = request.server.as_deref();
    ensure_exact_server_exists(&operation.config, exact_server)?;

    let selected = select_candidates(
        &operation.config,
        &operation.snapshot,
        exact_server,
        DEFAULT_COLD_REFRESH_LIMIT,
    );
    let skipped_servers = skipped_refresh_entries(&operation.config, &selected, exact_server);
    let refresh_context = RefreshContext {
        services: &operation.services,
        operation: &operation,
    };
    let (refreshed_servers, failed_servers) =
        refresh_selected_servers(&selected, &refresh_context, &mut diagnostics).await;

    let partial = !failed_servers.is_empty() || !skipped_servers.is_empty();
    let structured = RefreshPayload {
        workspace: workspace_payload(&operation.workspace),
        refreshed_servers,
        skipped_servers,
        failed_servers,
        partial,
    };
    let limit = operation.inline_response_limit();
    let value =
        generated_success_bounded_typed("refresh complete", &structured, diagnostics, limit);
    Ok(operation.result(value, Vec::new()))
}

struct RefreshContext<'a> {
    services: &'a OperationServices,
    operation: &'a OperationContext,
}

async fn refresh_selected_servers(
    selected: &[&ServerConfig],
    context: &RefreshContext<'_>,
    diagnostics: &mut Vec<Diagnostic>,
) -> (Vec<RefreshServerEntry>, Vec<RefreshServerEntry>) {
    let mut refreshed_servers = Vec::new();
    let mut failed_servers = Vec::new();
    let mut pending_refreshes = Vec::new();

    for server in selected {
        match resolve_refresh_effective(server, context) {
            RefreshEffectiveOutcome::Usable(effective) => {
                let metadata_key =
                    effective.metadata_key(&context.operation.workspace.workspace_id);
                pending_refreshes.push(PendingMetadataRefresh::new(
                    server.id.as_str(),
                    metadata_key,
                    effective,
                ));
            }
            RefreshEffectiveOutcome::Failed(failure) => {
                diagnostics.push(failure.diagnostic);
                failed_servers.push(failure.entry);
            }
        }
    }

    let refresh_results = refresh_metadata_batch(
        context.services,
        &context.operation.workspace,
        &context.operation.scope,
        context.operation.limits,
        RefreshMode::Force,
        pending_refreshes,
    )
    .await;

    for refresh in refresh_results {
        match refresh.result {
            Ok(metadata) => {
                diagnostics.extend(
                    metadata
                        .tools
                        .iter()
                        .filter(|tool| tool.schema_oversized)
                        .map(|tool| schema_oversized_diagnostic(&metadata.server, &tool.tool)),
                );
                refreshed_servers.push(RefreshServerEntry {
                    server: metadata.server.clone(),
                    state: "fresh",
                    tool_count: Some(metadata.tools.len()),
                    error: None,
                    message: None,
                });
            }
            Err(err) => {
                diagnostics.push(source_path_diagnostic(
                    &refresh.source_path,
                    error_as_diagnostic(&err),
                ));
                failed_servers.push(failed_refresh_entry(
                    &refresh.server_id,
                    err.code.as_str(),
                    err.message.clone(),
                ));
            }
        }
    }

    (refreshed_servers, failed_servers)
}

struct RefreshServerFailure {
    entry: RefreshServerEntry,
    diagnostic: Diagnostic,
}

enum RefreshEffectiveOutcome {
    Usable(EffectiveServerConfig),
    Failed(RefreshServerFailure),
}

fn resolve_refresh_effective(
    server: &ServerConfig,
    context: &RefreshContext<'_>,
) -> RefreshEffectiveOutcome {
    match resolve_effective_server(
        server,
        &context.operation.snapshot.options,
        &context.operation.workspace,
    ) {
        Ok(EffectiveServerResolution::Usable(effective)) => {
            RefreshEffectiveOutcome::Usable(*effective)
        }
        Ok(EffectiveServerResolution::Rejected(rejection)) => {
            RefreshEffectiveOutcome::Failed(RefreshServerFailure {
                entry: failed_refresh_entry(
                    server.id.as_str(),
                    rejection.code.as_str(),
                    rejection.message.clone(),
                ),
                diagnostic: server_diagnostic(server, rejection.diagnostic()),
            })
        }
        Err(err) => RefreshEffectiveOutcome::Failed(RefreshServerFailure {
            entry: failed_refresh_entry(server.id.as_str(), err.code.as_str(), err.message.clone()),
            diagnostic: server_error_as_diagnostic(server, &err),
        }),
    }
}

fn skipped_refresh_entries(
    config: &crate::config::ConfigLoadResult,
    selected: &[&ServerConfig],
    exact_server: Option<&str>,
) -> Vec<RefreshServerEntry> {
    omitted_server_ids(config, selected, exact_server)
        .into_iter()
        .map(|server| RefreshServerEntry {
            server,
            state: "skipped",
            tool_count: None,
            error: None,
            message: None,
        })
        .collect()
}

fn failed_refresh_entry(server: &str, error: &str, message: String) -> RefreshServerEntry {
    RefreshServerEntry {
        server: server.to_string(),
        state: "failed",
        tool_count: None,
        error: Some(error.to_string()),
        message: Some(message),
    }
}

#[derive(Serialize)]
struct RefreshPayload {
    workspace: Value,
    refreshed_servers: Vec<RefreshServerEntry>,
    skipped_servers: Vec<RefreshServerEntry>,
    failed_servers: Vec<RefreshServerEntry>,
    partial: bool,
}

#[derive(Serialize)]
struct RefreshServerEntry {
    server: String,
    state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

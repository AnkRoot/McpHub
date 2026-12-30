use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use serde_json::Value;

use super::{
    OperationContext, OperationResult, server_diagnostic, server_error_as_diagnostic,
    workspace_payload,
};
use crate::config::{ConfigLoadResult, EffectiveServerResolution, resolve_effective_server};
use crate::domain::{Diagnostic, McpHubError};
use crate::metadata::CacheSummary;
use crate::result::generated_success_bounded_typed;
use crate::runtime::{ProcessResourceSummary, RuntimeSummary};

pub(super) async fn status(operation: &OperationContext) -> Result<OperationResult, McpHubError> {
    let mut diagnostics = operation.config.diagnostics.clone();
    let server_ids = status_server_ids(&operation.config);
    let runtime_summaries = runtime_summaries_for_status(operation, &server_ids.all);
    let (mut servers, current_metadata_keys) = current_status_servers(operation, &mut diagnostics);
    servers.extend(diagnostic_only_status_servers(
        &operation.config.diagnostics,
        &server_ids.current,
    ));
    let summary = status_summary(&servers);

    let structured = StatusPayload {
        profile: operation.snapshot.options.profile.as_str().to_string(),
        daemon: DaemonStatus {
            idle_ttl_secs: operation.services.idle_ttl_secs,
            max_open_runtimes: operation.services.max_open_runtimes,
        },
        workspace: workspace_payload(&operation.workspace),
        resources: operation.services.runtimes.resource_summary(),
        summary,
        servers,
        runtimes: runtime_summaries,
        cache: operation
            .services
            .metadata
            .summaries_for_keys(&current_metadata_keys),
        config_sources: config_source_statuses(&operation.config),
    };
    let limit = operation.inline_response_limit();
    let value = generated_success_bounded_typed("status complete", &structured, diagnostics, limit);
    Ok(operation.result(value, Vec::new()))
}

#[derive(Serialize)]
struct StatusPayload {
    profile: String,
    daemon: DaemonStatus,
    workspace: Value,
    resources: ProcessResourceSummary,
    summary: StatusSummary,
    servers: Vec<StatusServer>,
    runtimes: Vec<RuntimeSummary>,
    cache: Vec<CacheSummary>,
    config_sources: Vec<ConfigSourceStatus>,
}

#[derive(Serialize)]
struct DaemonStatus {
    idle_ttl_secs: u64,
    max_open_runtimes: usize,
}

#[derive(Default, Serialize)]
struct StatusSummary {
    server_count: usize,
    connected_count: usize,
    cached_count: usize,
    failed_count: usize,
    needs_auth_count: usize,
    disabled_count: usize,
    not_connected_count: usize,
    tool_count: usize,
}

fn status_summary(servers: &[StatusServer]) -> StatusSummary {
    let mut summary = StatusSummary {
        server_count: servers.len(),
        tool_count: servers
            .iter()
            .map(|server| server.tool_count.unwrap_or(0))
            .sum(),
        ..StatusSummary::default()
    };
    for server in servers {
        match server.status {
            "connected" => summary.connected_count += 1,
            "cached" => summary.cached_count += 1,
            "failed" => summary.failed_count += 1,
            "needs-auth" => summary.needs_auth_count += 1,
            "disabled" => summary.disabled_count += 1,
            _ => summary.not_connected_count += 1,
        }
    }
    summary
}

struct StatusServerIds {
    current: BTreeSet<String>,
    all: BTreeSet<String>,
}

fn status_server_ids(config: &ConfigLoadResult) -> StatusServerIds {
    let current: BTreeSet<_> = config.servers.keys().cloned().collect();
    let diagnostic_only = diagnostic_only_status_server_ids(&config.diagnostics, &current);
    let all = current
        .iter()
        .cloned()
        .chain(diagnostic_only)
        .collect::<BTreeSet<_>>();
    StatusServerIds { current, all }
}

fn runtime_summaries_for_status(
    operation: &OperationContext,
    status_server_ids: &BTreeSet<String>,
) -> Vec<RuntimeSummary> {
    operation
        .services
        .runtimes
        .summaries()
        .into_iter()
        .filter(|summary| {
            summary.isolation_scope == operation.scope.as_str()
                && status_server_ids.contains(&summary.server)
        })
        .collect()
}

fn config_source_statuses(config: &ConfigLoadResult) -> Vec<ConfigSourceStatus> {
    config
        .sources
        .iter()
        .map(|source| ConfigSourceStatus {
            path: source.path.to_string_lossy().to_string(),
        })
        .collect()
}

fn current_status_servers(
    operation: &OperationContext,
    diagnostics: &mut Vec<Diagnostic>,
) -> (Vec<StatusServer>, BTreeSet<crate::domain::MetadataKey>) {
    let mut current_metadata_keys = BTreeSet::new();
    let mut servers = Vec::new();

    for server in operation.config.valid_servers_in_order() {
        let mut metadata_state = "missing".to_string();
        let mut runtime_state = "closed".to_string();
        let mut tool_count = None;
        let mut last_error = None;
        let config_state = match resolve_effective_server(
            server,
            &operation.snapshot.options,
            &operation.workspace,
        ) {
            Ok(EffectiveServerResolution::Usable(effective)) => {
                let effective = *effective;
                let metadata_key = effective.metadata_key(&operation.workspace.workspace_id);
                current_metadata_keys.insert(metadata_key.clone());
                if let Some(metadata) = operation.services.metadata.get(&metadata_key) {
                    metadata_state = metadata.state.as_str().to_string();
                    tool_count = Some(metadata.tools.len());
                    last_error = metadata.last_error.clone();
                }
                let runtime_key = effective.runtime_key(&operation.scope);
                if let Some(state) = operation.services.runtimes.state_for_key(&runtime_key) {
                    runtime_state = state;
                }
                "valid".to_string()
            }
            Ok(EffectiveServerResolution::Rejected(rejection)) => {
                diagnostics.push(server_diagnostic(server, rejection.diagnostic()));
                runtime_state = "unresolved".to_string();
                rejection.code.as_str().to_string()
            }
            Err(err) => {
                diagnostics.push(server_error_as_diagnostic(server, &err));
                runtime_state = "unresolved".to_string();
                err.code.as_str().to_string()
            }
        };
        let status = server_status(
            &config_state,
            &metadata_state,
            &runtime_state,
            tool_count,
            last_error.as_deref(),
        );
        servers.push(StatusServer {
            id: server.id.as_str().to_string(),
            status,
            transport: server.transport.as_str(),
            config_state,
            metadata_state,
            runtime_state,
            source_path: server.source_path.to_string_lossy().to_string(),
            tool_count,
            last_error,
        });
    }

    (servers, current_metadata_keys)
}

fn diagnostic_only_status_server_ids(
    diagnostics: &[Diagnostic],
    valid_server_ids: &BTreeSet<String>,
) -> BTreeSet<String> {
    diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.category == "config_invalid")
        .filter_map(|diagnostic| diagnostic.server.as_ref())
        .filter(|server_id| !valid_server_ids.contains(server_id.as_str()))
        .cloned()
        .collect()
}

fn diagnostic_only_status_servers(
    diagnostics: &[Diagnostic],
    valid_server_ids: &BTreeSet<String>,
) -> Vec<StatusServer> {
    let mut order = Vec::new();
    let mut servers = BTreeMap::new();

    for diagnostic in diagnostics {
        let Some(server_id) = diagnostic.server.as_deref() else {
            continue;
        };
        if valid_server_ids.contains(server_id) || diagnostic.category != "config_invalid" {
            continue;
        }

        if !servers.contains_key(server_id) {
            order.push(server_id.to_string());
        }
        let entry = servers
            .entry(server_id.to_string())
            .or_insert_with(|| StatusServer {
                id: server_id.to_string(),
                status: status_from_config_state(&diagnostic.code),
                transport: "unknown",
                config_state: diagnostic.code.clone(),
                metadata_state: "missing".to_string(),
                runtime_state: "unresolved".to_string(),
                source_path: diagnostic.path.clone().unwrap_or_default(),
                tool_count: None,
                last_error: None,
            });
        entry.config_state.clone_from(&diagnostic.code);
        entry.status = status_from_config_state(&diagnostic.code);
        if let Some(path) = &diagnostic.path {
            entry.source_path.clone_from(path);
        }
    }

    order
        .into_iter()
        .filter_map(|server_id| servers.remove(&server_id))
        .collect()
}

#[derive(Serialize)]
struct StatusServer {
    id: String,
    status: &'static str,
    transport: &'static str,
    config_state: String,
    metadata_state: String,
    runtime_state: String,
    source_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
}

fn server_status(
    config_state: &str,
    metadata_state: &str,
    runtime_state: &str,
    tool_count: Option<usize>,
    last_error: Option<&str>,
) -> &'static str {
    if config_state != "valid" {
        return status_from_config_state(config_state);
    }
    if runtime_state == "open" {
        return "connected";
    }
    if matches!(runtime_state, "backoff" | "poisoned") || metadata_state == "failed" {
        return "failed";
    }
    if last_error.is_some() {
        return "failed";
    }
    if tool_count.is_some() {
        return "cached";
    }
    "not-connected"
}

fn status_from_config_state(config_state: &str) -> &'static str {
    match config_state {
        "missing_env" => "needs-auth",
        "server_disabled" => "disabled",
        "valid" => "not-connected",
        _ => "failed",
    }
}

#[derive(Serialize)]
struct ConfigSourceStatus {
    path: String,
}

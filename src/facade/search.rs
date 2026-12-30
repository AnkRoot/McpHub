use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use super::metadata_refresh::{PendingMetadataRefresh, refresh_metadata_batch};
use super::selection::{
    ensure_exact_server_exists, metadata_is_searchable, omitted_uncached_server_ids,
    scoped_search_servers, search_limit_for_request, searched_server_ids, select_candidates,
};
use super::{
    OperationContext, OperationResult, OperationServices, error_as_diagnostic,
    schema_oversized_diagnostic, server_diagnostic, server_error_as_diagnostic,
    source_path_diagnostic, workspace_payload,
};
use crate::config::{
    EffectiveServerConfig, EffectiveServerResolution, ServerConfig, resolve_effective_server,
};
use crate::domain::{
    DEFAULT_COLD_REFRESH_LIMIT, Diagnostic, ErrorCode, McpHubError, McpOpRequest, RefreshMode,
};
use crate::metadata::{CachedMetadata, diagnostics_for_partial_search, rank_tool_cards};
use crate::result::generated_success_bounded_typed;
use crate::workspace::WorkspaceContext;

pub(super) async fn search(
    operation: &OperationContext,
    request: McpOpRequest,
) -> Result<OperationResult, McpHubError> {
    let mut diagnostics = operation.config.diagnostics.clone();
    let exact_server = request.server.as_deref();
    ensure_exact_server_exists(&operation.config, exact_server)?;
    let limit = search_limit_for_request(request.limit, operation.snapshot.options.search_limit)?;

    let refresh_candidates = select_candidates(
        &operation.config,
        &operation.snapshot,
        exact_server,
        DEFAULT_COLD_REFRESH_LIMIT,
    );
    let refresh_candidate_ids = server_id_set(&refresh_candidates);
    let search_servers = scoped_search_servers(&operation.config, exact_server);
    let refresh_mode = RefreshMode::from(request.force_refresh);
    let search_context = SearchContext {
        services: &operation.services,
        operation: &operation,
        exact_server,
        refresh_candidate_ids,
        refresh_mode,
        cache_only: refresh_mode == RefreshMode::CacheOnly,
    };

    let mut collection =
        collect_search_metadata(&search_servers, &search_context, &mut diagnostics).await;
    let searched_servers = searched_server_ids(
        &operation.config,
        &collection.caches_by_server,
        &collection.attempted_server_ids,
        exact_server,
    );
    let omitted_servers = omitted_uncached_server_ids(
        &operation.config,
        &collection.caches_by_server,
        &collection.attempted_server_ids,
        exact_server,
    );
    collection.partial |= !omitted_servers.is_empty();

    let caches: Vec<_> = collection.caches_by_server.values().cloned().collect();
    let tools = rank_tool_cards(&caches, request.query.as_deref(), limit);
    diagnostics.extend(schema_oversized_tool_card_diagnostics(&tools));
    let returned_servers = returned_server_ids(&tools);

    if collection.partial {
        diagnostics.extend(diagnostics_for_partial_search(
            collection.partial,
            &searched_servers,
            &omitted_servers,
        ));
    }

    let value = search_success_payload(
        &operation.workspace,
        collection.partial,
        tools,
        searched_servers,
        omitted_servers,
        diagnostics,
        operation.inline_response_limit(),
    );
    Ok(operation.result(value, returned_servers))
}

struct SearchContext<'a> {
    services: &'a OperationServices,
    operation: &'a OperationContext,
    exact_server: Option<&'a str>,
    refresh_candidate_ids: BTreeSet<String>,
    refresh_mode: RefreshMode,
    cache_only: bool,
}

#[derive(Default)]
struct SearchCollection {
    caches_by_server: BTreeMap<String, Arc<CachedMetadata>>,
    attempted_server_ids: BTreeSet<String>,
    partial: bool,
}

async fn collect_search_metadata(
    search_servers: &[&ServerConfig],
    context: &SearchContext<'_>,
    diagnostics: &mut Vec<Diagnostic>,
) -> SearchCollection {
    let mut collection = SearchCollection::default();
    let mut pending_refreshes = Vec::new();

    for server in search_servers {
        let should_refresh = context.refresh_candidate_ids.contains(server.id.as_str());
        if should_refresh {
            collection
                .attempted_server_ids
                .insert(server.id.as_str().to_string());
        }

        let Some(effective) = resolve_search_effective(
            server,
            context,
            should_refresh,
            diagnostics,
            &mut collection,
        ) else {
            continue;
        };
        let metadata_key = effective.metadata_key(&context.operation.workspace.workspace_id);
        insert_searchable_cached_metadata(
            context,
            &metadata_key,
            server.id.as_str(),
            &mut collection,
        );

        if !should_refresh {
            continue;
        }
        if context.cache_only {
            collection.partial |= !collection.caches_by_server.contains_key(server.id.as_str());
            continue;
        }
        pending_refreshes.push(PendingMetadataRefresh::new(
            server.id.as_str(),
            metadata_key,
            effective,
        ));
    }

    let refresh_results = refresh_metadata_batch(
        context.services,
        &context.operation.workspace,
        &context.operation.scope,
        context.operation.limits,
        context.refresh_mode,
        pending_refreshes,
    )
    .await;

    for refresh in refresh_results {
        match refresh.result {
            Ok(metadata) => {
                collection
                    .caches_by_server
                    .insert(refresh.server_id, metadata);
            }
            Err(err) => {
                collection.partial = true;
                diagnostics.push(source_path_diagnostic(
                    &refresh.source_path,
                    error_as_diagnostic(&err),
                ));
                insert_searchable_cached_metadata(
                    context,
                    &refresh.metadata_key,
                    &refresh.server_id,
                    &mut collection,
                );
            }
        }
    }

    collection
}

fn resolve_search_effective(
    server: &ServerConfig,
    context: &SearchContext<'_>,
    should_refresh: bool,
    diagnostics: &mut Vec<Diagnostic>,
    collection: &mut SearchCollection,
) -> Option<EffectiveServerConfig> {
    match resolve_effective_server(
        server,
        &context.operation.snapshot.options,
        &context.operation.workspace,
    ) {
        Ok(EffectiveServerResolution::Usable(effective)) => Some(*effective),
        Ok(EffectiveServerResolution::Rejected(rejection)) => {
            collection.partial = true;
            if should_report_rejection_diagnostic(context, should_refresh, rejection.code) {
                diagnostics.push(server_diagnostic(server, rejection.diagnostic()));
            }
            None
        }
        Err(err) => {
            collection.partial = true;
            if should_report_resolution_diagnostic(context, should_refresh) {
                diagnostics.push(server_error_as_diagnostic(server, &err));
            }
            None
        }
    }
}

fn should_report_rejection_diagnostic(
    context: &SearchContext<'_>,
    should_refresh: bool,
    code: ErrorCode,
) -> bool {
    code == ErrorCode::SelfReferenceServer
        || should_report_resolution_diagnostic(context, should_refresh)
}

fn should_report_resolution_diagnostic(context: &SearchContext<'_>, should_refresh: bool) -> bool {
    should_refresh || context.exact_server.is_some()
}

fn insert_searchable_cached_metadata(
    context: &SearchContext<'_>,
    metadata_key: &crate::domain::MetadataKey,
    server_id: &str,
    collection: &mut SearchCollection,
) {
    if let Some(cached) = context.services.metadata.get(metadata_key)
        && metadata_is_searchable(&cached)
    {
        collection
            .caches_by_server
            .insert(server_id.to_string(), cached);
    }
}

fn server_id_set(servers: &[&ServerConfig]) -> BTreeSet<String> {
    servers
        .iter()
        .map(|server| server.id.as_str().to_string())
        .collect()
}

fn returned_server_ids(tools: &[Value]) -> Vec<String> {
    let mut returned_servers = Vec::new();
    let mut seen_returned_servers = BTreeSet::new();
    for server in tools
        .iter()
        .filter_map(|tool| tool.get("server").and_then(Value::as_str))
    {
        if seen_returned_servers.insert(server.to_string()) {
            returned_servers.push(server.to_string());
        }
    }
    returned_servers
}

fn search_success_payload(
    workspace: &WorkspaceContext,
    partial: bool,
    tools: Vec<Value>,
    searched_servers: Vec<String>,
    omitted_servers: Vec<String>,
    diagnostics: Vec<Diagnostic>,
    inline_response_limit: usize,
) -> Value {
    let recovery = if partial {
        Some("call refresh with server or rerun search with force_refresh=true")
    } else {
        None
    };
    let count = tools.len();
    let structured = SearchPayload {
        workspace: workspace_payload(workspace),
        partial,
        tools,
        searched_servers,
        omitted_servers,
        recovery,
    };
    generated_success_bounded_typed(
        format!("search returned {count} tool card(s)"),
        &structured,
        diagnostics,
        inline_response_limit,
    )
}

#[derive(Serialize)]
struct SearchPayload<'a> {
    workspace: Value,
    partial: bool,
    tools: Vec<Value>,
    searched_servers: Vec<String>,
    omitted_servers: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery: Option<&'a str>,
}

fn schema_oversized_tool_card_diagnostics(tools: &[Value]) -> Vec<crate::domain::Diagnostic> {
    tools
        .iter()
        .filter(|tool| tool.get("schema_oversized").and_then(Value::as_bool) == Some(true))
        .filter_map(|tool| {
            let server = tool.get("server").and_then(Value::as_str)?;
            let tool_name = tool.get("tool").and_then(Value::as_str)?;
            Some(schema_oversized_diagnostic(server, tool_name))
        })
        .collect()
}

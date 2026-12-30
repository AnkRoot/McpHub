use std::sync::Arc;

use serde_json::json;

use crate::config::EffectiveServerConfig;
use crate::domain::{ErrorCode, IsolationScope, McpHubError, RefreshMode, RuntimeLimits};
use crate::runtime::RuntimePool;
use crate::workspace::WorkspaceContext;

use super::store::MetadataStore;
use super::summary::summarize_upstream_tool;
use super::time::now_ms;
use super::types::{CachedMetadata, MetadataState, ToolMetadata};

fn cached_metadata_usable(
    cached: &CachedMetadata,
    refresh_mode: RefreshMode,
    now_ms: u128,
) -> bool {
    if matches!(cached.state, MetadataState::Failed) {
        return false;
    }
    match refresh_mode {
        RefreshMode::Force => false,
        RefreshMode::CacheOnly => true,
        RefreshMode::Auto => !cached.is_stale_at(now_ms),
    }
}

pub async fn get_or_refresh_metadata(
    store: Arc<MetadataStore>,
    pool: Arc<RuntimePool>,
    effective: &EffectiveServerConfig,
    workspace: &WorkspaceContext,
    isolation_scope: &IsolationScope,
    limits: RuntimeLimits,
    refresh_mode: RefreshMode,
) -> Result<Arc<CachedMetadata>, McpHubError> {
    let key = effective.metadata_key(&workspace.workspace_id);
    let now = now_ms();
    if let Some(cached) = store.get(&key)
        && cached_metadata_usable(&cached, refresh_mode, now)
    {
        return Ok(cached);
    }
    if refresh_mode == RefreshMode::CacheOnly {
        return Err(McpHubError::metadata(
            ErrorCode::MetadataUnavailable,
            format!("metadata cache miss for server {}", effective.id),
        )
        .server(effective.id.as_str())
        .retryable(true));
    }

    let _refresh_guard = store.refresh_guard(&key).await;
    let now = now_ms();
    if let Some(cached) = store.get(&key)
        && cached_metadata_usable(&cached, refresh_mode, now)
    {
        return Ok(cached);
    }

    match refresh_metadata(pool, effective, workspace, isolation_scope, limits).await {
        Ok(refreshed) => {
            let refreshed = Arc::new(refreshed);
            store.put_arc(refreshed.clone());
            Ok(refreshed)
        }
        Err(err) => {
            store.record_refresh_failure(
                &key,
                effective.id.as_str(),
                &workspace.workspace_id,
                err.message.clone(),
            );
            Err(err)
        }
    }
}

pub async fn refresh_metadata(
    pool: Arc<RuntimePool>,
    effective: &EffectiveServerConfig,
    workspace: &WorkspaceContext,
    isolation_scope: &IsolationScope,
    limits: RuntimeLimits,
) -> Result<CachedMetadata, McpHubError> {
    let key = effective.metadata_key(&workspace.workspace_id);
    let tools = pool
        .list_tools(effective.clone(), isolation_scope.clone(), limits)
        .await
        .map_err(|err| {
            err.with_server(effective.id.as_str())
                .into_mcp_error("refresh")
        })?;

    let mut tool_metadata = Vec::new();
    let mut partial = false;
    for tool in tools {
        match summarize_upstream_tool(effective.id.as_str(), tool, limits.single_raw_schema_limit) {
            Ok(metadata) => {
                partial |= metadata.schema_oversized;
                tool_metadata.push(metadata);
            }
            Err(err) => {
                partial = true;
                let tool_name = err.tool_name;
                let description = err.message;
                tool_metadata.push(ToolMetadata {
                    server: effective.id.as_str().to_string(),
                    tool_search_text: tool_name.to_ascii_lowercase(),
                    description_search_text: description.to_ascii_lowercase(),
                    tool: tool_name,
                    description,
                    input: json!({ "required": [], "optional": [], "schema_oversized": true }),
                    schema_hash: None,
                    raw_schema: None,
                    schema_oversized: true,
                    server_search_text: effective.id.as_str().to_ascii_lowercase(),
                    input_search_text_lower: String::new(),
                });
            }
        }
    }

    Ok(CachedMetadata {
        key,
        server: effective.id.as_str().to_string(),
        workspace_id: workspace.workspace_id.clone(),
        fetched_at_ms: now_ms(),
        tools: tool_metadata,
        state: if partial {
            MetadataState::Partial
        } else {
            MetadataState::Fresh
        },
        last_error: None,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::Arc;

    use crate::config::{EffectiveServerConfig, TransportKind};
    use crate::domain::{
        DEFAULT_METADATA_TTL_SECS, IsolationScope, MetadataKey, RuntimeLimits, ServerId,
    };
    use crate::runtime::RuntimePool;
    use crate::workspace::{WorkspaceContext, WorkspaceSource};

    use super::*;

    #[tokio::test]
    async fn auto_refreshes_stale_metadata_instead_of_returning_cache() {
        let (store, pool, effective, workspace, scope, limits) = stale_metadata_fixture();

        let error = get_or_refresh_metadata(
            store.clone(),
            pool,
            &effective,
            &workspace,
            &scope,
            limits,
            RefreshMode::Auto,
        )
        .await
        .unwrap_err();

        assert_eq!(error.code, ErrorCode::SpawnFailed);
        let retained = store
            .get(&effective.metadata_key(&workspace.workspace_id))
            .unwrap();
        assert_eq!(retained.tools.len(), 1);
        assert!(retained.last_error.is_some());
    }

    #[tokio::test]
    async fn cache_only_returns_stale_metadata_without_refreshing() {
        let (store, pool, effective, workspace, scope, limits) = stale_metadata_fixture();

        let metadata = get_or_refresh_metadata(
            store.clone(),
            pool,
            &effective,
            &workspace,
            &scope,
            limits,
            RefreshMode::CacheOnly,
        )
        .await
        .unwrap();

        assert_eq!(metadata.tools[0].tool, "read");
        assert!(store.summaries()[0].stale);
    }

    fn stale_metadata_fixture() -> (
        Arc<MetadataStore>,
        Arc<RuntimePool>,
        EffectiveServerConfig,
        WorkspaceContext,
        IsolationScope,
        RuntimeLimits,
    ) {
        let store = Arc::new(MetadataStore::new());
        let pool = Arc::new(RuntimePool::new(60, 4));
        let effective = missing_stdio_effective();
        let workspace = WorkspaceContext {
            workspace_root: None,
            workspace_id: "no_workspace".to_string(),
            execution_cwd: PathBuf::from("/"),
            source: WorkspaceSource::NoWorkspace,
        };
        let key = effective.metadata_key(&workspace.workspace_id);
        let mut cached = cached_metadata_with_key(key.as_str().to_string());
        cached.fetched_at_ms = stale_fetched_at_ms();
        store.put(cached);
        let scope = IsolationScope::workspace(&workspace.workspace_id);
        (store, pool, effective, workspace, scope, test_limits())
    }

    fn stale_fetched_at_ms() -> u128 {
        let ttl_ms = u128::from(DEFAULT_METADATA_TTL_SECS) * 1_000;
        now_ms().saturating_sub(ttl_ms + 1)
    }

    fn missing_stdio_effective() -> EffectiveServerConfig {
        EffectiveServerConfig {
            id: ServerId::new("fs").unwrap(),
            transport: TransportKind::Stdio,
            command_path: Some(PathBuf::from("/definitely/missing/mcphub-test-tool")),
            command_identity: None,
            args: Vec::new(),
            env: BTreeMap::new(),
            process_cwd: PathBuf::from("/"),
            workspace_root: None,
            url: None,
            headers: BTreeMap::new(),
            config_hash: "cfg".to_string(),
            process_context_hash: "ctx".to_string(),
            source_path: PathBuf::from("test"),
        }
    }

    fn test_limits() -> RuntimeLimits {
        RuntimeLimits {
            inline_response_limit: 1024,
            metadata_response_limit: 1024,
            single_raw_schema_limit: 1024,
            initialize_timeout: std::time::Duration::from_secs(1),
            call_timeout: std::time::Duration::from_secs(1),
        }
    }

    fn cached_metadata_with_key(key: impl Into<String>) -> CachedMetadata {
        CachedMetadata {
            key: MetadataKey::new(key),
            server: "fs".to_string(),
            workspace_id: "no_workspace".to_string(),
            fetched_at_ms: 0,
            tools: vec![ToolMetadata {
                server: "fs".to_string(),
                tool: "read".to_string(),
                description: String::new(),
                input: json!({"required": [], "optional": []}),
                schema_hash: Some("sha256:test".to_string()),
                raw_schema: None,
                schema_oversized: false,
                server_search_text: "fs".to_string(),
                tool_search_text: "read".to_string(),
                description_search_text: String::new(),
                input_search_text_lower: String::new(),
            }],
            state: MetadataState::Fresh,
            last_error: None,
        }
    }
}

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::config::{ConfigLoadResult, ServerConfig};
use crate::core::SessionSnapshot;
use crate::domain::{Diagnostic, ErrorCode, HARD_SEARCH_LIMIT, McpHubError};
use crate::metadata::{CachedMetadata, MetadataState};

pub(super) fn ensure_exact_server_exists(
    config: &ConfigLoadResult,
    exact_server: Option<&str>,
) -> Result<(), McpHubError> {
    if let Some(server_id) = exact_server {
        configured_server(config, server_id)?;
    }
    Ok(())
}

pub(super) fn configured_server<'a>(
    config: &'a ConfigLoadResult,
    server_id: &str,
) -> Result<&'a ServerConfig, McpHubError> {
    config
        .servers
        .get(server_id)
        .ok_or_else(|| unavailable_server_error(config, server_id))
}

fn unavailable_server_error(config: &ConfigLoadResult, server_id: &str) -> McpHubError {
    let message = unavailable_server_diagnostic(config, server_id).map_or_else(
        || format!("unknown server: {server_id}"),
        |diagnostic| format!("server {server_id} is unavailable: {}", diagnostic.message),
    );
    McpHubError::config_invalid(ErrorCode::InvalidServerId, message).server(server_id)
}

fn unavailable_server_diagnostic<'a>(
    config: &'a ConfigLoadResult,
    server_id: &str,
) -> Option<&'a Diagnostic> {
    config.diagnostics.iter().rev().find(|diagnostic| {
        diagnostic.category == "config_invalid" && diagnostic.server.as_deref() == Some(server_id)
    })
}

pub(super) fn search_limit_for_request(
    requested: Option<usize>,
    session_limit: usize,
) -> Result<usize, McpHubError> {
    let max_limit = session_limit.min(HARD_SEARCH_LIMIT);
    let Some(limit) = requested else {
        return Ok(max_limit);
    };
    if limit == 0 || limit > max_limit {
        return Err(McpHubError::facade_argument(
            ErrorCode::InvalidArgsType,
            format!("search limit must be between 1 and {max_limit}, got {limit}"),
        ));
    }
    Ok(limit)
}

pub(super) fn select_candidates<'a>(
    config: &'a ConfigLoadResult,
    snapshot: &SessionSnapshot,
    exact_server: Option<&str>,
    cold_limit: usize,
) -> Vec<&'a ServerConfig> {
    if let Some(server_id) = exact_server {
        return config.servers.get(server_id).into_iter().collect();
    }

    let mut selected = Vec::new();
    let mut seen = BTreeSet::new();
    for server_id in &snapshot.last_used_servers {
        if selected.len() >= cold_limit {
            break;
        }
        if let Some(server) = config.servers.get(server_id) {
            selected.push(server);
            seen.insert(server.id.as_str().to_string());
        }
    }

    for server in config.valid_servers_in_order() {
        if selected.len() >= cold_limit {
            break;
        }
        if seen.insert(server.id.as_str().to_string()) {
            selected.push(server);
        }
    }
    selected
}

pub(super) fn omitted_server_ids(
    config: &ConfigLoadResult,
    selected: &[&ServerConfig],
    exact_server: Option<&str>,
) -> Vec<String> {
    if exact_server.is_some() {
        return Vec::new();
    }

    let selected_ids: BTreeSet<_> = selected
        .iter()
        .map(|server| server.id.as_str().to_string())
        .collect();
    config
        .valid_servers_in_order()
        .into_iter()
        .map(|server| server.id.as_str().to_string())
        .filter(|id| !selected_ids.contains(id))
        .collect()
}

pub(super) fn scoped_search_servers<'a>(
    config: &'a ConfigLoadResult,
    exact_server: Option<&str>,
) -> Vec<&'a ServerConfig> {
    if let Some(server_id) = exact_server {
        return config.servers.get(server_id).into_iter().collect();
    }
    config.valid_servers_in_order()
}

pub(super) fn metadata_is_searchable(metadata: &CachedMetadata) -> bool {
    !matches!(metadata.state, MetadataState::Failed)
}

pub(super) fn searched_server_ids(
    config: &ConfigLoadResult,
    caches_by_server: &BTreeMap<String, Arc<CachedMetadata>>,
    attempted_server_ids: &BTreeSet<String>,
    exact_server: Option<&str>,
) -> Vec<String> {
    scoped_search_servers(config, exact_server)
        .into_iter()
        .filter(|server| {
            caches_by_server.contains_key(server.id.as_str())
                || attempted_server_ids.contains(server.id.as_str())
        })
        .map(|server| server.id.as_str().to_string())
        .collect()
}

pub(super) fn omitted_uncached_server_ids(
    config: &ConfigLoadResult,
    caches_by_server: &BTreeMap<String, Arc<CachedMetadata>>,
    attempted_server_ids: &BTreeSet<String>,
    exact_server: Option<&str>,
) -> Vec<String> {
    if exact_server.is_some() {
        return Vec::new();
    }
    config
        .valid_servers_in_order()
        .into_iter()
        .filter(|server| {
            !caches_by_server.contains_key(server.id.as_str())
                && !attempted_server_ids.contains(server.id.as_str())
        })
        .map(|server| server.id.as_str().to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use crate::config::{ConfigSourceSummary, TransportKind};
    use crate::core::SessionSnapshot;
    use crate::domain::{
        ConnectionId, DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode,
        ProfileId, ServerId, SessionId, SessionOptions, WorkspaceConfigMode,
    };

    use super::*;

    #[test]
    fn cold_candidates_follow_last_used_then_config_order() {
        let config = config_with_servers(10);
        let mut snapshot = snapshot();
        snapshot.last_used_servers = vec!["s9".to_string(), "missing".to_string()];

        let selected = select_candidates(&config, &snapshot, None, 4);
        let selected_ids: Vec<_> = selected
            .into_iter()
            .map(|server| server.id.as_str().to_string())
            .collect();

        assert_eq!(selected_ids, ["s9", "s0", "s1", "s2"]);
    }

    #[test]
    fn configured_server_uses_config_diagnostic_when_exact_server_is_unavailable() {
        let mut config = config_with_servers(0);
        config.diagnostics.push(
            Diagnostic::config_invalid("server_disabled", "server `docs` is disabled")
                .server("docs"),
        );

        let error = configured_server(&config, "docs").unwrap_err();

        assert_eq!(error.code, ErrorCode::InvalidServerId);
        assert_eq!(error.server.as_deref(), Some("docs"));
        assert!(error.message.contains("disabled"));
    }

    fn config_with_servers(count: usize) -> ConfigLoadResult {
        let mut servers = BTreeMap::new();
        for index in 0..count {
            let id = ServerId::new(format!("s{index}")).unwrap();
            servers.insert(
                id.as_str().to_string(),
                ServerConfig {
                    id,
                    transport: TransportKind::StreamableHttp,
                    command: None,
                    args: Vec::new(),
                    env: BTreeMap::new(),
                    cwd: None,
                    url: Some(format!("http://127.0.0.1:{}/mcp", 30_000 + index)),
                    headers: BTreeMap::new(),
                    source_path: PathBuf::from("test"),
                    config_dir: PathBuf::from("."),
                    order: index,
                },
            );
        }
        ConfigLoadResult {
            servers,
            diagnostics: Vec::new(),
            sources: vec![ConfigSourceSummary {
                path: PathBuf::from("test"),
            }],
        }
    }

    fn snapshot() -> SessionSnapshot {
        SessionSnapshot {
            id: SessionId::new("s1"),
            connection_id: ConnectionId::new("c1"),
            options: SessionOptions {
                profile: ProfileId::default(),
                explicit_configs: Vec::new(),
                search_limit: DEFAULT_SEARCH_LIMIT,
                inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
                isolate: IsolationMode::Workspace,
                workspace_config: WorkspaceConfigMode::Off,
                launch_cwd: PathBuf::from("/"),
                env: BTreeMap::new(),
                client_roots: Vec::new(),
            },
            last_workspace: None,
            last_used_servers: Vec::new(),
        }
    }
}

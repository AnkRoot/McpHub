use super::*;
use std::sync::Arc;

use crate::core::OperationResult;
use crate::daemon::Hub;

async fn dispatch_with_hub(
    hub: Arc<Hub>,
    session_id: &crate::domain::SessionId,
    request: crate::domain::McpOpRequest,
) -> Result<serde_json::Value, crate::domain::McpHubError> {
    let snapshot = hub.session_snapshot(session_id)?;
    let services = OperationServices::new(
        hub.metadata.clone(),
        hub.runtimes.clone(),
        hub.options.idle_ttl_secs,
        hub.options.max_open_runtimes,
    );
    match super::dispatch_operation(&services, &snapshot, request).await {
        Ok(OperationResult {
            value,
            session_update,
        }) => {
            if let Some((workspace, source)) = session_update.last_workspace {
                hub.update_last_workspace(session_id, Some(workspace), source);
            }
            hub.update_last_used_servers(session_id, session_update.last_used_servers);
            Ok(value)
        }
        Err(failure) => {
            if let Some((workspace, source)) = failure.session_update.last_workspace {
                hub.update_last_workspace(session_id, Some(workspace), source);
            }
            hub.update_last_used_servers(session_id, failure.session_update.last_used_servers);
            Err(failure.error)
        }
    }
}

#[tokio::test]
async fn config_failure_preserves_resolved_workspace() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("invalid-mcp.json");
    std::fs::write(&config_path, "{").unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub
        .open_session(SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![config_path],
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            client_roots: vec![],
        })
        .unwrap();

    dispatch_with_hub(
        hub.clone(),
        &session_id,
        McpOpRequest {
            op: McpOp::Status,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap_err();

    let hints = hub.session_replay_hints(&session_id).unwrap();
    assert_eq!(
        hints.last_workspace,
        Some(temp.path().canonicalize().unwrap())
    );
}
use crate::config::resolve_effective_server;
use crate::facade::validation::validate_args_against_schema;
use crate::metadata::{CachedMetadata, MetadataState, ToolMetadata};

#[test]
fn validates_cached_schema_before_call() {
    let metadata = metadata_with_schema(json!({
        "type": "object",
        "required": ["path"],
        "properties": {
            "path": {"type": "string"},
            "dry_run": {"type": ["boolean", "null"]}
        }
    }));

    let missing = validate_args_against_schema("fs", "read", &metadata, &json!({})).unwrap_err();
    assert_eq!(missing.code, ErrorCode::MissingRequiredField);

    let wrong_type = validate_args_against_schema(
        "fs",
        "read",
        &metadata,
        &json!({"path": 10, "dry_run": null}),
    )
    .unwrap_err();
    assert_eq!(wrong_type.code, ErrorCode::InvalidArgsType);

    validate_args_against_schema(
        "fs",
        "read",
        &metadata,
        &json!({"path": "README.md", "dry_run": null}),
    )
    .unwrap();
}

#[test]
fn rejects_unexpected_args_when_schema_disallows_additional_properties() {
    let metadata = metadata_with_schema(json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "path": {"type": "string"}
        }
    }));

    let error = validate_args_against_schema(
        "fs",
        "read",
        &metadata,
        &json!({"path": "README.md", "extra": true}),
    )
    .unwrap_err();

    assert_eq!(error.code, ErrorCode::InvalidArgsType);
    assert!(error.message.contains("unexpected tool argument `extra`"));
}

#[test]
fn skips_additional_properties_validation_for_complex_schema_keywords() {
    let metadata = metadata_with_schema(json!({
        "type": "object",
        "additionalProperties": false,
        "patternProperties": {
            "^x-": {"type": "string"}
        },
        "properties": {
            "path": {"type": "string"}
        }
    }));

    validate_args_against_schema(
        "fs",
        "read",
        &metadata,
        &json!({"path": "README.md", "x-extra": "ok"}),
    )
    .unwrap();
}

#[test]
fn rejects_invalid_enum_and_const_values() {
    let metadata = metadata_with_schema(json!({
        "type": "object",
        "properties": {
            "mode": {"type": "string", "enum": ["fast", "safe"]},
            "version": {"const": 2}
        }
    }));

    let enum_error =
        validate_args_against_schema("fs", "read", &metadata, &json!({"mode": "slow"}))
            .unwrap_err();
    assert_eq!(enum_error.code, ErrorCode::InvalidArgsType);
    assert!(
        enum_error
            .message
            .contains("expected one of [\"fast\",\"safe\"]")
    );

    let const_error =
        validate_args_against_schema("fs", "read", &metadata, &json!({"version": 3})).unwrap_err();
    assert_eq!(const_error.code, ErrorCode::InvalidArgsType);
    assert!(const_error.message.contains("expected constant 2"));

    validate_args_against_schema(
        "fs",
        "read",
        &metadata,
        &json!({"mode": "fast", "version": 2}),
    )
    .unwrap();
}

#[test]
fn enum_and_const_error_messages_use_bounded_previews() {
    let metadata = metadata_with_schema(json!({
        "type": "object",
        "properties": {
            "mode": {"enum": ["x".repeat(200)]},
            "config": {"const": {"secret": "value", "mode": "safe"}}
        }
    }));

    let enum_error =
        validate_args_against_schema("fs", "read", &metadata, &json!({"mode": "slow"}))
            .unwrap_err();
    assert_eq!(enum_error.code, ErrorCode::InvalidArgsType);
    assert!(enum_error.message.len() < 200);
    assert!(enum_error.message.contains('…'));

    let const_error =
        validate_args_against_schema("fs", "read", &metadata, &json!({"config": {"other": true}}))
            .unwrap_err();
    assert_eq!(const_error.code, ErrorCode::InvalidArgsType);
    assert!(const_error.message.contains("\"type\":\"object\""));
    assert!(
        const_error
            .message
            .contains("\"keys\":[\"mode\",\"secret\"]")
    );
    assert!(!const_error.message.contains("\"value\""));
}

#[tokio::test]
async fn cached_metadata_call_initialization_failure_records_backoff_before_call() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let helper = temp.path().join("stdio-fails-on-initialize.sh");
    std::fs::write(&helper, "#!/bin/sh\nexit 1\n").unwrap();
    make_executable(&helper);

    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        json!({
            "mcpServers": {
                "stdio_broken": { "command": helper.to_string_lossy() }
            }
        })
        .to_string(),
    )
    .unwrap();
    let session_options = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: DEFAULT_SEARCH_LIMIT,
        inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session_options, None).unwrap();
    let loaded = load_merged_config(&session_options, &workspace).unwrap();
    let server = loaded.servers.get("stdio_broken").unwrap();
    let effective = resolve_effective_server(server, &session_options, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();

    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    hub.metadata.put(CachedMetadata {
        key: effective.metadata_key(&workspace.workspace_id),
        server: "stdio_broken".to_string(),
        workspace_id: workspace.workspace_id.clone(),
        fetched_at_ms: now_ms(),
        tools: vec![ToolMetadata {
            server: "stdio_broken".to_string(),
            tool: "echo".to_string(),
            description: "Echo".to_string(),
            input: json!({"required": [], "optional": []}),
            schema_hash: Some("sha256:echo".to_string()),
            raw_schema: Some(json!({"type": "object"})),
            schema_oversized: false,
            server_search_text: "stdio_broken".to_string(),
            tool_search_text: "echo".to_string(),
            description_search_text: "echo".to_string(),
            input_search_text_lower: String::new(),
        }],
        state: MetadataState::Fresh,
        last_error: None,
    });
    let session_id = hub.open_session(session_options).unwrap();

    let error = dispatch_with_hub(
        hub.clone(),
        &session_id,
        McpOpRequest {
            op: McpOp::Call,
            query: None,
            server: Some("stdio_broken".to_string()),
            tool: Some("echo".to_string()),
            expected_schema_hash: None,
            args: Some(json!({})),
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap_err();

    assert_ne!(error.code, ErrorCode::TimeoutUnknown);
    assert!(
        hub.runtimes
            .summaries()
            .iter()
            .any(|summary| { summary.server == "stdio_broken" && summary.state == "backoff" })
    );
}

#[tokio::test]
async fn search_uses_cached_metadata_outside_refresh_candidates() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    let servers = (0..10)
        .map(|index| {
            format!(
                r#""s{index}":{{"url":"http://127.0.0.1:{}/mcp"}}"#,
                30_000 + index
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    std::fs::write(&config_path, format!(r#"{{"mcpServers":{{{servers}}}}}"#)).unwrap();
    let session_options = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: DEFAULT_SEARCH_LIMIT,
        inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session_options, None).unwrap();
    let loaded = load_merged_config(&session_options, &workspace).unwrap();
    let server = loaded.servers.get("s9").unwrap();
    let effective = resolve_effective_server(server, &session_options, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();

    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    hub.metadata.put(CachedMetadata {
        key: effective.metadata_key(&workspace.workspace_id),
        server: "s9".to_string(),
        workspace_id: workspace.workspace_id.clone(),
        fetched_at_ms: 0,
        tools: vec![ToolMetadata {
            server: "s9".to_string(),
            tool: "needle_tool".to_string(),
            description: "Find needle".to_string(),
            input: json!({"required": [], "optional": []}),
            schema_hash: Some("sha256:needle".to_string()),
            raw_schema: Some(json!({"type": "object"})),
            schema_oversized: false,
            server_search_text: "s9".to_string(),
            tool_search_text: "needle_tool".to_string(),
            description_search_text: "find needle".to_string(),
            input_search_text_lower: String::new(),
        }],
        state: MetadataState::Fresh,
        last_error: None,
    });
    let session_id = hub.open_session(session_options).unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Search,
            query: Some("needle".to_string()),
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: Some(false),
        },
    )
    .await
    .unwrap();

    let tools = result["structuredContent"]["tools"].as_array().unwrap();
    assert!(
        tools
            .iter()
            .any(|tool| { tool["server"] == "s9" && tool["tool"] == "needle_tool" })
    );
    let searched = result["structuredContent"]["searched_servers"]
        .as_array()
        .unwrap();
    assert!(searched.iter().any(|server| server == "s9"));
}

#[tokio::test]
async fn search_last_used_servers_preserve_returned_order() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"a":{"url":"http://127.0.0.1:3001/mcp"},"b":{"url":"http://127.0.0.1:3002/mcp"}}}"#,
    )
    .unwrap();
    let session_options = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: DEFAULT_SEARCH_LIMIT,
        inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session_options, None).unwrap();
    let loaded = load_merged_config(&session_options, &workspace).unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    for (server_id, tool_name, description) in [
        ("a", "a_tool", "needle in description"),
        ("b", "needle", "higher score"),
    ] {
        let server = loaded.servers.get(server_id).unwrap();
        let effective = resolve_effective_server(server, &session_options, &workspace)
            .unwrap()
            .into_usable()
            .unwrap();
        hub.metadata.put(CachedMetadata {
            key: effective.metadata_key(&workspace.workspace_id),
            server: server_id.to_string(),
            workspace_id: workspace.workspace_id.clone(),
            fetched_at_ms: 0,
            tools: vec![ToolMetadata {
                server: server_id.to_string(),
                tool: tool_name.to_string(),
                description: description.to_string(),
                input: json!({"required": [], "optional": []}),
                schema_hash: Some(format!("sha256:{server_id}")),
                raw_schema: Some(json!({"type": "object"})),
                schema_oversized: false,
                server_search_text: server_id.to_string(),
                tool_search_text: tool_name.to_string(),
                description_search_text: description.to_string(),
                input_search_text_lower: String::new(),
            }],
            state: MetadataState::Fresh,
            last_error: None,
        });
    }
    let session_id = hub.open_session(session_options).unwrap();

    let result = dispatch_with_hub(
        hub.clone(),
        &session_id,
        McpOpRequest {
            op: McpOp::Search,
            query: Some("needle".to_string()),
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: Some(false),
        },
    )
    .await
    .unwrap();

    let tools = result["structuredContent"]["tools"].as_array().unwrap();
    assert_eq!(tools[0]["server"], "b");
    assert_eq!(tools[1]["server"], "a");
    let snapshot = hub.session_snapshot(&session_id).unwrap();
    assert_eq!(snapshot.last_used_servers, ["b", "a"]);
}

#[tokio::test]
async fn search_diagnostics_mark_schema_oversized() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"docs":{"url":"http://127.0.0.1:3000/mcp"}}}"#,
    )
    .unwrap();
    let session_options = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: DEFAULT_SEARCH_LIMIT,
        inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session_options, None).unwrap();
    let loaded = load_merged_config(&session_options, &workspace).unwrap();
    let server = loaded.servers.get("docs").unwrap();
    let effective = resolve_effective_server(server, &session_options, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();

    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    hub.metadata.put(CachedMetadata {
        key: effective.metadata_key(&workspace.workspace_id),
        server: "docs".to_string(),
        workspace_id: workspace.workspace_id.clone(),
        fetched_at_ms: 0,
        tools: vec![ToolMetadata {
            server: "docs".to_string(),
            tool: "big_schema".to_string(),
            description: "Large schema".to_string(),
            input: json!({"required": [], "optional": [], "schema_oversized": true}),
            schema_hash: None,
            raw_schema: None,
            schema_oversized: true,
            server_search_text: "docs".to_string(),
            tool_search_text: "big_schema".to_string(),
            description_search_text: "large schema".to_string(),
            input_search_text_lower: String::new(),
        }],
        state: MetadataState::Partial,
        last_error: None,
    });
    let session_id = hub.open_session(session_options).unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Search,
            query: Some("big".to_string()),
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: Some(false),
        },
    )
    .await
    .unwrap();

    let diagnostics = result["_meta"]["mcphub"]["diagnostics"].as_array().unwrap();
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic["code"] == "schema_oversized")
    );
}

#[tokio::test]
async fn call_expected_schema_hash_requires_available_schema_hash() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"docs":{"url":"http://127.0.0.1:3000/mcp"}}}"#,
    )
    .unwrap();
    let session_options = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: DEFAULT_SEARCH_LIMIT,
        inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session_options, None).unwrap();
    let loaded = load_merged_config(&session_options, &workspace).unwrap();
    let server = loaded.servers.get("docs").unwrap();
    let effective = resolve_effective_server(server, &session_options, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();

    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    hub.metadata.put(CachedMetadata {
        key: effective.metadata_key(&workspace.workspace_id),
        server: "docs".to_string(),
        workspace_id: workspace.workspace_id.clone(),
        fetched_at_ms: now_ms(),
        tools: vec![ToolMetadata {
            server: "docs".to_string(),
            tool: "big_schema".to_string(),
            description: "Large schema".to_string(),
            input: json!({"required": [], "optional": [], "schema_oversized": true}),
            schema_hash: None,
            raw_schema: None,
            schema_oversized: true,
            server_search_text: "docs".to_string(),
            tool_search_text: "big_schema".to_string(),
            description_search_text: "large schema".to_string(),
            input_search_text_lower: String::new(),
        }],
        state: MetadataState::Partial,
        last_error: None,
    });
    let session_id = hub.open_session(session_options).unwrap();

    let error = dispatch_with_hub(
        hub.clone(),
        &session_id,
        McpOpRequest {
            op: McpOp::Call,
            query: None,
            server: Some("docs".to_string()),
            tool: Some("big_schema".to_string()),
            expected_schema_hash: Some("sha256:anything".to_string()),
            args: Some(json!({})),
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap_err();

    assert_eq!(error.code, ErrorCode::SchemaHashUnavailable);
    assert!(hub.runtimes.summaries().is_empty());
}

#[tokio::test]
async fn status_does_not_expose_config_content_hash() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, ProfileId, SessionOptions,
        WorkspaceConfigMode, sha256_hex,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    let config_json = r#"{
        "mcpServers": {
            "docs": {
                "url": "http://127.0.0.1:3000/mcp",
                "headers": { "Authorization": "Bearer secret-token" }
            }
        }
    }"#;
    std::fs::write(&config_path, config_json).unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub
        .open_session(SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![config_path],
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            client_roots: vec![],
        })
        .unwrap();
    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Status,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap();

    let rendered = result.to_string();
    assert!(!rendered.contains("secret-token"));
    assert!(!rendered.contains(&sha256_hex(config_json.as_bytes())));
    assert!(
        result["structuredContent"]["config_sources"][0]
            .get("content_hash")
            .is_none()
    );
}

#[tokio::test]
async fn status_cache_reports_only_current_metadata_key() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, MetadataKey, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"docs":{"url":"http://127.0.0.1:3000/mcp"}}}"#,
    )
    .unwrap();
    let session_options = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: DEFAULT_SEARCH_LIMIT,
        inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session_options, None).unwrap();
    let loaded = load_merged_config(&session_options, &workspace).unwrap();
    let server = loaded.servers.get("docs").unwrap();
    let effective = resolve_effective_server(server, &session_options, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    hub.metadata.put(CachedMetadata {
        key: effective.metadata_key(&workspace.workspace_id),
        server: "docs".to_string(),
        workspace_id: workspace.workspace_id.clone(),
        fetched_at_ms: 0,
        tools: Vec::new(),
        state: MetadataState::Fresh,
        last_error: None,
    });
    hub.metadata.put(CachedMetadata {
        key: MetadataKey::new("old-config-key"),
        server: "docs".to_string(),
        workspace_id: workspace.workspace_id.clone(),
        fetched_at_ms: 0,
        tools: Vec::new(),
        state: MetadataState::Fresh,
        last_error: Some("old cache".to_string()),
    });
    let session_id = hub.open_session(session_options).unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Status,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap();

    let cache = result["structuredContent"]["cache"].as_array().unwrap();
    assert_eq!(cache.len(), 1);
    assert!(cache[0].get("last_error").is_none());
}

#[tokio::test]
async fn status_classifies_cached_failed_and_needs_auth_servers() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, ProfileId, SessionOptions,
        WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{
            "mcpServers": {
                "cached": {"url":"http://127.0.0.1:3000/mcp"},
                "failed": {"url":"http://127.0.0.1:3001/mcp"},
                "needs_auth": {
                    "url":"http://127.0.0.1:3002/mcp",
                    "headers": {"Authorization":"Bearer ${MISSING_MCPHUB_TOKEN}"}
                }
            }
        }"#,
    )
    .unwrap();
    let session_options = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: DEFAULT_SEARCH_LIMIT,
        inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session_options, None).unwrap();
    let loaded = load_merged_config(&session_options, &workspace).unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));

    for (server_id, state, tools, last_error) in [
        (
            "cached",
            MetadataState::Fresh,
            vec![ToolMetadata {
                server: "cached".to_string(),
                tool: "lookup".to_string(),
                description: "Lookup".to_string(),
                input: json!({"required": [], "optional": []}),
                schema_hash: Some("sha256:cached".to_string()),
                raw_schema: Some(json!({"type": "object"})),
                schema_oversized: false,
                server_search_text: "cached".to_string(),
                tool_search_text: "lookup".to_string(),
                description_search_text: "lookup".to_string(),
                input_search_text_lower: String::new(),
            }],
            None,
        ),
        (
            "failed",
            MetadataState::Failed,
            Vec::new(),
            Some("refresh failed".to_string()),
        ),
    ] {
        let server = loaded.servers.get(server_id).unwrap();
        let effective = resolve_effective_server(server, &session_options, &workspace)
            .unwrap()
            .into_usable()
            .unwrap();
        hub.metadata.put(CachedMetadata {
            key: effective.metadata_key(&workspace.workspace_id),
            server: server_id.to_string(),
            workspace_id: workspace.workspace_id.clone(),
            fetched_at_ms: now_ms(),
            tools,
            state,
            last_error,
        });
    }
    let session_id = hub.open_session(session_options).unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Status,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap();

    let servers = result["structuredContent"]["servers"].as_array().unwrap();
    let status_for = |id: &str| {
        servers
            .iter()
            .find(|server| server["id"] == id)
            .unwrap_or_else(|| panic!("missing server {id}"))["status"]
            .as_str()
            .unwrap()
            .to_string()
    };
    assert_eq!(status_for("cached"), "cached");
    assert_eq!(status_for("failed"), "failed");
    assert_eq!(status_for("needs_auth"), "needs-auth");
    let cached = servers
        .iter()
        .find(|server| server["id"] == "cached")
        .unwrap();
    assert_eq!(cached["tool_count"], 1);
    let summary = &result["structuredContent"]["summary"];
    assert_eq!(summary["cached_count"], 1);
    assert_eq!(summary["failed_count"], 1);
    assert_eq!(summary["needs_auth_count"], 1);
    assert_eq!(summary["connected_count"], 0);
    assert_eq!(summary["tool_count"], 1);
}

#[tokio::test]
async fn status_redacts_raw_config_values() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, ProfileId, SessionOptions,
        WorkspaceConfigMode,
    };

    let secret = "mcphub-status-redaction-secret";
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    let current_exe = std::env::current_exe()
        .unwrap()
        .to_string_lossy()
        .to_string();
    std::fs::write(
        &config_path,
        json!({
            "mcpServers": {
                "stdio_secret": {
                    "command": current_exe,
                    "args": [secret],
                    "env": {"MCPHUB_STATUS_SECRET": secret}
                },
                "http_secret": {
                    "url": format!("http://127.0.0.1:3000/mcp?token={secret}"),
                    "headers": {"Authorization": format!("Bearer {secret}")}
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub
        .open_session(SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![config_path],
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            client_roots: vec![],
        })
        .unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Status,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap();

    let rendered = result.to_string();
    assert!(
        !rendered.contains(secret),
        "status leaked secret: {rendered}"
    );
    assert!(
        result["structuredContent"]["servers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|server| {
                server.get("env").is_none()
                    && server.get("headers").is_none()
                    && server.get("url").is_none()
                    && server.get("args").is_none()
            })
    );
}

#[tokio::test]
async fn status_keeps_transient_runtime_visible_for_disabled_server() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"docs":{"url":"http://127.0.0.1:1/mcp"}}}"#,
    )
    .unwrap();
    let session_options = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path.clone()],
        search_limit: DEFAULT_SEARCH_LIMIT,
        inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub.open_session(session_options).unwrap();

    let refresh = dispatch_with_hub(
        hub.clone(),
        &session_id,
        McpOpRequest {
            op: McpOp::Refresh,
            query: None,
            server: Some("docs".to_string()),
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        refresh["structuredContent"]["failed_servers"][0]["error"],
        "http_error"
    );

    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"docs":{"disabled":true,"url":"http://127.0.0.1:1/mcp"}}}"#,
    )
    .unwrap();

    let status = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Status,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap();

    let servers = status["structuredContent"]["servers"].as_array().unwrap();
    let docs = servers
        .iter()
        .find(|server| server["id"] == "docs")
        .unwrap();
    assert_eq!(docs["config_state"], "server_disabled");
    assert_eq!(docs["transport"], "unknown");
    assert_eq!(docs["runtime_state"], "unresolved");

    let runtimes = status["structuredContent"]["runtimes"].as_array().unwrap();
    assert!(
        runtimes
            .iter()
            .any(|runtime| runtime["server"] == "docs" && runtime["state"] == "backoff")
    );
}

#[tokio::test]
async fn search_exact_disabled_server_surfaces_unavailable_reason() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"docs":{"disabled":true,"url":"http://127.0.0.1:1/mcp"}}}"#,
    )
    .unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub
        .open_session(SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![config_path],
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            client_roots: vec![],
        })
        .unwrap();

    let error = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Search,
            query: None,
            server: Some("docs".to_string()),
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap_err();

    assert_eq!(error.code, ErrorCode::InvalidServerId);
    assert!(error.message.contains("disabled"));
}

#[tokio::test]
async fn call_disabled_server_surfaces_unavailable_reason() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"docs":{"disabled":true,"url":"http://127.0.0.1:1/mcp"}}}"#,
    )
    .unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub
        .open_session(SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![config_path],
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            client_roots: vec![],
        })
        .unwrap();

    let error = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Call,
            query: None,
            server: Some("docs".to_string()),
            tool: Some("lookup".to_string()),
            expected_schema_hash: None,
            args: Some(json!({})),
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap_err();

    assert_eq!(error.code, ErrorCode::InvalidServerId);
    assert!(error.message.contains("disabled"));
}

#[tokio::test]
async fn refresh_resolve_failure_error_uses_stable_code() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, ProfileId, SessionOptions,
        WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"bad":{"url":"http://127.0.0.1:3000/mcp","cwd":"/definitely/missing/mcphub"}}}"#,
    )
    .unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub
        .open_session(SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![config_path.clone()],
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            client_roots: vec![],
        })
        .unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Refresh,
            query: None,
            server: Some("bad".to_string()),
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap();

    let failed = &result["structuredContent"]["failed_servers"][0];
    assert_eq!(failed["server"], "bad");
    assert_eq!(failed["error"], "missing_cwd");
    assert!(failed["message"].as_str().unwrap().contains("cwd"));
    assert_eq!(
        diagnostic_by_code(&result, "missing_cwd")["path"],
        config_path
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string(),
    );
}

#[tokio::test]
async fn refresh_runtime_failure_error_uses_stable_code() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, ProfileId, SessionOptions,
        WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"bad":{"url":"http://127.0.0.1:1/mcp"}}}"#,
    )
    .unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub
        .open_session(SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![config_path.clone()],
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            client_roots: vec![],
        })
        .unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Refresh,
            query: None,
            server: Some("bad".to_string()),
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap();

    let failed = &result["structuredContent"]["failed_servers"][0];
    assert_eq!(failed["server"], "bad");
    assert_eq!(failed["error"], "http_error");
    assert!(
        failed["message"]
            .as_str()
            .unwrap()
            .contains("HTTP request failed")
    );
    assert_eq!(
        diagnostic_by_code(&result, "http_error")["path"],
        config_path
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string(),
    );
}

#[tokio::test]
async fn search_reports_self_reference_outside_refresh_candidates() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    let current_exe = std::env::current_exe().unwrap();
    let command = serde_json::to_string(&current_exe.to_string_lossy()).unwrap();
    let leading_servers = (0..8)
        .map(|index| {
            format!(
                r#""s{index}":{{"url":"http://127.0.0.1:{}/mcp"}}"#,
                30_000 + index
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    std::fs::write(
        &config_path,
        format!(
            r#"{{"mcpServers":{{{leading_servers},"loop":{{"command":{command},"args":["serve"]}}}}}}"#
        ),
    )
    .unwrap();
    let session_options = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: DEFAULT_SEARCH_LIMIT,
        inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub.open_session(session_options).unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Search,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: Some(false),
        },
    )
    .await
    .unwrap();

    let diagnostics = result["_meta"]["mcphub"]["diagnostics"].as_array().unwrap();
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic["code"] == "self_reference_server"),
        "diagnostics={diagnostics:?}"
    );
}

#[tokio::test]
async fn search_refresh_failure_diagnostic_includes_source_path() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, ProfileId, SessionOptions,
        WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"bad":{"url":"http://127.0.0.1:1/mcp"}}}"#,
    )
    .unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub
        .open_session(SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![config_path.clone()],
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            client_roots: vec![],
        })
        .unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Search,
            query: None,
            server: Some("bad".to_string()),
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: Some(true),
        },
    )
    .await
    .unwrap();

    assert_eq!(
        diagnostic_by_code(&result, "http_error")["path"],
        config_path
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string(),
    );
}

#[tokio::test]
async fn status_resolve_failure_diagnostic_includes_source_path() {
    use std::collections::BTreeMap;

    use crate::daemon::DaemonOptions;
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, ProfileId, SessionOptions,
        WorkspaceConfigMode,
    };

    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"bad":{"url":"http://127.0.0.1:3000/mcp","cwd":"/definitely/missing/mcphub"}}}"#,
    )
    .unwrap();
    let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
    let session_id = hub
        .open_session(SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![config_path.clone()],
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            client_roots: vec![],
        })
        .unwrap();

    let result = dispatch_with_hub(
        hub,
        &session_id,
        McpOpRequest {
            op: McpOp::Status,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        diagnostic_by_code(&result, "missing_cwd")["path"],
        config_path
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string(),
    );
    let server = result["structuredContent"]["servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|server| server["id"] == "bad")
        .unwrap();
    assert_eq!(
        server["source_path"],
        config_path
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string(),
    );
    assert_eq!(server["config_state"], "missing_cwd");
}

fn diagnostic_by_code<'a>(result: &'a Value, code: &str) -> &'a Value {
    result["_meta"]["mcphub"]["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .find(|diagnostic| diagnostic["code"] == code)
        .unwrap_or_else(|| {
            panic!(
                "missing diagnostic {code}: {}",
                result["_meta"]["mcphub"]["diagnostics"]
            )
        })
}

fn now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

#[cfg(unix)]
fn make_executable(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;

    let mut permissions = std::fs::metadata(path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(path, permissions).unwrap();
}

#[cfg(not(unix))]
fn make_executable(_: &std::path::Path) {}

fn metadata_with_schema(schema: Value) -> CachedMetadata {
    CachedMetadata {
        key: crate::domain::MetadataKey::new("key"),
        server: "fs".to_string(),
        workspace_id: "no_workspace".to_string(),
        fetched_at_ms: 0,
        tools: vec![ToolMetadata {
            server: "fs".to_string(),
            tool: "read".to_string(),
            description: String::new(),
            input: json!({"required": [], "optional": []}),
            schema_hash: Some("sha256:test".to_string()),
            raw_schema: Some(schema),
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

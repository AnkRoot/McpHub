use std::path::{Path, PathBuf};

use super::*;
use crate::config::command::resolve_command;
use crate::domain::{ErrorCode, IsolationMode, ProfileId, WorkspaceConfigMode};
use crate::workspace::resolve_workspace;

fn session(config: PathBuf, cwd: PathBuf) -> SessionOptions {
    let mut env = std::env::vars().collect::<BTreeMap<_, _>>();
    env.insert("TEST_VALUE".to_string(), "ok".to_string());
    SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config],
        search_limit: 12,
        inline_response_limit: 1024,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: cwd,
        env,
        client_roots: vec![],
    }
}

fn load_config_json(json: &str) -> (tempfile::TempDir, SessionOptions, ConfigLoadResult) {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(&config_path, json).unwrap();
    let session = session(config_path, temp.path().to_path_buf());
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let loaded = load_merged_config(&session, &workspace).unwrap();
    (temp, session, loaded)
}

fn has_diagnostic(loaded: &ConfigLoadResult, code: &str) -> bool {
    loaded
        .diagnostics
        .iter()
        .any(|diagnostic| diagnostic.code == code)
}

fn has_diagnostic_with_category(loaded: &ConfigLoadResult, category: &str, code: &str) -> bool {
    loaded
        .diagnostics
        .iter()
        .any(|diagnostic| diagnostic.category == category && diagnostic.code == code)
}

#[test]
fn default_global_config_path_ignores_empty_env_values() {
    let mut env = BTreeMap::new();
    env.insert("XDG_CONFIG_HOME".to_string(), String::new());
    env.insert("HOME".to_string(), String::new());

    assert!(source::default_global_config_path(&env).is_none());

    env.insert("HOME".to_string(), "/home/user".to_string());
    assert_eq!(
        source::default_global_config_path(&env).unwrap(),
        PathBuf::from("/home/user/.config/mcp/mcp.json")
    );
}

#[test]
fn validates_server_entry_shape_against_transport_rules() {
    let cases = [
        (
            r#"{"mcpServers":{"bad":{"command":"x","url":"http://localhost"}}}"#,
            "bad",
            None,
            Some("transport_conflict"),
        ),
        (
            r#"{"mcpServers":{"bad":{}}}"#,
            "bad",
            None,
            Some("transport_conflict"),
        ),
        (
            r#"{"mcpServers":{"bad":{"url":"http://localhost","transport":"sse"}}}"#,
            "bad",
            None,
            Some("unsupported_transport"),
        ),
        (
            r#"{"mcpServers":{"bad":{"command":"sh","transport":"http"}}}"#,
            "bad",
            None,
            Some("unsupported_transport"),
        ),
        (
            r#"{"mcpServers":{"stdio":{"command":"sh","transport":"stdio"}}}"#,
            "stdio",
            Some(TransportKind::Stdio),
            None,
        ),
        (
            r#"{"mcpServers":{"http":{"url":"http://localhost:3000/mcp","transport":"streamable-http"}}}"#,
            "http",
            Some(TransportKind::StreamableHttp),
            None,
        ),
        (
            r#"{"mcpServers":{"bad":{"command":"sh","args":"not-array"}}}"#,
            "bad",
            None,
            Some("invalid_config_shape"),
        ),
        (
            r#"{"mcpServers":{"http":{"url":"http://localhost:3000/mcp"}}}"#,
            "http",
            Some(TransportKind::StreamableHttp),
            None,
        ),
        (
            r#"{"mcpServers":{"stdio":{"command":"sh"}}}"#,
            "stdio",
            Some(TransportKind::Stdio),
            None,
        ),
        (
            r#"{"mcpServers":{"bad":{"command":"sh","type":"stdio"}}}"#,
            "bad",
            None,
            Some("unsupported_field"),
        ),
        (
            r#"{"mcpServers":{"bad":{"command":"sh","autoApprove":true}}}"#,
            "bad",
            None,
            Some("unsupported_field"),
        ),
        (
            r#"{"mcpServers":{"bad":{"command":"sh","idleTimeout":60}}}"#,
            "bad",
            None,
            Some("unsupported_field"),
        ),
        (
            r#"{"mcpServers":{"bad":{"command":"sh","debug":true}}}"#,
            "bad",
            None,
            Some("unsupported_field"),
        ),
        (
            r#"{"mcpServers":{"bad":{"command":"sh","transport":"STDIO"}}}"#,
            "bad",
            None,
            Some("unsupported_transport"),
        ),
    ];

    for (json, server_id, expected_transport, expected_diagnostic) in cases {
        let (_temp, _session, loaded) = load_config_json(json);
        match expected_transport {
            Some(transport) => assert_eq!(loaded.servers[server_id].transport, transport),
            None => assert!(!loaded.servers.contains_key(server_id)),
        }
        if let Some(code) = expected_diagnostic {
            assert!(has_diagnostic(&loaded, code), "missing diagnostic {code}");
        }
    }
}

#[test]
fn later_invalid_source_entry_overrides_earlier_valid_server() {
    let temp = tempfile::tempdir().unwrap();
    let first_config = temp.path().join("first.json");
    let second_config = temp.path().join("second.json");
    std::fs::write(
        &first_config,
        r#"{"mcpServers":{"fs":{"url":"http://localhost:3001/mcp"}}}"#,
    )
    .unwrap();
    std::fs::write(
        &second_config,
        r#"{"mcpServers":{"fs":{"url":"http://localhost:3002/mcp","args":"not-array"}}}"#,
    )
    .unwrap();
    let session = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![first_config, second_config],
        search_limit: 12,
        inline_response_limit: 1024,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session, None).unwrap();

    let loaded = load_merged_config(&session, &workspace).unwrap();

    assert!(!loaded.servers.contains_key("fs"));
    assert!(has_diagnostic(
        &loaded,
        ErrorCode::InvalidConfigShape.as_str()
    ));
}

#[test]
fn later_disabled_source_entry_overrides_earlier_valid_server() {
    let temp = tempfile::tempdir().unwrap();
    let first_config = temp.path().join("first.json");
    let second_config = temp.path().join("second.json");
    std::fs::write(
        &first_config,
        r#"{"mcpServers":{"fs":{"url":"http://localhost:3001/mcp"}}}"#,
    )
    .unwrap();
    std::fs::write(
        &second_config,
        r#"{"mcpServers":{"fs":{"disabled":true,"url":"http://localhost:3002/mcp"}}}"#,
    )
    .unwrap();
    let session = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![first_config, second_config],
        search_limit: 12,
        inline_response_limit: 1024,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session, None).unwrap();

    let loaded = load_merged_config(&session, &workspace).unwrap();

    assert!(!loaded.servers.contains_key("fs"));
    assert!(has_diagnostic(
        &loaded,
        crate::domain::DIAGNOSTIC_CODE_SERVER_DISABLED
    ));
}

#[test]
fn preserves_server_order_from_config_source() {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"z-last":{"url":"http://localhost:3001/mcp"},"a-first":{"url":"http://localhost:3002/mcp"}}}"#,
    )
    .unwrap();
    let session = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: 12,
        inline_response_limit: 1024,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let loaded = load_merged_config(&session, &workspace).unwrap();

    let ids = loaded
        .valid_servers_in_order()
        .into_iter()
        .map(|server| server.id.as_str().to_string())
        .collect::<Vec<_>>();

    assert_eq!(ids, ["z-last", "a-first"]);
}

#[test]
fn config_source_diagnostics_use_stable_category() {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(&config_path, r#"{"mcpServers":{"fs":{"command":"sh"}}}"#).unwrap();
    let mut env = BTreeMap::new();
    env.insert(
        "XDG_CONFIG_HOME".to_string(),
        temp.path()
            .join("missing-xdg")
            .to_string_lossy()
            .to_string(),
    );
    let session = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path.clone(), config_path],
        search_limit: 12,
        inline_response_limit: 1024,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env,
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session, None).unwrap();

    let loaded = load_merged_config(&session, &workspace).unwrap();

    assert!(has_diagnostic_with_category(
        &loaded,
        "config_source",
        "config_source_missing_skipped"
    ));
    assert!(has_diagnostic_with_category(
        &loaded,
        "config_source",
        "duplicate_config_source"
    ));
}

#[test]
fn missing_default_does_not_hide_missing_explicit_same_path() {
    let temp = tempfile::tempdir().unwrap();
    let missing = temp.path().join("xdg/mcp/mcp.json");
    let mut env = BTreeMap::new();
    env.insert(
        "XDG_CONFIG_HOME".to_string(),
        temp.path().join("xdg").to_string_lossy().to_string(),
    );
    let session = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![missing],
        search_limit: 12,
        inline_response_limit: 1024,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env,
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session, None).unwrap();

    let error = load_merged_config(&session, &workspace).unwrap_err();

    assert_eq!(error.code, ErrorCode::InvalidConfigShape);
}

#[test]
fn workspace_config_auto_loads_workspace_mcp_json_only_when_enabled() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(
        temp.path().join(".mcp.json"),
        r#"{"mcpServers":{"workspace_docs":{"url":"http://127.0.0.1:3000/mcp"}}}"#,
    )
    .unwrap();
    let mut session = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: Vec::new(),
        search_limit: 12,
        inline_response_limit: 1024,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session, None).unwrap();

    let off = load_merged_config(&session, &workspace).unwrap();
    assert!(!off.servers.contains_key("workspace_docs"));

    session.workspace_config = WorkspaceConfigMode::Auto;
    let auto = load_merged_config(&session, &workspace).unwrap();
    assert_eq!(
        auto.servers["workspace_docs"].transport,
        TransportKind::StreamableHttp
    );
}

#[test]
fn rejects_self_reference_serve_entry_at_effective_resolution() {
    let current_exe = std::env::current_exe().unwrap();
    let command = serde_json::to_string(&current_exe.to_string_lossy()).unwrap();
    let json = format!(r#"{{"mcpServers":{{"loop":{{"command":{command},"args":["serve"]}}}}}}"#);
    let (_temp, session, loaded) = load_config_json(&json);
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let server = loaded.servers.get("loop").unwrap();

    let resolution = resolve_effective_server(server, &session, &workspace).unwrap();

    match resolution {
        EffectiveServerResolution::Rejected(rejection) => {
            assert_eq!(rejection.code, ErrorCode::SelfReferenceServer);
        }
        EffectiveServerResolution::Usable(_) => panic!("self-reference was not rejected"),
    }
}

#[test]
fn rejects_proprietary_mcphub_config_files() {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join(".mcphub.json");
    std::fs::write(&config_path, r#"{"mcpServers":{"fs":{"command":"sh"}}}"#).unwrap();
    let session = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: 12,
        inline_response_limit: 1024,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().to_path_buf(),
        env: BTreeMap::new(),
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session, None).unwrap();

    let error = load_merged_config(&session, &workspace).unwrap_err();

    assert_eq!(error.code, ErrorCode::InvalidConfigShape);
    assert!(error.message.contains(".mcphub.*"));
}

#[test]
fn rejects_oversized_explicit_config_before_reading() {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("oversized.json");
    std::fs::File::create(&config_path)
        .unwrap()
        .set_len(super::read::TEST_CONFIG_FILE_SIZE_LIMIT + 1)
        .unwrap();
    let session = session(config_path, temp.path().to_path_buf());
    let workspace = resolve_workspace(None, &session, None).unwrap();

    let error = load_merged_config(&session, &workspace).unwrap_err();

    assert_eq!(error.code, ErrorCode::InvalidConfigShape);
    assert!(error.message.contains("exceeds size limit"));
}

#[test]
fn rejects_non_regular_explicit_config_source() {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("config-dir");
    std::fs::create_dir(&config_path).unwrap();
    let session = session(config_path, temp.path().to_path_buf());
    let workspace = resolve_workspace(None, &session, None).unwrap();

    let error = load_merged_config(&session, &workspace).unwrap_err();

    assert_eq!(error.code, ErrorCode::InvalidConfigShape);
    assert!(error.message.contains("regular file"));
}

#[test]
fn reloads_same_length_config_when_content_hash_changes() {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    let first = r#"{"mcpServers":{"aa":{"command":"sh"}}}"#;
    let second = r#"{"mcpServers":{"bb":{"command":"sh"}}}"#;
    assert_eq!(first.len(), second.len());

    std::fs::write(&config_path, first).unwrap();
    let fixed_mtime = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    std::fs::File::open(&config_path)
        .unwrap()
        .set_modified(fixed_mtime)
        .unwrap();
    let session = session(config_path.clone(), temp.path().to_path_buf());
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let loaded = load_merged_config(&session, &workspace).unwrap();
    assert!(loaded.servers.contains_key("aa"));

    std::fs::write(&config_path, second).unwrap();
    std::fs::File::open(&config_path)
        .unwrap()
        .set_modified(fixed_mtime)
        .unwrap();
    let loaded = load_merged_config(&session, &workspace).unwrap();

    assert!(!loaded.servers.contains_key("aa"));
    assert!(loaded.servers.contains_key("bb"));
}

#[test]
fn request_cwd_overrides_server_config_cwd_for_process_cwd() {
    let temp = tempfile::tempdir().unwrap();
    let config_cwd = temp.path().join("config-cwd");
    let request_cwd = temp.path().join("request-cwd");
    std::fs::create_dir(&config_cwd).unwrap();
    std::fs::create_dir(&request_cwd).unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        format!(
            r#"{{"mcpServers":{{"fs":{{"command":"sh","cwd":"{}"}}}}}}"#,
            config_cwd.display()
        ),
    )
    .unwrap();
    let session = session(config_path, temp.path().to_path_buf());
    let workspace =
        resolve_workspace(Some(&request_cwd.to_string_lossy()), &session, None).unwrap();
    let loaded = load_merged_config(&session, &workspace).unwrap();
    let server = loaded.servers.get("fs").unwrap();

    let effective = resolve_effective_server(server, &session, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();

    assert_eq!(effective.process_cwd, request_cwd.canonicalize().unwrap());
}

#[test]
fn http_effective_hash_ignores_unreferenced_session_env() {
    let (_temp, first, loaded) =
        load_config_json(r#"{"mcpServers":{"http":{"url":"http://localhost:3000/mcp"}}}"#);
    let mut first = first;
    let mut second = first.clone();
    first.env.insert("NOISE".to_string(), "one".to_string());
    second.env.insert("NOISE".to_string(), "two".to_string());
    let workspace = resolve_workspace(None, &first, None).unwrap();
    let server = loaded.servers.get("http").unwrap();

    let first_effective = resolve_effective_server(server, &first, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();
    let second_effective = resolve_effective_server(server, &second, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();

    assert_eq!(first_effective.config_hash, second_effective.config_hash);
}

#[test]
fn stdio_effective_hash_changes_when_session_env_changes() {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    let current_exe = std::env::current_exe().unwrap();
    let command = serde_json::to_string(&current_exe.to_string_lossy()).unwrap();
    std::fs::write(
        &config_path,
        format!(r#"{{"mcpServers":{{"stdio":{{"command":{command},"args":["alpha"]}}}}}}"#),
    )
    .unwrap();
    let mut session = session(config_path, temp.path().to_path_buf());
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let loaded = load_merged_config(&session, &workspace).unwrap();
    let server = loaded.servers.get("stdio").unwrap();

    let first_effective = resolve_effective_server(server, &session, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();
    session.env.insert("NOISE".to_string(), "one".to_string());
    let second_effective = resolve_effective_server(server, &session, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();

    assert_ne!(first_effective.config_hash, second_effective.config_hash);
}

#[test]
fn interpolated_command_error_does_not_leak_secret_value() {
    let secret = "mcphub-public-contract-secret";
    let (_temp, mut session, loaded) =
        load_config_json(r#"{"mcpServers":{"leaky":{"command":"${MCPHUB_SCAN_SECRET}"}}}"#);
    session
        .env
        .insert("MCPHUB_SCAN_SECRET".to_string(), secret.to_string());
    session.env.insert("PATH".to_string(), String::new());
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let server = loaded.servers.get("leaky").unwrap();

    let error = resolve_effective_server(server, &session, &workspace).unwrap_err();

    assert_eq!(error.code, ErrorCode::CommandNotFound);
    assert!(!error.message.contains(secret));
}

#[test]
fn interpolated_cwd_error_does_not_leak_secret_value() {
    let secret = "mcphub-public-contract-secret";
    let (_temp, mut session, loaded) = load_config_json(
        r#"{"mcpServers":{"leaky":{"command":"sh","cwd":"${MCPHUB_SCAN_SECRET}"}}}"#,
    );
    session
        .env
        .insert("MCPHUB_SCAN_SECRET".to_string(), secret.to_string());
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let server = loaded.servers.get("leaky").unwrap();

    let error = resolve_effective_server(server, &session, &workspace).unwrap_err();

    assert_eq!(error.code, ErrorCode::MissingCwd);
    assert!(!error.message.contains(secret));
}

#[test]
fn secret_bearing_debug_output_is_redacted() {
    let secret = "mcphub-public-contract-secret";
    let (_temp, mut session, loaded) = load_config_json(
        r#"{"mcpServers":{"http":{"url":"http://localhost:3000/mcp?token=${MCPHUB_SCAN_SECRET}","headers":{"Authorization":"Bearer ${MCPHUB_SCAN_SECRET}"}}}}"#,
    );
    session
        .env
        .insert("MCPHUB_SCAN_SECRET".to_string(), secret.to_string());
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let server = loaded.servers.get("http").unwrap();
    let effective = resolve_effective_server(server, &session, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();

    let session_debug = format!("{session:?}");
    let effective_debug = format!("{effective:?}");
    assert!(!session_debug.contains(secret));
    assert!(!effective_debug.contains(secret));
    assert!(!effective_debug.contains(&effective.config_hash));
    assert!(!effective_debug.contains(&effective.process_context_hash));
}

#[test]
fn workspace_root_interpolation_requires_resolved_workspace() {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        r#"{"mcpServers":{"needs_root":{"command":"sh","args":["${WORKSPACE_ROOT}"]}}}"#,
    )
    .unwrap();
    let mut env = BTreeMap::new();
    env.insert(
        "PATH".to_string(),
        std::env::var("PATH").unwrap_or_default(),
    );
    env.insert(
        "WORKSPACE_ROOT".to_string(),
        "/not-the-resolved-workspace".to_string(),
    );
    let session = SessionOptions {
        profile: ProfileId::default(),
        explicit_configs: vec![config_path],
        search_limit: 12,
        inline_response_limit: 1024,
        isolate: IsolationMode::Workspace,
        workspace_config: WorkspaceConfigMode::Off,
        launch_cwd: temp.path().join("missing"),
        env,
        client_roots: vec![],
    };
    let workspace = resolve_workspace(None, &session, None).unwrap();
    assert!(workspace.workspace_root.is_none());
    let loaded = load_merged_config(&session, &workspace).unwrap();
    let server = loaded.servers.get("needs_root").unwrap();

    let error = resolve_effective_server(server, &session, &workspace).unwrap_err();

    assert_eq!(error.code, ErrorCode::MissingEnv);
    assert!(error.message.contains("WORKSPACE_ROOT"));
}

#[test]
fn workspace_root_interpolation_prefers_resolved_workspace_over_session_env() {
    let temp = tempfile::tempdir().unwrap();
    let git = temp.path().join(".git");
    std::fs::create_dir_all(git.join("objects")).unwrap();
    std::fs::create_dir_all(git.join("refs")).unwrap();
    std::fs::write(git.join("HEAD"), b"ref: refs/heads/main\n").unwrap();
    std::fs::write(
        git.join("config"),
        b"[core]\n\trepositoryformatversion = 0\n",
    )
    .unwrap();
    let config_path = temp.path().join("mcp.json");
    let current_exe = std::env::current_exe().unwrap();
    let command = serde_json::to_string(&current_exe.to_string_lossy()).unwrap();
    std::fs::write(
        &config_path,
        format!(
            r#"{{"mcpServers":{{"needs_root":{{"command":{command},"args":["${{WORKSPACE_ROOT}}"]}}}}}}"#
        ),
    )
    .unwrap();
    let mut session = session(config_path, temp.path().to_path_buf());
    session.env.insert(
        "WORKSPACE_ROOT".to_string(),
        "/not-the-resolved-workspace".to_string(),
    );
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let loaded = load_merged_config(&session, &workspace).unwrap();
    let server = loaded.servers.get("needs_root").unwrap();

    let effective = resolve_effective_server(server, &session, &workspace)
        .unwrap()
        .into_usable()
        .unwrap();

    assert_eq!(
        effective.args[0],
        workspace
            .workspace_root
            .as_ref()
            .unwrap()
            .to_string_lossy()
            .to_string()
    );
}

#[test]
fn malformed_interpolation_fails_fast() {
    let (_temp, session, loaded) = load_config_json(r#"{"mcpServers":{"bad":{"command":"${"}}}"#);
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let server = loaded.servers.get("bad").unwrap();

    let error = resolve_effective_server(server, &session, &workspace).unwrap_err();

    assert_eq!(error.code, ErrorCode::MissingEnv);
    assert!(error.message.contains("unterminated interpolation"));
}

#[test]
fn invalid_stdio_env_entries_fail_before_spawn_without_leaking_values() {
    for (json, leaked_value) in [
        (
            r#"{"mcpServers":{"bad_env":{"command":"sh","env":{"BAD=KEY":"secret"}}}}"#,
            "secret",
        ),
        (
            r#"{"mcpServers":{"bad_env":{"command":"sh","env":{"SAFE":"secret\u0000tail"}}}}"#,
            "secret",
        ),
    ] {
        let (_temp, session, loaded) = load_config_json(json);
        let workspace = resolve_workspace(None, &session, None).unwrap();
        let server = loaded.servers.get("bad_env").unwrap();

        let error = resolve_effective_server(server, &session, &workspace).unwrap_err();

        assert_eq!(error.code, ErrorCode::InvalidConfigShape);
        assert!(!error.message.contains(leaked_value));
    }
}

#[test]
fn invalid_session_env_entries_fail_before_spawn_without_leaking_values() {
    let (_temp, mut session, loaded) =
        load_config_json(r#"{"mcpServers":{"stdio":{"command":"sh"}}}"#);
    session
        .env
        .insert("BAD=KEY".to_string(), "secret".to_string());
    let workspace = resolve_workspace(None, &session, None).unwrap();
    let server = loaded.servers.get("stdio").unwrap();

    let error = resolve_effective_server(server, &session, &workspace).unwrap_err();

    assert_eq!(error.code, ErrorCode::InvalidConfigShape);
    assert!(!error.message.contains("secret"));
}

#[test]
fn bare_command_does_not_fallback_to_launch_cwd() {
    let temp = tempfile::tempdir().unwrap();
    let executable_path = temp.path().join("local-tool");
    std::fs::write(&executable_path, "#!/bin/sh\necho bad\n").unwrap();
    make_executable(&executable_path);

    let mut env = BTreeMap::new();
    env.insert(
        "PATH".to_string(),
        temp.path().join("empty").to_string_lossy().to_string(),
    );

    let err = resolve_command("local-tool", None, temp.path(), &env).unwrap_err();
    assert_eq!(err.code, ErrorCode::CommandNotFound);
}

#[cfg(unix)]
fn make_executable(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let mut permissions = std::fs::metadata(path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(path, permissions).unwrap();
}

#[cfg(not(unix))]
fn make_executable(_: &Path) {}

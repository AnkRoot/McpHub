use serde_json::json;

#[path = "common/cli.rs"]
mod cli;
#[path = "common/serve.rs"]
mod serve;
#[path = "common/stdio.rs"]
mod stdio;

use cli::{run_json, run_stdout};
use serve::DaemonGuard;
use stdio::{compile_failing_stdio_helper, compile_stdio_helper};

#[test]
fn refresh_cli_reports_refreshed_server_and_cacheable_tool_count() {
    let fixture = CliFixture::new("cli-status-refresh");
    let _daemon_guard = fixture.daemon_guard();

    let refresh = run_json(
        &[
            "refresh".to_string(),
            "--profile".to_string(),
            fixture.profile.clone(),
            "--config".to_string(),
            fixture.config_path.to_string_lossy().to_string(),
            "--server".to_string(),
            "stdio_echo".to_string(),
            "--cwd".to_string(),
            fixture.temp.path().to_string_lossy().to_string(),
        ],
        fixture.temp.path(),
        &fixture.run_dir,
        &fixture.config_home,
    )
    .unwrap();

    assert_eq!(refresh["isError"], false);
    assert_eq!(refresh["structuredContent"]["partial"], false);
    let refreshed = refresh["structuredContent"]["refreshed_servers"]
        .as_array()
        .unwrap();
    assert_eq!(refreshed.len(), 1);
    assert_eq!(refreshed[0]["server"], "stdio_echo");
    assert_eq!(refreshed[0]["state"], "fresh");
    assert_eq!(refreshed[0]["tool_count"], 1);
    assert_eq!(refresh["structuredContent"]["failed_servers"], json!([]));
}

#[test]
fn refresh_cli_includes_stdio_stderr_tail_on_failure() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();

    let helper = compile_failing_stdio_helper(temp.path());
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        json!({
            "mcpServers": {
                "stdio_broken": { "command": helper }
            }
        })
        .to_string(),
    )
    .unwrap();

    let profile = format!("cli-status-stderr-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let refresh = run_json(
        &[
            "refresh".to_string(),
            "--profile".to_string(),
            profile,
            "--config".to_string(),
            config_path.to_string_lossy().to_string(),
            "--server".to_string(),
            "stdio_broken".to_string(),
            "--cwd".to_string(),
            temp.path().to_string_lossy().to_string(),
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();

    assert_eq!(refresh["isError"], false);
    assert_eq!(refresh["structuredContent"]["partial"], true);
    let failed = &refresh["structuredContent"]["failed_servers"][0];
    assert_eq!(failed["server"], "stdio_broken");
    assert_eq!(failed["state"], "failed");
    let message = failed["message"].as_str().unwrap();
    assert!(message.contains("stderr tail:"), "message={message}");
    assert!(
        message.contains("stdio helper failed before responding to initialize"),
        "message={message}"
    );
}

#[test]
fn status_cli_supports_json_and_human_output() {
    let fixture = CliFixture::new("cli-status-human-json");
    let _daemon_guard = fixture.daemon_guard();

    let refresh = run_json(
        &[
            "refresh".to_string(),
            "--profile".to_string(),
            fixture.profile.clone(),
            "--config".to_string(),
            fixture.config_path.to_string_lossy().to_string(),
            "--cwd".to_string(),
            fixture.temp.path().to_string_lossy().to_string(),
        ],
        fixture.temp.path(),
        &fixture.run_dir,
        &fixture.config_home,
    )
    .unwrap();
    assert_eq!(refresh["isError"], false);
    assert_eq!(refresh["structuredContent"]["partial"], false);
    assert_eq!(
        refresh["structuredContent"]["refreshed_servers"][0]["server"],
        "stdio_echo"
    );
    assert_eq!(
        refresh["structuredContent"]["refreshed_servers"][0]["tool_count"],
        1
    );

    let status_json = run_json(
        &[
            "status".to_string(),
            "--profile".to_string(),
            fixture.profile.clone(),
            "--config".to_string(),
            fixture.config_path.to_string_lossy().to_string(),
            "--cwd".to_string(),
            fixture.temp.path().to_string_lossy().to_string(),
            "--json".to_string(),
        ],
        fixture.temp.path(),
        &fixture.run_dir,
        &fixture.config_home,
    )
    .unwrap();

    assert_eq!(status_json["isError"], false);
    assert_eq!(status_json["structuredContent"]["profile"], fixture.profile);
    assert_eq!(
        status_json["structuredContent"]["servers"][0]["id"],
        "stdio_echo"
    );
    assert_eq!(status_json["structuredContent"]["cache"][0]["stale"], false);
    assert_eq!(
        status_json["structuredContent"]["config_sources"][0]["path"],
        fixture
            .config_path
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string()
    );
    assert_eq!(
        status_json["structuredContent"]["servers"][0]["status"],
        "connected"
    );
    assert_eq!(
        status_json["structuredContent"]["servers"][0]["tool_count"],
        1
    );
    assert_eq!(
        status_json["structuredContent"]["summary"]["connected_count"],
        1
    );
    assert_eq!(status_json["structuredContent"]["summary"]["tool_count"], 1);
    assert_eq!(
        status_json["structuredContent"]["resources"]["target_bytes"],
        200 * 1024 * 1024
    );
    assert!(status_json["structuredContent"]["resources"]["state"].is_string());

    let status_human = run_stdout(
        &[
            "status".to_string(),
            "--profile".to_string(),
            fixture.profile.clone(),
            "--config".to_string(),
            fixture.config_path.to_string_lossy().to_string(),
            "--cwd".to_string(),
            fixture.temp.path().to_string_lossy().to_string(),
        ],
        fixture.temp.path(),
        &fixture.run_dir,
        &fixture.config_home,
    )
    .unwrap();

    assert!(status_human.contains(&format!("profile: {}", fixture.profile)));
    assert!(status_human.contains("daemon: idle_ttl="));
    assert!(status_human.contains("max_open_runtimes="));
    assert!(status_human.contains("servers: 1 total, 1 valid, 0 invalid"));
    assert!(status_human.contains("server states: connected=1 cached=0 failed=0 needs-auth=0 disabled=0 not-connected=0 tools=1"));
    assert!(status_human.contains("resources: state="));
    assert!(status_human.contains("- stdio_echo [stdio] config=valid"));
    assert!(status_human.contains("status=connected"));
    assert!(status_human.contains("tools=1"));
    assert!(status_human.contains("runtimes: 1"));
    assert!(status_human.contains("- runtime stdio_echo"));
    assert!(status_human.contains("idle_for="));
    assert!(status_human.contains("cache entries: 1"));
    assert!(status_human.contains("- cache stdio_echo"));
    assert!(status_human.contains("stale=false"));
    assert!(status_human.contains("tool_count=1"));
}

#[test]
fn status_cli_reports_invalid_servers_from_config_diagnostics() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();

    let helper = compile_stdio_helper(temp.path());
    let helper_json = serde_json::to_string(&helper.to_string_lossy()).unwrap();
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        format!(
            r#"{{"mcpServers":{{"stdio_echo":{{"command":{helper_json}}},"broken":{{"command":123}}}}}}"#
        ),
    )
    .unwrap();

    let profile = format!("cli-status-invalid-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let status_json = run_json(
        &[
            "status".to_string(),
            "--profile".to_string(),
            profile.clone(),
            "--config".to_string(),
            config_path.to_string_lossy().to_string(),
            "--cwd".to_string(),
            temp.path().to_string_lossy().to_string(),
            "--json".to_string(),
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();

    let servers = status_json["structuredContent"]["servers"]
        .as_array()
        .unwrap();
    assert_eq!(servers.len(), 2);
    let broken = servers
        .iter()
        .find(|server| server["id"] == "broken")
        .unwrap();
    assert_eq!(broken["transport"], "unknown");
    assert_eq!(broken["config_state"], "invalid_config_shape");
    assert_eq!(broken["metadata_state"], "missing");
    assert_eq!(broken["runtime_state"], "unresolved");

    let status_human = run_stdout(
        &[
            "status".to_string(),
            "--profile".to_string(),
            profile,
            "--config".to_string(),
            config_path.to_string_lossy().to_string(),
            "--cwd".to_string(),
            temp.path().to_string_lossy().to_string(),
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();

    assert!(status_human.contains("daemon: idle_ttl="));
    assert!(status_human.contains("servers: 2 total, 1 valid, 1 invalid"));
    assert!(status_human.contains("- broken [unknown] config=invalid_config_shape"));
}

#[test]
fn status_cli_workspace_config_is_opt_in_and_preserves_source_priority() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    let global_config_dir = config_home.join("mcp");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir_all(&global_config_dir).unwrap();

    let global_config = global_config_dir.join("mcp.json");
    let workspace_config = temp.path().join(".mcp.json");
    let project_config = temp.path().join("project.json");
    std::fs::write(
        &global_config,
        json!({
            "mcpServers": {
                "global_only": {"url":"http://127.0.0.1:3000/mcp"},
                "shared": {"url":"http://127.0.0.1:3001/mcp"}
            }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        &workspace_config,
        json!({
            "mcpServers": {
                "workspace_only": {"url":"http://127.0.0.1:3002/mcp"},
                "shared": {"url":"http://127.0.0.1:3003/mcp"}
            }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        &project_config,
        json!({
            "mcpServers": {
                "project_only": {"url":"http://127.0.0.1:3004/mcp"},
                "shared": {"url":"http://127.0.0.1:3005/mcp"}
            }
        })
        .to_string(),
    )
    .unwrap();

    let profile = format!("cli-workspace-opt-in-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let default_only = run_json(
        &[
            "status".to_string(),
            "--profile".to_string(),
            profile.clone(),
            "--cwd".to_string(),
            temp.path().to_string_lossy().to_string(),
            "--json".to_string(),
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();
    assert!(has_server(&default_only, "global_only"));
    assert!(has_server(&default_only, "shared"));
    assert!(!has_server(&default_only, "workspace_only"));
    assert_eq!(
        source_path_for(&default_only, "shared"),
        canonical(&global_config)
    );

    let auto_workspace = run_json(
        &[
            "status".to_string(),
            "--profile".to_string(),
            profile.clone(),
            "--cwd".to_string(),
            temp.path().to_string_lossy().to_string(),
            "--workspace-config".to_string(),
            "auto".to_string(),
            "--json".to_string(),
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();
    assert!(has_server(&auto_workspace, "global_only"));
    assert!(has_server(&auto_workspace, "workspace_only"));
    assert_eq!(
        source_path_for(&auto_workspace, "shared"),
        canonical(&workspace_config)
    );

    let auto_with_project = run_json(
        &[
            "status".to_string(),
            "--profile".to_string(),
            profile.clone(),
            "--cwd".to_string(),
            temp.path().to_string_lossy().to_string(),
            "--workspace-config".to_string(),
            "auto".to_string(),
            "--config".to_string(),
            project_config.to_string_lossy().to_string(),
            "--json".to_string(),
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();
    assert!(has_server(&auto_with_project, "global_only"));
    assert!(has_server(&auto_with_project, "workspace_only"));
    assert!(has_server(&auto_with_project, "project_only"));
    assert_eq!(
        source_path_for(&auto_with_project, "shared"),
        canonical(&project_config)
    );

    let project_without_workspace = run_json(
        &[
            "status".to_string(),
            "--profile".to_string(),
            profile,
            "--cwd".to_string(),
            temp.path().to_string_lossy().to_string(),
            "--config".to_string(),
            project_config.to_string_lossy().to_string(),
            "--json".to_string(),
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();
    assert!(has_server(&project_without_workspace, "global_only"));
    assert!(has_server(&project_without_workspace, "project_only"));
    assert!(!has_server(&project_without_workspace, "workspace_only"));
    assert_eq!(
        source_path_for(&project_without_workspace, "shared"),
        canonical(&project_config)
    );
}

fn has_server(status: &serde_json::Value, id: &str) -> bool {
    status["structuredContent"]["servers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|server| server["id"] == id)
}

fn source_path_for(status: &serde_json::Value, id: &str) -> String {
    status["structuredContent"]["servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|server| server["id"] == id)
        .unwrap_or_else(|| panic!("missing server {id}"))["source_path"]
        .as_str()
        .unwrap()
        .to_string()
}

fn canonical(path: &std::path::Path) -> String {
    path.canonicalize().unwrap().to_string_lossy().to_string()
}

struct CliFixture {
    temp: tempfile::TempDir,
    run_dir: std::path::PathBuf,
    config_home: std::path::PathBuf,
    config_path: std::path::PathBuf,
    profile: String,
}

impl CliFixture {
    fn new(profile_prefix: &str) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let run_dir = temp.path().join("run");
        let config_home = temp.path().join("config-home");
        std::fs::create_dir(&run_dir).unwrap();
        std::fs::create_dir(&config_home).unwrap();

        let helper = compile_stdio_helper(temp.path());
        let config_path = temp.path().join("mcp.json");
        std::fs::write(
            &config_path,
            json!({
                "mcpServers": {
                    "stdio_echo": { "command": helper }
                }
            })
            .to_string(),
        )
        .unwrap();

        Self {
            temp,
            run_dir,
            config_home,
            config_path,
            profile: format!("{}-{}", profile_prefix, std::process::id()),
        }
    }

    fn daemon_guard(&self) -> DaemonGuard {
        DaemonGuard::new(&self.profile, &self.run_dir, &self.config_home)
    }
}

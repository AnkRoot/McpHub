use std::time::Duration;

use mcphub::domain::MCP_PROTOCOL_VERSION;
use serde_json::json;

#[path = "common/serve.rs"]
mod serve;

use serve::{DaemonGuard, ServeProcess};

#[test]
fn serve_accepts_json_line_stdio_used_by_codex() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    let launch_cwd = temp.path().join("launch-cwd");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();
    std::fs::create_dir(&launch_cwd).unwrap();

    let config_path = temp.path().join("mcp.json");
    std::fs::write(&config_path, json!({ "mcpServers": {} }).to_string()).unwrap();

    let profile = format!("e2e-json-line-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);
    let mut serve =
        ServeProcess::spawn(&profile, &config_path, &launch_cwd, &run_dir, &config_home);
    let result = run_json_line_startup_session(&mut serve);
    serve.kill_and_wait();

    result.unwrap();
}

#[test]
fn serve_uses_initialize_roots_without_startup_roots_request() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    let launch_cwd = temp.path().join("launch-cwd");
    let workspace_root = temp.path().join("workspace-root");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();
    std::fs::create_dir(&launch_cwd).unwrap();
    std::fs::create_dir(&workspace_root).unwrap();

    let config_path = temp.path().join("mcp.json");
    std::fs::write(&config_path, json!({ "mcpServers": {} }).to_string()).unwrap();

    let profile = format!("e2e-roots-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);
    let mut serve =
        ServeProcess::spawn(&profile, &config_path, &launch_cwd, &run_dir, &config_home);
    let result = run_initialize_roots_session(&mut serve, &workspace_root);
    serve.kill_and_wait();

    result.unwrap();
}

#[test]
fn serve_handles_pipelined_startup_without_roots_request() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    let launch_cwd = temp.path().join("launch-cwd");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();
    std::fs::create_dir(&launch_cwd).unwrap();

    let config_path = temp.path().join("mcp.json");
    std::fs::write(&config_path, json!({ "mcpServers": {} }).to_string()).unwrap();

    let profile = format!("e2e-roots-pipelined-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);
    let mut serve =
        ServeProcess::spawn(&profile, &config_path, &launch_cwd, &run_dir, &config_home);
    let result = run_pipelined_startup_session(&mut serve);
    serve.kill_and_wait();

    result.unwrap();
}

#[test]
fn serve_requests_client_roots_after_roots_list_changed() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    let launch_cwd = temp.path().join("launch-cwd");
    let workspace_root = temp.path().join("workspace-root");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();
    std::fs::create_dir(&launch_cwd).unwrap();
    std::fs::create_dir(&workspace_root).unwrap();

    let config_path = temp.path().join("mcp.json");
    std::fs::write(&config_path, json!({ "mcpServers": {} }).to_string()).unwrap();

    let profile = format!("e2e-roots-list-changed-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);
    let mut serve =
        ServeProcess::spawn(&profile, &config_path, &launch_cwd, &run_dir, &config_home);
    let result = run_roots_list_changed_session(&mut serve, &workspace_root);
    serve.kill_and_wait();

    result.unwrap();
}

#[test]
fn serve_recoverable_read_error_preserves_pending_roots_request() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    let launch_cwd = temp.path().join("launch-cwd");
    let workspace_root = temp.path().join("workspace-root");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();
    std::fs::create_dir(&launch_cwd).unwrap();
    std::fs::create_dir(&workspace_root).unwrap();

    let config_path = temp.path().join("mcp.json");
    std::fs::write(&config_path, json!({ "mcpServers": {} }).to_string()).unwrap();

    let profile = format!("e2e-roots-recoverable-error-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);
    let mut serve =
        ServeProcess::spawn(&profile, &config_path, &launch_cwd, &run_dir, &config_home);
    let result = run_roots_recoverable_read_error_session(&mut serve, &workspace_root);
    serve.kill_and_wait();

    result.unwrap();
}

#[test]
fn serve_roots_timeout_does_not_corrupt_partial_downstream_frame() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    let launch_cwd = temp.path().join("launch-cwd");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();
    std::fs::create_dir(&launch_cwd).unwrap();

    let config_path = temp.path().join("mcp.json");
    std::fs::write(&config_path, json!({ "mcpServers": {} }).to_string()).unwrap();

    let profile = format!("e2e-roots-timeout-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);
    let mut serve =
        ServeProcess::spawn(&profile, &config_path, &launch_cwd, &run_dir, &config_home);
    let result = run_roots_timeout_partial_frame_session(&mut serve);
    serve.kill_and_wait();

    result.unwrap();
}

fn run_json_line_startup_session(serve: &mut ServeProcess) -> Result<(), String> {
    serve.send_json_line(&json!({
        "jsonrpc": "2.0",
        "id": 0,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": { "elicitation": {} },
            "clientInfo": {
                "name": "codex-mcp-client",
                "title": "Codex",
                "version": "0.133.0"
            }
        }
    }))?;
    let initialize = serve.read_json_line()?;
    assert_eq!(initialize["id"], 0);
    assert_eq!(initialize["result"]["serverInfo"]["name"], "mcphub");

    serve.send_json_line(&json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    }))?;
    serve.send_json_line(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list",
        "params": {}
    }))?;
    let tools = serve.read_json_line()?;
    assert_eq!(tools["id"], 1);
    let tool_defs = tools["result"]["tools"].as_array().unwrap();
    assert_eq!(tool_defs.len(), 1);
    assert_eq!(tool_defs[0]["name"], "mcp");
    let description = tool_defs[0]["description"]
        .as_str()
        .ok_or_else(|| format!("missing tool description: {tools}"))?;
    assert!(description.contains("op=status"));
    assert!(description.contains("op=search"));
    assert!(description.contains("op=call"));
    assert!(
        tool_defs[0]["inputSchema"]["properties"]["limit"]
            .get("maximum")
            .is_none(),
        "limit maximum would make status limit=100/200 invalid before McpHub can handle it"
    );
    Ok(())
}

fn run_initialize_roots_session(
    serve: &mut ServeProcess,
    workspace_root: &std::path::Path,
) -> Result<(), String> {
    let initialize = serve.request(
        1,
        "initialize",
        &json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {
                "roots": { "listChanged": true }
            },
            "roots": [{
                "uri": path_to_file_uri(workspace_root),
                "name": "workspace-root"
            }]
        }),
    )?;
    assert_eq!(initialize["id"], 1);
    assert_eq!(initialize["result"]["serverInfo"]["name"], "mcphub");

    serve.notify("notifications/initialized", &json!({}))?;

    let status = serve.request(
        2,
        "tools/call",
        &json!({
            "name": "mcp",
            "arguments": {
                "op": "status"
            }
        }),
    )?;
    assert_eq!(status["id"], 2);
    assert_eq!(status["result"]["isError"], false);
    assert_workspace_root(&status, workspace_root);

    Ok(())
}

fn run_pipelined_startup_session(serve: &mut ServeProcess) -> Result<(), String> {
    serve.send(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {
                "roots": { "listChanged": true }
            }
        }
    }))?;
    serve.notify("notifications/initialized", &json!({}))?;
    serve.send(&json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/list",
        "params": {}
    }))?;

    let mut saw_initialize = false;
    let mut saw_tools_list = false;
    while !saw_initialize || !saw_tools_list {
        let message = serve.read()?;
        if message.get("method") == Some(&json!("roots/list")) {
            return Err(format!("unexpected startup roots/list request: {message}"));
        }
        match message.get("id") {
            Some(id) if id == &json!(1) => {
                assert_eq!(message["result"]["serverInfo"]["name"], "mcphub");
                saw_initialize = true;
            }
            Some(id) if id == &json!(2) => {
                assert_eq!(message["result"]["tools"][0]["name"], "mcp");
                saw_tools_list = true;
            }
            _ => {
                return Err(format!(
                    "unexpected MCP message while waiting for startup responses: {message}"
                ));
            }
        }
    }

    Ok(())
}

fn run_roots_list_changed_session(
    serve: &mut ServeProcess,
    workspace_root: &std::path::Path,
) -> Result<(), String> {
    initialize_with_roots_capability(serve)?;
    serve.notify("notifications/initialized", &json!({}))?;
    serve.notify("notifications/roots/list_changed", &json!({}))?;

    let roots_request_id = respond_to_next_roots_list(serve, workspace_root)?;

    let status = serve.request(
        2,
        "tools/call",
        &json!({
            "name": "mcp",
            "arguments": {
                "op": "status"
            }
        }),
    )?;
    assert_eq!(status["id"], 2);
    assert_workspace_root(&status, workspace_root);
    assert!(roots_request_id.starts_with("mcphub-roots-"));
    Ok(())
}

fn run_roots_recoverable_read_error_session(
    serve: &mut ServeProcess,
    workspace_root: &std::path::Path,
) -> Result<(), String> {
    initialize_with_roots_capability(serve)?;
    serve.notify("notifications/initialized", &json!({}))?;
    serve.notify("notifications/roots/list_changed", &json!({}))?;

    let roots_list = serve.read()?;
    assert_eq!(roots_list["method"], "roots/list");
    let roots_request_id = roots_list["id"]
        .as_str()
        .ok_or_else(|| format!("missing roots/list request id: {roots_list}"))?
        .to_string();

    serve.send_raw_content_length_body(b"{")?;
    let parse_error = serve.read()?;
    assert_eq!(parse_error["id"], serde_json::Value::Null);
    assert_eq!(parse_error["error"]["code"], -32700);

    serve.send(&json!({
        "jsonrpc": "2.0",
        "id": roots_request_id,
        "result": {
            "roots": [{
                "uri": path_to_file_uri(workspace_root),
                "name": "workspace-root"
            }]
        }
    }))?;

    let status = serve.request(
        2,
        "tools/call",
        &json!({
            "name": "mcp",
            "arguments": {
                "op": "status"
            }
        }),
    )?;
    assert_eq!(status["id"], 2);
    assert_workspace_root(&status, workspace_root);
    Ok(())
}

fn run_roots_timeout_partial_frame_session(serve: &mut ServeProcess) -> Result<(), String> {
    initialize_with_roots_capability(serve)?;
    serve.notify("notifications/initialized", &json!({}))?;
    serve.notify("notifications/roots/list_changed", &json!({}))?;

    let roots_list = serve.read()?;
    assert_eq!(roots_list["method"], "roots/list");

    serve.send_with_body_pause(
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ping",
            "params": {}
        }),
        1,
        Duration::from_millis(2300),
    )?;

    let ping = serve.read()?;
    assert_eq!(ping["id"], 2);
    assert_eq!(ping["result"], json!({}));
    Ok(())
}

fn initialize_with_roots_capability(serve: &mut ServeProcess) -> Result<(), String> {
    let initialize = serve.request(
        1,
        "initialize",
        &json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {
                "roots": { "listChanged": true }
            }
        }),
    )?;
    assert_eq!(initialize["id"], 1);
    assert_eq!(initialize["result"]["serverInfo"]["name"], "mcphub");
    Ok(())
}

fn respond_to_next_roots_list(
    serve: &mut ServeProcess,
    workspace_root: &std::path::Path,
) -> Result<String, String> {
    let roots_list = serve.read()?;
    assert_eq!(roots_list["method"], "roots/list");
    let roots_request_id = roots_list["id"]
        .as_str()
        .ok_or_else(|| format!("missing roots/list request id: {roots_list}"))?
        .to_string();

    serve.send(&json!({
        "jsonrpc": "2.0",
        "id": roots_request_id,
        "result": {
            "roots": [{
                "uri": path_to_file_uri(workspace_root),
                "name": "workspace-root"
            }]
        }
    }))?;

    Ok(roots_request_id)
}

fn assert_workspace_root(status: &serde_json::Value, workspace_root: &std::path::Path) {
    assert_eq!(
        status["result"]["structuredContent"]["workspace"]["root"],
        workspace_root
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string()
    );
}

fn path_to_file_uri(path: &std::path::Path) -> String {
    format!("file://{}", path.canonicalize().unwrap().to_string_lossy())
}

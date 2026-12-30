use mcphub::domain::MCP_PROTOCOL_VERSION;
use serde_json::json;

#[path = "common/serve.rs"]
mod serve;
#[path = "common/stdio.rs"]
mod stdio;

use serve::{DaemonGuard, ServeProcess};
use stdio::compile_stdio_helper;

#[test]
fn serve_autostarts_daemon_and_calls_stdio_upstream() {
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

    let profile = format!("e2e-stdio-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);
    let mut serve =
        ServeProcess::spawn(&profile, &config_path, temp.path(), &run_dir, &config_home);
    let result = run_mcp_session(&mut serve);
    serve.kill_and_wait();

    result.unwrap();
}

fn run_mcp_session(serve: &mut ServeProcess) -> Result<(), String> {
    let initialize = serve.request(
        1,
        "initialize",
        &json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {}
        }),
    )?;
    assert_eq!(initialize["id"], 1);
    assert_eq!(initialize["result"]["serverInfo"]["name"], "mcphub");

    let tools_list = serve.request(2, "tools/list", &json!({}))?;
    assert_eq!(tools_list["id"], 2);
    assert_eq!(tools_list["result"]["tools"].as_array().unwrap().len(), 1);
    assert_eq!(tools_list["result"]["tools"][0]["name"], "mcp");
    assert!(
        tools_list["result"]["tools"][0]["inputSchema"]["properties"]["limit"]
            .get("maximum")
            .is_none()
    );

    let status = serve.request(
        3,
        "tools/call",
        &json!({
            "name": "mcp",
            "arguments": {
                "op": "status",
                "limit": 200
            }
        }),
    )?;
    assert_eq!(status["id"], 3);
    assert_eq!(status["result"]["isError"], false);

    let search = serve.request(
        4,
        "tools/call",
        &json!({
            "name": "mcp",
            "arguments": {
                "op": "search",
                "query": "echo",
                "force_refresh": true
            }
        }),
    )?;
    assert_eq!(search["id"], 4);
    assert_eq!(search["result"]["isError"], false);
    let tools = search["result"]["structuredContent"]["tools"]
        .as_array()
        .ok_or_else(|| format!("missing search tools: {search}"))?;
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["server"], "stdio_echo");
    assert_eq!(tools[0]["tool"], "echo");
    let schema_hash = tools[0]["schema_hash"]
        .as_str()
        .ok_or_else(|| format!("missing schema hash: {search}"))?;

    let call = serve.request(
        5,
        "tools/call",
        &json!({
            "name": "mcp",
            "arguments": {
                "op": "call",
                "server": "stdio_echo",
                "tool": "echo",
                "expected_schema_hash": schema_hash,
                "args": { "message": "hi" }
            }
        }),
    )?;
    assert_eq!(call["id"], 5);
    assert_eq!(call["result"]["isError"], false);
    assert_eq!(call["result"]["content"][0]["text"], "stdio-ok");

    Ok(())
}

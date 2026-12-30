use mcphub::domain::MCP_PROTOCOL_VERSION;
use serde_json::json;

#[path = "common/http.rs"]
mod http;
#[path = "common/serve.rs"]
mod serve;

use http::{ResponseMode, spawn_http_mcp_server};
use serve::{DaemonGuard, ServeProcess};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_autostarts_daemon_and_calls_http_upstream() {
    for mode in [ResponseMode::Json, ResponseMode::Sse] {
        let url = spawn_http_mcp_server(mode).await;
        let temp = tempfile::tempdir().unwrap();
        let run_dir = temp.path().join("run");
        let config_home = temp.path().join("config-home");
        std::fs::create_dir(&run_dir).unwrap();
        std::fs::create_dir(&config_home).unwrap();

        let config_path = temp.path().join("mcp.json");
        std::fs::write(
            &config_path,
            json!({
                "mcpServers": {
                    "echo": { "url": url }
                }
            })
            .to_string(),
        )
        .unwrap();

        let profile = format!("e2e-http-{}-{}", mode_name(mode), std::process::id());
        let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);
        let mut serve =
            ServeProcess::spawn(&profile, &config_path, temp.path(), &run_dir, &config_home);
        let result = run_mcp_session(&mut serve, mode);
        serve.kill_and_wait();

        result.unwrap();
    }
}

fn run_mcp_session(serve: &mut ServeProcess, mode: ResponseMode) -> Result<(), String> {
    let initialize = serve.request(
        1,
        "initialize",
        &json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {}
        }),
    )?;
    assert_eq!(initialize["id"], 1, "mode: {mode:?}");
    assert_eq!(
        initialize["result"]["serverInfo"]["name"], "mcphub",
        "mode: {mode:?}"
    );

    let search = serve.request(
        2,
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
    assert_eq!(search["id"], 2, "mode: {mode:?}");
    assert_eq!(search["result"]["isError"], false, "mode: {mode:?}");
    assert_eq!(
        search["result"]["structuredContent"]["partial"], false,
        "mode: {mode:?}; search: {search}"
    );
    let tools = search["result"]["structuredContent"]["tools"]
        .as_array()
        .ok_or_else(|| format!("missing search tools for mode {mode:?}: {search}"))?;
    assert_eq!(tools.len(), 1, "mode: {mode:?}");
    assert_eq!(tools[0]["server"], "echo", "mode: {mode:?}");
    assert_eq!(tools[0]["tool"], "echo", "mode: {mode:?}");
    let schema_hash = tools[0]["schema_hash"]
        .as_str()
        .ok_or_else(|| format!("missing schema hash for mode {mode:?}: {search}"))?;

    let call = serve.request(
        3,
        "tools/call",
        &json!({
            "name": "mcp",
            "arguments": {
                "op": "call",
                "server": "echo",
                "tool": "echo",
                "expected_schema_hash": schema_hash,
                "args": { "message": "hi" }
            }
        }),
    )?;
    assert_eq!(call["id"], 3, "mode: {mode:?}");
    assert_eq!(call["result"]["isError"], false, "mode: {mode:?}");
    assert_eq!(call["result"]["content"][0]["text"], "hi", "mode: {mode:?}");

    Ok(())
}

fn mode_name(mode: ResponseMode) -> &'static str {
    match mode {
        ResponseMode::Json => "json",
        ResponseMode::Sse => "sse",
    }
}

use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, timeout};

#[path = "common/cli.rs"]
mod cli;
#[path = "common/http.rs"]
mod http;
#[path = "common/serve.rs"]
mod serve;

use cli::run_json;
use http::{
    HttpRequestRecord, ResponseMode, spawn_delayed_http_mcp_server, spawn_http_mcp_server,
    spawn_recording_http_mcp_server, spawn_redirect_http_server,
};
use serve::{DaemonGuard, stop_daemon};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_then_call_streamable_http_servers() {
    for mode in [ResponseMode::Json, ResponseMode::Sse] {
        let url = spawn_http_mcp_server(mode).await;
        let (temp, run_dir, config_home, config_path, profile) =
            cli_fixture(&url, &json!({}), &format!("cli-http-{}", mode_name(mode)));
        let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

        let search = run_search(&profile, &config_path, temp.path(), &run_dir, &config_home).await;
        let schema_hash = assert_echo_tool(&search, mode);
        assert!(!schema_hash.is_empty());

        let call = run_call(&profile, &config_path, temp.path(), &run_dir, &config_home).await;
        assert_eq!(call["isError"], false, "mode: {mode:?}");
        assert_eq!(call["content"][0]["text"], "hi", "mode: {mode:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamable_http_sends_spec_headers_reuses_session_and_closes_with_delete() {
    let (url, mut records) = spawn_recording_http_mcp_server(ResponseMode::Json, true).await;
    let (temp, run_dir, config_home, config_path, profile) = cli_fixture(
        &url,
        &json!({
            "X-Test-Header": "configured-value"
        }),
        "cli-http-recording",
    );
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let search = run_search(&profile, &config_path, temp.path(), &run_dir, &config_home).await;
    let _schema_hash = assert_echo_tool(&search, ResponseMode::Json);
    let call = run_call(&profile, &config_path, temp.path(), &run_dir, &config_home).await;
    assert_eq!(call["isError"], false);

    stop_daemon(&profile, &run_dir, &config_home);
    let records = collect_records(&mut records, 8).await;
    let initialize = records
        .iter()
        .find(|record| body_method(record) == Some("initialize"))
        .expect("missing initialize request");
    assert_eq!(initialize.method, "POST");
    assert_eq!(initialize.path, "/mcp");
    assert_eq!(initialize.headers["content-type"], "application/json");
    assert_eq!(
        initialize.headers["accept"],
        "application/json, text/event-stream"
    );
    assert_eq!(
        initialize.headers["mcp-protocol-version"],
        mcphub::domain::MCP_PROTOCOL_VERSION
    );
    assert_eq!(initialize.headers["x-test-header"], "configured-value");
    assert!(!initialize.headers.contains_key("mcp-session-id"));

    for method in ["notifications/initialized", "tools/list", "tools/call"] {
        let record = records
            .iter()
            .find(|record| body_method(record) == Some(method))
            .unwrap_or_else(|| panic!("missing {method} request"));
        assert_eq!(record.headers["mcp-session-id"], "test-session");
        assert_eq!(record.headers["x-test-header"], "configured-value");
    }

    let roots_response = records
        .iter()
        .find(|record| body_id(record) == Some("roots-1"))
        .expect("missing roots/list response");
    assert!(
        roots_response
            .body
            .as_ref()
            .unwrap()
            .get("result")
            .is_some()
    );
    let ping_response = records
        .iter()
        .find(|record| body_id(record) == Some("ping-1"))
        .expect("missing ping response");
    assert!(ping_response.body.as_ref().unwrap().get("result").is_some());

    let delete = records
        .iter()
        .find(|record| record.method == "DELETE")
        .expect("missing close DELETE");
    assert_eq!(delete.headers["mcp-session-id"], "test-session");
    assert_eq!(
        delete.headers["mcp-protocol-version"],
        mcphub::domain::MCP_PROTOCOL_VERSION
    );
    assert_eq!(delete.headers["x-test-header"], "configured-value");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refreshes_selected_http_servers_in_parallel() {
    let urls = [
        spawn_delayed_http_mcp_server(ResponseMode::Json, Duration::from_millis(250)).await,
        spawn_delayed_http_mcp_server(ResponseMode::Json, Duration::from_millis(250)).await,
        spawn_delayed_http_mcp_server(ResponseMode::Json, Duration::from_millis(250)).await,
        spawn_delayed_http_mcp_server(ResponseMode::Json, Duration::from_millis(250)).await,
    ];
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
                "echo0": { "url": urls[0] },
                "echo1": { "url": urls[1] },
                "echo2": { "url": urls[2] },
                "echo3": { "url": urls[3] }
            }
        })
        .to_string(),
    )
    .unwrap();
    let profile = format!("cli-http-refresh-parallel-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let started = Instant::now();
    let refresh = run_refresh(&profile, &config_path, temp.path(), &run_dir, &config_home).await;
    let elapsed = started.elapsed();

    assert_eq!(refresh["isError"], false);
    assert_eq!(refresh["structuredContent"]["partial"], false);
    assert_eq!(
        refresh["structuredContent"]["refreshed_servers"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    assert!(
        elapsed < Duration::from_millis(1200),
        "expected bounded parallel refresh, got {:?}",
        elapsed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamable_http_does_not_follow_redirects() {
    let (url, mut records) = spawn_redirect_http_server().await;
    let (temp, run_dir, config_home, config_path, profile) =
        cli_fixture(&url, &json!({}), "cli-http-redirect");
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let search = run_search(&profile, &config_path, temp.path(), &run_dir, &config_home).await;

    assert_eq!(search["isError"], false);
    assert_eq!(search["structuredContent"]["partial"], true);
    assert_eq!(
        search["structuredContent"]["searched_servers"],
        json!(["echo"])
    );
    assert_eq!(search["structuredContent"]["omitted_servers"], json!([]));
    let diagnostics = search["_meta"]["mcphub"]["diagnostics"]
        .as_array()
        .expect("diagnostics array");
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic["code"] == "http_error")
    );
    let records = collect_records(&mut records, 2).await;
    assert_eq!(records.len(), 1);
    assert_eq!(body_method(&records[0]), Some("initialize"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_retains_cached_tools_when_one_http_server_is_offline() {
    let good_url = spawn_http_mcp_server(ResponseMode::Json).await;
    let (bad_url, mut bad_records) = spawn_redirect_http_server().await;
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
                "good": { "url": good_url },
                "bad": { "url": bad_url }
            }
        })
        .to_string(),
    )
    .unwrap();
    let profile = format!("cli-http-partial-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let search = run_search(&profile, &config_path, temp.path(), &run_dir, &config_home).await;

    assert_eq!(search["isError"], false);
    assert_eq!(search["structuredContent"]["partial"], true);
    let searched_servers = search["structuredContent"]["searched_servers"]
        .as_array()
        .expect("searched_servers array");
    assert!(searched_servers.iter().any(|server| server == "good"));
    assert!(searched_servers.iter().any(|server| server == "bad"));
    assert_eq!(search["structuredContent"]["omitted_servers"], json!([]));
    let tools = search["structuredContent"]["tools"]
        .as_array()
        .expect("tools array");
    assert!(
        tools
            .iter()
            .any(|tool| tool["server"] == "good" && tool["tool"] == "echo")
    );
    let diagnostics = search["_meta"]["mcphub"]["diagnostics"]
        .as_array()
        .expect("diagnostics array");
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic["code"] == "http_error")
    );
    assert!(diagnostics.iter().any(|diagnostic| {
        diagnostic["message"]
            .as_str()
            .is_some_and(|message| message.contains("partial search"))
    }));
    let records = collect_records(&mut bad_records, 2).await;
    assert_eq!(records.len(), 1);
    assert_eq!(body_method(&records[0]), Some("initialize"));
}

async fn run_search(
    profile: &str,
    config_path: &std::path::Path,
    cwd: &std::path::Path,
    run_dir: &std::path::Path,
    config_home: &std::path::Path,
) -> Value {
    let args = vec![
        "search".to_string(),
        "echo".to_string(),
        "--profile".to_string(),
        profile.to_string(),
        "--config".to_string(),
        config_path.to_string_lossy().to_string(),
        "--cwd".to_string(),
        cwd.to_string_lossy().to_string(),
        "--refresh".to_string(),
    ];
    let cwd = cwd.to_path_buf();
    let run_dir = run_dir.to_path_buf();
    let config_home = config_home.to_path_buf();
    tokio::task::spawn_blocking(move || run_json(&args, &cwd, &run_dir, &config_home))
        .await
        .unwrap()
        .unwrap()
}

async fn run_refresh(
    profile: &str,
    config_path: &std::path::Path,
    cwd: &std::path::Path,
    run_dir: &std::path::Path,
    config_home: &std::path::Path,
) -> Value {
    let args = vec![
        "refresh".to_string(),
        "--profile".to_string(),
        profile.to_string(),
        "--config".to_string(),
        config_path.to_string_lossy().to_string(),
        "--cwd".to_string(),
        cwd.to_string_lossy().to_string(),
    ];
    let cwd = cwd.to_path_buf();
    let run_dir = run_dir.to_path_buf();
    let config_home = config_home.to_path_buf();
    tokio::task::spawn_blocking(move || run_json(&args, &cwd, &run_dir, &config_home))
        .await
        .unwrap()
        .unwrap()
}

async fn run_call(
    profile: &str,
    config_path: &std::path::Path,
    cwd: &std::path::Path,
    run_dir: &std::path::Path,
    config_home: &std::path::Path,
) -> Value {
    let args = vec![
        "call".to_string(),
        "echo".to_string(),
        "echo".to_string(),
        "--json".to_string(),
        r#"{"message":"hi"}"#.to_string(),
        "--profile".to_string(),
        profile.to_string(),
        "--config".to_string(),
        config_path.to_string_lossy().to_string(),
        "--cwd".to_string(),
        cwd.to_string_lossy().to_string(),
    ];
    let cwd = cwd.to_path_buf();
    let run_dir = run_dir.to_path_buf();
    let config_home = config_home.to_path_buf();
    tokio::task::spawn_blocking(move || run_json(&args, &cwd, &run_dir, &config_home))
        .await
        .unwrap()
        .unwrap()
}

fn cli_fixture(
    url: &str,
    headers: &Value,
    profile_prefix: &str,
) -> (
    tempfile::TempDir,
    std::path::PathBuf,
    std::path::PathBuf,
    std::path::PathBuf,
    String,
) {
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
                "echo": { "url": url, "headers": headers }
            }
        })
        .to_string(),
    )
    .unwrap();
    let profile = format!("{}-{}", profile_prefix, std::process::id());
    (temp, run_dir, config_home, config_path, profile)
}

fn assert_echo_tool(search: &Value, mode: ResponseMode) -> String {
    assert_eq!(search["isError"], false, "mode: {mode:?}");
    assert_eq!(
        search["structuredContent"]["partial"], false,
        "mode: {mode:?}"
    );
    let tools = search["structuredContent"]["tools"]
        .as_array()
        .unwrap_or_else(|| panic!("missing tools array for mode {mode:?}"));
    assert_eq!(tools.len(), 1, "mode: {mode:?}");
    assert_eq!(tools[0]["server"], "echo", "mode: {mode:?}");
    assert_eq!(tools[0]["tool"], "echo", "mode: {mode:?}");
    let Some(schema_hash) = tools[0]["schema_hash"].as_str() else {
        panic!("missing schema hash for mode {mode:?}");
    };
    schema_hash.to_string()
}

async fn collect_records(
    records: &mut mpsc::UnboundedReceiver<HttpRequestRecord>,
    expected: usize,
) -> Vec<HttpRequestRecord> {
    let mut collected = Vec::new();
    for _ in 0..expected {
        match timeout(Duration::from_millis(200), records.recv()).await {
            Ok(Some(record)) => collected.push(record),
            _ => break,
        }
    }
    collected
}

fn body_method(record: &HttpRequestRecord) -> Option<&str> {
    record.body.as_ref()?.get("method").and_then(Value::as_str)
}

fn body_id(record: &HttpRequestRecord) -> Option<&str> {
    record.body.as_ref()?.get("id").and_then(Value::as_str)
}

fn mode_name(mode: ResponseMode) -> &'static str {
    match mode {
        ResponseMode::Json => "json",
        ResponseMode::Sse => "sse",
    }
}

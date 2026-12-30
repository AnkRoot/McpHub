use serde_json::json;

#[path = "common/cli.rs"]
mod cli;
#[path = "common/serve.rs"]
mod serve;
#[path = "common/stdio.rs"]
mod stdio;

use cli::run_json;
use serve::DaemonGuard;
use stdio::{compile_oversized_call_stdio_helper, compile_stdio_helper};

#[test]
fn search_then_call_stdio_server() {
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

    let profile = format!("cli-stdio-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let search = run_json(
        &[
            "search".to_string(),
            "echo".to_string(),
            "--profile".to_string(),
            profile.clone(),
            "--config".to_string(),
            config_path.to_string_lossy().to_string(),
            "--cwd".to_string(),
            temp.path().to_string_lossy().to_string(),
            "--refresh".to_string(),
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();

    assert_eq!(search["isError"], false);
    assert_eq!(search["structuredContent"]["partial"], false);
    let tools = search["structuredContent"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["server"], "stdio_echo");
    assert_eq!(tools[0]["tool"], "echo");
    assert!(tools[0]["schema_hash"].is_string());

    let call = run_json(
        &[
            "call".to_string(),
            "stdio_echo".to_string(),
            "echo".to_string(),
            "--json".to_string(),
            r#"{"message":"hi"}"#.to_string(),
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

    assert_eq!(call["isError"], false);
    assert_eq!(call["content"][0]["text"], "stdio-ok");
}

#[test]
fn oversized_stdio_tool_response_returns_inline_error_without_result_store() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();

    let helper = compile_oversized_call_stdio_helper(temp.path());
    let config_path = temp.path().join("mcp.json");
    std::fs::write(
        &config_path,
        json!({
            "mcpServers": {
                "stdio_big": { "command": helper }
            }
        })
        .to_string(),
    )
    .unwrap();

    let profile = format!("cli-stdio-oversized-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let call = run_json(
        &[
            "call".to_string(),
            "stdio_big".to_string(),
            "echo".to_string(),
            "--json".to_string(),
            r#"{}"#.to_string(),
            "--profile".to_string(),
            profile,
            "--config".to_string(),
            config_path.to_string_lossy().to_string(),
            "--cwd".to_string(),
            temp.path().to_string_lossy().to_string(),
            "--inline-response-limit".to_string(),
            "512".to_string(),
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();

    assert_eq!(call["isError"], true);
    assert_eq!(
        call["structuredContent"]["error"]["code"],
        "oversized_response"
    );
    assert_eq!(
        call["structuredContent"]["error"],
        call["_meta"]["mcphub"]["error"]
    );
    let rendered = call.to_string();
    assert!(!rendered.contains("read_result"));
    assert!(!rendered.contains("result_id"));
}

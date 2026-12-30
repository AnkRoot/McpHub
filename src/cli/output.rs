use serde_json::{Value, json};

pub(super) fn print_human(value: &Value) {
    if let Some(lines) = status_human_lines(value) {
        for line in lines {
            println!("{line}");
        }
        return;
    }
    if let Some(content) = value.get("content").and_then(Value::as_array) {
        for item in content {
            if let Some(text) = item.get("text").and_then(Value::as_str) {
                println!("{text}");
            }
        }
    } else {
        println!(
            "{}",
            serde_json::to_string_pretty(value).unwrap_or_else(|_| json!(value).to_string())
        );
    }
}

fn status_human_lines(value: &Value) -> Option<Vec<String>> {
    let status = value.get("structuredContent")?;
    let servers = status.get("servers").and_then(Value::as_array)?;
    let profile = status
        .get("profile")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let workspace = status
        .get("workspace")
        .and_then(|workspace| workspace.get("root"))
        .and_then(Value::as_str)
        .unwrap_or("no workspace");
    let daemon = status.get("daemon").and_then(Value::as_object);
    let idle_ttl_secs = daemon
        .and_then(|daemon| daemon.get("idle_ttl_secs"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let max_open_runtimes = daemon
        .and_then(|daemon| daemon.get("max_open_runtimes"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let valid_servers = servers
        .iter()
        .filter(|server| server.get("config_state").and_then(Value::as_str) == Some("valid"))
        .count();
    let runtimes = status
        .get("runtimes")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let cache_entries = status
        .get("cache")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let summary = status.get("summary").and_then(Value::as_object);
    let summary_u64 = |name: &str| {
        summary
            .and_then(|summary| summary.get(name))
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };
    let resources = status.get("resources").and_then(Value::as_object);
    let resource_state = resources
        .and_then(|resources| resources.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("unavailable");
    let resource_rss = resources
        .and_then(|resources| resources.get("process_group_rss_bytes"))
        .and_then(Value::as_u64)
        .map_or_else(|| "unknown".to_string(), |bytes| bytes.to_string());
    let resource_available = resources
        .and_then(|resources| resources.get("device_available_bytes"))
        .and_then(Value::as_u64)
        .map_or_else(|| "unknown".to_string(), |bytes| bytes.to_string());
    let resource_processes = resources
        .and_then(|resources| resources.get("tracked_processes"))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let mut lines = vec![
        format!("profile: {profile}"),
        format!("workspace: {workspace}"),
        format!(
            "daemon: idle_ttl={}s max_open_runtimes={max_open_runtimes}",
            idle_ttl_secs
        ),
        format!(
            "servers: {} total, {valid_servers} valid, {} invalid",
            servers.len(),
            servers.len().saturating_sub(valid_servers)
        ),
        format!(
            "server states: connected={} cached={} failed={} needs-auth={} disabled={} not-connected={} tools={}",
            summary_u64("connected_count"),
            summary_u64("cached_count"),
            summary_u64("failed_count"),
            summary_u64("needs_auth_count"),
            summary_u64("disabled_count"),
            summary_u64("not_connected_count"),
            summary_u64("tool_count"),
        ),
        format!(
            "resources: state={resource_state} rss_bytes={resource_rss} available_bytes={resource_available} tracked_processes={resource_processes}"
        ),
    ];

    for server in servers {
        lines.push(status_server_line(server));
    }

    lines.push(format!("runtimes: {runtimes}"));
    if let Some(runtimes) = status.get("runtimes").and_then(Value::as_array) {
        for runtime in runtimes {
            lines.push(status_runtime_line(runtime));
        }
    }

    lines.push(format!("cache entries: {cache_entries}"));
    if let Some(cache_entries) = status.get("cache").and_then(Value::as_array) {
        for cache in cache_entries {
            lines.push(status_cache_line(cache));
        }
    }

    Some(lines)
}

fn status_server_line(server: &Value) -> String {
    let id = server
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let transport = server
        .get("transport")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let config_state = server
        .get("config_state")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let metadata_state = server
        .get("metadata_state")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let runtime_state = server
        .get("runtime_state")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let status = server
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");

    let mut details = vec![
        format!("config={config_state}"),
        format!("metadata={metadata_state}"),
        format!("runtime={runtime_state}"),
        format!("status={status}"),
    ];
    if let Some(tool_count) = server.get("tool_count").and_then(Value::as_u64) {
        details.push(format!("tools={tool_count}"));
    }
    if let Some(last_error) = server.get("last_error").and_then(Value::as_str) {
        details.push(format!("last_error={last_error}"));
    }

    format!("- {id} [{transport}] {}", details.join(" "))
}

fn status_runtime_line(runtime: &Value) -> String {
    let server = runtime
        .get("server")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let isolation_scope = runtime
        .get("isolation_scope")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let state = runtime
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let mut details = vec![format!("state={state}")];

    if let Some(reason) = runtime.get("reason").and_then(Value::as_str) {
        details.push(format!("reason={reason}"));
    }
    if let Some(state_age_ms) = runtime.get("state_age_ms").and_then(Value::as_u64) {
        details.push(format!("state_age={state_age_ms}ms"));
    }
    details.push(format!(
        "in_flight={}",
        runtime
            .get("in_flight")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    ));
    details.push(format!(
        "idle_for={}ms",
        runtime
            .get("idle_for_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    ));

    format!(
        "- runtime {server} [{isolation_scope}] {}",
        details.join(" ")
    )
}

fn status_cache_line(cache: &Value) -> String {
    let server = cache
        .get("server")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let workspace_id = cache
        .get("workspace_id")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let state = cache
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let tool_count = cache.get("tool_count").and_then(Value::as_u64).unwrap_or(0);
    let stale = cache.get("stale").and_then(Value::as_bool).unwrap_or(false);

    let mut details = vec![
        format!("state={state}"),
        format!("tool_count={tool_count}"),
        format!("stale={stale}"),
    ];
    if let Some(last_error) = cache.get("last_error").and_then(Value::as_str) {
        details.push(format!("last_error={last_error}"));
    }

    format!("- cache {server} [{workspace_id}] {}", details.join(" "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn status_human_lines_include_daemon_runtime_age_and_cache_staleness() {
        let value = json!({
            "structuredContent": {
                "profile": "profile-1",
                "workspace": {"root": "/tmp/workspace"},
                "daemon": {"idle_ttl_secs": 600, "max_open_runtimes": 16},
                "summary": {
                    "server_count": 1,
                    "connected_count": 0,
                    "cached_count": 0,
                    "failed_count": 0,
                    "needs_auth_count": 0,
                    "disabled_count": 0,
                    "not_connected_count": 1,
                    "tool_count": 1
                },
                "servers": [{
                    "id": "docs",
                    "status": "not-connected",
                    "transport": "stdio",
                    "config_state": "valid",
                    "metadata_state": "fresh",
                    "runtime_state": "retiring",
                    "source_path": "/tmp/mcp.json",
                    "tool_count": 1
                }],
                "runtimes": [{
                    "server": "docs",
                    "isolation_scope": "workspace:repo",
                    "state": "retiring",
                    "reason": "non_reusable_failure",
                    "state_age_ms": 5000,
                    "in_flight": 0,
                    "idle_for_ms": 120
                }],
                "cache": [{
                    "server": "docs",
                    "workspace_id": "workspace",
                    "state": "fresh",
                    "fetched_at": 123,
                    "tool_count": 1,
                    "stale": true,
                    "last_error": null
                }]
            }
        });

        let lines = status_human_lines(&value).expect("status lines");
        let joined = lines.join("\n");

        assert!(joined.contains("daemon: idle_ttl=600s max_open_runtimes=16"));
        assert!(joined.contains("server states: connected=0 cached=0 failed=0 needs-auth=0 disabled=0 not-connected=1 tools=1"));
        assert!(joined.contains("- docs [stdio] config=valid metadata=fresh runtime=retiring status=not-connected tools=1"));
        assert!(joined.contains("- runtime docs [workspace:repo] state=retiring reason=non_reusable_failure state_age=5000ms in_flight=0 idle_for=120ms"));
        assert!(joined.contains("- cache docs [workspace] state=fresh tool_count=1 stale=true"));
    }
}

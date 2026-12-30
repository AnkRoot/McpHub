use std::path::Path;

use serde_json::Value;

use super::ServerConfig;
use super::transport::decide_transport;
use super::types::ConfigServerEntry;
use crate::domain::{
    DIAGNOSTIC_CODE_SERVER_DISABLED, Diagnostic, ErrorCode, McpHubError, ServerId,
};

mod fields;

use fields::{
    optional_string, optional_transport, reject_unsupported_fields, string_array, string_map,
};

type JsonObject = serde_json::Map<String, Value>;

pub(super) fn parse_config_source(
    source_path: &Path,
    json_value: &Value,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<Vec<ConfigServerEntry>, McpHubError> {
    let servers_object = mcp_servers_object(source_path, json_value)?;
    let config_dir = source_path
        .parent()
        .unwrap_or_else(|| Path::new("/"))
        .to_path_buf();

    let mut parsed = Vec::new();
    for (server_id, entry) in servers_object {
        if let Some(server) = parse_server_entry(
            server_id,
            entry,
            source_path,
            &config_dir,
            parsed.len() + 1,
            diagnostics,
        ) {
            parsed.push(server);
        }
    }

    Ok(parsed)
}

fn mcp_servers_object<'a>(
    source_path: &Path,
    json_value: &'a Value,
) -> Result<&'a JsonObject, McpHubError> {
    let Some(root) = json_value.as_object() else {
        return Err(McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!("config must be a JSON object: {}", source_path.display()),
        ));
    };
    let Some(servers_value) = root.get("mcpServers") else {
        return Err(McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!(
                "config missing top-level mcpServers: {}",
                source_path.display()
            ),
        ));
    };
    servers_value.as_object().ok_or_else(|| {
        McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!("mcpServers must be an object: {}", source_path.display()),
        )
    })
}

fn parse_server_entry(
    server_id: &str,
    entry: &Value,
    source_path: &Path,
    config_dir: &Path,
    order: usize,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ConfigServerEntry> {
    let id = parse_server_id(server_id, source_path, diagnostics)?;
    let server = parse_valid_server_entry(
        id.clone(),
        server_id,
        entry,
        source_path,
        config_dir,
        order,
        diagnostics,
    );
    Some(ConfigServerEntry { id, server })
}

fn parse_valid_server_entry(
    id: ServerId,
    server_id: &str,
    entry: &Value,
    source_path: &Path,
    config_dir: &Path,
    order: usize,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ServerConfig> {
    let object = server_object(server_id, entry, source_path, diagnostics)?;
    if disabled_server_is_reported(server_id, source_path, object, diagnostics)? {
        return None;
    }

    let unsupported_fields = reject_unsupported_fields(server_id, source_path, object, diagnostics);
    let fields = read_server_fields(server_id, source_path, object, diagnostics)?;
    let transport = decide_server_transport(server_id, source_path, &fields, diagnostics)?;
    if unsupported_fields {
        return None;
    }

    Some(ServerConfig {
        id,
        transport,
        command: fields.command,
        args: fields.args,
        env: fields.env,
        cwd: fields.cwd,
        url: fields.url,
        headers: fields.headers,
        source_path: source_path.to_path_buf(),
        config_dir: config_dir.to_path_buf(),
        order,
    })
}

fn parse_server_id(
    server_id: &str,
    source_path: &Path,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ServerId> {
    if let Ok(id) = ServerId::new(server_id.to_string()) {
        return Some(id);
    }
    diagnostics.push(
        Diagnostic::config_invalid(
            ErrorCode::InvalidServerId.as_str(),
            format!(
                "invalid server id `{server_id}` in {}",
                source_path.display()
            ),
        )
        .server(server_id)
        .path(source_path.to_string_lossy()),
    );
    None
}

fn server_object<'a>(
    server_id: &str,
    entry: &'a Value,
    source_path: &Path,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<&'a JsonObject> {
    if let Some(object) = entry.as_object() {
        return Some(object);
    }
    diagnostics.push(
        Diagnostic::config_invalid(
            ErrorCode::InvalidConfigShape.as_str(),
            format!("server `{server_id}` must be an object"),
        )
        .server(server_id)
        .path(source_path.to_string_lossy()),
    );
    None
}

fn disabled_server_is_reported(
    server_id: &str,
    source_path: &Path,
    object: &JsonObject,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<bool> {
    match object.get("disabled") {
        Some(Value::Bool(true)) => {
            diagnostics.push(
                Diagnostic::config_invalid(
                    DIAGNOSTIC_CODE_SERVER_DISABLED,
                    format!("server `{server_id}` is disabled"),
                )
                .server(server_id)
                .path(source_path.to_string_lossy()),
            );
            Some(true)
        }
        Some(Value::Bool(false)) | None => Some(false),
        Some(_) => {
            diagnostics.push(
                Diagnostic::config_invalid(
                    ErrorCode::InvalidConfigShape.as_str(),
                    format!("field `disabled` for server `{server_id}` must be a boolean"),
                )
                .server(server_id)
                .path(source_path.to_string_lossy()),
            );
            None
        }
    }
}

struct ParsedServerFields {
    command: Option<String>,
    url: Option<String>,
    args: Vec<String>,
    env: std::collections::BTreeMap<String, String>,
    headers: std::collections::BTreeMap<String, String>,
    cwd: Option<String>,
    transport: Option<String>,
}

fn read_server_fields(
    server_id: &str,
    source_path: &Path,
    object: &JsonObject,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ParsedServerFields> {
    let mut server_invalid = false;
    let command = optional_string(
        object,
        "command",
        server_id,
        source_path,
        diagnostics,
        &mut server_invalid,
    );
    let url = optional_string(
        object,
        "url",
        server_id,
        source_path,
        diagnostics,
        &mut server_invalid,
    );
    let args = string_array(
        object,
        "args",
        server_id,
        source_path,
        diagnostics,
        &mut server_invalid,
    )
    .unwrap_or_default();
    let env = string_map(
        object,
        "env",
        server_id,
        source_path,
        diagnostics,
        &mut server_invalid,
    )
    .unwrap_or_default();
    let headers = string_map(
        object,
        "headers",
        server_id,
        source_path,
        diagnostics,
        &mut server_invalid,
    )
    .unwrap_or_default();
    let cwd = optional_string(
        object,
        "cwd",
        server_id,
        source_path,
        diagnostics,
        &mut server_invalid,
    );
    let transport = optional_transport(
        object,
        server_id,
        source_path,
        diagnostics,
        &mut server_invalid,
    );

    (!server_invalid).then_some(ParsedServerFields {
        command,
        url,
        args,
        env,
        headers,
        cwd,
        transport,
    })
}

fn decide_server_transport(
    server_id: &str,
    source_path: &Path,
    fields: &ParsedServerFields,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<super::TransportKind> {
    match decide_transport(
        fields.command.as_deref(),
        fields.url.as_deref(),
        fields.transport.as_deref(),
    ) {
        Ok(kind) => Some(kind),
        Err((code, message)) => {
            diagnostics.push(
                Diagnostic::config_invalid(code, message)
                    .server(server_id)
                    .path(source_path.to_string_lossy()),
            );
            None
        }
    }
}

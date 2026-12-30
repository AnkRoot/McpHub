use serde_json::{Value, json};

use crate::config::EffectiveServerConfig;
use crate::domain::{MCP_PROTOCOL_VERSION, truncate_chars};
use crate::file_uri::path_to_file_uri;

const MAX_JSONRPC_ERROR_MESSAGE_CHARS: usize = 512;

pub(super) fn initialize_params(effective: &EffectiveServerConfig) -> Value {
    let roots = roots_payload(effective);
    let capabilities = if roots.is_empty() {
        json!({})
    } else {
        json!({ "roots": { "listChanged": false } })
    };
    json!({
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "capabilities": capabilities,
        "clientInfo": {
            "name": "mcphub",
            "version": env!("CARGO_PKG_VERSION")
        }
    })
}

pub(super) fn roots_payload(effective: &EffectiveServerConfig) -> Vec<Value> {
    effective
        .workspace_root
        .as_ref()
        .map(|root| {
            vec![json!({
                "uri": path_to_file_uri(root),
                "name": root.file_name().and_then(|name| name.to_str()).unwrap_or("workspace"),
            })]
        })
        .unwrap_or_default()
}

pub(super) fn upstream_request_response(
    effective: &EffectiveServerConfig,
    request_id: &Value,
    message: &Value,
) -> Value {
    let method = message
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    match method {
        "roots/list" => json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": { "roots": roots_payload(effective) },
        }),
        "ping" => json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {},
        }),
        _ => json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {
                "code": -32601,
                "message": format!("unsupported upstream request method: {method}"),
            },
        }),
    }
}

pub(super) fn jsonrpc_error_summary(error: &Value) -> String {
    let code = error
        .get("code")
        .map_or_else(|| "unknown".to_string(), Value::to_string);
    let message = error.get("message").and_then(Value::as_str).map_or_else(
        || "upstream returned JSON-RPC error".to_string(),
        |message| truncate_chars(message, MAX_JSONRPC_ERROR_MESSAGE_CHARS),
    );
    let data_suffix = if error.get("data").is_some() {
        "; data omitted"
    } else {
        ""
    };
    format!("code={code}, message={message}{data_suffix}")
}

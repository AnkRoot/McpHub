use serde::Serialize;
use serde_json::{Value, json};

use crate::domain::{
    CallToolResult, DIAGNOSTIC_CODE_DIAGNOSTICS_TRUNCATED, Diagnostic, ErrorCode, McpHubError,
    truncate_chars,
};

const MAX_SUCCESS_DIAGNOSTICS: usize = 64;
const MAX_DIAGNOSTIC_FIELD_CHARS: usize = 512;
const MAX_ERROR_FIELD_CHARS: usize = 4096;

const MCP_TOOL_DESCRIPTION: &str = "Single McpHub dispatch tool. op=status inspects McpHub local config/cache/runtime state and does not call upstream tools. op=search discovers Tool Cards and may refresh upstream tool metadata with list-tools, but never executes an upstream tool. op=refresh forces metadata refresh/list-tools for selected upstream servers. op=call executes the named upstream MCP tool with args and can have whatever effects that upstream tool performs; use call only after search and expected_schema_hash validation.";

pub fn mcp_tool_definition() -> Value {
    json!({
        "name": "mcp",
        "description": MCP_TOOL_DESCRIPTION,
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "op": { "type": "string", "enum": ["search", "call", "status", "refresh"] },
                "query": { "type": "string" },
                "server": { "type": "string" },
                "tool": { "type": "string" },
                "expected_schema_hash": { "type": "string" },
                "args": { "type": "object" },
                "cwd": { "type": "string" },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Optional result limit. Applies to search; McpHub enforces the session search limit at runtime. Other operations may ignore it."
                },
                "force_refresh": { "type": "boolean" }
            },
            "required": ["op"]
        }
    })
}

fn generated_success(
    summary: impl Into<String>,
    structured_content: Value,
    diagnostics: Vec<Diagnostic>,
) -> Value {
    let diagnostics = sanitize_diagnostics(diagnostics);
    CallToolResult::success(summary, structured_content, &diagnostics).into_value()
}

pub fn generated_success_bounded(
    summary: impl Into<String>,
    structured_content: Value,
    diagnostics: Vec<Diagnostic>,
    byte_limit: usize,
) -> Value {
    let value = generated_success(summary, structured_content, diagnostics);
    if value_fits_limit(&value, byte_limit) {
        return value;
    }

    let error = McpHubError::oversized(
        ErrorCode::OversizedResponse,
        format!("generated McpHub response exceeds inline limit {byte_limit} bytes"),
    )
    .phase("render")
    .retryable(false);
    let error_value = generated_error(&error);
    if value_fits_limit(&error_value, byte_limit) {
        return error_value;
    }

    compact_oversized_error(byte_limit)
}

pub fn generated_success_bounded_typed<T>(
    summary: impl Into<String>,
    structured_content: &T,
    diagnostics: Vec<Diagnostic>,
    byte_limit: usize,
) -> Value
where
    T: Serialize,
{
    match serde_json::to_value(structured_content) {
        Ok(structured_content) => {
            generated_success_bounded(summary, structured_content, diagnostics, byte_limit)
        }
        Err(err) => generated_error_bounded(
            McpHubError::daemon(
                ErrorCode::DaemonUnavailable,
                format!("failed to serialize generated McpHub response: {err}"),
            )
            .phase("render"),
            byte_limit,
        ),
    }
}

fn generated_error(error: &McpHubError) -> Value {
    CallToolResult::error(error).into_value()
}

pub fn generated_error_bounded(error: McpHubError, byte_limit: usize) -> Value {
    let field_limit = bounded_error_field_chars(byte_limit);
    let error = if error_field_bytes(&error) > field_limit {
        truncate_error(error, field_limit)
    } else {
        error
    };

    let value = generated_error(&error);
    if value_fits_limit(&value, byte_limit) {
        return value;
    }

    let compact_error = truncate_error(error, 160);
    let compact_value = generated_error(&compact_error);
    if value_fits_limit(&compact_value, byte_limit) {
        return compact_value;
    }

    compact_oversized_error(byte_limit)
}

fn value_fits_limit(value: &Value, byte_limit: usize) -> bool {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len() <= byte_limit)
        .unwrap_or(false)
}

fn compact_oversized_error(byte_limit: usize) -> Value {
    let error = json!({
        "category": "oversized",
        "code": "oversized_response",
        "phase": "render",
        "retryable": false,
        "message": format!("response exceeded inline limit {byte_limit} bytes"),
    });
    json!({
        "content": [{"type": "text", "text": "response exceeded inline limit"}],
        "structuredContent": { "error": error },
        "isError": true,
        "_meta": { "mcphub": { "error": error } }
    })
}

fn sanitize_diagnostics(diagnostics: Vec<Diagnostic>) -> Vec<Diagnostic> {
    let original_len = diagnostics.len();
    let truncating = original_len > MAX_SUCCESS_DIAGNOSTICS;
    let retained_len = if truncating {
        MAX_SUCCESS_DIAGNOSTICS.saturating_sub(1)
    } else {
        MAX_SUCCESS_DIAGNOSTICS
    };
    let mut sanitized: Vec<_> = diagnostics
        .into_iter()
        .take(retained_len)
        .map(|mut diagnostic| {
            diagnostic.message = truncate_chars(&diagnostic.message, MAX_DIAGNOSTIC_FIELD_CHARS);
            diagnostic.server = diagnostic
                .server
                .map(|value| truncate_chars(&value, MAX_DIAGNOSTIC_FIELD_CHARS));
            diagnostic.path = diagnostic
                .path
                .map(|value| truncate_chars(&value, MAX_DIAGNOSTIC_FIELD_CHARS));
            diagnostic
        })
        .collect();

    if truncating {
        sanitized.push(Diagnostic::oversized(
            DIAGNOSTIC_CODE_DIAGNOSTICS_TRUNCATED,
            format!(
                "diagnostics truncated from {original_len} to {} entries (including truncation notice)",
                sanitized.len() + 1
            ),
        ));
    }

    sanitized
}

fn bounded_error_field_chars(byte_limit: usize) -> usize {
    (byte_limit / 8).clamp(160, MAX_ERROR_FIELD_CHARS)
}

fn error_field_bytes(error: &McpHubError) -> usize {
    let mut bytes = error.message.len();
    for value in [
        &error.phase,
        &error.server,
        &error.tool,
        &error.workspace,
        &error.recovery,
    ]
    .into_iter()
    .flatten()
    {
        bytes = bytes.saturating_add(value.len());
    }
    bytes
}

fn truncate_error(mut error: McpHubError, max_chars: usize) -> McpHubError {
    error.message = truncate_chars(&error.message, max_chars);
    error.phase = error
        .phase
        .take()
        .map(|value| truncate_chars(&value, max_chars));
    error.server = error
        .server
        .take()
        .map(|value| truncate_chars(&value, max_chars));
    error.tool = error
        .tool
        .take()
        .map(|value| truncate_chars(&value, max_chars));
    error.workspace = error
        .workspace
        .take()
        .map(|value| truncate_chars(&value, max_chars));
    error.recovery = error
        .recovery
        .take()
        .map(|value| truncate_chars(&value, max_chars));
    error
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_tool_definition_describes_operation_specific_effects_without_annotations() {
        let value = mcp_tool_definition();
        let description = value["description"].as_str().expect("description");

        assert_eq!(value["name"], "mcp");
        assert!(value.get("annotations").is_none());
        assert!(description.contains("op=status"));
        assert!(description.contains("does not call upstream tools"));
        assert!(description.contains("op=search"));
        assert!(description.contains("never executes an upstream tool"));
        assert!(description.contains("op=call"));
        assert!(description.contains("executes the named upstream MCP tool"));
    }

    #[test]
    fn mcp_tool_definition_exposes_no_result_store_operations() {
        let value = mcp_tool_definition();
        assert_eq!(
            value["inputSchema"]["properties"]["op"]["enum"],
            json!(["search", "call", "status", "refresh"])
        );
        assert!(!value.to_string().contains("read_result"));
        assert!(!value.to_string().contains("result_id"));
    }

    #[test]
    fn mcp_tool_definition_does_not_apply_search_limit_as_global_schema_maximum() {
        let value = mcp_tool_definition();
        let limit = &value["inputSchema"]["properties"]["limit"];

        assert_eq!(limit["type"], "integer");
        assert_eq!(limit["minimum"], 1);
        assert!(limit.get("maximum").is_none());
    }

    #[test]
    fn bounded_success_falls_back_to_oversized_error() {
        let value = generated_success_bounded(
            "too large",
            json!({ "payload": "x".repeat(2048) }),
            Vec::new(),
            512,
        );

        assert_eq!(value["isError"], true);
        assert_eq!(
            value["structuredContent"]["error"]["code"],
            "oversized_response"
        );
    }

    #[test]
    fn bounded_error_truncates_large_messages() {
        let value = generated_error_bounded(
            McpHubError::transport(ErrorCode::TransportUnknown, "x".repeat(128 * 1024)),
            16 * 1024,
        );

        let encoded = serde_json::to_vec(&value).unwrap();
        assert!(encoded.len() <= 16 * 1024);
        assert_eq!(value["isError"], true);
        assert_eq!(
            value["structuredContent"]["error"]["code"],
            "transport_unknown"
        );
        assert!(value["content"][0]["text"].as_str().unwrap().ends_with('…'));
    }

    #[test]
    fn typed_success_serialization_failure_returns_bounded_error() {
        struct FailingSerialize;

        impl Serialize for FailingSerialize {
            fn serialize<S>(&self, _: S) -> Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                Err(serde::ser::Error::custom("boom"))
            }
        }

        let value = generated_success_bounded_typed("ok", &FailingSerialize, Vec::new(), 1024);

        assert_eq!(value["isError"], true);
        assert_eq!(
            value["structuredContent"]["error"]["code"],
            "daemon_unavailable"
        );
        assert_eq!(value["structuredContent"]["error"]["phase"], "render");
        assert!(serde_json::to_vec(&value).unwrap().len() <= 1024);
    }

    #[test]
    fn success_diagnostics_limit_includes_truncation_notice() {
        let diagnostics = (0..100)
            .map(|index| Diagnostic::new("metadata", "metadata_unavailable", format!("d{index}")))
            .collect();

        let value = generated_success_bounded("ok", json!({}), diagnostics, 16 * 1024);

        let diagnostics = value["_meta"]["mcphub"]["diagnostics"].as_array().unwrap();
        assert_eq!(diagnostics.len(), MAX_SUCCESS_DIAGNOSTICS);
        let notice = diagnostics.last().unwrap();
        assert_eq!(notice["code"], "diagnostics_truncated");
        assert_eq!(
            notice["message"],
            "diagnostics truncated from 100 to 64 entries (including truncation notice)"
        );
    }

    #[test]
    fn compact_oversized_error_reuses_same_machine_error_object() {
        let value = generated_success_bounded(
            "too large",
            json!({ "payload": "x".repeat(4096) }),
            Vec::new(),
            crate::domain::MIN_INLINE_RESPONSE_LIMIT,
        );

        assert_eq!(value["isError"], true);
        assert_eq!(
            value["structuredContent"]["error"],
            value["_meta"]["mcphub"]["error"]
        );
        assert!(
            serde_json::to_vec(&value).unwrap().len() <= crate::domain::MIN_INLINE_RESPONSE_LIMIT
        );
    }
}

use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::{Diagnostic, ErrorCode, McpHubError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpOp {
    Search,
    Call,
    Status,
    Refresh,
    Unknown(String),
}

impl McpOp {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Search => "search",
            Self::Call => "call",
            Self::Status => "status",
            Self::Refresh => "refresh",
            Self::Unknown(value) => value.as_str(),
        }
    }

    pub fn is_retryable_after_daemon_error(&self) -> bool {
        matches!(self, Self::Search | Self::Status | Self::Refresh)
    }
}

impl Serialize for McpOp {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for McpOp {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Ok(match value.as_str() {
            "search" => Self::Search,
            "call" => Self::Call,
            "status" => Self::Status,
            "refresh" => Self::Refresh,
            _ => Self::Unknown(value),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpOpRequest {
    pub op: McpOp,
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub server: Option<String>,
    #[serde(default)]
    pub tool: Option<String>,
    #[serde(default)]
    pub expected_schema_hash: Option<String>,
    #[serde(default)]
    pub args: Option<Value>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub force_refresh: Option<bool>,
}

impl McpOpRequest {
    pub fn new(op: McpOp) -> Self {
        Self {
            op,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        }
    }

    pub fn from_value(value: Value) -> Result<Self, McpHubError> {
        let Some(arguments) = value.as_object() else {
            return Err(McpHubError::facade_argument(
                ErrorCode::InvalidArgsType,
                "mcp arguments must be an object",
            ));
        };
        if !arguments.contains_key("op") {
            return Err(McpHubError::facade_argument(
                ErrorCode::MissingRequiredField,
                "missing required field `op`",
            ));
        }
        reject_explicit_nulls(
            arguments,
            &[
                "op",
                "query",
                "server",
                "tool",
                "expected_schema_hash",
                "args",
                "cwd",
                "limit",
                "force_refresh",
            ],
        )?;
        if let Some(args) = arguments.get("args")
            && !args.is_object()
        {
            return Err(McpHubError::facade_argument(
                ErrorCode::InvalidArgsType,
                "field `args` must be a JSON object when present",
            ));
        }
        serde_json::from_value(value).map_err(|err| {
            McpHubError::facade_argument(
                ErrorCode::InvalidArgsType,
                format!("invalid mcp arguments: {err}"),
            )
        })
    }
}

fn reject_explicit_nulls(
    arguments: &Map<String, Value>,
    fields: &[&str],
) -> Result<(), McpHubError> {
    for field in fields {
        if arguments.get(*field).is_some_and(Value::is_null) {
            return Err(McpHubError::facade_argument(
                ErrorCode::InvalidArgsType,
                format!("field `{field}` must not be null"),
            ));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContentItem {
    #[serde(rename = "type")]
    pub kind: String,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallToolResult {
    pub content: Vec<ContentItem>,
    #[serde(rename = "structuredContent", skip_serializing_if = "Option::is_none")]
    pub structured_content: Option<Value>,
    #[serde(rename = "isError", skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    #[serde(rename = "_meta", skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

impl CallToolResult {
    pub fn success(
        summary: impl Into<String>,
        structured_content: Value,
        diagnostics: &[Diagnostic],
    ) -> Self {
        let mut meta = Map::new();
        let mut mcphub_meta = Map::new();
        mcphub_meta.insert("trace_id".to_string(), json!(next_trace_id()));
        mcphub_meta.insert("diagnostics".to_string(), json!(diagnostics));
        if let Some(partial_result) = partial_result_meta(&structured_content) {
            mcphub_meta.insert("partial_result".to_string(), partial_result);
        }
        meta.insert("mcphub".to_string(), Value::Object(mcphub_meta));
        Self {
            content: vec![ContentItem {
                kind: "text".to_string(),
                text: summary.into(),
            }],
            structured_content: Some(structured_content),
            is_error: Some(false),
            meta: Some(Value::Object(meta)),
        }
    }

    pub fn error(error: &McpHubError) -> Self {
        let error_value = serde_json::to_value(error).unwrap_or_else(|_| {
            json!({
                "category": "daemon",
                "code": "serialization_failed",
                "message": "failed to serialize error",
                "retryable": false,
            })
        });
        Self {
            content: vec![ContentItem {
                kind: "text".to_string(),
                text: error.message.clone(),
            }],
            structured_content: Some(json!({ "error": error_value })),
            is_error: Some(true),
            meta: Some(json!({ "mcphub": { "error": error_value } })),
        }
    }

    pub fn into_value(self) -> Value {
        serde_json::to_value(self).unwrap_or_else(|err| {
            json!({
                "content": [{"type": "text", "text": format!("result serialization failed: {err}")}],
                "isError": true
            })
        })
    }
}

fn partial_result_meta(structured_content: &Value) -> Option<Value> {
    let content = structured_content.as_object()?;
    let partial = content.get("partial")?;
    let mut details = Map::new();
    details.insert("partial".to_string(), partial.clone());
    for (source_key, count_key) in [
        ("searched_servers", "searched_server_count"),
        ("omitted_servers", "omitted_server_count"),
        ("refreshed_servers", "refreshed_server_count"),
        ("skipped_servers", "skipped_server_count"),
        ("failed_servers", "failed_server_count"),
    ] {
        if let Some(count) = content
            .get(source_key)
            .and_then(Value::as_array)
            .map(Vec::len)
        {
            details.insert(count_key.to_string(), json!(count));
        }
    }
    if let Some(recovery) = content.get("recovery") {
        details.insert("recovery".to_string(), recovery.clone());
    }
    Some(Value::Object(details))
}

static TRACE_COUNTER: AtomicU64 = AtomicU64::new(1);

fn next_trace_id() -> String {
    let counter = TRACE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    format!("trc_{counter:x}_{nanos:x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_op_reports_missing_required_field() {
        let error = McpOpRequest::from_value(json!({})).unwrap_err();

        assert_eq!(error.code, ErrorCode::MissingRequiredField);
        assert_eq!(error.message, "missing required field `op`");
    }

    #[test]
    fn non_object_arguments_report_invalid_args_type() {
        let error = McpOpRequest::from_value(json!(null)).unwrap_err();

        assert_eq!(error.code, ErrorCode::InvalidArgsType);
    }

    #[test]
    fn explicit_null_optional_fields_report_invalid_args_type() {
        for field in [
            "op",
            "query",
            "server",
            "tool",
            "expected_schema_hash",
            "args",
            "cwd",
            "limit",
            "force_refresh",
        ] {
            let mut value = json!({ "op": "search" });
            value[field] = Value::Null;
            let error = McpOpRequest::from_value(value).unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidArgsType, "field: {field}");
        }
    }

    #[test]
    fn args_field_must_be_object_when_present() {
        let error = McpOpRequest::from_value(json!({
            "op": "call",
            "server": "s",
            "tool": "t",
            "args": []
        }))
        .unwrap_err();

        assert_eq!(error.code, ErrorCode::InvalidArgsType);
    }

    #[test]
    fn success_meta_contains_partial_result_summary() {
        let value = CallToolResult::success(
            "partial",
            json!({
                "partial": true,
                "searched_servers": ["a", "b"],
                "omitted_servers": ["c"],
                "recovery": { "retryable": true }
            }),
            &[],
        )
        .into_value();

        let partial = &value["_meta"]["mcphub"]["partial_result"];
        assert_eq!(partial["partial"], true);
        assert_eq!(partial["searched_server_count"], 2);
        assert_eq!(partial["omitted_server_count"], 1);
        assert_eq!(partial["recovery"]["retryable"], true);
    }
}

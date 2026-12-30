use serde_json::{Map, Value};

use crate::domain::{ErrorCode, McpHubError, McpOpRequest, truncate_chars};
use crate::metadata::CachedMetadata;

pub(super) fn required_field<'a>(
    request: &'a McpOpRequest,
    name: &str,
) -> Result<&'a str, McpHubError> {
    let value = match name {
        "server" => request.server.as_deref(),
        "tool" => request.tool.as_deref(),
        _ => None,
    };
    value
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            McpHubError::facade_argument(
                ErrorCode::MissingRequiredField,
                format!("missing required field: {name}"),
            )
        })
}

pub(super) fn guard_expected_schema(
    server: &str,
    tool: &str,
    metadata: &CachedMetadata,
    expected: Option<&str>,
) -> Result<(), McpHubError> {
    let tool_metadata = tool_metadata(server, tool, metadata)?;
    let Some(expected) = expected else {
        return Ok(());
    };
    let Some(current) = &tool_metadata.schema_hash else {
        return Err(McpHubError::metadata(
            ErrorCode::SchemaHashUnavailable,
            format!("schema hash unavailable for {server}/{tool}"),
        )
        .server(server)
        .tool(tool));
    };
    if current != expected {
        return Err(McpHubError::metadata(
            ErrorCode::StaleToolCard,
            format!("stale Tool Card for {server}/{tool}"),
        )
        .server(server)
        .tool(tool)
        .recovery("rerun search for this server"));
    }
    Ok(())
}

pub(super) fn validate_args_against_schema(
    server: &str,
    tool: &str,
    metadata: &CachedMetadata,
    args: &Value,
) -> Result<(), McpHubError> {
    let tool_metadata = tool_metadata(server, tool, metadata)?;
    let Some(schema) = &tool_metadata.raw_schema else {
        return Ok(());
    };
    let Some(args_object) = args.as_object() else {
        return Ok(());
    };
    if !schema_type_allows(schema, "object") {
        return Ok(());
    }

    if let Some(required) = schema.get("required").and_then(Value::as_array) {
        for name in required.iter().filter_map(Value::as_str) {
            if !args_object.contains_key(name) {
                return Err(McpHubError::facade_argument(
                    ErrorCode::MissingRequiredField,
                    format!("missing required tool argument: {name}"),
                )
                .server(server)
                .tool(tool));
            }
        }
    }

    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return Ok(());
    };
    for (name, property_schema) in properties {
        let Some(value) = args_object.get(name) else {
            continue;
        };
        if let Some(message) = schema_value_validation_error(name, value, property_schema) {
            return Err(
                McpHubError::facade_argument(ErrorCode::InvalidArgsType, message)
                    .server(server)
                    .tool(tool),
            );
        }
    }

    if should_validate_additional_properties(schema) {
        for name in args_object.keys() {
            if !properties.contains_key(name) {
                return Err(McpHubError::facade_argument(
                    ErrorCode::InvalidArgsType,
                    format!("unexpected tool argument `{name}`"),
                )
                .server(server)
                .tool(tool));
            }
        }
    }

    Ok(())
}

fn tool_metadata<'a>(
    server: &str,
    tool: &str,
    metadata: &'a CachedMetadata,
) -> Result<&'a crate::metadata::ToolMetadata, McpHubError> {
    metadata
        .tools
        .iter()
        .find(|entry| entry.tool == tool)
        .ok_or_else(|| {
            McpHubError::metadata(
                ErrorCode::MetadataUnavailable,
                format!("tool not found in metadata: {server}/{tool}"),
            )
            .server(server)
            .tool(tool)
            .retryable(true)
        })
}

fn schema_value_validation_error(name: &str, value: &Value, schema: &Value) -> Option<String> {
    if !value_matches_schema_type(value, schema) {
        return Some(format!(
            "invalid type for tool argument `{name}`: expected {}, got {}",
            expected_type_description(schema),
            value_type_name(value),
        ));
    }
    if let Some(expected) = schema.get("const")
        && value != expected
    {
        return Some(format!(
            "invalid value for tool argument `{name}`: expected constant {}",
            summarized_value(expected),
        ));
    }
    if let Some(choices) = schema.get("enum").and_then(Value::as_array)
        && !choices.iter().any(|choice| choice == value)
    {
        return Some(format!(
            "invalid value for tool argument `{name}`: expected one of {}",
            summarized_values(choices),
        ));
    }
    None
}

fn summarized_value(value: &Value) -> String {
    serde_json::to_string(&preview_value(value)).unwrap_or_else(|_| "<unserializable>".to_string())
}

fn summarized_values(values: &[Value]) -> String {
    let summary = Value::Array(values.iter().take(8).map(preview_value).collect());
    let mut text =
        serde_json::to_string(&summary).unwrap_or_else(|_| "<unserializable>".to_string());
    if values.len() > 8 {
        text.push('…');
    }
    text
}

fn preview_value(value: &Value) -> Value {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => value.clone(),
        Value::String(text) => Value::String(truncate_chars(text, 80)),
        Value::Array(values) => serde_json::json!({
            "type": "array",
            "length": values.len(),
        }),
        Value::Object(object) => Value::Object(preview_object(object)),
    }
}

fn preview_object(object: &Map<String, Value>) -> Map<String, Value> {
    let mut preview = Map::new();
    let mut keys: Vec<_> = object.keys().cloned().collect();
    keys.sort();
    preview.insert("type".to_string(), Value::String("object".to_string()));
    preview.insert(
        "keys".to_string(),
        Value::Array(keys.into_iter().take(8).map(Value::String).collect()),
    );
    preview
}

fn should_validate_additional_properties(schema: &Value) -> bool {
    schema.get("additionalProperties") == Some(&Value::Bool(false))
        && schema
            .get("properties")
            .and_then(Value::as_object)
            .is_some()
        && ![
            "$ref",
            "allOf",
            "anyOf",
            "oneOf",
            "if",
            "then",
            "else",
            "patternProperties",
            "unevaluatedProperties",
            "dependentSchemas",
        ]
        .iter()
        .any(|key| schema.get(*key).is_some())
}

fn schema_type_allows(schema: &Value, expected: &str) -> bool {
    match schema.get("type") {
        None => expected == "object",
        Some(Value::String(kind)) => kind == expected,
        Some(Value::Array(kinds)) => kinds
            .iter()
            .filter_map(Value::as_str)
            .any(|kind| kind == expected),
        _ => false,
    }
}

fn value_matches_schema_type(value: &Value, schema: &Value) -> bool {
    let Some(schema_type) = schema.get("type") else {
        return true;
    };
    match schema_type {
        Value::String(kind) => value_matches_type(value, kind),
        Value::Array(kinds) => kinds
            .iter()
            .filter_map(Value::as_str)
            .any(|kind| value_matches_type(value, kind)),
        _ => true,
    }
}

fn value_matches_type(value: &Value, kind: &str) -> bool {
    match kind {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "object" => value.is_object(),
        "array" => value.is_array(),
        "number" => value.is_number(),
        "integer" => {
            value.as_i64().is_some()
                || value.as_u64().is_some()
                || value.as_f64().is_some_and(|number| number.fract() == 0.0)
        }
        "string" => value.is_string(),
        _ => true,
    }
}

fn expected_type_description(schema: &Value) -> String {
    match schema.get("type") {
        Some(Value::String(kind)) => kind.clone(),
        Some(Value::Array(kinds)) => kinds
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join("|"),
        _ => "unknown".to_string(),
    }
}

fn value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(number) if number.is_i64() || number.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

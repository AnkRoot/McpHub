use std::collections::BTreeSet;

use serde_json::{Map, Value, json};

use crate::domain::{stable_json_hash, truncate_chars};
use crate::runtime::UpstreamTool;

use super::types::ToolMetadata;

const MAX_SUMMARY_PROPERTIES: usize = 32;
const MAX_SUMMARY_CHILDREN: usize = 8;
const MAX_DESCRIPTION_CHARS: usize = 160;
const MAX_TOOL_DESCRIPTION_CHARS: usize = 512;
const MAX_DEFAULT_STRING_CHARS: usize = 120;
const MAX_ENUM_VALUES: usize = 8;
const MAX_OVERSIZED_REQUIRED_NAMES: usize = 16;

#[derive(Debug)]
pub(super) struct ToolSummaryError {
    pub(super) tool_name: String,
    pub(super) message: String,
}

pub(super) fn summarize_upstream_tool(
    server: &str,
    upstream: UpstreamTool,
    single_raw_schema_limit: usize,
) -> Result<ToolMetadata, ToolSummaryError> {
    let name = upstream.name;
    let description = truncate_chars(
        &upstream.description.unwrap_or_default(),
        MAX_TOOL_DESCRIPTION_CHARS,
    );
    let schema = upstream
        .input_schema
        .unwrap_or_else(|| json!({"type":"object"}));
    let schema_bytes = serde_json::to_vec(&schema).map_err(|err| ToolSummaryError {
        tool_name: name.clone(),
        message: format!("schema serialization failed: {err}"),
    })?;

    let schema_oversized = schema_bytes.len() > single_raw_schema_limit;
    let schema_hash = if schema_oversized {
        None
    } else {
        Some(stable_json_hash(&schema))
    };
    let raw_schema = if schema_oversized {
        None
    } else {
        Some(schema.clone())
    };

    let input = if schema_oversized {
        summarize_oversized_schema(&schema)
    } else {
        summarize_schema(&schema)
    };
    let input_search_text_lower = input_search_text(&input).to_ascii_lowercase();
    let server_search_text = server.to_ascii_lowercase();
    let tool_search_text = name.to_ascii_lowercase();
    let description_search_text = description.to_ascii_lowercase();

    Ok(ToolMetadata {
        server: server.to_string(),
        tool: name,
        description,
        input,
        schema_hash,
        raw_schema,
        schema_oversized,
        server_search_text,
        tool_search_text,
        description_search_text,
        input_search_text_lower,
    })
}

pub fn summarize_schema(schema: &Value) -> Value {
    let required = required_names(schema);
    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return json!({
            "type": schema_type(schema),
            "required": [],
            "optional": [],
        });
    };

    let mut required_fields = Vec::new();
    let mut optional_fields = Vec::new();
    let mut visited = 0usize;

    for (name, field_schema) in properties
        .iter()
        .filter(|(name, _)| required.contains(name.as_str()))
        .take(MAX_SUMMARY_PROPERTIES)
    {
        visited += 1;
        required_fields.push(summarize_field(name, field_schema, 2));
    }

    if visited < MAX_SUMMARY_PROPERTIES {
        for (name, field_schema) in properties
            .iter()
            .filter(|(name, _)| !required.contains(name.as_str()))
            .take(MAX_SUMMARY_PROPERTIES - visited)
        {
            visited += 1;
            optional_fields.push(summarize_field(name, field_schema, 2));
        }
    }

    let mut summary = Map::new();
    summary.insert("required".to_string(), Value::Array(required_fields));
    summary.insert("optional".to_string(), Value::Array(optional_fields));
    if properties.len() > visited {
        summary.insert("truncated".to_string(), Value::Bool(true));
        summary.insert(
            "omitted_fields".to_string(),
            json!(properties.len() - visited),
        );
    }
    Value::Object(summary)
}

fn summarize_oversized_schema(schema: &Value) -> Value {
    let required: Vec<_> = required_names(schema)
        .into_iter()
        .take(MAX_OVERSIZED_REQUIRED_NAMES)
        .collect();
    json!({
        "type": schema_type(schema),
        "required": [],
        "optional": [],
        "required_names": required,
        "schema_oversized": true,
        "summary": "raw schema exceeded limit; input summary is conservative",
    })
}

fn summarize_field(name: &str, schema: &Value, depth: usize) -> Value {
    let mut object = Map::new();
    object.insert("name".to_string(), Value::String(name.to_string()));
    object.insert("type".to_string(), Value::String(schema_type(schema)));
    if let Some(description) = schema.get("description").and_then(Value::as_str) {
        object.insert(
            "description".to_string(),
            Value::String(description.chars().take(MAX_DESCRIPTION_CHARS).collect()),
        );
    }
    if let Some(default_value) = schema.get("default") {
        object.insert("default".to_string(), summarize_default(default_value));
    }
    if let Some(enum_summary) = summarize_enum_values(schema) {
        object.insert("enum".to_string(), enum_summary);
    }
    if let Some(const_value) = schema.get("const") {
        object.insert("const".to_string(), summarize_default(const_value));
    }
    if depth > 0 {
        let required_children: Vec<_> = required_names(schema)
            .into_iter()
            .take(MAX_SUMMARY_CHILDREN)
            .collect();
        if !required_children.is_empty() {
            object.insert("required_children".to_string(), json!(required_children));
        }
        if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
            let mut children = Vec::new();
            for (child_name, child_schema) in properties.iter().take(MAX_SUMMARY_CHILDREN) {
                children.push(summarize_field(child_name, child_schema, depth - 1));
            }
            let child_count = children.len();
            if !children.is_empty() {
                object.insert("children".to_string(), Value::Array(children));
            }
            if properties.len() > child_count {
                object.insert("children_truncated".to_string(), Value::Bool(true));
            }
        }
        if let Some(items) = schema.get("items") {
            object.insert("items".to_string(), json!({ "type": schema_type(items) }));
        }
    }
    Value::Object(object)
}

fn summarize_enum_values(schema: &Value) -> Option<Value> {
    let values = schema.get("enum")?.as_array()?;
    let values = values
        .iter()
        .take(MAX_ENUM_VALUES)
        .map(summarize_default)
        .collect();
    Some(Value::Array(values))
}

fn summarize_default(value: &Value) -> Value {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => value.clone(),
        Value::String(text) if text.chars().count() <= MAX_DEFAULT_STRING_CHARS => {
            Value::String(text.clone())
        }
        Value::String(text) => json!({
            "present": true,
            "type": "string",
            "truncated": truncate_chars(text, MAX_DEFAULT_STRING_CHARS),
        }),
        Value::Array(values) => json!({
            "present": true,
            "type": "array",
            "length": values.len(),
        }),
        Value::Object(object) => json!({
            "present": true,
            "type": "object",
            "keys": object.keys().take(MAX_SUMMARY_CHILDREN).cloned().collect::<Vec<_>>(),
        }),
    }
}

fn required_names(schema: &Value) -> BTreeSet<String> {
    schema
        .get("required")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(ToString::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn schema_type(schema: &Value) -> String {
    match schema.get("type") {
        Some(Value::String(value)) => value.clone(),
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join("|"),
        _ if schema.get("oneOf").is_some() => "oneOf".to_string(),
        _ if schema.get("anyOf").is_some() => "anyOf".to_string(),
        _ if schema.get("enum").is_some() => "enum".to_string(),
        _ if schema.get("properties").is_some() => "object".to_string(),
        _ if schema.get("items").is_some() => "array".to_string(),
        _ => "unknown".to_string(),
    }
}

fn input_search_text(input: &Value) -> String {
    let mut text = String::new();
    append_input_search_terms(input, &mut text);
    text
}

fn append_input_search_terms(value: &Value, out: &mut String) {
    match value {
        Value::Object(object) => {
            if let Some(name) = object.get("name").and_then(Value::as_str) {
                push_search_term(out, name);
            }
            if let Some(names) = object.get("required_names").and_then(Value::as_array) {
                for name in names.iter().filter_map(Value::as_str) {
                    push_search_term(out, name);
                }
            }
            if let Some(names) = object.get("required_children").and_then(Value::as_array) {
                for name in names.iter().filter_map(Value::as_str) {
                    push_search_term(out, name);
                }
            }
            for key in ["required", "optional", "children"] {
                if let Some(values) = object.get(key).and_then(Value::as_array) {
                    for value in values {
                        append_input_search_terms(value, out);
                    }
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                append_input_search_terms(value, out);
            }
        }
        _ => {}
    }
}

fn push_search_term(out: &mut String, term: &str) {
    if !out.is_empty() {
        out.push(' ');
    }
    out.push_str(term);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarize_schema_keeps_call_aids_without_inlining_object_defaults() {
        let schema = json!({
            "type": "object",
            "required": ["path"],
            "properties": {
                "encoding": {"type": "string", "default": "utf-8"},
                "options": {
                    "type": "object",
                    "required": ["mode"],
                    "default": {"mode": "fast", "secret": "do-not-inline"},
                    "properties": {
                        "mode": {"type": "string"},
                        "tags": {"type": "array", "items": {"type": "string"}}
                    }
                },
                "path": {"type": "string", "description": "file path"}
            }
        });

        let summary = summarize_schema(&schema);

        assert_eq!(
            summary_field(&summary, "required", "path")["description"],
            "file path"
        );
        assert_eq!(
            summary_field(&summary, "optional", "encoding")["default"],
            "utf-8"
        );

        let options = summary_field(&summary, "optional", "options");
        assert_eq!(options["required_children"], json!(["mode"]));
        assert_eq!(options["default"]["type"], "object");
        assert!(options["default"].get("secret").is_none());
        assert_eq!(child_field(options, "tags")["items"]["type"], "string");
    }

    #[test]
    fn summarize_schema_includes_small_enum_and_const_call_aids() {
        let schema = json!({
            "type": "object",
            "properties": {
                "mode": {"type": "string", "enum": ["fast", "safe"]},
                "version": {"const": 2}
            }
        });

        let summary = summarize_schema(&schema);

        assert_eq!(
            summary_field(&summary, "optional", "mode")["enum"],
            json!(["fast", "safe"])
        );
        assert_eq!(summary_field(&summary, "optional", "version")["const"], 2);
    }

    #[test]
    fn summarize_schema_bounds_large_enum_values() {
        let schema = json!({
            "type": "object",
            "properties": {
                "mode": {
                    "enum": [
                        "x".repeat(MAX_DEFAULT_STRING_CHARS + 20),
                        {"secret": "hidden", "mode": "safe"}
                    ]
                }
            }
        });

        let summary = summarize_schema(&schema);
        let enum_values = summary_field(&summary, "optional", "mode")["enum"]
            .as_array()
            .unwrap();

        assert_eq!(enum_values[0]["type"], "string");
        assert!(enum_values[0]["truncated"].as_str().unwrap().ends_with('…'));
        assert_eq!(enum_values[1]["type"], "object");
        assert!(enum_values[1].get("secret").is_none());
    }

    #[test]
    fn summarize_default_uses_character_limit_for_multibyte_strings() {
        let short_multibyte = "你".repeat(80);
        let summary = summarize_default(&Value::String(short_multibyte.clone()));
        assert_eq!(summary, Value::String(short_multibyte));

        let long_multibyte = "你".repeat(MAX_DEFAULT_STRING_CHARS + 1);
        let summary = summarize_default(&Value::String(long_multibyte));
        assert_eq!(summary["type"], "string");
        assert!(summary["truncated"].as_str().unwrap().ends_with('…'));
    }

    #[test]
    fn summarize_schema_infers_common_types_from_schema_keywords() {
        let schema = json!({
            "type": "object",
            "properties": {
                "payload": {
                    "properties": {
                        "name": {"type": "string"}
                    }
                },
                "tags": {
                    "items": {"type": "string"}
                }
            }
        });

        let summary = summarize_schema(&schema);

        assert_eq!(
            summary_field(&summary, "optional", "payload")["type"],
            "object"
        );
        assert_eq!(summary_field(&summary, "optional", "tags")["type"], "array");
    }

    #[test]
    fn schema_hash_ignores_non_schema_tool_metadata() {
        let schema = json!({
            "type": "object",
            "properties": {
                "path": {"type": "string"}
            }
        });
        let first = summarize_upstream_tool(
            "fs",
            UpstreamTool {
                name: "read".to_string(),
                description: Some("Read file with debug=true idleTimeout=1".to_string()),
                input_schema: Some(schema.clone()),
            },
            4096,
        )
        .unwrap();
        let second = summarize_upstream_tool(
            "fs",
            UpstreamTool {
                name: "read".to_string(),
                description: Some("Read file with debug=false idleTimeout=999".to_string()),
                input_schema: Some(schema),
            },
            4096,
        )
        .unwrap();

        assert_eq!(first.schema_hash, second.schema_hash);
        assert_ne!(first.description, second.description);
    }

    #[test]
    fn schema_hash_changes_when_raw_input_schema_changes() {
        let first = summarize_upstream_tool(
            "fs",
            UpstreamTool {
                name: "read".to_string(),
                description: Some("Read file".to_string()),
                input_schema: Some(json!({
                    "type": "object",
                    "properties": {"path": {"type": "string"}}
                })),
            },
            4096,
        )
        .unwrap();
        let second = summarize_upstream_tool(
            "fs",
            UpstreamTool {
                name: "read".to_string(),
                description: Some("Read file".to_string()),
                input_schema: Some(json!({
                    "type": "object",
                    "properties": {"path": {"type": "string"}, "mode": {"type": "string"}}
                })),
            },
            4096,
        )
        .unwrap();

        assert_ne!(first.schema_hash, second.schema_hash);
    }

    #[test]
    fn oversized_schema_summary_is_conservative() {
        let schema = json!({
            "type": "object",
            "required": ["path"],
            "properties": {
                "path": {"type": "string", "description": "file path"},
                "payload": {"type": "object", "properties": {"nested": {"type": "string"}}}
            }
        });
        let upstream = UpstreamTool {
            name: "write".to_string(),
            description: Some("Write file".to_string()),
            input_schema: Some(schema),
        };

        let metadata = summarize_upstream_tool("fs", upstream, 1).unwrap();

        assert!(metadata.schema_oversized);
        assert!(metadata.schema_hash.is_none());
        assert!(metadata.raw_schema.is_none());
        assert_eq!(metadata.input["schema_oversized"], true);
        assert!(metadata.input_search_text_lower.contains("path"));
        assert!(metadata.input.get("properties").is_none());
    }

    fn summary_field<'a>(summary: &'a Value, section: &str, name: &str) -> &'a Value {
        summary[section]
            .as_array()
            .unwrap()
            .iter()
            .find(|field| field["name"] == name)
            .unwrap_or_else(|| panic!("missing {section} field `{name}`"))
    }

    fn child_field<'a>(field: &'a Value, name: &str) -> &'a Value {
        field["children"]
            .as_array()
            .unwrap()
            .iter()
            .find(|child| child["name"] == name)
            .unwrap_or_else(|| panic!("missing child field `{name}`"))
    }
}

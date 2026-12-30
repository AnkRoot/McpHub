use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::ErrorCode;

use super::failure::RuntimeFailure;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamTool {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Option<Value>,
}

pub(crate) fn parse_tools_list(result: &Value) -> Result<Vec<UpstreamTool>, RuntimeFailure> {
    let tools = result
        .get("tools")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                "tools/list result missing tools array",
            )
        })?;
    let mut parsed = Vec::new();
    for tool in tools {
        let Some(name) = tool.get("name").and_then(Value::as_str) else {
            continue;
        };
        parsed.push(UpstreamTool {
            name: name.to_string(),
            description: tool
                .get("description")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            input_schema: tool.get("inputSchema").cloned(),
        });
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn parse_tools_list_ignores_non_mcp_runtime_fields() {
        let schema = json!({"type": "object", "properties": {"path": {"type": "string"}}});
        let tools = parse_tools_list(&json!({
            "tools": [{
                "name": "read",
                "description": "Read a file",
                "inputSchema": schema,
                "idleTimeout": 60,
                "debug": true
            }]
        }))
        .unwrap();

        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].name, "read");
        assert_eq!(tools[0].description.as_deref(), Some("Read a file"));
        assert_eq!(tools[0].input_schema, Some(schema));
    }
}

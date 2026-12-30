use serde_json::{Value, json};

use crate::domain::McpHubError;

mod read;
mod write;

pub(super) use read::read_mcp_message;
pub(super) use write::write_mcp_message;

pub(super) const MCP_MESSAGE_LIMIT: usize = 16 * 1024 * 1024;
const MCP_JSON_LINE_LIMIT: usize = MCP_MESSAGE_LIMIT;
const MCP_HEADER_LINE_LIMIT: usize = 8 * 1024;
const MCP_HEADER_TOTAL_LIMIT: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum McpStdioFraming {
    ContentLength,
    JsonLine,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct McpStdioReadLimits {
    json_line_limit: usize,
    content_length_body_limit: usize,
}

impl McpStdioReadLimits {
    const fn new(json_line_limit: usize, content_length_body_limit: usize) -> Self {
        Self {
            json_line_limit,
            content_length_body_limit,
        }
    }
}

pub(super) const MCP_READ_LIMITS: McpStdioReadLimits =
    McpStdioReadLimits::new(MCP_JSON_LINE_LIMIT, MCP_MESSAGE_LIMIT);

#[derive(Debug)]
pub(super) struct FramedMessage {
    pub(super) value: Value,
    pub(super) framing: McpStdioFraming,
}

impl FramedMessage {
    pub(super) fn new(value: Value, framing: McpStdioFraming) -> Self {
        Self { value, framing }
    }
}

#[derive(Debug)]
pub(super) struct McpReadError {
    pub(super) error: McpHubError,
    pub(super) close_connection: bool,
    pub(super) framing: McpStdioFraming,
}

impl McpReadError {
    fn fatal(error: McpHubError, framing: McpStdioFraming) -> Self {
        Self {
            error,
            close_connection: true,
            framing,
        }
    }

    fn recoverable(error: McpHubError, framing: McpStdioFraming) -> Self {
        Self {
            error,
            close_connection: false,
            framing,
        }
    }
}

pub(super) fn json_rpc_error(id: &Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message },
    })
}

use std::io;

use tokio::io::{AsyncBufRead, AsyncBufReadExt};

use super::{
    FramedMessage, MCP_HEADER_LINE_LIMIT, MCP_HEADER_TOTAL_LIMIT, McpReadError, McpStdioFraming,
    McpStdioReadLimits,
};
use crate::domain::{ErrorCode, McpHubError};
use crate::framing::{
    FrameReadError, read_content_length_body, read_line_bounded, trim_ascii_crlf,
};

pub(in crate::adapter) async fn read_mcp_message<R>(
    reader: &mut R,
    limits: McpStdioReadLimits,
) -> Result<Option<FramedMessage>, McpReadError>
where
    R: AsyncBufRead + Unpin,
{
    let Some(framing) = classify_next_framing(reader).await? else {
        return Ok(None);
    };

    match framing {
        McpStdioFraming::JsonLine => read_json_line_message(reader, limits.json_line_limit).await,
        McpStdioFraming::ContentLength => {
            read_content_length_message(reader, limits.content_length_body_limit).await
        }
    }
}

async fn classify_next_framing<R>(reader: &mut R) -> Result<Option<McpStdioFraming>, McpReadError>
where
    R: AsyncBufRead + Unpin,
{
    let available = reader.fill_buf().await.map_err(|err| {
        McpReadError::fatal(
            McpHubError::transport(
                ErrorCode::BrokenPipe,
                format!("failed to inspect MCP stdio framing: {err}"),
            ),
            McpStdioFraming::ContentLength,
        )
    })?;
    let Some(first_byte) = available.first().copied() else {
        return Ok(None);
    };

    Ok(Some(classify_framing_start(first_byte)?))
}

fn classify_framing_start(first_byte: u8) -> Result<McpStdioFraming, McpReadError> {
    if first_byte.is_ascii_whitespace() {
        return Err(McpReadError::fatal(
            McpHubError::transport(
                ErrorCode::TransportUnknown,
                "MCP stdio message must start with a JSON-line token or Content-Length header",
            ),
            McpStdioFraming::ContentLength,
        ));
    }

    if matches!(first_byte, b'{' | b'[') {
        Ok(McpStdioFraming::JsonLine)
    } else {
        Ok(McpStdioFraming::ContentLength)
    }
}

async fn read_json_line_message<R>(
    reader: &mut R,
    line_limit: usize,
) -> Result<Option<FramedMessage>, McpReadError>
where
    R: AsyncBufRead + Unpin,
{
    let line = read_line_bounded(reader, line_limit)
        .await
        .map_err(|err| mcp_json_line_read_error(err, line_limit))?;
    let Some(line) = line else {
        return Ok(None);
    };
    parse_json_value(trim_ascii_crlf(&line), McpStdioFraming::JsonLine).map(Some)
}

async fn read_content_length_message<R>(
    reader: &mut R,
    body_limit: usize,
) -> Result<Option<FramedMessage>, McpReadError>
where
    R: AsyncBufRead + Unpin,
{
    let Some(body) = read_content_length_body(
        reader,
        MCP_HEADER_LINE_LIMIT,
        MCP_HEADER_TOTAL_LIMIT,
        body_limit,
    )
    .await
    .map_err(mcp_content_length_read_error)?
    else {
        return Ok(None);
    };
    parse_json_value(&body, McpStdioFraming::ContentLength).map(Some)
}

fn parse_json_value(body: &[u8], framing: McpStdioFraming) -> Result<FramedMessage, McpReadError> {
    serde_json::from_slice(body)
        .map(|value| FramedMessage::new(value, framing))
        .map_err(|err| {
            McpReadError::recoverable(
                McpHubError::transport(
                    ErrorCode::TransportUnknown,
                    format!("invalid MCP JSON: {err}"),
                ),
                framing,
            )
        })
}

fn mcp_json_line_read_error(error: io::Error, line_limit: usize) -> McpReadError {
    if error.kind() == io::ErrorKind::InvalidData {
        return McpReadError::fatal(
            McpHubError::oversized(
                ErrorCode::OversizedResponse,
                format!("MCP JSON-line message exceeds limit {line_limit}"),
            ),
            McpStdioFraming::JsonLine,
        );
    }

    McpReadError::fatal(
        McpHubError::transport(
            ErrorCode::BrokenPipe,
            format!("failed to read MCP JSON-line message: {error}"),
        ),
        McpStdioFraming::JsonLine,
    )
}

fn mcp_content_length_read_error(error: FrameReadError) -> McpReadError {
    match error {
        FrameReadError::Io(err) => McpReadError::fatal(
            McpHubError::transport(
                ErrorCode::BrokenPipe,
                format!("failed to read MCP header: {err}"),
            ),
            McpStdioFraming::ContentLength,
        ),
        FrameReadError::BodyRead(err) => McpReadError::fatal(
            McpHubError::transport(
                ErrorCode::BrokenPipe,
                format!("failed to read MCP body: {err}"),
            ),
            McpStdioFraming::ContentLength,
        ),
        FrameReadError::HeaderTooLarge(message) => McpReadError::fatal(
            McpHubError::oversized(ErrorCode::OversizedResponse, format!("MCP {message}")),
            McpStdioFraming::ContentLength,
        ),
        FrameReadError::BodyTooLarge { length, limit } => McpReadError::fatal(
            McpHubError::oversized(
                ErrorCode::OversizedResponse,
                format!("MCP message length {length} exceeds limit {limit}"),
            ),
            McpStdioFraming::ContentLength,
        ),
        FrameReadError::InvalidHeader(message) => McpReadError::fatal(
            McpHubError::transport(ErrorCode::TransportUnknown, message),
            McpStdioFraming::ContentLength,
        ),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::BufReader;

    use super::super::{MCP_MESSAGE_LIMIT, MCP_READ_LIMITS};
    use super::*;

    #[test]
    fn classify_framing_start_is_deterministic() {
        assert_eq!(
            classify_framing_start(b'{').unwrap(),
            McpStdioFraming::JsonLine
        );
        assert_eq!(
            classify_framing_start(b'[').unwrap(),
            McpStdioFraming::JsonLine
        );
        assert_eq!(
            classify_framing_start(b'C').unwrap(),
            McpStdioFraming::ContentLength
        );
        assert_eq!(
            classify_framing_start(b'n').unwrap(),
            McpStdioFraming::ContentLength
        );

        let error = classify_framing_start(b' ').unwrap_err();
        assert_eq!(error.error.code, ErrorCode::TransportUnknown);
        assert_eq!(error.framing, McpStdioFraming::ContentLength);
        assert!(error.close_connection);
    }

    #[tokio::test]
    async fn reads_content_length_mcp_message() {
        let input = b"Content-Length: 2\r\n\r\n{}";
        let mut reader = BufReader::new(&input[..]);

        let message = read_mcp_message(&mut reader, MCP_READ_LIMITS)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(message.value, json!({}));
        assert_eq!(message.framing, McpStdioFraming::ContentLength);
    }

    #[tokio::test]
    async fn reads_json_line_mcp_message() {
        let input = br#"{"jsonrpc":"2.0","id":0,"method":"initialize"}
"#;
        let mut reader = BufReader::new(&input[..]);

        let message = read_mcp_message(&mut reader, MCP_READ_LIMITS)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(message.value["method"], "initialize");
        assert_eq!(message.framing, McpStdioFraming::JsonLine);
    }

    #[tokio::test]
    async fn leading_whitespace_before_json_line_is_a_framing_error() {
        let input = br#" {"jsonrpc":"2.0","id":0,"method":"initialize"}
"#;
        let mut reader = BufReader::new(&input[..]);

        let error = read_mcp_message(&mut reader, MCP_READ_LIMITS)
            .await
            .unwrap_err();

        assert_eq!(error.error.code, ErrorCode::TransportUnknown);
        assert_eq!(error.framing, McpStdioFraming::ContentLength);
        assert!(error.close_connection);
    }

    #[tokio::test]
    async fn leading_whitespace_before_content_length_is_a_content_length_error() {
        let input = b" Content-Length: 2\r\n\r\n{}";
        let mut reader = BufReader::new(&input[..]);

        let error = read_mcp_message(&mut reader, MCP_READ_LIMITS)
            .await
            .unwrap_err();

        assert_eq!(error.error.code, ErrorCode::TransportUnknown);
        assert_eq!(error.framing, McpStdioFraming::ContentLength);
        assert!(error.close_connection);
    }

    #[tokio::test]
    async fn invalid_content_length_json_is_recoverable_after_body_is_consumed() {
        let input = b"Content-Length: 1\r\n\r\n{";
        let mut reader = BufReader::new(&input[..]);

        let error = read_mcp_message(&mut reader, MCP_READ_LIMITS)
            .await
            .unwrap_err();

        assert_eq!(error.error.code, ErrorCode::TransportUnknown);
        assert_eq!(error.framing, McpStdioFraming::ContentLength);
        assert!(!error.close_connection);
    }

    #[tokio::test]
    async fn invalid_json_line_is_recoverable() {
        let input = b"{\n";
        let mut reader = BufReader::new(&input[..]);

        let error = read_mcp_message(&mut reader, MCP_READ_LIMITS)
            .await
            .unwrap_err();

        assert_eq!(error.error.code, ErrorCode::TransportUnknown);
        assert_eq!(error.framing, McpStdioFraming::JsonLine);
        assert!(!error.close_connection);
    }

    #[tokio::test]
    async fn non_json_start_routes_to_content_length() {
        let input = b"not-json\n";
        let mut reader = BufReader::new(&input[..]);

        let error = read_mcp_message(&mut reader, MCP_READ_LIMITS)
            .await
            .unwrap_err();

        assert_eq!(error.error.code, ErrorCode::BrokenPipe);
        assert_eq!(error.framing, McpStdioFraming::ContentLength);
        assert!(error.close_connection);
    }

    #[tokio::test]
    async fn oversized_content_length_header_uses_content_length_error_framing() {
        let input = format!("Content-Length: 2{}\r\n\r\n{{}}", " ".repeat(9 * 1024));
        let mut reader = BufReader::new(input.as_bytes());

        let error = read_mcp_message(&mut reader, MCP_READ_LIMITS)
            .await
            .unwrap_err();

        assert_eq!(error.error.code, ErrorCode::OversizedResponse);
        assert_eq!(error.framing, McpStdioFraming::ContentLength);
        assert!(error.close_connection);
    }

    #[tokio::test]
    async fn oversized_mcp_body_is_fatal() {
        let input = b"Content-Length: 2\r\n\r\n{}";
        let mut reader = BufReader::new(&input[..]);
        let limits = McpStdioReadLimits::new(MCP_READ_LIMITS.json_line_limit, 1);

        let error = read_mcp_message(&mut reader, limits).await.unwrap_err();

        assert_eq!(error.error.code, ErrorCode::OversizedResponse);
        assert_eq!(error.framing, McpStdioFraming::ContentLength);
        assert!(error.close_connection);
    }

    #[tokio::test]
    async fn oversized_json_line_is_fatal() {
        let input = br#"{"jsonrpc":"2.0"}
"#;
        let mut reader = BufReader::new(&input[..]);
        let limits = McpStdioReadLimits::new(4, MCP_MESSAGE_LIMIT);

        let error = read_mcp_message(&mut reader, limits).await.unwrap_err();

        assert_eq!(error.error.code, ErrorCode::OversizedResponse);
        assert_eq!(error.framing, McpStdioFraming::JsonLine);
        assert!(error.close_connection);
    }
}

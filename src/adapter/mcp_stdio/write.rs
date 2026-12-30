use tokio::io::{AsyncWrite, AsyncWriteExt};

use super::{FramedMessage, McpStdioFraming};
use crate::framing::write_content_length_body;

pub(in crate::adapter) async fn write_mcp_message<W>(
    writer: &mut W,
    message: &FramedMessage,
) -> anyhow::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let bytes = serde_json::to_vec(&message.value)?;
    match message.framing {
        McpStdioFraming::ContentLength => write_content_length_body(writer, &bytes).await?,
        McpStdioFraming::JsonLine => write_json_line_message(writer, &bytes).await?,
    }
    Ok(())
}

async fn write_json_line_message<W>(writer: &mut W, bytes: &[u8]) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    writer.write_all(bytes).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn writes_json_line_messages() {
        let mut output = Vec::new();

        write_mcp_message(
            &mut output,
            &FramedMessage::new(json!({ "ok": true }), McpStdioFraming::JsonLine),
        )
        .await
        .unwrap();

        assert_eq!(
            output,
            br#"{"ok":true}
"#
        );
    }

    #[tokio::test]
    async fn writes_content_length_messages() {
        let mut output = Vec::new();

        write_mcp_message(
            &mut output,
            &FramedMessage::new(json!({ "ok": true }), McpStdioFraming::ContentLength),
        )
        .await
        .unwrap();

        assert_eq!(output, b"Content-Length: 11\r\n\r\n{\"ok\":true}");
    }
}

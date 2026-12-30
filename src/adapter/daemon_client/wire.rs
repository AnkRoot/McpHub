use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

use crate::daemon::{DaemonRequest, DaemonResponse};
use crate::domain::{DAEMON_RPC_MESSAGE_LIMIT, ErrorCode, McpHubError};
use crate::framing::{read_line_bounded, trim_ascii_crlf};

pub(super) async fn write_daemon_request(
    writer: &mut OwnedWriteHalf,
    request: &DaemonRequest,
) -> Result<(), McpHubError> {
    let line = encode_daemon_request(request)?;
    write_daemon_line(writer, &line).await
}

pub(super) fn encode_daemon_request(request: &DaemonRequest) -> Result<String, McpHubError> {
    serde_json::to_string(request).map_err(|err| {
        McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("failed to encode daemon request: {err}"),
        )
    })
}

pub(super) async fn write_daemon_line(
    writer: &mut OwnedWriteHalf,
    line: &str,
) -> Result<(), McpHubError> {
    writer.write_all(line.as_bytes()).await.map_err(|err| {
        McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("failed to write daemon request: {err}"),
        )
    })?;
    writer.write_all(b"\n").await.map_err(|err| {
        McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("failed to write daemon request: {err}"),
        )
    })?;
    writer.flush().await.map_err(|err| {
        McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("failed to flush daemon request: {err}"),
        )
    })
}

pub(super) async fn read_daemon_response(
    reader: &mut BufReader<OwnedReadHalf>,
) -> Result<DaemonResponse, McpHubError> {
    let line = read_line_bounded(reader, DAEMON_RPC_MESSAGE_LIMIT)
        .await
        .map_err(|err| {
            McpHubError::daemon(
                ErrorCode::DaemonUnavailable,
                format!("failed to read daemon response: {err}"),
            )
        })?
        .ok_or_else(|| {
            McpHubError::daemon(ErrorCode::DaemonUnavailable, "daemon connection closed")
        })?;
    serde_json::from_slice(trim_ascii_crlf(&line)).map_err(|err| {
        McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("failed to decode daemon response: {err}"),
        )
    })
}

use futures_util::StreamExt;
use serde_json::Value;

use super::{SESSION_ID_HEADER, StreamableHttpRuntime};
use crate::domain::ErrorCode;

use crate::runtime::RuntimeFailure;
use crate::runtime::protocol::{jsonrpc_error_summary, upstream_request_response};

impl StreamableHttpRuntime {
    pub(super) async fn read_json_response(
        &self,
        response: reqwest::Response,
        response_limit: usize,
        expected_id: Option<u64>,
    ) -> Result<Option<Value>, RuntimeFailure> {
        let body = read_limited_body(response, response_limit).await?;
        if body.is_empty() && expected_id.is_none() {
            return Ok(None);
        }
        let message: Value = serde_json::from_slice(&body).map_err(|err| {
            RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                format!("invalid HTTP JSON body: {err}"),
            )
        })?;
        self.process_jsonrpc_message(message, expected_id, response_limit)
            .await
    }

    pub(super) async fn read_sse_response(
        &self,
        response: reqwest::Response,
        response_limit: usize,
        expected_id: Option<u64>,
    ) -> Result<Option<Value>, RuntimeFailure> {
        if let Some(length) = response.content_length()
            && length > response_limit as u64
        {
            return Err(RuntimeFailure::oversized(
                ErrorCode::OversizedResponse,
                format!("HTTP SSE response length {length} exceeds limit {response_limit}"),
            ));
        }

        let mut total = 0usize;
        let mut pending = std::collections::VecDeque::new();
        let mut event = SseEvent::default();
        let mut stream = response.bytes_stream();

        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|err| {
                RuntimeFailure::transport(
                    ErrorCode::HttpError,
                    format_reqwest_error("failed to read HTTP SSE body", err),
                )
            })?;
            total = total.checked_add(chunk.len()).ok_or_else(|| {
                RuntimeFailure::oversized(
                    ErrorCode::OversizedResponse,
                    "HTTP SSE response length overflow",
                )
            })?;
            if total > response_limit {
                return Err(RuntimeFailure::oversized(
                    ErrorCode::OversizedResponse,
                    format!("HTTP SSE response exceeds limit {response_limit}"),
                ));
            }
            pending.extend(&chunk[..]);

            while let Some(newline) = pending.iter().position(|byte| *byte == b'\n') {
                let line = pending.drain(..=newline).collect::<Vec<_>>();
                if let Some(result) = self
                    .process_sse_line(line, &mut event, expected_id, response_limit)
                    .await?
                {
                    return Ok(Some(result));
                }
            }
        }

        if !pending.is_empty()
            && let Some(result) = self
                .process_sse_line(
                    pending.into_iter().collect(),
                    &mut event,
                    expected_id,
                    response_limit,
                )
                .await?
        {
            return Ok(Some(result));
        }
        if !event.data.is_empty()
            && let Some(result) = self
                .process_sse_event(&mut event, expected_id, response_limit)
                .await?
        {
            return Ok(Some(result));
        }
        if expected_id.is_some() {
            return Err(RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                "HTTP SSE stream ended before expected JSON-RPC response",
            ));
        }
        Ok(None)
    }

    async fn process_sse_line(
        &self,
        mut line: Vec<u8>,
        event: &mut SseEvent,
        expected_id: Option<u64>,
        response_limit: usize,
    ) -> Result<Option<Value>, RuntimeFailure> {
        while matches!(line.last(), Some(b'\n' | b'\r')) {
            line.pop();
        }
        let line = std::str::from_utf8(&line).map_err(|err| {
            RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                format!("invalid UTF-8 in HTTP SSE line: {err}"),
            )
        })?;
        if line.is_empty() {
            return self
                .process_sse_event(event, expected_id, response_limit)
                .await;
        }
        if line.starts_with(':') {
            return Ok(None);
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        if field == "data" {
            event.data.push(value.to_string());
        }
        Ok(None)
    }

    async fn process_sse_event(
        &self,
        event: &mut SseEvent,
        expected_id: Option<u64>,
        response_limit: usize,
    ) -> Result<Option<Value>, RuntimeFailure> {
        if event.data.is_empty() {
            return Ok(None);
        }
        let data = event.data.join("\n");
        event.data.clear();

        let message: Value = serde_json::from_str(&data).map_err(|err| {
            RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                format!("invalid JSON-RPC SSE data: {err}"),
            )
        })?;
        self.process_jsonrpc_message(message, expected_id, response_limit)
            .await
    }

    async fn process_jsonrpc_message(
        &self,
        message: Value,
        expected_id: Option<u64>,
        response_limit: usize,
    ) -> Result<Option<Value>, RuntimeFailure> {
        if let Value::Array(messages) = message {
            for message in messages {
                if let Some(result) = self
                    .process_single_jsonrpc_message(message, expected_id, response_limit)
                    .await?
                {
                    return Ok(Some(result));
                }
            }
            return Ok(None);
        }
        self.process_single_jsonrpc_message(message, expected_id, response_limit)
            .await
    }

    async fn process_single_jsonrpc_message(
        &self,
        message: Value,
        expected_id: Option<u64>,
        response_limit: usize,
    ) -> Result<Option<Value>, RuntimeFailure> {
        if let Some(request_id) = message.get("id").cloned()
            && message.get("method").is_some()
        {
            self.handle_upstream_request(request_id, &message, response_limit)
                .await?;
            return Ok(None);
        }

        let Some(expected_id) = expected_id else {
            return Ok(None);
        };
        if !jsonrpc_id_matches(&message, expected_id) {
            return Ok(None);
        }
        if let Some(error) = message.get("error") {
            return Err(RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                format!(
                    "upstream HTTP JSON-RPC error: {}",
                    jsonrpc_error_summary(error)
                ),
            ));
        }
        Ok(Some(message.get("result").cloned().unwrap_or(Value::Null)))
    }

    async fn handle_upstream_request(
        &self,
        request_id: Value,
        message: &Value,
        response_limit: usize,
    ) -> Result<(), RuntimeFailure> {
        let response = upstream_request_response(&self.effective, &request_id, message);
        Box::pin(self.send_message(response, response_limit, None)).await?;
        Ok(())
    }
}

#[derive(Default)]
struct SseEvent {
    data: Vec<String>,
}

async fn read_limited_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, RuntimeFailure> {
    if let Some(length) = response.content_length()
        && length > limit as u64
    {
        return Err(RuntimeFailure::oversized(
            ErrorCode::OversizedResponse,
            format!("HTTP response length {length} exceeds limit {limit}"),
        ));
    }

    let mut total = 0usize;
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| {
            RuntimeFailure::transport(
                ErrorCode::HttpError,
                format_reqwest_error("failed to read HTTP body", err),
            )
        })?;
        total = total.checked_add(chunk.len()).ok_or_else(|| {
            RuntimeFailure::oversized(
                ErrorCode::OversizedResponse,
                "HTTP response length overflow",
            )
        })?;
        if total > limit {
            return Err(RuntimeFailure::oversized(
                ErrorCode::OversizedResponse,
                format!("HTTP response exceeds limit {limit}"),
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

pub(super) fn format_reqwest_error(context: &str, err: reqwest::Error) -> String {
    format!("{}: {}", context, err.without_url())
}

pub(super) fn session_id_from_headers(headers: &reqwest::header::HeaderMap) -> Option<String> {
    headers
        .get(SESSION_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.trim().is_empty())
        .map(ToString::to_string)
}

fn jsonrpc_id_matches(message: &Value, expected_id: u64) -> bool {
    match message.get("id") {
        Some(Value::Number(number)) => number.as_u64() == Some(expected_id),
        Some(Value::String(text)) => text == &expected_id.to_string(),
        _ => false,
    }
}

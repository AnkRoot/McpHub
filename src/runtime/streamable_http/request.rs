use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderName, HeaderValue};
use serde_json::Value;

use super::{PROTOCOL_VERSION_HEADER, SESSION_ID_HEADER};
use crate::config::EffectiveServerConfig;
use crate::domain::{ErrorCode, MCP_PROTOCOL_VERSION};
use crate::runtime::RuntimeFailure;

pub(super) fn serialize_jsonrpc_body(message: &Value) -> Result<Vec<u8>, RuntimeFailure> {
    serde_json::to_vec(message).map_err(|err| {
        RuntimeFailure::transport(
            ErrorCode::TransportUnknown,
            format!("failed to serialize HTTP JSON-RPC message: {err}"),
        )
    })
}

pub(super) fn build_post_request(
    client: &reqwest::Client,
    url: &str,
    effective: &EffectiveServerConfig,
    body: Vec<u8>,
    session_id: Option<String>,
) -> Result<reqwest::RequestBuilder, RuntimeFailure> {
    let mut request = apply_configured_headers(client.post(url), effective)?
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json, text/event-stream")
        .header(PROTOCOL_VERSION_HEADER, MCP_PROTOCOL_VERSION)
        .body(body);
    if let Some(session_id) = session_id {
        request = request.header(SESSION_ID_HEADER, session_id);
    }
    Ok(request)
}

pub(super) fn build_delete_request(
    client: &reqwest::Client,
    url: String,
    effective: &EffectiveServerConfig,
    session_id: String,
) -> reqwest::RequestBuilder {
    apply_configured_headers_best_effort(client.delete(url), effective)
        .header(PROTOCOL_VERSION_HEADER, MCP_PROTOCOL_VERSION)
        .header(SESSION_ID_HEADER, session_id)
}

fn apply_configured_headers(
    mut request: reqwest::RequestBuilder,
    effective: &EffectiveServerConfig,
) -> Result<reqwest::RequestBuilder, RuntimeFailure> {
    for (name, value) in &effective.headers {
        let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|err| {
            RuntimeFailure::transport(
                ErrorCode::HttpError,
                format!("invalid HTTP header name `{name}`: {err}"),
            )
        })?;
        let header_value = HeaderValue::from_str(value).map_err(|err| {
            RuntimeFailure::transport(
                ErrorCode::HttpError,
                format!("invalid HTTP header value for `{name}`: {err}"),
            )
        })?;
        request = request.header(header_name, header_value);
    }
    Ok(request)
}

fn apply_configured_headers_best_effort(
    mut request: reqwest::RequestBuilder,
    effective: &EffectiveServerConfig,
) -> reqwest::RequestBuilder {
    for (name, value) in &effective.headers {
        let Ok(header_name) = HeaderName::from_bytes(name.as_bytes()) else {
            continue;
        };
        let Ok(header_value) = HeaderValue::from_str(value) else {
            continue;
        };
        request = request.header(header_name, header_value);
    }
    request
}

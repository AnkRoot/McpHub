use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::time::timeout;

use crate::config::EffectiveServerConfig;
use crate::domain::{ErrorCode, HTTP_MAX_IN_FLIGHT, PER_RUNTIME_QUEUE_LIMIT, RuntimeLimits};

#[cfg(test)]
use super::permit::ActiveGuard;
use super::protocol::initialize_params;
use super::transport_runtime::RuntimeActivity;
use super::{
    RuntimeCallPermit, RuntimeFailure, RuntimeQueueReservation, UpstreamTool, parse_tools_list,
};

const PROTOCOL_VERSION_HEADER: &str = "MCP-Protocol-Version";
const SESSION_ID_HEADER: &str = "Mcp-Session-Id";

mod request;
mod response;

use request::{build_delete_request, build_post_request, serialize_jsonrpc_body};
use response::{format_reqwest_error, session_id_from_headers};

#[derive(Debug)]
pub(super) struct StreamableHttpRuntime {
    effective: EffectiveServerConfig,
    client: reqwest::Client,
    state: Mutex<HttpState>,
    initialize_lock: Mutex<()>,
    activity: RuntimeActivity,
    next_id: AtomicU64,
}

#[derive(Debug, Default)]
struct HttpState {
    session_id: Option<String>,
    initialized: bool,
}

impl StreamableHttpRuntime {
    pub(super) fn new(effective: EffectiveServerConfig) -> Result<Self, RuntimeFailure> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|err| {
                RuntimeFailure::transport(
                    ErrorCode::HttpError,
                    format!("failed to build HTTP client: {err}"),
                )
            })?;

        Ok(Self {
            effective,
            client,
            state: Mutex::new(HttpState::default()),
            initialize_lock: Mutex::new(()),
            activity: RuntimeActivity::new(PER_RUNTIME_QUEUE_LIMIT, HTTP_MAX_IN_FLIGHT),
            next_id: AtomicU64::new(1),
        })
    }

    pub(super) async fn list_tools(
        &self,
        limits: RuntimeLimits,
    ) -> Result<Vec<UpstreamTool>, RuntimeFailure> {
        if self.is_poisoned() {
            return Err(RuntimeFailure::runtime_non_reusable(
                ErrorCode::RuntimeBusy,
                "HTTP runtime is poisoned",
            ));
        }
        let _guard = self.activity.active_guard();
        self.run_timed(
            limits.initialize_timeout,
            RuntimeFailure::timeout(ErrorCode::InitializeTimeout, "HTTP tools/list timed out"),
            self.list_tools_inner(limits),
        )
        .await
    }

    pub(super) fn try_reserve_call_queue(&self) -> Result<RuntimeQueueReservation, RuntimeFailure> {
        self.activity
            .try_reserve_queue("HTTP runtime queue is full")
    }

    pub(super) async fn acquire_call_permit(
        &self,
        reservation: RuntimeQueueReservation,
        wait_timeout: Duration,
    ) -> Result<RuntimeCallPermit, RuntimeFailure> {
        self.activity
            .acquire_in_flight(
                reservation,
                wait_timeout,
                ErrorCode::CallTimeout,
                "timed out waiting for HTTP runtime",
                "HTTP runtime is closed",
            )
            .await
    }

    pub(super) async fn acquire_metadata_permit(
        &self,
        wait_timeout: Duration,
    ) -> Result<RuntimeCallPermit, RuntimeFailure> {
        self.activity
            .acquire_permit(
                wait_timeout,
                ErrorCode::InitializeTimeout,
                "HTTP metadata queue is full",
                "timed out waiting for HTTP metadata operation",
                "HTTP runtime is closed",
            )
            .await
    }

    pub(super) async fn ensure_initialized_for_call(
        &self,
        limits: RuntimeLimits,
    ) -> Result<(), RuntimeFailure> {
        if self.is_poisoned() {
            return Err(RuntimeFailure::runtime_non_reusable(
                ErrorCode::RuntimeBusy,
                "HTTP runtime is poisoned",
            ));
        }
        let _guard = self.activity.active_guard();
        self.run_timed(
            limits.initialize_timeout,
            RuntimeFailure::timeout(
                ErrorCode::InitializeTimeout,
                "HTTP initialize timed out before tools/call was sent",
            ),
            self.ensure_initialized(limits),
        )
        .await
    }

    pub(super) async fn call_tool(
        &self,
        tool: &str,
        args: Value,
        limits: RuntimeLimits,
    ) -> Result<Value, RuntimeFailure> {
        if self.is_poisoned() {
            return Err(RuntimeFailure::runtime_non_reusable(
                ErrorCode::RuntimeBusy,
                "HTTP runtime is poisoned",
            ));
        }
        let _guard = self.activity.active_guard();
        self.run_timed(
            limits.call_timeout,
            RuntimeFailure::timeout(
                ErrorCode::TimeoutUnknown,
                format!("HTTP tools/call timed out after request may have been sent: {tool}"),
            ),
            self.call_tool_inner(tool, args, limits),
        )
        .await
    }

    pub(super) fn in_flight(&self) -> usize {
        self.activity.in_flight()
    }

    pub(super) fn busy(&self) -> usize {
        self.activity.busy()
    }

    #[cfg(test)]
    pub(super) fn test_active_guard(&self) -> ActiveGuard<'_> {
        self.activity.active_guard()
    }

    #[cfg(test)]
    pub(super) fn test_poison(&self) {
        self.activity.poison();
    }

    #[cfg(test)]
    pub(super) async fn test_mark_initialized(&self) {
        self.state.lock().await.initialized = true;
    }

    #[cfg(test)]
    pub(super) async fn test_set_session_id(&self, session_id: &str) {
        self.state.lock().await.session_id = Some(session_id.to_string());
    }

    pub(super) fn is_poisoned(&self) -> bool {
        self.activity.is_poisoned()
    }

    pub(super) async fn close(&self) {
        let (url, session_id) = {
            let state = self.state.lock().await;
            (self.effective.url.clone(), state.session_id.clone())
        };
        let (Some(url), Some(session_id)) = (url, session_id) else {
            return;
        };

        let request = build_delete_request(&self.client, url, &self.effective, session_id);
        let _ = timeout(Duration::from_secs(2), request.send()).await;
    }

    async fn run_timed<T, F>(
        &self,
        duration: Duration,
        timeout_failure: RuntimeFailure,
        operation: F,
    ) -> Result<T, RuntimeFailure>
    where
        F: Future<Output = Result<T, RuntimeFailure>>,
    {
        timeout(duration, operation).await.map_err(|_| {
            self.activity.poison();
            timeout_failure
        })?
    }

    async fn list_tools_inner(
        &self,
        limits: RuntimeLimits,
    ) -> Result<Vec<UpstreamTool>, RuntimeFailure> {
        self.ensure_initialized(limits).await?;
        let id = self.next_request_id();
        let result = self
            .send_message(
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "tools/list",
                    "params": {},
                }),
                limits.metadata_response_limit,
                Some(id),
            )
            .await?
            .ok_or_else(|| {
                RuntimeFailure::transport(
                    ErrorCode::TransportUnknown,
                    "HTTP tools/list returned no response",
                )
            })?;
        parse_tools_list(&result)
    }

    async fn call_tool_inner(
        &self,
        tool: &str,
        args: Value,
        limits: RuntimeLimits,
    ) -> Result<Value, RuntimeFailure> {
        debug_assert!(
            self.state.lock().await.initialized,
            "call_tool_inner requires initialized HTTP runtime"
        );
        let id = self.next_request_id();
        self.send_message(
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": { "name": tool, "arguments": args },
            }),
            limits.inline_response_limit,
            Some(id),
        )
        .await?
        .ok_or_else(|| {
            RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                "HTTP tools/call returned no response",
            )
        })
    }

    async fn ensure_initialized(&self, limits: RuntimeLimits) -> Result<(), RuntimeFailure> {
        if self.state.lock().await.initialized {
            return Ok(());
        }

        let _initialize_guard = self.initialize_lock.lock().await;
        if self.state.lock().await.initialized {
            return Ok(());
        }

        let id = self.next_request_id();
        self.send_message(
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "initialize",
                "params": initialize_params(&self.effective),
            }),
            limits.metadata_response_limit,
            Some(id),
        )
        .await?
        .ok_or_else(|| {
            RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                "HTTP initialize returned no response",
            )
        })?;

        self.send_message(
            json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized",
                "params": {},
            }),
            limits.metadata_response_limit,
            None,
        )
        .await?;

        self.state.lock().await.initialized = true;
        Ok(())
    }

    fn next_request_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    async fn send_message(
        &self,
        message: Value,
        response_limit: usize,
        expected_id: Option<u64>,
    ) -> Result<Option<Value>, RuntimeFailure> {
        let url = self.effective.url.as_ref().ok_or_else(|| {
            RuntimeFailure::transport(ErrorCode::HttpError, "Streamable HTTP runtime missing URL")
        })?;
        let body = serialize_jsonrpc_body(&message)?;
        let session_id = self.state.lock().await.session_id.clone();

        let request = build_post_request(&self.client, url, &self.effective, body, session_id)?;

        let mut sent_guard = expected_id.map(|_| self.activity.sent_request_guard());
        let response = request.send().await.map_err(|err| {
            RuntimeFailure::transport(
                ErrorCode::HttpError,
                format_reqwest_error("HTTP request failed", err),
            )
        })?;
        if let Some(session_id) = session_id_from_headers(response.headers()) {
            self.state.lock().await.session_id = Some(session_id);
        }

        let status = response.status();
        if status.as_u16() == 202 && expected_id.is_none() {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(RuntimeFailure::transport(
                ErrorCode::HttpError,
                format!("HTTP endpoint returned status {status}"),
            ));
        }
        if expected_id.is_some() && status.as_u16() == 202 {
            return Err(RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                "HTTP request expected a JSON-RPC response but received 202 Accepted",
            ));
        }

        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        let result = if content_type.starts_with("text/event-stream") {
            self.read_sse_response(response, response_limit, expected_id)
                .await
        } else {
            self.read_json_response(response, response_limit, expected_id)
                .await
        };
        let expected_response_completed = if expected_id.is_some() {
            matches!(result, Ok(Some(_)))
        } else {
            result.is_ok()
        };
        if expected_response_completed && let Some(guard) = &mut sent_guard {
            guard.disarm();
        }
        result
    }
}

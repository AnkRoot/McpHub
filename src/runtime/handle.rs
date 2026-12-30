use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::domain::RuntimeLimits;

use super::failure::RuntimeFailure;
use super::permit::{RuntimeCallPermit, RuntimeQueueReservation};
use super::stdio::StdioRuntime;
use super::streamable_http::StreamableHttpRuntime;
use super::tool::UpstreamTool;

#[derive(Debug, Clone)]
#[allow(private_interfaces)]
pub(super) enum RuntimeHandle {
    Stdio(Arc<StdioRuntime>),
    StreamableHttp(Arc<StreamableHttpRuntime>),
}

impl RuntimeHandle {
    pub(super) async fn ensure_initialized(
        &self,
        limits: RuntimeLimits,
    ) -> Result<(), RuntimeFailure> {
        match self {
            Self::Stdio(runtime) => runtime.ensure_initialized_for_call(limits).await,
            Self::StreamableHttp(runtime) => runtime.ensure_initialized_for_call(limits).await,
        }
    }

    pub(super) async fn list_tools(
        &self,
        limits: RuntimeLimits,
    ) -> Result<Vec<UpstreamTool>, RuntimeFailure> {
        match self {
            Self::Stdio(runtime) => runtime.list_tools(limits).await,
            Self::StreamableHttp(runtime) => runtime.list_tools(limits).await,
        }
    }

    pub(super) fn try_reserve_call_queue(&self) -> Result<RuntimeQueueReservation, RuntimeFailure> {
        match self {
            Self::Stdio(runtime) => runtime.try_reserve_call_queue(),
            Self::StreamableHttp(runtime) => runtime.try_reserve_call_queue(),
        }
    }

    pub(super) async fn acquire_call_permit(
        &self,
        reservation: RuntimeQueueReservation,
        wait_timeout: Duration,
    ) -> Result<RuntimeCallPermit, RuntimeFailure> {
        match self {
            Self::Stdio(runtime) => runtime.acquire_call_permit(reservation, wait_timeout).await,
            Self::StreamableHttp(runtime) => {
                runtime.acquire_call_permit(reservation, wait_timeout).await
            }
        }
    }

    pub(super) async fn acquire_metadata_permit(
        &self,
        wait_timeout: Duration,
    ) -> Result<RuntimeCallPermit, RuntimeFailure> {
        match self {
            Self::Stdio(runtime) => runtime.acquire_metadata_permit(wait_timeout).await,
            Self::StreamableHttp(runtime) => runtime.acquire_metadata_permit(wait_timeout).await,
        }
    }

    pub(super) async fn call_tool_with_permit(
        &self,
        tool: &str,
        args: Value,
        limits: RuntimeLimits,
        _permit: RuntimeCallPermit,
    ) -> Result<Value, RuntimeFailure> {
        match self {
            Self::Stdio(runtime) => runtime.call_tool(tool, args, limits).await,
            Self::StreamableHttp(runtime) => runtime.call_tool(tool, args, limits).await,
        }
    }

    pub(super) fn in_flight(&self) -> usize {
        match self {
            Self::Stdio(runtime) => runtime.in_flight(),
            Self::StreamableHttp(runtime) => runtime.in_flight(),
        }
    }

    pub(super) fn busy(&self) -> usize {
        match self {
            Self::Stdio(runtime) => runtime.busy(),
            Self::StreamableHttp(runtime) => runtime.busy(),
        }
    }

    pub(super) fn is_idle(&self) -> bool {
        self.in_flight() == 0 && self.busy() == 0
    }

    pub(super) fn process_ids(&self) -> Vec<u32> {
        match self {
            Self::Stdio(runtime) => runtime.process_id().into_iter().collect(),
            Self::StreamableHttp(_) => Vec::new(),
        }
    }

    pub(super) fn is_poisoned(&self) -> bool {
        match self {
            Self::Stdio(runtime) => runtime.is_poisoned(),
            Self::StreamableHttp(runtime) => runtime.is_poisoned(),
        }
    }

    pub(super) fn same_instance(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Stdio(left), Self::Stdio(right)) => Arc::ptr_eq(left, right),
            (Self::StreamableHttp(left), Self::StreamableHttp(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }

    pub(super) async fn close(&self) {
        match self {
            Self::Stdio(runtime) => runtime.close().await,
            Self::StreamableHttp(runtime) => runtime.close().await,
        }
    }
}

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::domain::{ErrorCode, IsolationScope, RuntimeKey};

use super::failure::RuntimeFailure;
use super::handle::RuntimeHandle;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeSummary {
    pub server: String,
    pub isolation_scope: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_age_ms: Option<u128>,
    pub in_flight: usize,
    pub idle_for_ms: u128,
}

#[derive(Debug, Clone)]
pub(super) enum RuntimeSlot {
    Opening(OpeningRuntime),
    Open(RuntimeEntry),
    Backoff(RuntimeBackoff),
}

impl RuntimeSlot {
    pub(super) fn summary(&self, now: Instant) -> RuntimeSummary {
        match self {
            Self::Open(entry) => entry.summary(runtime_entry_lifecycle(entry), None, None, now),
            Self::Opening(opening) => opening.summary(now),
            Self::Backoff(backoff) => backoff.summary(),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct OpeningRuntime {
    pub(super) server: String,
    pub(super) isolation_scope: IsolationScope,
    pub(super) signal: Arc<OpeningSignal>,
    pub(super) started_at: Instant,
}

impl OpeningRuntime {
    fn summary(&self, now: Instant) -> RuntimeSummary {
        let state_age_ms = now.duration_since(self.started_at).as_millis();
        RuntimeSummary {
            server: self.server.clone(),
            isolation_scope: self.isolation_scope.as_str().to_string(),
            state: RuntimeLifecycle::Opening.as_str().to_string(),
            reason: None,
            state_age_ms: Some(state_age_ms),
            in_flight: 0,
            idle_for_ms: 0,
        }
    }
}

#[derive(Debug)]
pub(super) struct OpeningSignal {
    pub(super) done_tx: watch::Sender<bool>,
    pub(super) call_waiters: Arc<Semaphore>,
    cancelled: AtomicBool,
}

impl OpeningSignal {
    pub(super) fn new(done_tx: watch::Sender<bool>, call_waiters: Arc<Semaphore>) -> Self {
        Self {
            done_tx,
            call_waiters,
            cancelled: AtomicBool::new(false),
        }
    }

    pub(super) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        let _ = self.done_tx.send(true);
    }

    pub(super) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(super) fn try_reserve_call_waiter(&self) -> Result<OwnedSemaphorePermit, RuntimeFailure> {
        self.call_waiters.clone().try_acquire_owned().map_err(|_| {
            RuntimeFailure::runtime(ErrorCode::RuntimeBusy, "runtime opening call queue is full")
        })
    }
}

#[derive(Debug, Clone)]
pub(super) struct RuntimeEntry {
    pub(super) server: String,
    pub(super) isolation_scope: IsolationScope,
    pub(super) handle: RuntimeHandle,
    pub(super) last_used: Instant,
}

impl RuntimeEntry {
    fn summary(
        &self,
        lifecycle: RuntimeLifecycle,
        reason: Option<String>,
        state_age_ms: Option<u128>,
        now: Instant,
    ) -> RuntimeSummary {
        RuntimeSummary {
            server: self.server.clone(),
            isolation_scope: self.isolation_scope.as_str().to_string(),
            state: lifecycle.as_str().to_string(),
            reason,
            state_age_ms,
            in_flight: self.handle.in_flight(),
            idle_for_ms: now.duration_since(self.last_used).as_millis(),
        }
    }
}

#[derive(Debug)]
pub(super) struct RetiringRuntime {
    pub(super) key: RuntimeKey,
    pub(super) entry: RuntimeEntry,
    pub(super) reason: RuntimeRetireReason,
    pub(super) since: Instant,
}

impl RetiringRuntime {
    pub(super) fn summary(&self, now: Instant) -> RuntimeSummary {
        self.entry.summary(
            RuntimeLifecycle::Retiring,
            Some(self.reason.as_str().to_string()),
            Some(now.duration_since(self.since).as_millis()),
            now,
        )
    }
}

#[derive(Debug)]
pub(super) struct ClosingRuntime {
    pub(super) id: u64,
    pub(super) key: RuntimeKey,
    pub(super) entry: RuntimeEntry,
    pub(super) reason: RuntimeCloseReason,
    pub(super) since: Instant,
}

impl ClosingRuntime {
    pub(super) fn summary(&self, now: Instant) -> RuntimeSummary {
        self.entry.summary(
            RuntimeLifecycle::Closing,
            Some(self.reason.as_str().to_string()),
            Some(now.duration_since(self.since).as_millis()),
            now,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RuntimeRetireReason {
    ConfigInvalidated,
    NonReusableFailure,
}

impl RuntimeRetireReason {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::ConfigInvalidated => "config_invalidated",
            Self::NonReusableFailure => "non_reusable_failure",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RuntimeCloseReason {
    CapacityEviction,
    ConfigInvalidated,
    NonReusableFailure,
    IdleTimeout,
    Poisoned,
    RetiringDrained,
    ConnectionClosed,
    RuntimeOpenCancelled,
    MemoryPressure,
    Shutdown,
}

impl RuntimeCloseReason {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::CapacityEviction => "capacity_eviction",
            Self::ConfigInvalidated => "config_invalidated",
            Self::NonReusableFailure => "non_reusable_failure",
            Self::IdleTimeout => "idle_timeout",
            Self::Poisoned => "poisoned",
            Self::RetiringDrained => "retiring_drained",
            Self::ConnectionClosed => "connection_closed",
            Self::RuntimeOpenCancelled => "runtime_open_cancelled",
            Self::MemoryPressure => "memory_pressure",
            Self::Shutdown => "shutdown",
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct RuntimeBackoff {
    pub(super) server: String,
    pub(super) isolation_scope: IsolationScope,
    pub(super) until: Instant,
    pub(super) failure: RuntimeFailure,
}

impl RuntimeBackoff {
    fn summary(&self) -> RuntimeSummary {
        RuntimeSummary {
            server: self.server.clone(),
            isolation_scope: self.isolation_scope.as_str().to_string(),
            state: RuntimeLifecycle::Backoff.as_str().to_string(),
            reason: Some(self.failure.code.as_str().to_string()),
            state_age_ms: None,
            in_flight: 0,
            idle_for_ms: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RuntimeLifecycle {
    Opening,
    Open,
    Poisoned,
    Retiring,
    Closing,
    Backoff,
}

impl RuntimeLifecycle {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Opening => "opening",
            Self::Open => "open",
            Self::Poisoned => "poisoned",
            Self::Retiring => "retiring",
            Self::Closing => "closing",
            Self::Backoff => "backoff",
        }
    }
}

pub(super) fn runtime_slot_state(slot: &RuntimeSlot) -> String {
    runtime_slot_lifecycle(slot).as_str().to_string()
}

fn runtime_slot_lifecycle(slot: &RuntimeSlot) -> RuntimeLifecycle {
    match slot {
        RuntimeSlot::Open(entry) => runtime_entry_lifecycle(entry),
        RuntimeSlot::Opening(_) => RuntimeLifecycle::Opening,
        RuntimeSlot::Backoff(_) => RuntimeLifecycle::Backoff,
    }
}

pub(super) fn runtime_entry_lifecycle(entry: &RuntimeEntry) -> RuntimeLifecycle {
    if entry.handle.is_poisoned() {
        RuntimeLifecycle::Poisoned
    } else {
        RuntimeLifecycle::Open
    }
}

pub(super) fn sort_runtime_summaries(summaries: &mut [RuntimeSummary]) {
    summaries.sort_by(|a, b| {
        a.server
            .cmp(&b.server)
            .then_with(|| a.isolation_scope.cmp(&b.isolation_scope))
    });
}

pub(super) fn runtime_is_connection_scoped(slot: &RuntimeSlot, prefix: &str) -> bool {
    match slot {
        RuntimeSlot::Open(entry) => runtime_entry_is_connection_scoped(entry, prefix),
        RuntimeSlot::Opening(opening) => opening.isolation_scope.as_str().starts_with(prefix),
        RuntimeSlot::Backoff(backoff) => backoff.isolation_scope.as_str().starts_with(prefix),
    }
}

pub(super) fn runtime_entry_is_connection_scoped(entry: &RuntimeEntry, prefix: &str) -> bool {
    entry.isolation_scope.as_str().starts_with(prefix)
}

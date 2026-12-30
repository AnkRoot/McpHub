use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::time::timeout;

use crate::config::{EffectiveServerConfig, TransportKind};
use crate::domain::{
    ErrorCode, HTTP_MAX_IN_FLIGHT, IsolationScope, PER_RUNTIME_QUEUE_LIMIT, RuntimeKey,
    STDIO_MAX_IN_FLIGHT,
};

use super::failure::RuntimeFailure;
use super::handle::RuntimeHandle;
use super::pool::RuntimePool;
use super::registry::RuntimeRegistry;
use super::state::{
    OpeningRuntime, OpeningSignal, RuntimeBackoff, RuntimeCloseReason, RuntimeEntry,
    RuntimeRetireReason, RuntimeSlot,
};
use super::stdio::StdioRuntime;
use super::streamable_http::StreamableHttpRuntime;

enum OpenReservation {
    Ready(Arc<OpeningSignal>),
    WaitForCapacity {
        generation: u64,
        message: &'static str,
    },
}

const CAPACITY_WAIT_CLOSING_MESSAGE: &str = "runtime close timed out before replacement could open";
const CAPACITY_WAIT_BUSY_MESSAGE: &str =
    "maximum open runtimes reached and no runtime became evictable";

/// Snapshot of the state `reserve_open_slot_locked` needs while the runtime map
/// lock is held. Bundling it keeps the helper's argument list manageable.
struct ReservationContext<'a> {
    registry: &'a mut RuntimeRegistry,
    pending_close: &'a mut Vec<(u64, RuntimeHandle)>,
    pending_open_cancel: &'a mut Vec<Arc<OpeningSignal>>,
    key: &'a RuntimeKey,
    isolation_scope: &'a IsolationScope,
    server: &'a str,
    transport: TransportKind,
}

impl RuntimePool {
    pub(super) async fn get_or_open(
        &self,
        key: RuntimeKey,
        isolation_scope: IsolationScope,
        effective: EffectiveServerConfig,
        deadline: Instant,
        timeout_code: ErrorCode,
    ) -> Result<RuntimeHandle, RuntimeFailure> {
        self.get_or_open_with_call_waiter(
            key,
            isolation_scope,
            effective,
            deadline,
            timeout_code,
            None,
        )
        .await
    }

    pub(super) async fn get_or_open_for_call(
        &self,
        key: RuntimeKey,
        isolation_scope: IsolationScope,
        effective: EffectiveServerConfig,
        deadline: Instant,
        timeout_code: ErrorCode,
        opening_call_waiter: &mut Option<OwnedSemaphorePermit>,
    ) -> Result<RuntimeHandle, RuntimeFailure> {
        self.get_or_open_with_call_waiter(
            key,
            isolation_scope,
            effective,
            deadline,
            timeout_code,
            Some(opening_call_waiter),
        )
        .await
    }

    async fn get_or_open_with_call_waiter(
        &self,
        key: RuntimeKey,
        isolation_scope: IsolationScope,
        effective: EffectiveServerConfig,
        deadline: Instant,
        timeout_code: ErrorCode,
        mut opening_call_waiter: Option<&mut Option<OwnedSemaphorePermit>>,
    ) -> Result<RuntimeHandle, RuntimeFailure> {
        loop {
            let mut opening_wait = None;
            let mut pending_close = Vec::new();
            let mut pending_open_cancel = Vec::new();
            let reserved = {
                let mut registry = self.lock_registry();
                if registry.is_shutting_down() {
                    return Err(runtime_pool_shutting_down());
                }
                let now = Instant::now();
                if matches!(registry.slot(&key), Some(RuntimeSlot::Open(entry)) if entry.handle.is_poisoned())
                    && let Some(RuntimeSlot::Open(entry)) = registry.remove_slot(&key)
                {
                    if entry.handle.is_idle() {
                        pending_close.push(registry.begin_close(
                            key.clone(),
                            entry,
                            RuntimeCloseReason::Poisoned,
                        ));
                    } else {
                        registry.push_retiring(super::state::RetiringRuntime {
                            key: key.clone(),
                            entry,
                            reason: RuntimeRetireReason::NonReusableFailure,
                            since: now,
                        });
                    }
                }

                let reserved = if let Some(slot) = registry.slot_mut(&key) {
                    match slot {
                        RuntimeSlot::Open(entry) => {
                            entry.last_used = now;
                            let handle = entry.handle.clone();
                            drop(registry);
                            return Ok(handle);
                        }
                        RuntimeSlot::Opening(opening) => {
                            if let Some(waiter) = opening_call_waiter.as_deref_mut()
                                && waiter.is_none()
                            {
                                *waiter = Some(opening.signal.try_reserve_call_waiter()?);
                            }
                            opening_wait =
                                Some((opening.signal.done_tx.subscribe(), opening.signal.clone()));
                            None
                        }
                        RuntimeSlot::Backoff(backoff) if now < backoff.until => {
                            let failure = backoff.failure.clone();
                            drop(registry);
                            return Err(failure);
                        }
                        RuntimeSlot::Backoff(_) => {
                            registry.remove_slot(&key);
                            Some(self.reserve_open_slot_locked(&mut ReservationContext {
                                registry: &mut registry,
                                pending_close: &mut pending_close,
                                pending_open_cancel: &mut pending_open_cancel,
                                key: &key,
                                isolation_scope: &isolation_scope,
                                server: effective.id.as_str(),
                                transport: effective.transport,
                            }))
                        }
                    }
                } else {
                    Some(self.reserve_open_slot_locked(&mut ReservationContext {
                        registry: &mut registry,
                        pending_close: &mut pending_close,
                        pending_open_cancel: &mut pending_open_cancel,
                        key: &key,
                        isolation_scope: &isolation_scope,
                        server: effective.id.as_str(),
                        transport: effective.transport,
                    }))
                };
                drop(registry);
                for (id, handle) in pending_close.drain(..) {
                    self.spawn_registered_close(id, handle);
                }
                for signal in pending_open_cancel.drain(..) {
                    signal.cancel();
                }
                reserved
            };

            if let Some((mut done_rx, opening_signal)) = opening_wait {
                if opening_signal.is_cancelled() {
                    return Err(runtime_open_cancelled());
                }
                let remaining = runtime_open_remaining(deadline, timeout_code)?;
                if timeout(remaining, done_rx.changed()).await.is_err() {
                    return Err(RuntimeFailure::timeout(
                        timeout_code,
                        "runtime opening timed out while waiting for another opener",
                    ));
                }
                if opening_signal.is_cancelled() {
                    return Err(runtime_open_cancelled());
                }
                continue;
            }

            let reservation = reserved.expect("runtime reservation is present");
            let signal = match reservation {
                OpenReservation::WaitForCapacity {
                    generation,
                    message,
                } => {
                    self.wait_for_capacity_before_open(generation, deadline, timeout_code, message)
                        .await?;
                    continue;
                }
                OpenReservation::Ready(signal) => signal,
            };

            let opening_guard = OpeningGuard::new(self, key.clone(), signal.clone());
            self.sweep_memory_pressure().await;
            let result = match self.ensure_resource_safe_before_open() {
                Ok(()) => Self::open_runtime(effective.clone()),
                Err(failure) => Err(failure),
            };
            let opened = self.finish_open(
                key.clone(),
                isolation_scope.clone(),
                effective.id.as_str().to_string(),
                &signal,
                result,
            );
            opening_guard.disarm();
            return opened;
        }
    }

    fn reserve_open_slot_locked(
        &self,
        reservation: &mut ReservationContext<'_>,
    ) -> OpenReservation {
        let ReservationContext {
            registry,
            pending_close,
            pending_open_cancel,
            key: key_ref,
            isolation_scope: scope_ref,
            server: server_ref,
            transport,
        } = reservation;
        let key: &RuntimeKey = key_ref;
        let isolation_scope: &IsolationScope = scope_ref;
        let server: &str = server_ref;
        let transport = *transport;
        let invalidated_keys = registry
            .iter_slots()
            .filter_map(|(candidate_key, slot)| {
                let same_server_scope = match slot {
                    RuntimeSlot::Open(entry) => {
                        entry.server == server && &entry.isolation_scope == isolation_scope
                    }
                    RuntimeSlot::Opening(opening) => {
                        opening.server == server && &opening.isolation_scope == isolation_scope
                    }
                    RuntimeSlot::Backoff(backoff) => {
                        backoff.server == server && &backoff.isolation_scope == isolation_scope
                    }
                };
                (candidate_key != key && same_server_scope).then(|| candidate_key.clone())
            })
            .collect::<Vec<_>>();
        for invalidated_key in invalidated_keys {
            let Some(slot) = registry.remove_slot(&invalidated_key) else {
                continue;
            };
            match slot {
                RuntimeSlot::Open(entry) if entry.handle.is_idle() => {
                    pending_close.push(registry.begin_close(
                        invalidated_key,
                        entry,
                        RuntimeCloseReason::ConfigInvalidated,
                    ));
                }
                RuntimeSlot::Open(entry) => {
                    registry.push_retiring(super::state::RetiringRuntime {
                        key: invalidated_key,
                        entry,
                        reason: RuntimeRetireReason::ConfigInvalidated,
                        since: Instant::now(),
                    });
                }
                RuntimeSlot::Opening(opening) => {
                    pending_open_cancel.push(opening.signal);
                }
                RuntimeSlot::Backoff(_) => {}
            }
        }

        let generation = self.capacity.generation();
        let occupied = registry.occupied_count();
        if occupied >= self.max_open {
            // Closes already in flight free enough slots, so wait for them
            // instead of evicting an idle runtime unnecessarily.
            let required_closes = occupied + 1 - self.max_open;
            let evicted = if registry.closing_count() >= required_closes {
                None
            } else {
                take_capacity_eviction(registry)
            };
            let waiting_on_close = evicted.is_some() || !registry.is_closing_empty();
            if let Some((evicted_key, evicted_entry)) = evicted {
                pending_close.push(registry.begin_close(
                    evicted_key,
                    evicted_entry,
                    RuntimeCloseReason::CapacityEviction,
                ));
            }
            return OpenReservation::WaitForCapacity {
                generation,
                message: if waiting_on_close {
                    CAPACITY_WAIT_CLOSING_MESSAGE
                } else {
                    CAPACITY_WAIT_BUSY_MESSAGE
                },
            };
        }
        let (done_tx, _done_rx) = watch::channel(false);
        let signal = Arc::new(OpeningSignal::new(
            done_tx,
            Arc::new(Semaphore::new(opening_call_waiter_limit(transport))),
        ));
        registry.begin_opening(
            key.clone(),
            OpeningRuntime {
                server: server.to_string(),
                isolation_scope: isolation_scope.clone(),
                signal: signal.clone(),
                started_at: Instant::now(),
            },
        );
        OpenReservation::Ready(signal)
    }

    async fn wait_for_capacity_before_open(
        &self,
        generation: u64,
        deadline: Instant,
        timeout_code: ErrorCode,
        message: &'static str,
    ) -> Result<(), RuntimeFailure> {
        let remaining = runtime_open_remaining(deadline, timeout_code)?;
        timeout(remaining, self.capacity.wait_for_change(generation))
            .await
            .map_err(|_| RuntimeFailure::timeout(timeout_code, message))
    }

    fn open_runtime(effective: EffectiveServerConfig) -> Result<RuntimeHandle, RuntimeFailure> {
        match effective.transport {
            TransportKind::Stdio => Ok(RuntimeHandle::Stdio(Arc::new(StdioRuntime::spawn(
                effective,
            )?))),
            TransportKind::StreamableHttp => Ok(RuntimeHandle::StreamableHttp(Arc::new(
                StreamableHttpRuntime::new(effective)?,
            ))),
        }
    }

    fn finish_open(
        &self,
        key: RuntimeKey,
        isolation_scope: IsolationScope,
        server: String,
        signal: &Arc<OpeningSignal>,
        result: Result<RuntimeHandle, RuntimeFailure>,
    ) -> Result<RuntimeHandle, RuntimeFailure> {
        match result {
            Ok(handle) => {
                let return_handle = handle.clone();
                let close_target = {
                    let mut registry = self.lock_registry();
                    let cancelled = signal.is_cancelled();
                    registry.finish_opening_success(
                        &key,
                        signal,
                        RuntimeEntry {
                            server,
                            isolation_scope,
                            handle,
                            last_used: Instant::now(),
                        },
                        cancelled,
                    )
                };
                let _ = signal.done_tx.send(true);
                self.tick_capacity();
                if let Some((id, close_handle)) = close_target {
                    self.spawn_registered_close(id, close_handle);
                    return Err(runtime_open_cancelled());
                }
                Ok(return_handle)
            }
            Err(failure) => {
                let cancelled = signal.is_cancelled();
                {
                    let mut registry = self.lock_registry();
                    if failure.code == ErrorCode::ResourceBudgetExceeded {
                        registry.cancel_opening(&key, signal);
                    } else {
                        let cancelled = signal.is_cancelled();
                        registry.finish_opening_failure(
                            &key,
                            signal,
                            RuntimeBackoff {
                                server,
                                isolation_scope,
                                until: Instant::now() + self.initialize_failure_backoff,
                                failure: failure.clone(),
                            },
                            cancelled,
                        );
                    }
                }
                let _ = signal.done_tx.send(true);
                self.tick_capacity();
                if cancelled {
                    Err(runtime_open_cancelled())
                } else {
                    Err(failure)
                }
            }
        }
    }

    pub(super) fn after_use<T>(
        &self,
        key: &RuntimeKey,
        handle: &RuntimeHandle,
        result: &Result<T, RuntimeFailure>,
        backoff_on_failure: bool,
    ) {
        let failure = result
            .as_ref()
            .err()
            .filter(|err| err.non_reusable)
            .cloned();
        if let Some(failure) = failure {
            let mut registry = self.lock_registry();
            let current_matches = matches!(
                registry.slot(key),
                Some(RuntimeSlot::Open(entry)) if entry.handle.same_instance(handle)
            );
            if current_matches && let Some(RuntimeSlot::Open(entry)) = registry.remove_slot(key) {
                let shutting_down = registry.is_shutting_down();
                if backoff_on_failure && !shutting_down {
                    registry.insert_backoff(
                        key.clone(),
                        RuntimeBackoff {
                            server: entry.server.clone(),
                            isolation_scope: entry.isolation_scope.clone(),
                            until: Instant::now() + self.initialize_failure_backoff,
                            failure,
                        },
                    );
                }
                if shutting_down || !entry.handle.is_idle() {
                    registry.push_retiring(super::state::RetiringRuntime {
                        key: key.clone(),
                        entry,
                        reason: RuntimeRetireReason::NonReusableFailure,
                        since: Instant::now(),
                    });
                } else {
                    let (id, handle) = registry.begin_close(
                        key.clone(),
                        entry,
                        RuntimeCloseReason::NonReusableFailure,
                    );
                    drop(registry);
                    self.spawn_registered_close(id, handle);
                }
            }
        } else {
            let mut registry = self.lock_registry();
            if let Some(RuntimeSlot::Open(entry)) = registry.slot_mut(key)
                && entry.handle.same_instance(handle)
            {
                entry.last_used = Instant::now();
            }
        }
        // The call that just finished may have made a runtime idle and therefore
        // evictable, so wake anyone waiting for pool capacity.
        self.tick_capacity();
    }

    pub(super) fn spawn_registered_close(&self, id: u64, handle: RuntimeHandle) {
        let (start_tx, start_rx) = oneshot::channel();
        let closing_guard = self.recorded_close_guard(id);
        let task = tokio::spawn(async move {
            let _ = start_rx.await;
            let _closing_guard = closing_guard;
            handle.close().await;
        });
        self.close_tasks
            .lock()
            .expect("runtime close task mutex poisoned")
            .insert(id, task);
        let _ = start_tx.send(());
    }
}

fn runtime_open_cancelled() -> RuntimeFailure {
    RuntimeFailure::runtime(
        ErrorCode::RuntimeBusy,
        "runtime opening was cancelled before it became available",
    )
}

fn runtime_pool_shutting_down() -> RuntimeFailure {
    RuntimeFailure::runtime(
        ErrorCode::RuntimeBusy,
        "runtime pool is shutting down before a replacement can open",
    )
}

pub(super) fn take_capacity_eviction(
    registry: &mut RuntimeRegistry,
) -> Option<(RuntimeKey, RuntimeEntry)> {
    let open_candidate = registry
        .iter_slots()
        .filter_map(|(key, slot)| match slot {
            RuntimeSlot::Open(entry) if entry.handle.is_idle() => {
                Some((entry.last_used, key.clone()))
            }
            _ => None,
        })
        .min_by_key(|(last_used, _)| *last_used);
    let retiring_candidate = registry
        .iter_retiring()
        .enumerate()
        .filter(|(_, runtime)| runtime.entry.handle.is_idle())
        .map(|(index, runtime)| (runtime.entry.last_used, index))
        .min_by_key(|(last_used, _)| *last_used);

    let evict_retiring = match (&open_candidate, &retiring_candidate) {
        (Some((open_used, _)), Some((retiring_used, _))) => retiring_used < open_used,
        (None, Some(_)) => true,
        _ => false,
    };
    if evict_retiring {
        let (_, index) = retiring_candidate?;
        let runtime = registry.remove_retiring(index);
        return Some((runtime.key, runtime.entry));
    }

    let (_, open_key) = open_candidate?;
    match registry.remove_slot(&open_key) {
        Some(RuntimeSlot::Open(entry)) => Some((open_key, entry)),
        Some(slot) => {
            registry.restore_slot(open_key, slot);
            None
        }
        None => None,
    }
}

fn opening_call_waiter_limit(transport: TransportKind) -> usize {
    let runtime_queue_capacity = match transport {
        TransportKind::Stdio => PER_RUNTIME_QUEUE_LIMIT + STDIO_MAX_IN_FLIGHT,
        TransportKind::StreamableHttp => PER_RUNTIME_QUEUE_LIMIT + HTTP_MAX_IN_FLIGHT,
    };
    // One call may already be the opener; cap additional opening waiters so
    // opener + waiters cannot exceed the target runtime queue capacity.
    runtime_queue_capacity.saturating_sub(1)
}

fn runtime_open_remaining(
    deadline: Instant,
    timeout_code: ErrorCode,
) -> Result<Duration, RuntimeFailure> {
    deadline
        .checked_duration_since(Instant::now())
        .ok_or_else(|| {
            RuntimeFailure::timeout(
                timeout_code,
                "runtime opening timeout expired before runtime became available",
            )
        })
}

struct OpeningGuard<'a> {
    pool: &'a RuntimePool,
    key: RuntimeKey,
    signal: Arc<OpeningSignal>,
    armed: bool,
}

impl<'a> OpeningGuard<'a> {
    fn new(pool: &'a RuntimePool, key: RuntimeKey, signal: Arc<OpeningSignal>) -> Self {
        Self {
            pool,
            key,
            signal,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for OpeningGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }

        let mut registry = self.pool.lock_registry();
        registry.cancel_opening(&self.key, &self.signal);
        drop(registry);
        let _ = self.signal.done_tx.send(true);
        self.pool.tick_capacity();
    }
}

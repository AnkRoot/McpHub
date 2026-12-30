use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard};
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::admission::RuntimeCallTicket;
use super::failure::RuntimeFailure;
use super::handle::RuntimeHandle;
use super::permit::{CapacitySignal, CapacityTickGuard, RuntimeQueueReservation};
use super::registry::RuntimeRegistry;
use super::resource_budget::{ProcessResourceBudget, ProcessResourceSummary};
use super::state::{RuntimeSlot, RuntimeSummary};
use super::tool::UpstreamTool;
use crate::config::EffectiveServerConfig;
use crate::domain::{
    DEFAULT_INITIALIZE_FAILURE_BACKOFF_SECS, ErrorCategory, ErrorCode, GLOBAL_CALL_ADMISSION_LIMIT,
    IsolationScope, PER_SESSION_QUEUED_CALL_LIMIT, RuntimeKey, RuntimeLimits,
};

#[derive(Debug)]
pub struct RuntimePool {
    pub(super) idle_ttl: Duration,
    pub(super) max_open: usize,
    pub(super) initialize_failure_backoff: Duration,
    pub(super) registry: Arc<StdMutex<RuntimeRegistry>>,
    pub(super) capacity: Arc<CapacitySignal>,
    pub(super) admission: Arc<Semaphore>,
    pub(super) session_admission: StdMutex<HashMap<String, Arc<Semaphore>>>,
    pub(super) close_tasks: Arc<StdMutex<HashMap<u64, JoinHandle<()>>>>,
    pub(super) resource_budget: ProcessResourceBudget,
    pub(super) client_pids: StdMutex<HashMap<u32, usize>>,
}

pub(super) struct ClosingTaskGuard {
    registry: Arc<StdMutex<RuntimeRegistry>>,
    capacity: Arc<CapacitySignal>,
    close_tasks: Arc<StdMutex<HashMap<u64, JoinHandle<()>>>>,
    id: u64,
}

impl Drop for ClosingTaskGuard {
    fn drop(&mut self) {
        self.close_tasks
            .lock()
            .expect("runtime close task mutex poisoned")
            .remove(&self.id);
        self.registry
            .lock()
            .expect("runtime registry mutex poisoned")
            .finish_closing(self.id);
        self.capacity.tick();
    }
}

fn remaining_call_time(deadline: Instant) -> Result<Duration, RuntimeFailure> {
    remaining_time(
        deadline,
        ErrorCode::CallTimeout,
        "call timeout expired while waiting in runtime queue",
    )
}

fn remaining_initialize_time(deadline: Instant) -> Result<Duration, RuntimeFailure> {
    remaining_time(
        deadline,
        ErrorCode::InitializeTimeout,
        "initialize timeout expired while waiting in runtime queue",
    )
}

fn remaining_time(
    deadline: Instant,
    code: ErrorCode,
    message: &'static str,
) -> Result<Duration, RuntimeFailure> {
    deadline
        .checked_duration_since(Instant::now())
        .ok_or_else(|| RuntimeFailure::timeout(code, message))
}

fn initialize_limits_for_deadline(
    limits: RuntimeLimits,
    deadline: Instant,
) -> Result<RuntimeLimits, RuntimeFailure> {
    Ok(limits.with_initialize_timeout(remaining_initialize_time(deadline)?))
}

fn initialize_deadline_for_call(limits: RuntimeLimits, call_deadline: Instant) -> Instant {
    let initialize_deadline = Instant::now() + limits.initialize_timeout;
    std::cmp::min(initialize_deadline, call_deadline)
}

fn call_limits_for_deadline(
    limits: RuntimeLimits,
    deadline: Instant,
) -> Result<RuntimeLimits, RuntimeFailure> {
    Ok(limits.with_call_timeout(remaining_call_time(deadline)?))
}

fn metadata_phase_failure(mut failure: RuntimeFailure) -> RuntimeFailure {
    if failure.category == ErrorCategory::Oversized && failure.code == ErrorCode::OversizedResponse
    {
        failure.code = ErrorCode::OversizedMetadata;
    }
    failure
}

async fn run_with_use_guard<T, F>(
    pool: &RuntimePool,
    key: RuntimeKey,
    handle: RuntimeHandle,
    completed_failure_backoff: bool,
    operation: F,
) -> Result<T, RuntimeFailure>
where
    F: Future<Output = Result<T, RuntimeFailure>>,
{
    let mut use_guard = RuntimeUseGuard::new(pool, key, handle, completed_failure_backoff);
    let result = operation.await;
    use_guard.finish(&result);
    result
}

enum CallTargetPreflight {
    ExistingOpen {
        handle: RuntimeHandle,
        reservation: RuntimeQueueReservation,
    },
    Opening {
        waiter: OwnedSemaphorePermit,
    },
    Missing,
}

struct RuntimeUseGuard<'a> {
    pool: &'a RuntimePool,
    key: RuntimeKey,
    handle: RuntimeHandle,
    completed_failure_backoff: bool,
    finished: bool,
}

impl<'a> RuntimeUseGuard<'a> {
    fn new(
        pool: &'a RuntimePool,
        key: RuntimeKey,
        handle: RuntimeHandle,
        completed_failure_backoff: bool,
    ) -> Self {
        Self {
            pool,
            key,
            handle,
            completed_failure_backoff,
            finished: false,
        }
    }

    fn finish<T>(&mut self, result: &Result<T, RuntimeFailure>) {
        self.pool.after_use(
            &self.key,
            &self.handle,
            result,
            self.completed_failure_backoff,
        );
        self.finished = true;
    }
}

impl Drop for RuntimeUseGuard<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let result: Result<(), RuntimeFailure> = Err(RuntimeFailure::runtime_non_reusable(
            ErrorCode::RuntimeBusy,
            "runtime use was cancelled before completion",
        ));
        self.pool.after_use(&self.key, &self.handle, &result, false);
    }
}

impl RuntimePool {
    pub fn new(idle_ttl_secs: u64, max_open: usize) -> Self {
        assert!(idle_ttl_secs > 0, "runtime idle_ttl must be greater than 0");
        assert!(max_open > 0, "runtime max_open must be greater than 0");
        Self {
            idle_ttl: Duration::from_secs(idle_ttl_secs),
            max_open,
            initialize_failure_backoff: Duration::from_secs(
                DEFAULT_INITIALIZE_FAILURE_BACKOFF_SECS,
            ),
            registry: Arc::new(StdMutex::new(RuntimeRegistry::new())),
            capacity: CapacitySignal::new(),
            admission: Arc::new(Semaphore::new(GLOBAL_CALL_ADMISSION_LIMIT)),
            session_admission: StdMutex::new(HashMap::new()),
            close_tasks: Arc::new(StdMutex::new(HashMap::new())),
            resource_budget: ProcessResourceBudget::default(),
            client_pids: StdMutex::new(HashMap::new()),
        }
    }

    pub(super) fn lock_registry(&self) -> StdMutexGuard<'_, RuntimeRegistry> {
        self.registry
            .lock()
            .expect("runtime registry mutex poisoned")
    }

    pub(super) fn lock_session_admission(
        &self,
    ) -> StdMutexGuard<'_, HashMap<String, Arc<Semaphore>>> {
        self.session_admission
            .lock()
            .expect("runtime session admission mutex poisoned")
    }

    pub(crate) fn begin_shutdown(&self) {
        self.lock_registry().begin_shutdown();
        self.capacity.tick();
    }

    pub(super) fn recorded_close_guard(&self, id: u64) -> ClosingTaskGuard {
        ClosingTaskGuard {
            registry: self.registry.clone(),
            capacity: self.capacity.clone(),
            close_tasks: self.close_tasks.clone(),
            id,
        }
    }

    pub(super) async fn abort_close_tasks(&self) {
        let tasks = std::mem::take(
            &mut *self
                .close_tasks
                .lock()
                .expect("runtime close task mutex poisoned"),
        )
        .into_values()
        .collect::<Vec<_>>();
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }

    /// Announces that capacity may have changed. Callers use this after an
    /// operation that can make an occupied runtime idle or evictable.
    pub(super) fn tick_capacity(&self) {
        self.capacity.tick();
    }

    pub(super) async fn wait_for_closing_until(&self, deadline: Instant) -> bool {
        loop {
            let generation = self.capacity.generation();
            if self.lock_registry().is_closing_empty() {
                return true;
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            if timeout(remaining, self.capacity.wait_for_change(generation))
                .await
                .is_err()
            {
                return false;
            }
        }
    }

    pub async fn list_tools(
        &self,
        effective: EffectiveServerConfig,
        isolation_scope: IsolationScope,
        limits: RuntimeLimits,
    ) -> Result<Vec<UpstreamTool>, RuntimeFailure> {
        let deadline = Instant::now() + limits.initialize_timeout;
        let key = effective.runtime_key(&isolation_scope);
        let handle = self
            .get_or_open(
                key.clone(),
                isolation_scope,
                effective,
                deadline,
                ErrorCode::InitializeTimeout,
            )
            .await?;
        let remaining_limits = initialize_limits_for_deadline(limits, deadline)?;
        run_with_use_guard(self, key, handle.clone(), true, async move {
            let result = {
                let _permit = handle
                    .acquire_metadata_permit(remaining_initialize_time(deadline)?)
                    .await?;
                if handle.is_poisoned() {
                    Err(RuntimeFailure::runtime_non_reusable(
                        ErrorCode::RuntimeBusy,
                        "runtime became unavailable before metadata refresh was sent",
                    ))
                } else {
                    handle.list_tools(remaining_limits).await
                }
            };
            result.map_err(metadata_phase_failure)
        })
        .await
    }

    pub async fn acquire_call_ticket(
        &self,
        session_id: &str,
        limits: RuntimeLimits,
        effective: EffectiveServerConfig,
        isolation_scope: IsolationScope,
    ) -> Result<RuntimeCallTicket, RuntimeFailure> {
        let deadline = Instant::now() + limits.call_timeout;
        let key = effective.runtime_key(&isolation_scope);
        let mut preflight = self.preflight_call_target(&key)?;
        if let CallTargetPreflight::ExistingOpen { reservation, .. } = &mut preflight {
            reservation.set_capacity_tick(CapacityTickGuard::new(&self.capacity));
        }
        let global_permit = self.admission.clone().try_acquire_owned().map_err(|_| {
            RuntimeFailure::runtime(
                ErrorCode::RuntimeBusy,
                "global call admission queue is full",
            )
        })?;
        let session_admission = self.session_admission(session_id);
        let session_permit = session_admission.try_acquire_owned().map_err(|_| {
            RuntimeFailure::runtime(ErrorCode::RuntimeBusy, "session queued call limit reached")
        })?;

        let (handle, reservation) = match preflight {
            CallTargetPreflight::ExistingOpen {
                handle,
                reservation,
            } => (handle, reservation),
            CallTargetPreflight::Opening { waiter } => {
                let mut opening_call_waiter = Some(waiter);
                let handle = self
                    .get_or_open_for_call(
                        key.clone(),
                        isolation_scope,
                        effective,
                        deadline,
                        ErrorCode::CallTimeout,
                        &mut opening_call_waiter,
                    )
                    .await?;
                let mut reservation = handle.try_reserve_call_queue()?;
                reservation.set_capacity_tick(CapacityTickGuard::new(&self.capacity));
                (handle, reservation)
            }
            CallTargetPreflight::Missing => {
                let mut opening_call_waiter = None;
                let handle = self
                    .get_or_open_for_call(
                        key.clone(),
                        isolation_scope,
                        effective,
                        deadline,
                        ErrorCode::CallTimeout,
                        &mut opening_call_waiter,
                    )
                    .await?;
                let mut reservation = handle.try_reserve_call_queue()?;
                reservation.set_capacity_tick(CapacityTickGuard::new(&self.capacity));
                (handle, reservation)
            }
        };
        self.ensure_initialized_before_call(&key, &handle, limits, deadline)
            .await?;
        let permit = handle
            .acquire_call_permit(reservation, remaining_call_time(deadline)?)
            .await?;
        let remaining_limits = call_limits_for_deadline(limits, deadline)?;
        Ok(RuntimeCallTicket::new(
            key,
            handle,
            global_permit,
            session_permit,
            permit,
            remaining_limits,
        ))
    }

    pub async fn call_tool_with_ticket(
        &self,
        ticket: RuntimeCallTicket,
        tool: &str,
        args: Value,
    ) -> Result<Value, RuntimeFailure> {
        let RuntimeCallTicket {
            key,
            handle,
            _global_permit,
            _session_permit,
            permit,
            remaining_limits,
        } = ticket;
        run_with_use_guard(self, key, handle.clone(), false, async move {
            let permit = permit;
            if handle.is_poisoned() {
                drop(permit);
                Err(RuntimeFailure::runtime_non_reusable(
                    ErrorCode::RuntimeBusy,
                    "runtime became unavailable before call was sent",
                ))
            } else {
                handle
                    .call_tool_with_permit(tool, args, remaining_limits, permit)
                    .await
            }
        })
        .await
    }

    async fn ensure_initialized_before_call(
        &self,
        key: &RuntimeKey,
        handle: &RuntimeHandle,
        limits: RuntimeLimits,
        deadline: Instant,
    ) -> Result<(), RuntimeFailure> {
        let initialize_deadline = initialize_deadline_for_call(limits, deadline);
        let remaining_limits = initialize_limits_for_deadline(limits, initialize_deadline)?;
        run_with_use_guard(self, key.clone(), handle.clone(), true, async move {
            let result = {
                let _permit = handle
                    .acquire_metadata_permit(remaining_initialize_time(initialize_deadline)?)
                    .await?;
                if handle.is_poisoned() {
                    Err(RuntimeFailure::runtime_non_reusable(
                        ErrorCode::RuntimeBusy,
                        "runtime became unavailable before initialize completed for call",
                    ))
                } else {
                    handle.ensure_initialized(remaining_limits).await
                }
            };
            result.map_err(metadata_phase_failure)
        })
        .await
    }

    fn preflight_call_target(
        &self,
        key: &RuntimeKey,
    ) -> Result<CallTargetPreflight, RuntimeFailure> {
        let mut runtimes = self.lock_registry();
        if runtimes.is_shutting_down() {
            return Err(RuntimeFailure::runtime(
                ErrorCode::RuntimeBusy,
                "runtime pool is shutting down",
            ));
        }
        let now = Instant::now();
        match runtimes.slot_mut(key) {
            Some(RuntimeSlot::Opening(opening)) => Ok(CallTargetPreflight::Opening {
                waiter: opening.signal.try_reserve_call_waiter()?,
            }),
            Some(RuntimeSlot::Open(entry)) if !entry.handle.is_poisoned() => {
                entry.last_used = now;
                let handle = entry.handle.clone();
                let reservation = handle.try_reserve_call_queue()?;
                Ok(CallTargetPreflight::ExistingOpen {
                    handle,
                    reservation,
                })
            }
            Some(RuntimeSlot::Open(_)) => Ok(CallTargetPreflight::Missing),
            Some(RuntimeSlot::Backoff(backoff)) if now < backoff.until => {
                Err(backoff.failure.clone())
            }
            Some(RuntimeSlot::Backoff(_)) => {
                runtimes.remove_slot(key);
                Ok(CallTargetPreflight::Missing)
            }
            None => Ok(CallTargetPreflight::Missing),
        }
    }

    fn session_admission(&self, session_id: &str) -> Arc<Semaphore> {
        let mut sessions = self.lock_session_admission();
        sessions
            .entry(session_id.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(PER_SESSION_QUEUED_CALL_LIMIT)))
            .clone()
    }

    pub fn state_for_key(&self, key: &RuntimeKey) -> Option<String> {
        self.lock_registry().state_for_key(key)
    }

    pub fn summaries(&self) -> Vec<RuntimeSummary> {
        self.lock_registry().summaries()
    }

    pub fn resource_summary(&self) -> ProcessResourceSummary {
        let process_ids = self.observed_process_ids();
        self.resource_budget.summary(&process_ids)
    }

    pub(crate) fn register_client_pid(&self, pid: u32) {
        if pid != 0 {
            let mut client_pids = self
                .client_pids
                .lock()
                .expect("runtime client pid mutex poisoned");
            *client_pids.entry(pid).or_default() += 1;
        }
    }

    pub(crate) fn unregister_client_pid(&self, pid: u32) {
        let mut client_pids = self
            .client_pids
            .lock()
            .expect("runtime client pid mutex poisoned");
        let Some(count) = client_pids.get_mut(&pid) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count == 0 {
            client_pids.remove(&pid);
        }
    }

    fn observed_process_ids(&self) -> Vec<u32> {
        let mut process_ids = self
            .lock_registry()
            .process_ids()
            .into_iter()
            .collect::<HashSet<_>>();
        process_ids.extend(
            self.client_pids
                .lock()
                .expect("runtime client pid mutex poisoned")
                .keys()
                .copied(),
        );
        process_ids.into_iter().collect()
    }

    pub(super) fn ensure_resource_safe_before_open(&self) -> Result<(), RuntimeFailure> {
        let process_ids = self.observed_process_ids();
        self.resource_budget.ensure_open_safe(&process_ids)
    }

    pub(super) fn under_memory_pressure(&self) -> bool {
        let process_ids = self.observed_process_ids();
        self.resource_budget.under_memory_pressure(&process_ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remaining_runtime_limits_preserve_subsecond_deadline() {
        let limits = RuntimeLimits {
            inline_response_limit: 1024,
            metadata_response_limit: 1024,
            single_raw_schema_limit: 1024,
            initialize_timeout: Duration::from_secs(8),
            call_timeout: Duration::from_secs(60),
        };
        let deadline = Instant::now() + Duration::from_millis(250);

        let call_adjusted = call_limits_for_deadline(limits, deadline).unwrap();
        let initialize_adjusted = initialize_limits_for_deadline(limits, deadline).unwrap();

        assert!(call_adjusted.call_timeout > Duration::ZERO);
        assert!(call_adjusted.call_timeout <= Duration::from_millis(250));
        assert!(call_adjusted.call_timeout < Duration::from_secs(1));
        assert!(initialize_adjusted.initialize_timeout > Duration::ZERO);
        assert!(initialize_adjusted.initialize_timeout <= Duration::from_millis(250));
        assert!(initialize_adjusted.initialize_timeout < Duration::from_secs(1));
    }

    #[test]
    fn initialize_deadline_for_call_uses_shorter_initialize_budget() {
        let limits = RuntimeLimits {
            inline_response_limit: 1024,
            metadata_response_limit: 1024,
            single_raw_schema_limit: 1024,
            initialize_timeout: Duration::from_millis(50),
            call_timeout: Duration::from_secs(60),
        };
        let call_deadline = Instant::now() + Duration::from_secs(60);
        let initialize_deadline = initialize_deadline_for_call(limits, call_deadline);
        let remaining = remaining_initialize_time(initialize_deadline).unwrap();

        assert!(remaining > Duration::ZERO);
        assert!(remaining <= Duration::from_millis(50));
        assert!(remaining < Duration::from_secs(1));
    }

    #[test]
    fn initialize_deadline_for_call_never_exceeds_call_budget() {
        let limits = RuntimeLimits {
            inline_response_limit: 1024,
            metadata_response_limit: 1024,
            single_raw_schema_limit: 1024,
            initialize_timeout: Duration::from_secs(8),
            call_timeout: Duration::from_secs(60),
        };
        let call_deadline = Instant::now() + Duration::from_millis(50);
        let initialize_deadline = initialize_deadline_for_call(limits, call_deadline);
        let remaining = remaining_initialize_time(initialize_deadline).unwrap();

        assert!(remaining > Duration::ZERO);
        assert!(remaining <= Duration::from_millis(50));
        assert!(remaining < Duration::from_secs(1));
    }
}

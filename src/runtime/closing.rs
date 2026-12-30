use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::time::timeout;

use crate::domain::RuntimeKey;

use super::handle::RuntimeHandle;
use super::lifecycle::take_capacity_eviction;
use super::pool::RuntimePool;
use super::registry::RuntimeRegistry;
use super::state::{
    OpeningSignal, RetiringRuntime, RuntimeCloseReason, RuntimeEntry, RuntimeSlot,
    runtime_entry_is_connection_scoped, runtime_is_connection_scoped,
};

impl RuntimePool {
    fn collect_close_target(
        &self,
        registry: &mut RuntimeRegistry,
        handles: &mut Vec<(u64, RuntimeHandle)>,
        signals: &mut Vec<Arc<OpeningSignal>>,
        key: RuntimeKey,
        slot: RuntimeSlot,
        reason: RuntimeCloseReason,
    ) {
        match slot {
            RuntimeSlot::Open(entry) => handles.push(registry.begin_close(key, entry, reason)),
            RuntimeSlot::Opening(opening) => signals.push(opening.signal),
            RuntimeSlot::Backoff(_) => {}
        }
    }

    pub async fn sweep_idle(&self) {
        let now = Instant::now();
        let mut handles = Vec::new();
        {
            let mut registry = self.lock_registry();
            let keys: Vec<_> = registry
                .iter_slots()
                .filter_map(|(key, slot)| match slot {
                    RuntimeSlot::Open(entry)
                        if entry.handle.is_idle()
                            && (entry.handle.is_poisoned()
                                || now.duration_since(entry.last_used) >= self.idle_ttl) =>
                    {
                        Some(key.clone())
                    }
                    RuntimeSlot::Backoff(backoff) if now >= backoff.until => Some(key.clone()),
                    _ => None,
                })
                .collect();
            for key in keys {
                if let Some(RuntimeSlot::Open(entry)) = registry.remove_slot(&key) {
                    let reason = idle_close_reason(&entry, now, self.idle_ttl)
                        .expect("removed idle runtime must have a close reason");
                    handles.push(registry.begin_close(key, entry, reason));
                }
            }
            drain_retiring_locked(
                &mut registry,
                &mut handles,
                RuntimeCloseReason::RetiringDrained,
                |runtime| runtime.entry.handle.is_idle(),
            );
        }
        self.close_handles(&handles).await;
    }

    pub async fn sweep_memory_pressure(&self) {
        loop {
            if !self.under_memory_pressure() {
                return;
            }
            let handle = {
                let mut registry = self.lock_registry();
                take_capacity_eviction(&mut registry).map(|(key, entry)| {
                    registry.begin_close(key, entry, RuntimeCloseReason::MemoryPressure)
                })
            };
            let Some(handle) = handle else {
                return;
            };
            self.close_handles(&[handle]).await;
        }
    }

    pub fn close_session(&self, session_id: &str) {
        self.lock_session_admission().remove(session_id);
    }

    pub async fn close_connection(&self, connection_id: &str) {
        let prefix = format!("connection:{connection_id}:");
        let (handles, signals) = {
            let mut registry = self.lock_registry();
            let keys: Vec<_> = registry
                .iter_slots()
                .filter(|(_, slot)| runtime_is_connection_scoped(slot, &prefix))
                .map(|(key, _)| key.clone())
                .collect();
            let mut handles = Vec::new();
            let mut signals = Vec::new();
            for key in keys {
                if let Some(slot) = registry.remove_slot(&key) {
                    self.collect_close_target(
                        &mut registry,
                        &mut handles,
                        &mut signals,
                        key,
                        slot,
                        RuntimeCloseReason::ConnectionClosed,
                    );
                }
            }
            drain_retiring_locked(
                &mut registry,
                &mut handles,
                RuntimeCloseReason::ConnectionClosed,
                |runtime| runtime_entry_is_connection_scoped(&runtime.entry, &prefix),
            );
            (handles, signals)
        };
        cancel_openers(signals);
        self.close_handles(&handles).await;
    }

    fn cancel_visible_openers(&self) {
        let signals = {
            let registry = self.lock_registry();
            registry
                .iter_slots()
                .filter_map(|(_, slot)| match slot {
                    RuntimeSlot::Opening(opening) => Some(opening.signal.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        cancel_openers(signals);
    }

    fn take_all_close_targets(&self) -> (Vec<(u64, RuntimeHandle)>, Vec<Arc<OpeningSignal>>) {
        let mut registry = self.lock_registry();
        let mut handles = Vec::new();
        let mut signals = Vec::new();
        let slots = registry.take_slots();
        for (key, slot) in slots {
            self.collect_close_target(
                &mut registry,
                &mut handles,
                &mut signals,
                key,
                slot,
                RuntimeCloseReason::Shutdown,
            );
        }
        drain_retiring_locked(
            &mut registry,
            &mut handles,
            RuntimeCloseReason::Shutdown,
            |_| true,
        );
        (handles, signals)
    }

    fn spawn_close_handles(&self, handles: &[(u64, RuntimeHandle)]) {
        for (id, handle) in handles {
            self.spawn_registered_close(*id, handle.clone());
        }
    }

    async fn wait_for_close_tasks(&self, ids: &[u64]) {
        loop {
            let generation = self.capacity.generation();
            let remaining = {
                let tasks = self
                    .close_tasks
                    .lock()
                    .expect("runtime close task mutex poisoned");
                ids.iter().any(|id| tasks.contains_key(id))
            };
            if !remaining {
                return;
            }
            self.capacity.wait_for_change(generation).await;
        }
    }

    async fn close_handles(&self, handles: &[(u64, RuntimeHandle)]) {
        let ids = handles.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        self.spawn_close_handles(handles);
        self.wait_for_close_tasks(&ids).await;
    }

    pub(crate) async fn close_all_until(&self, deadline: Instant) -> bool {
        self.begin_shutdown();
        self.cancel_visible_openers();
        let openings_done = self.wait_for_openings_until(deadline).await;
        let (handles, signals) = self.take_all_close_targets();
        cancel_openers(signals);
        self.spawn_close_handles(&handles);
        openings_done && self.wait_for_closing_until(deadline).await
    }

    pub(crate) async fn finish_shutdown_cleanup_until(&self, deadline: Instant) -> bool {
        if !self.wait_for_openings_until(deadline).await {
            self.abort_close_tasks().await;
            return false;
        }
        if self.wait_for_closing_until(deadline).await {
            return true;
        }
        // A close future can outlive the reporting budget. Abort it so the
        // lifecycle guard can release its registry record and the daemon can
        // finish shutdown without retaining the profile lock forever.
        self.abort_close_tasks().await;
        false
    }

    async fn wait_for_openings_until(&self, deadline: Instant) -> bool {
        loop {
            let generation = self.capacity.generation();
            if self.lock_registry().opening_count() == 0 {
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
}

fn drain_retiring_locked<F>(
    registry: &mut RuntimeRegistry,
    handles: &mut Vec<(u64, RuntimeHandle)>,
    reason: RuntimeCloseReason,
    mut should_close: F,
) where
    F: FnMut(&RetiringRuntime) -> bool,
{
    let retiring = registry.take_retiring();
    let mut still_retiring = Vec::new();
    for runtime in retiring {
        if should_close(&runtime) {
            handles.push(registry.begin_close(runtime.key, runtime.entry, reason));
        } else {
            still_retiring.push(runtime);
        }
    }
    registry.replace_retiring(still_retiring);
}

fn cancel_openers(signals: Vec<Arc<OpeningSignal>>) {
    for signal in signals {
        signal.cancel();
    }
}

fn idle_close_reason(
    entry: &RuntimeEntry,
    now: Instant,
    idle_ttl: Duration,
) -> Option<RuntimeCloseReason> {
    if !entry.handle.is_idle() {
        return None;
    }
    if entry.handle.is_poisoned() {
        return Some(RuntimeCloseReason::Poisoned);
    }
    (now.duration_since(entry.last_used) >= idle_ttl).then_some(RuntimeCloseReason::IdleTimeout)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    use crate::config::{EffectiveServerConfig, TransportKind};
    use crate::domain::{IsolationScope, ServerId};

    use super::*;
    use crate::runtime::handle::RuntimeHandle;
    use crate::runtime::streamable_http::StreamableHttpRuntime;

    #[test]
    fn idle_close_reason_triggers_at_ttl_boundary() {
        let now = Instant::now();
        let entry = RuntimeEntry {
            server: "docs".to_string(),
            isolation_scope: IsolationScope::workspace("repo"),
            handle: RuntimeHandle::StreamableHttp(Arc::new(
                StreamableHttpRuntime::new(http_effective()).unwrap(),
            )),
            last_used: now.checked_sub(Duration::from_secs(1)).unwrap(),
        };

        assert_eq!(
            idle_close_reason(&entry, now, Duration::from_secs(1)),
            Some(RuntimeCloseReason::IdleTimeout)
        );
    }

    fn http_effective() -> EffectiveServerConfig {
        EffectiveServerConfig {
            id: ServerId::new("docs").unwrap(),
            transport: TransportKind::StreamableHttp,
            command_path: None,
            command_identity: None,
            args: Vec::new(),
            env: BTreeMap::new(),
            process_cwd: PathBuf::from("/"),
            workspace_root: None,
            url: Some("http://127.0.0.1:1/mcp".to_string()),
            headers: BTreeMap::new(),
            config_hash: "cfg".to_string(),
            process_context_hash: "ctx".to_string(),
            source_path: PathBuf::from("test"),
        }
    }
}

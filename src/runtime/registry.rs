use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use crate::domain::RuntimeKey;

use super::handle::RuntimeHandle;
use super::state::{
    ClosingRuntime, OpeningRuntime, OpeningSignal, RetiringRuntime, RuntimeBackoff,
    RuntimeCloseReason, RuntimeEntry, RuntimeLifecycle, RuntimeSlot, RuntimeSummary,
    runtime_slot_state, sort_runtime_summaries,
};

type RecordId = u64;
const BACKOFF_MAX_ENTRIES: usize = 256;

/// The single owner of every runtime lifecycle record.
///
/// A record stays in this map while it is opening, even after its visible
/// active slot is withdrawn. That makes capacity account for the operation
/// itself instead of for whether callers can still look it up by key.
#[derive(Debug)]
enum RuntimeRecord {
    Active {
        key: RuntimeKey,
        slot: RuntimeSlot,
        visible: bool,
    },
    Retiring(RetiringRuntime),
    Closing(ClosingRuntime),
}

impl RuntimeRecord {
    fn key(&self) -> &RuntimeKey {
        match self {
            Self::Active { key, .. } => key,
            Self::Retiring(runtime) => &runtime.key,
            Self::Closing(runtime) => &runtime.key,
        }
    }

    fn is_opening(&self) -> bool {
        matches!(
            self,
            Self::Active {
                slot: RuntimeSlot::Opening(_),
                ..
            }
        )
    }

    fn visible_slot(&self) -> Option<&RuntimeSlot> {
        match self {
            Self::Active {
                slot,
                visible: true,
                ..
            } => Some(slot),
            _ => None,
        }
    }

    fn visible_slot_mut(&mut self) -> Option<&mut RuntimeSlot> {
        match self {
            Self::Active {
                slot,
                visible: true,
                ..
            } => Some(slot),
            _ => None,
        }
    }
}

/// Lifecycle transitions are the only way production code moves records
/// between active, retiring, and closing states.
#[derive(Debug)]
pub(super) struct RuntimeRegistry {
    records: HashMap<RecordId, RuntimeRecord>,
    shutting_down: bool,
    next_record_id: RecordId,
}

impl RuntimeRegistry {
    pub(super) fn new() -> Self {
        Self {
            records: HashMap::new(),
            shutting_down: false,
            next_record_id: 1,
        }
    }

    fn allocate_record_id(&mut self) -> RecordId {
        let id = self.next_record_id;
        self.next_record_id = self.next_record_id.wrapping_add(1).max(1);
        id
    }

    fn active_record_id(&self, key: &RuntimeKey) -> Option<RecordId> {
        self.records.iter().find_map(|(id, record)| {
            (record.key() == key && record.visible_slot().is_some()).then_some(*id)
        })
    }

    fn opening_record_id(&self, key: &RuntimeKey, signal: &Arc<OpeningSignal>) -> Option<RecordId> {
        self.records.iter().find_map(|(id, record)| {
            let matches = match record {
                RuntimeRecord::Active {
                    key: record_key,
                    slot: RuntimeSlot::Opening(opening),
                    ..
                } => *record_key == *key && Arc::ptr_eq(&opening.signal, signal),
                _ => false,
            };
            matches.then_some(*id)
        })
    }

    pub(super) fn slot(&self, key: &RuntimeKey) -> Option<&RuntimeSlot> {
        let id = self.active_record_id(key)?;
        self.records.get(&id)?.visible_slot()
    }

    pub(super) fn slot_mut(&mut self, key: &RuntimeKey) -> Option<&mut RuntimeSlot> {
        let id = self.active_record_id(key)?;
        self.records.get_mut(&id)?.visible_slot_mut()
    }

    pub(super) fn contains_slot(&self, key: &RuntimeKey) -> bool {
        self.active_record_id(key).is_some()
    }

    pub(super) fn restore_slot(&mut self, key: RuntimeKey, slot: RuntimeSlot) {
        assert!(
            !self.contains_slot(&key),
            "runtime slot must be vacant when restored"
        );
        let id = self.allocate_record_id();
        self.records.insert(
            id,
            RuntimeRecord::Active {
                key,
                slot,
                visible: true,
            },
        );
    }

    #[cfg(test)]
    pub(super) fn insert_test_slot(&mut self, key: RuntimeKey, slot: RuntimeSlot) {
        self.restore_slot(key, slot);
    }

    /// Withdraws the visible slot. Opening records stay in the registry so
    /// their asynchronous operation continues to occupy capacity.
    pub(super) fn remove_slot(&mut self, key: &RuntimeKey) -> Option<RuntimeSlot> {
        let id = self.active_record_id(key)?;
        let is_opening = matches!(self.records.get(&id), Some(record) if record.is_opening());
        if is_opening {
            let record = self.records.get_mut(&id)?;
            let RuntimeRecord::Active {
                slot,
                visible: visible_flag,
                ..
            } = record
            else {
                unreachable!("opening record must be active")
            };
            *visible_flag = false;
            return Some(slot.clone());
        }

        match self.records.remove(&id) {
            Some(RuntimeRecord::Active { slot, .. }) => Some(slot),
            Some(record) => {
                self.records.insert(id, record);
                None
            }
            None => None,
        }
    }

    pub(super) fn iter_slots(&self) -> impl Iterator<Item = (&RuntimeKey, &RuntimeSlot)> {
        self.records.values().filter_map(|record| match record {
            RuntimeRecord::Active {
                key,
                slot,
                visible: true,
            } => Some((key, slot)),
            _ => None,
        })
    }

    pub(super) fn take_slots(&mut self) -> HashMap<RuntimeKey, RuntimeSlot> {
        let keys = self
            .iter_slots()
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        let mut slots = HashMap::with_capacity(keys.len());
        for key in keys {
            if let Some(slot) = self.remove_slot(&key) {
                slots.insert(key, slot);
            }
        }
        slots
    }

    pub(super) fn push_retiring(&mut self, runtime: RetiringRuntime) {
        let id = self.allocate_record_id();
        self.records.insert(id, RuntimeRecord::Retiring(runtime));
    }

    pub(super) fn iter_retiring(&self) -> impl Iterator<Item = &RetiringRuntime> {
        self.records.values().filter_map(|record| match record {
            RuntimeRecord::Retiring(runtime) => Some(runtime),
            _ => None,
        })
    }

    pub(super) fn take_retiring(&mut self) -> Vec<RetiringRuntime> {
        let ids = self
            .records
            .iter()
            .filter_map(|(id, record)| matches!(record, RuntimeRecord::Retiring(_)).then_some(*id))
            .collect::<Vec<_>>();
        ids.into_iter()
            .filter_map(|id| match self.records.remove(&id) {
                Some(RuntimeRecord::Retiring(runtime)) => Some(runtime),
                Some(record) => {
                    self.records.insert(id, record);
                    None
                }
                None => None,
            })
            .collect()
    }

    pub(super) fn replace_retiring(&mut self, retiring: Vec<RetiringRuntime>) {
        for runtime in retiring {
            self.push_retiring(runtime);
        }
    }

    pub(super) fn remove_retiring(&mut self, index: usize) -> RetiringRuntime {
        let id = self
            .records
            .iter()
            .filter_map(|(id, record)| matches!(record, RuntimeRecord::Retiring(_)).then_some(*id))
            .nth(index)
            .expect("retiring runtime index must exist");
        match self.records.remove(&id) {
            Some(RuntimeRecord::Retiring(runtime)) => runtime,
            Some(record) => {
                self.records.insert(id, record);
                unreachable!("retiring runtime record changed while removing")
            }
            None => unreachable!("retiring runtime disappeared while removing"),
        }
    }

    pub(super) fn iter_closing(&self) -> impl Iterator<Item = &ClosingRuntime> {
        self.records.values().filter_map(|record| match record {
            RuntimeRecord::Closing(runtime) => Some(runtime),
            _ => None,
        })
    }

    pub(super) fn has_retiring_key(&self, key: &RuntimeKey) -> bool {
        self.iter_retiring().any(|runtime| &runtime.key == key)
    }

    pub(super) fn has_closing_key(&self, key: &RuntimeKey) -> bool {
        self.iter_closing().any(|runtime| &runtime.key == key)
    }

    pub(super) fn insert_backoff(&mut self, key: RuntimeKey, backoff: RuntimeBackoff) {
        assert!(
            !self.contains_slot(&key),
            "runtime key must be vacant before inserting backoff"
        );
        let id = self.allocate_record_id();
        self.records.insert(
            id,
            RuntimeRecord::Active {
                key,
                slot: RuntimeSlot::Backoff(backoff),
                visible: true,
            },
        );
        self.prune_backoff();
    }

    fn prune_backoff(&mut self) {
        let now = Instant::now();
        let expired = self
            .records
            .iter()
            .filter_map(|(id, record)| match record {
                RuntimeRecord::Active {
                    slot: RuntimeSlot::Backoff(backoff),
                    ..
                } if now >= backoff.until => Some(*id),
                _ => None,
            })
            .collect::<Vec<_>>();
        for id in expired {
            self.records.remove(&id);
        }

        while self
            .records
            .values()
            .filter(|record| {
                matches!(
                    record,
                    RuntimeRecord::Active {
                        slot: RuntimeSlot::Backoff(_),
                        ..
                    }
                )
            })
            .count()
            > BACKOFF_MAX_ENTRIES
        {
            let Some(id) = self
                .records
                .iter()
                .filter_map(|(id, record)| match record {
                    RuntimeRecord::Active {
                        slot: RuntimeSlot::Backoff(backoff),
                        ..
                    } => Some((*id, backoff.until)),
                    _ => None,
                })
                .min_by_key(|(_, until)| *until)
                .map(|(id, _)| id)
            else {
                break;
            };
            self.records.remove(&id);
        }
    }

    pub(super) fn occupied_count(&self) -> usize {
        self.records
            .values()
            .filter(|record| match record {
                RuntimeRecord::Active { slot, .. } => {
                    matches!(slot, RuntimeSlot::Open(_) | RuntimeSlot::Opening(_))
                }
                RuntimeRecord::Retiring(_) | RuntimeRecord::Closing(_) => true,
            })
            .count()
    }

    pub(super) fn begin_opening(&mut self, key: RuntimeKey, opening: OpeningRuntime) {
        assert!(
            !self.contains_slot(&key),
            "runtime key must be vacant before opening"
        );
        let id = self.allocate_record_id();
        self.records.insert(
            id,
            RuntimeRecord::Active {
                key,
                slot: RuntimeSlot::Opening(opening),
                visible: true,
            },
        );
    }

    pub(super) fn finish_opening_success(
        &mut self,
        key: &RuntimeKey,
        signal: &Arc<OpeningSignal>,
        entry: RuntimeEntry,
        cancelled: bool,
    ) -> Option<(u64, RuntimeHandle)> {
        let Some(id) = self.opening_record_id(key, signal) else {
            return Some(self.begin_close(
                key.clone(),
                entry,
                RuntimeCloseReason::RuntimeOpenCancelled,
            ));
        };
        let visible = matches!(
            self.records.get(&id),
            Some(RuntimeRecord::Active { visible: true, .. })
        );
        if visible && !cancelled {
            self.records.insert(
                id,
                RuntimeRecord::Active {
                    key: key.clone(),
                    slot: RuntimeSlot::Open(entry),
                    visible: true,
                },
            );
            None
        } else {
            self.records.remove(&id);
            Some(self.begin_close(key.clone(), entry, RuntimeCloseReason::RuntimeOpenCancelled))
        }
    }

    pub(super) fn finish_opening_failure(
        &mut self,
        key: &RuntimeKey,
        signal: &Arc<OpeningSignal>,
        backoff: RuntimeBackoff,
        cancelled: bool,
    ) {
        let Some(id) = self.opening_record_id(key, signal) else {
            return;
        };
        let visible = matches!(
            self.records.get(&id),
            Some(RuntimeRecord::Active { visible: true, .. })
        );
        self.records.remove(&id);
        if visible && !cancelled {
            self.records.insert(
                id,
                RuntimeRecord::Active {
                    key: key.clone(),
                    slot: RuntimeSlot::Backoff(backoff),
                    visible: true,
                },
            );
            self.prune_backoff();
        }
    }

    pub(super) fn cancel_opening(&mut self, key: &RuntimeKey, signal: &Arc<OpeningSignal>) -> bool {
        let Some(id) = self.opening_record_id(key, signal) else {
            return false;
        };
        self.records.remove(&id);
        true
    }

    pub(super) fn begin_shutdown(&mut self) {
        self.shutting_down = true;
    }

    pub(super) fn is_shutting_down(&self) -> bool {
        self.shutting_down
    }

    pub(super) fn opening_count(&self) -> usize {
        self.records
            .values()
            .filter(|record| record.is_opening())
            .count()
    }

    pub(super) fn is_closing_empty(&self) -> bool {
        self.iter_closing().next().is_none()
    }

    pub(super) fn closing_count(&self) -> usize {
        self.iter_closing().count()
    }

    pub(super) fn state_for_key(&self, key: &RuntimeKey) -> Option<String> {
        self.slot(key)
            .map(runtime_slot_state)
            .or_else(|| {
                self.has_retiring_key(key)
                    .then(|| RuntimeLifecycle::Retiring.as_str().to_string())
            })
            .or_else(|| {
                self.has_closing_key(key)
                    .then(|| RuntimeLifecycle::Closing.as_str().to_string())
            })
    }

    pub(super) fn summaries(&self) -> Vec<RuntimeSummary> {
        let now = Instant::now();
        let mut summaries = self
            .iter_slots()
            .map(|(_, slot)| slot.summary(now))
            .collect::<Vec<_>>();
        summaries.extend(self.iter_retiring().map(|runtime| runtime.summary(now)));
        summaries.extend(self.iter_closing().map(|runtime| runtime.summary(now)));
        sort_runtime_summaries(&mut summaries);
        summaries
    }

    pub(super) fn process_ids(&self) -> Vec<u32> {
        self.records
            .values()
            .flat_map(|record| match record {
                RuntimeRecord::Active { slot, .. } => match slot {
                    RuntimeSlot::Open(entry) => entry.handle.process_ids(),
                    RuntimeSlot::Opening(_) | RuntimeSlot::Backoff(_) => Vec::new(),
                },
                RuntimeRecord::Retiring(runtime) => runtime.entry.handle.process_ids(),
                RuntimeRecord::Closing(runtime) => runtime.entry.handle.process_ids(),
            })
            .collect()
    }

    #[cfg(test)]
    pub(super) fn finish_test_opening_with_open(&mut self, key: RuntimeKey, entry: RuntimeEntry) {
        let Some(id) = self.opening_record_id_from_key(&key) else {
            panic!("test open completion requires an opening slot")
        };
        self.records.insert(
            id,
            RuntimeRecord::Active {
                key,
                slot: RuntimeSlot::Open(entry),
                visible: true,
            },
        );
    }

    #[cfg(test)]
    pub(super) fn finish_test_opening(&mut self) {
        let id = self
            .records
            .iter()
            .find_map(|(id, record)| record.is_opening().then_some(*id))
            .expect("test opening must be tracked");
        self.records.remove(&id);
    }

    #[cfg(test)]
    fn opening_record_id_from_key(&self, key: &RuntimeKey) -> Option<RecordId> {
        self.records.iter().find_map(|(id, record)| match record {
            RuntimeRecord::Active {
                key: record_key,
                slot: RuntimeSlot::Opening(_),
                ..
            } if *record_key == *key => Some(*id),
            _ => None,
        })
    }

    fn new_closing(
        &mut self,
        key: RuntimeKey,
        entry: RuntimeEntry,
        reason: RuntimeCloseReason,
    ) -> ClosingRuntime {
        ClosingRuntime {
            id: self.allocate_record_id(),
            key,
            entry,
            reason,
            since: Instant::now(),
        }
    }

    #[cfg(test)]
    pub(super) fn insert_closing(&mut self, mut runtime: ClosingRuntime) {
        let requested_id = runtime.id;
        let id = if self.records.contains_key(&requested_id) {
            self.allocate_record_id()
        } else {
            requested_id
        };
        runtime.id = id;
        self.next_record_id = self.next_record_id.max(id.saturating_add(1));
        let previous = self.records.insert(id, RuntimeRecord::Closing(runtime));
        debug_assert!(previous.is_none(), "closing runtime id must be unique");
    }

    pub(super) fn begin_close(
        &mut self,
        key: RuntimeKey,
        entry: RuntimeEntry,
        reason: RuntimeCloseReason,
    ) -> (u64, RuntimeHandle) {
        let runtime = self.new_closing(key, entry, reason);
        let id = runtime.id;
        let handle = runtime.entry.handle.clone();
        let previous = self.records.insert(id, RuntimeRecord::Closing(runtime));
        debug_assert!(previous.is_none(), "closing runtime id must be unique");
        (id, handle)
    }

    pub(super) fn finish_closing(&mut self, id: u64) {
        if matches!(self.records.get(&id), Some(RuntimeRecord::Closing(_))) {
            self.records.remove(&id);
        }
    }
}

impl Default for RuntimeRegistry {
    fn default() -> Self {
        Self::new()
    }
}

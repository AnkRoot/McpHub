use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use tokio::sync::{Notify, OwnedSemaphorePermit};

#[derive(Debug)]
pub(super) struct CapacitySignal {
    generation: AtomicU64,
    changed: Notify,
}

impl CapacitySignal {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            generation: AtomicU64::new(0),
            changed: Notify::new(),
        })
    }

    pub(super) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub(super) fn tick(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.changed.notify_waiters();
    }

    pub(super) async fn wait_for_change(&self, generation: u64) {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.generation.load(Ordering::Acquire) != generation {
                return;
            }
            notified.await;
        }
    }
}

/// Ticks pool capacity after the queue reservation has been released.
#[derive(Debug)]
pub(super) struct CapacityTickGuard {
    capacity: Arc<CapacitySignal>,
}

impl CapacityTickGuard {
    pub(super) fn new(capacity: &Arc<CapacitySignal>) -> Self {
        Self {
            capacity: capacity.clone(),
        }
    }
}

impl Drop for CapacityTickGuard {
    fn drop(&mut self) {
        self.capacity.tick();
    }
}

#[derive(Debug)]
pub(crate) struct RuntimeQueueReservation {
    pub(crate) _busy_guard: RuntimeBusyGuard,
    pub(crate) _queue_slot: OwnedSemaphorePermit,
    // Last so capacity waiters wake only after the queue reservation is gone.
    _capacity_tick: Option<CapacityTickGuard>,
}

impl RuntimeQueueReservation {
    pub(crate) fn new(busy_guard: RuntimeBusyGuard, queue_slot: OwnedSemaphorePermit) -> Self {
        Self {
            _busy_guard: busy_guard,
            _queue_slot: queue_slot,
            _capacity_tick: None,
        }
    }

    pub(super) fn set_capacity_tick(&mut self, capacity_tick: CapacityTickGuard) {
        self._capacity_tick = Some(capacity_tick);
    }
}

#[derive(Debug)]
pub(crate) struct RuntimeCallPermit {
    pub(crate) _in_flight_slot: OwnedSemaphorePermit,
    pub(crate) _reservation: RuntimeQueueReservation,
}

impl RuntimeCallPermit {
    pub(crate) fn new(
        reservation: RuntimeQueueReservation,
        in_flight_slot: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            _in_flight_slot: in_flight_slot,
            _reservation: reservation,
        }
    }
}

#[derive(Debug)]
pub(crate) struct RuntimeBusyGuard {
    busy: Arc<AtomicUsize>,
}

impl RuntimeBusyGuard {
    pub(crate) fn new(busy: Arc<AtomicUsize>) -> Self {
        busy.fetch_add(1, Ordering::Relaxed);
        Self { busy }
    }
}

impl Drop for RuntimeBusyGuard {
    fn drop(&mut self) {
        self.busy.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) struct ActiveGuard<'a> {
    active: &'a AtomicUsize,
}

impl<'a> ActiveGuard<'a> {
    pub(crate) fn new(active: &'a AtomicUsize) -> Self {
        active.fetch_add(1, Ordering::Relaxed);
        Self { active }
    }
}

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
}

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::timeout;

use crate::domain::ErrorCode;

use super::failure::RuntimeFailure;
use super::permit::{ActiveGuard, RuntimeBusyGuard, RuntimeCallPermit, RuntimeQueueReservation};

#[derive(Debug)]
pub(super) struct RuntimeActivity {
    call_queue: Arc<Semaphore>,
    in_flight: Arc<Semaphore>,
    busy: Arc<AtomicUsize>,
    active: AtomicUsize,
    poisoned: AtomicBool,
}

pub(super) struct SentRequestGuard<'a> {
    poisoned: &'a AtomicBool,
    armed: bool,
}

impl<'a> SentRequestGuard<'a> {
    fn new(poisoned: &'a AtomicBool) -> Self {
        Self {
            poisoned,
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for SentRequestGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

impl RuntimeActivity {
    pub(super) fn new(queue_limit: usize, max_in_flight: usize) -> Self {
        Self {
            call_queue: Arc::new(Semaphore::new(queue_limit + max_in_flight)),
            in_flight: Arc::new(Semaphore::new(max_in_flight)),
            busy: Arc::new(AtomicUsize::new(0)),
            active: AtomicUsize::new(0),
            poisoned: AtomicBool::new(false),
        }
    }

    pub(super) async fn acquire_permit(
        &self,
        wait_timeout: Duration,
        timeout_code: ErrorCode,
        queue_full_message: &'static str,
        wait_timeout_message: &'static str,
        closed_message: &'static str,
    ) -> Result<RuntimeCallPermit, RuntimeFailure> {
        let reservation = self.try_reserve_queue(queue_full_message)?;
        self.acquire_in_flight(
            reservation,
            wait_timeout,
            timeout_code,
            wait_timeout_message,
            closed_message,
        )
        .await
    }

    pub(super) fn try_reserve_queue(
        &self,
        queue_full_message: &'static str,
    ) -> Result<RuntimeQueueReservation, RuntimeFailure> {
        let queue_slot = self
            .call_queue
            .clone()
            .try_acquire_owned()
            .map_err(|_| RuntimeFailure::runtime(ErrorCode::RuntimeBusy, queue_full_message))?;
        Ok(RuntimeQueueReservation::new(
            RuntimeBusyGuard::new(self.busy.clone()),
            queue_slot,
        ))
    }

    pub(super) async fn acquire_in_flight(
        &self,
        reservation: RuntimeQueueReservation,
        wait_timeout: Duration,
        timeout_code: ErrorCode,
        wait_timeout_message: &'static str,
        closed_message: &'static str,
    ) -> Result<RuntimeCallPermit, RuntimeFailure> {
        let in_flight_slot = timeout(wait_timeout, self.in_flight.clone().acquire_owned())
            .await
            .map_err(|_| RuntimeFailure::timeout(timeout_code, wait_timeout_message))?
            .map_err(|_| RuntimeFailure::runtime(ErrorCode::RuntimeBusy, closed_message))?;
        Ok(RuntimeCallPermit::new(reservation, in_flight_slot))
    }

    pub(super) fn active_guard(&self) -> ActiveGuard<'_> {
        ActiveGuard::new(&self.active)
    }

    pub(super) fn in_flight(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    pub(super) fn busy(&self) -> usize {
        self.busy.load(Ordering::Relaxed)
    }

    pub(super) fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    pub(super) fn poison(&self) {
        self.poisoned.store(true, Ordering::Release);
    }

    pub(super) fn sent_request_guard(&self) -> SentRequestGuard<'_> {
        SentRequestGuard::new(&self.poisoned)
    }
}

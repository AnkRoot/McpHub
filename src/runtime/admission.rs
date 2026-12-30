use tokio::sync::OwnedSemaphorePermit;

use crate::domain::{RuntimeKey, RuntimeLimits};

use super::handle::RuntimeHandle;
use super::permit::RuntimeCallPermit;

pub struct RuntimeCallTicket {
    pub(super) key: RuntimeKey,
    pub(super) handle: RuntimeHandle,
    pub(super) _global_permit: OwnedSemaphorePermit,
    pub(super) _session_permit: OwnedSemaphorePermit,
    pub(super) permit: RuntimeCallPermit,
    pub(super) remaining_limits: RuntimeLimits,
}

impl RuntimeCallTicket {
    pub(super) fn new(
        key: RuntimeKey,
        handle: RuntimeHandle,
        global_permit: OwnedSemaphorePermit,
        session_permit: OwnedSemaphorePermit,
        permit: RuntimeCallPermit,
        remaining_limits: RuntimeLimits,
    ) -> Self {
        Self {
            key,
            handle,
            _global_permit: global_permit,
            _session_permit: session_permit,
            permit,
            remaining_limits,
        }
    }
}

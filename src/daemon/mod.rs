mod connection;
mod hub;
mod options;
mod paths;
pub(crate) mod protocol;
mod server;

#[cfg(test)]
pub(crate) use hub::Hub;
pub(crate) use hub::SHUTDOWN_COMPLETE_WAIT_TIMEOUT;
pub use options::DaemonOptions;
pub(crate) use paths::{
    STARTUP_HANDOFF_TOKEN_TTL, STARTUP_HANDOFF_WAIT_TIMEOUT, StartupLock, ensure_run_dir,
    pid_is_alive, profile_paths, remove_stale_socket, take_startup_error,
};
pub(crate) use protocol::{DaemonRequest, DaemonResponse, SessionReplayHints};
pub use server::{run_daemon, run_daemon_with_startup_handoff};

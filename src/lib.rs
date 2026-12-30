#![forbid(unsafe_code)]

mod adapter;
pub(crate) mod config;
mod core;
mod daemon;
pub mod domain;
mod facade;
pub(crate) mod file_uri;
pub(crate) mod framing;
pub(crate) mod metadata;
pub(crate) mod result;
pub(crate) mod runtime;
pub(crate) mod workspace;

pub use adapter::{invoke_once, run_serve, shutdown_daemon};
#[doc(hidden)]
pub use daemon::run_daemon_with_startup_handoff;
pub use daemon::{DaemonOptions, run_daemon};

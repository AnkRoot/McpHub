use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::Context;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{Instant, interval, sleep};

use super::connection::handle_connection;
use super::hub::{Hub, ShutdownPhase, handle_finished_connection_task};
use super::options::DaemonOptions;
use super::paths::{
    ProfilePaths, STARTUP_HANDOFF_TOKEN_LIMIT, STARTUP_HANDOFF_TOKEN_TTL,
    STARTUP_HANDOFF_WAIT_TIMEOUT, StartupLock, ensure_run_dir, pid_is_alive, profile_paths,
    record_startup_error, remove_stale_socket,
};

pub async fn run_daemon(options: DaemonOptions) -> anyhow::Result<()> {
    options.validate().map_err(anyhow::Error::msg)?;
    let paths = profile_paths(&options.profile).map_err(anyhow::Error::msg)?;
    run_daemon_at(&paths, options, None).await
}

pub async fn run_daemon_with_startup_handoff(options: DaemonOptions) -> anyhow::Result<()> {
    let paths = profile_paths(&options.profile).map_err(anyhow::Error::msg)?;
    let expected_token = match read_startup_handoff_token() {
        Ok(token) => token,
        Err(error) => {
            record_startup_error(&paths, &error.to_string());
            return Err(error);
        }
    };
    run_daemon_with_startup_handoff_at(&paths, options, &expected_token).await
}

fn read_startup_handoff_token() -> anyhow::Result<String> {
    use std::io::{BufRead, Read};

    let mut input = String::new();
    // Read a single line rather than until EOF: the starter writes one token and
    // closes stdin, and a terminal invocation should not need Ctrl-D. A missing
    // newline means the token exceeded the limit or stdin was not a handoff.
    std::io::stdin()
        .lock()
        .take((STARTUP_HANDOFF_TOKEN_LIMIT + 1) as u64)
        .read_line(&mut input)?;
    let Some(token) = input.strip_suffix('\n') else {
        anyhow::bail!("invalid daemon startup handoff token");
    };
    let token = token.strip_suffix('\r').unwrap_or(token);
    if token.is_empty()
        || token.len() > STARTUP_HANDOFF_TOKEN_LIMIT
        || token.contains('\n')
        || token.contains('\r')
    {
        anyhow::bail!("invalid daemon startup handoff token");
    }
    Ok(token.to_string())
}

/// Handoff entry point with an explicit run directory, so a caller can direct
/// the recorded startup reason at the place it will read from.
async fn run_daemon_with_startup_handoff_at(
    paths: &ProfilePaths,
    options: DaemonOptions,
    expected_token: &str,
) -> anyhow::Result<()> {
    run_daemon_at(paths, options, Some(expected_token))
        .await
        .inspect_err(|error| {
            // The starter only sees this process exit, so leave the cause for it.
            record_startup_error(paths, &error.to_string());
        })
}

async fn run_daemon_at(
    paths: &ProfilePaths,
    options: DaemonOptions,
    expected_token: Option<&str>,
) -> anyhow::Result<()> {
    options.validate().map_err(anyhow::Error::msg)?;
    ensure_run_dir(paths).map_err(anyhow::Error::msg)?;
    // Keep the profile lock for the daemon lifetime. During shutdown the listener
    // is already closed before cleanup completes, so the lock prevents a new
    // adapter from treating the disappearing socket as a stale daemon and
    // starting a second instance.
    let _startup_lock = if let Some(expected_token) = expected_token {
        acquire_handoff_lock(&paths.lock_path, expected_token).await?
    } else {
        let mut startup_lock =
            StartupLock::acquire(&paths.lock_path).map_err(anyhow::Error::msg)?;
        if !startup_lock.acquired() {
            if UnixStream::connect(&paths.socket_path).await.is_ok() {
                anyhow::bail!(
                    "daemon already running for profile {}; stop it before changing pool settings",
                    options.profile
                );
            }
            anyhow::bail!(
                "daemon startup already in progress for profile {}",
                options.profile
            );
        }
        if startup_lock
            .active_handoff_token(SystemTime::now(), STARTUP_HANDOFF_TOKEN_TTL)
            .map_err(anyhow::Error::msg)?
            .is_some_and(|(pid, start_time)| pid_is_alive(pid, start_time))
        {
            anyhow::bail!(
                "daemon startup handoff already in progress for profile {}",
                options.profile
            );
        }
        // Clear the token whether it was expired or its initiator is gone.
        startup_lock
            .clear_handoff_token()
            .map_err(anyhow::Error::msg)?;
        startup_lock
    };
    if paths.socket_path.exists() {
        if UnixStream::connect(&paths.socket_path).await.is_ok() {
            anyhow::bail!(
                "daemon already running for profile {}; stop it before changing pool settings",
                options.profile
            );
        }
        remove_stale_socket(&paths.socket_path).map_err(anyhow::Error::msg)?;
    }

    let listener = UnixListener::bind(&paths.socket_path).with_context(|| {
        format!(
            "failed to bind daemon socket {}",
            paths.socket_path.display()
        )
    })?;
    let hub = Hub::new(options.clone());
    let mut shutdown_rx = hub.subscribe_shutdown();

    let idle_sweeper = spawn_idle_sweeper(hub.clone(), shutdown_rx.clone());
    let mut connection_tasks = JoinSet::new();

    let run_result = loop {
        tokio::select! {
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let hub = hub.clone();
                        connection_tasks.spawn(async move {
                            if let Err(err) = handle_connection(stream, hub).await {
                                eprintln!("mcphub daemon connection error: {err}");
                            }
                        });
                    }
                    Err(error) => break Err(anyhow::Error::new(error).context("daemon listener failed")),
                }
            }
            completed = connection_tasks.join_next(), if !connection_tasks.is_empty() => {
                handle_finished_connection_task(completed);
            }
            changed = shutdown_rx.changed() => {
                match changed {
                    Ok(()) if shutdown_rx.borrow().is_shutting_down() => break Ok(()),
                    Ok(()) => {}
                    Err(_) => break Err(anyhow::anyhow!("daemon shutdown channel closed")),
                }
            }
            signal = tokio::signal::ctrl_c() => {
                match signal {
                    Ok(()) => break Ok(()),
                    Err(error) => break Err(anyhow::Error::new(error).context("failed to listen for Ctrl-C")),
                }
            }
        }
    };

    drop(listener);
    idle_sweeper.abort();
    let _ = idle_sweeper.await;
    hub.shutdown_with_connections(&mut connection_tasks).await;
    let _ = fs::remove_file(&paths.socket_path);
    run_result
}

async fn acquire_handoff_lock(path: &Path, expected_token: &str) -> anyhow::Result<StartupLock> {
    let timeout_after = STARTUP_HANDOFF_WAIT_TIMEOUT;
    let started = Instant::now();
    let deadline = started + timeout_after;
    let mut delay = Duration::from_millis(25);
    loop {
        let mut startup_lock = StartupLock::acquire(path).map_err(anyhow::Error::msg)?;
        if startup_lock.acquired() {
            if let Err(error) = startup_lock.consume_handoff_token(expected_token) {
                // The recorded token belongs to another starter, so leave it in
                // place for that starter to consume; clearing it would make its
                // daemon fail with a token mismatch as well.
                return Err(anyhow::Error::msg(error));
            }
            return Ok(startup_lock);
        }
        if Instant::now() >= deadline {
            anyhow::bail!(
                "timed out after {} ms (limit {} ms) waiting for daemon startup handoff lock at {}",
                started.elapsed().as_millis(),
                timeout_after.as_millis(),
                path.display(),
            );
        }
        sleep(delay).await;
        delay = (delay * 2).min(Duration::from_millis(250));
    }
}

fn spawn_idle_sweeper(
    hub: Arc<Hub>,
    mut shutdown_rx: watch::Receiver<ShutdownPhase>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_secs(idle_sweep_period_secs(
            hub.options.idle_ttl_secs,
        )));
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    hub.runtimes.sweep_idle().await;
                    hub.runtimes.sweep_memory_pressure().await;
                },
                _ = shutdown_rx.changed() => {
                    if shutdown_rx.borrow().is_shutting_down() {
                        break;
                    }
                }
            }
        }
    })
}

fn idle_sweep_period_secs(idle_ttl_secs: u64) -> u64 {
    (idle_ttl_secs / 2).clamp(1, 60)
}

#[cfg(test)]
mod tests {
    use std::time::Instant as StdInstant;

    use tokio::time::sleep;

    use crate::domain::{ErrorCode, ProfileId};

    use super::super::hub::wait_for_connections;
    use super::super::paths::take_startup_error;

    use super::*;

    fn temp_paths(temp: &Path) -> ProfilePaths {
        let run_dir = temp.join("run");
        ProfilePaths {
            socket_path: run_dir.join("default.sock"),
            lock_path: run_dir.join("default.lock"),
            startup_error_path: run_dir.join("default.startup-error"),
            run_dir,
        }
    }

    #[test]
    fn idle_sweeper_period_tracks_small_ttls() {
        assert_eq!(idle_sweep_period_secs(1), 1);
        assert_eq!(idle_sweep_period_secs(2), 1);
        assert_eq!(idle_sweep_period_secs(3), 1);
        assert_eq!(idle_sweep_period_secs(4), 2);
        assert_eq!(idle_sweep_period_secs(120), 60);
    }

    #[tokio::test]
    async fn run_daemon_rejects_invalid_pool_settings_before_startup_setup() {
        let options = DaemonOptions::new(ProfileId::default(), Some(0), Some(1));

        let error = run_daemon(options).await.unwrap_err();

        assert!(
            error
                .to_string()
                .contains("daemon idle_ttl must be greater than 0")
        );
        assert_eq!(
            error
                .downcast_ref::<crate::domain::McpHubError>()
                .map(|error| error.code),
            Some(ErrorCode::InvalidArgsType)
        );
    }

    #[tokio::test]
    async fn startup_handoff_records_invalid_pool_settings_for_the_starter() {
        let temp = tempfile::tempdir().unwrap();
        let paths = temp_paths(temp.path());
        let options = DaemonOptions::new(ProfileId::default(), Some(1), Some(0));

        let error = run_daemon_with_startup_handoff_at(&paths, options, "unused-token")
            .await
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("daemon max_open_runtimes must be greater than 0")
        );
        assert_eq!(
            error
                .downcast_ref::<crate::domain::McpHubError>()
                .map(|error| error.code),
            Some(ErrorCode::InvalidArgsType)
        );
        assert_eq!(
            take_startup_error(&paths.startup_error_path).as_deref(),
            Some(error.to_string().as_str()),
            "the starter reads the recorded reason from the run directory"
        );
        assert!(
            !paths.lock_path.exists() && !paths.socket_path.exists(),
            "invalid pool settings must fail before startup setup takes the lock or binds"
        );
    }

    #[tokio::test]
    async fn wait_for_connections_uses_total_shutdown_budget() {
        let mut connection_tasks = JoinSet::new();
        for _ in 0..3 {
            connection_tasks.spawn(async {
                sleep(Duration::from_secs(60)).await;
            });
        }

        let started = StdInstant::now();
        wait_for_connections(&mut connection_tasks, Duration::from_millis(100)).await;
        let elapsed = started.elapsed();

        assert!(
            elapsed < Duration::from_millis(250),
            "expected total shutdown budget, got {:?}",
            elapsed
        );
        assert!(connection_tasks.is_empty());
    }
}

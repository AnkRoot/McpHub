use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant, SystemTime};

use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio::time::sleep;

use crate::daemon::{
    STARTUP_HANDOFF_TOKEN_TTL, STARTUP_HANDOFF_WAIT_TIMEOUT, StartupLock, ensure_run_dir,
    pid_is_alive, profile_paths, remove_stale_socket, take_startup_error,
};
use crate::domain::{ErrorCode, McpHubError, ProfileId};

const CONNECT_RETRY_INITIAL_DELAY: Duration = Duration::from_millis(25);
const CONNECT_RETRY_MAX_DELAY: Duration = Duration::from_millis(250);

pub(super) async fn connect_or_autostart(profile: &ProfileId) -> Result<UnixStream, McpHubError> {
    let paths = profile_paths(profile)?;
    ensure_run_dir(&paths)?;
    if let Ok(stream) = UnixStream::connect(&paths.socket_path).await {
        return Ok(stream);
    }

    let mut startup_lock = StartupLock::acquire(&paths.lock_path)?;
    if !startup_lock.acquired() {
        match wait_for_handoff_or_takeover(
            &paths.socket_path,
            &paths.lock_path,
            STARTUP_HANDOFF_WAIT_TIMEOUT,
        )
        .await?
        {
            StartupHandoffOutcome::Connected(stream) => return Ok(stream),
            StartupHandoffOutcome::Takeover(lock) => startup_lock = lock,
        }
    }

    if let Ok(stream) = UnixStream::connect(&paths.socket_path).await {
        return Ok(stream);
    }
    let active_handoff = startup_lock
        .active_handoff_token(SystemTime::now(), STARTUP_HANDOFF_TOKEN_TTL)?
        .is_some_and(|(pid, start_time)| pid_is_alive(pid, start_time));
    if active_handoff {
        drop(startup_lock);
        match wait_for_handoff_or_takeover(
            &paths.socket_path,
            &paths.lock_path,
            STARTUP_HANDOFF_WAIT_TIMEOUT,
        )
        .await?
        {
            StartupHandoffOutcome::Connected(stream) => return Ok(stream),
            StartupHandoffOutcome::Takeover(lock) => startup_lock = lock,
        }
    }
    startup_lock.clear_handoff_token()?;
    if paths.socket_path.exists() {
        remove_stale_socket(&paths.socket_path)?;
    }
    // Never report a reason recorded by an earlier failed start.
    let _ = std::fs::remove_file(&paths.startup_error_path);
    let token = startup_lock.write_handoff_token()?;
    let mut child = match spawn_daemon(profile, &token).await {
        Ok(child) => child,
        Err(error) => {
            let _ = startup_lock.clear_handoff_token_if_matches(&token);
            return Err(error);
        }
    };
    drop(startup_lock);
    wait_for_socket(
        &paths.socket_path,
        STARTUP_HANDOFF_WAIT_TIMEOUT,
        Some(SpawnedAttempt {
            daemon: &mut child,
            lock_path: &paths.lock_path,
            token: &token,
            error_path: &paths.startup_error_path,
        }),
    )
    .await
}

async fn spawn_daemon(profile: &ProfileId, token: &str) -> Result<SpawnedDaemon, McpHubError> {
    let exe = std::env::current_exe().map_err(|err| {
        McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("failed to resolve current executable: {err}"),
        )
    })?;
    let mut child = Command::new(exe)
        .arg("daemon")
        .arg("start")
        .arg("--profile")
        .arg(profile.as_str())
        .arg("--startup-handoff")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|err| {
            McpHubError::daemon(
                ErrorCode::DaemonUnavailable,
                format!("failed to spawn daemon: {err}"),
            )
        })?;
    let Some(mut stdin) = child.stdin.take() else {
        let _ = child.start_kill();
        let _ = child.wait().await;
        return Err(McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            "spawned daemon did not expose startup handoff stdin",
        ));
    };
    let write_result = async {
        stdin.write_all(token.as_bytes()).await?;
        stdin.write_all(b"\n").await
    }
    .await;
    if let Err(err) = write_result {
        let _ = child.start_kill();
        let _ = child.wait().await;
        return Err(McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("failed to send daemon startup handoff: {err}"),
        ));
    }
    drop(stdin);
    Ok(SpawnedDaemon(Some(child)))
}

struct SpawnedDaemon(Option<Child>);

impl SpawnedDaemon {
    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        self.0
            .as_mut()
            .expect("spawned daemon is still attached")
            .try_wait()
    }

    async fn terminate_and_wait(&mut self) {
        let Some(mut child) = self.0.take() else {
            return;
        };
        let _ = child.start_kill();
        let _ = child.wait().await;
    }

    /// Releases the long-lived daemon. Waiting asynchronously avoids a
    /// blocking starter thread for as long as the daemon runs.
    fn detach(&mut self) {
        if let Some(mut child) = self.0.take() {
            tokio::spawn(async move {
                let _ = child.wait().await;
            });
        }
    }
}

/// A daemon spawned by this starter. Its exit status cannot carry a diagnosis,
/// so a failed start is explained with the reason the daemon recorded.
struct SpawnedAttempt<'a> {
    daemon: &'a mut SpawnedDaemon,
    lock_path: &'a Path,
    token: &'a str,
    error_path: &'a Path,
}

impl SpawnedAttempt<'_> {
    fn detail(&self) -> String {
        take_startup_error(self.error_path)
            .map(|message| format!(": {message}"))
            .unwrap_or_default()
    }

    fn release_handoff_token(&self) {
        clear_handoff_token_if_matches(self.lock_path, self.token);
    }
}

enum StartupHandoffOutcome {
    Connected(UnixStream),
    Takeover(StartupLock),
}

async fn wait_for_handoff_or_takeover(
    socket_path: &Path,
    lock_path: &Path,
    timeout_after: Duration,
) -> Result<StartupHandoffOutcome, McpHubError> {
    let error = match retry_connect(socket_path, timeout_after).await {
        Ok(stream) => return Ok(StartupHandoffOutcome::Connected(stream)),
        Err(error) => error,
    };
    let mut startup_lock = StartupLock::acquire(lock_path)?;
    if !startup_lock.acquired() {
        if let Ok(stream) = UnixStream::connect(socket_path).await {
            return Ok(StartupHandoffOutcome::Connected(stream));
        }
        return Err(error);
    }
    if let Ok(stream) = UnixStream::connect(socket_path).await {
        return Ok(StartupHandoffOutcome::Connected(stream));
    }
    let active_handoff = startup_lock
        .active_handoff_token(SystemTime::now(), STARTUP_HANDOFF_TOKEN_TTL)?
        .is_some_and(|(pid, start_time)| pid_is_alive(pid, start_time));
    if active_handoff {
        return Err(McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            "daemon startup handoff is still active; refusing to start a second daemon",
        ));
    }
    Ok(StartupHandoffOutcome::Takeover(startup_lock))
}

async fn retry_connect(path: &Path, timeout_after: Duration) -> Result<UnixStream, McpHubError> {
    wait_for_socket(path, timeout_after, None).await
}

async fn wait_for_socket(
    path: &Path,
    timeout_after: Duration,
    mut attempt: Option<SpawnedAttempt<'_>>,
) -> Result<UnixStream, McpHubError> {
    let start = Instant::now();
    let mut delay = CONNECT_RETRY_INITIAL_DELAY;
    let mut last_error = None;
    while start.elapsed() < timeout_after {
        match UnixStream::connect(path).await {
            Ok(stream) => {
                if let Some(attempt) = attempt.as_mut() {
                    attempt.daemon.detach();
                }
                return Ok(stream);
            }
            Err(err) => last_error = Some(err),
        }
        if let Some(attempt) = attempt.as_mut() {
            match attempt.daemon.try_wait() {
                Ok(Some(status)) => {
                    let detail = attempt.detail();
                    attempt.release_handoff_token();
                    return Err(McpHubError::daemon(
                        ErrorCode::DaemonUnavailable,
                        format!("daemon exited before becoming available: {status}{detail}"),
                    ));
                }
                Ok(None) => {}
                Err(err) => {
                    attempt.daemon.terminate_and_wait().await;
                    let detail = attempt.detail();
                    attempt.release_handoff_token();
                    return Err(McpHubError::daemon(
                        ErrorCode::DaemonUnavailable,
                        format!("failed to check daemon startup process: {err}{detail}"),
                    ));
                }
            }
        }
        sleep(delay).await;
        delay = (delay * 2).min(CONNECT_RETRY_MAX_DELAY);
    }

    let detail = match attempt.as_mut() {
        Some(attempt) => {
            attempt.daemon.terminate_and_wait().await;
            let detail = attempt.detail();
            attempt.release_handoff_token();
            detail
        }
        None => String::new(),
    };
    Err(McpHubError::daemon(
        ErrorCode::DaemonUnavailable,
        format!(
            "daemon did not become available at {}: {}{detail}",
            path.display(),
            last_error.map_or_else(|| "timeout".to_string(), |err| err.to_string()),
        ),
    ))
}

fn clear_handoff_token_if_matches(lock_path: &Path, token: &str) {
    let Ok(mut lock) = StartupLock::acquire(lock_path) else {
        return;
    };
    if lock.acquired() {
        let _ = lock.clear_handoff_token_if_matches(token);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dead_starter_without_daemon_can_be_taken_over() {
        let temp = tempfile::tempdir().unwrap();
        let socket_path = temp.path().join("default.sock");
        let lock_path = temp.path().join("default.lock");
        let timestamp = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::fs::write(&lock_path, format!("{}:-:{timestamp}:1", u32::MAX)).unwrap();

        let outcome =
            wait_for_handoff_or_takeover(&socket_path, &lock_path, Duration::from_millis(10))
                .await
                .unwrap();
        let StartupHandoffOutcome::Takeover(mut lock) = outcome else {
            panic!("missing daemon should allow taking over an abandoned handoff");
        };

        assert!(lock.acquired());
        assert_eq!(
            lock.active_handoff_token(SystemTime::now(), STARTUP_HANDOFF_TOKEN_TTL)
                .unwrap()
                .map(|(pid, _)| pid),
            Some(u32::MAX),
            "the token is fresh but its starter process is gone"
        );
        lock.clear_handoff_token().unwrap();
        assert_eq!(std::fs::read_to_string(lock_path).unwrap(), "");
    }

    #[tokio::test]
    async fn live_starter_without_daemon_is_not_taken_over() {
        let temp = tempfile::tempdir().unwrap();
        let socket_path = temp.path().join("default.sock");
        let lock_path = temp.path().join("default.lock");
        let mut original_lock = StartupLock::acquire(&lock_path).unwrap();
        let token = original_lock.write_handoff_token().unwrap();
        drop(original_lock);

        let error =
            match wait_for_handoff_or_takeover(&socket_path, &lock_path, Duration::from_millis(10))
                .await
            {
                Err(error) => error,
                Ok(_) => panic!("an active starter must not be taken over"),
            };

        assert!(error.message.contains("handoff is still active"));
        assert_eq!(std::fs::read_to_string(lock_path).unwrap(), token);
    }

    #[tokio::test]
    async fn spawned_daemon_failure_reports_recorded_reason() {
        let temp = tempfile::tempdir().unwrap();
        let socket_path = temp.path().join("default.sock");
        let lock_path = temp.path().join("default.lock");
        let error_path = temp.path().join("default.startup-error");
        std::fs::write(&error_path, "daemon startup handoff already in progress").unwrap();
        let child = Command::new("sh").arg("-c").arg("exit 1").spawn().unwrap();
        let mut daemon = SpawnedDaemon(Some(child));

        let error = wait_for_socket(
            &socket_path,
            Duration::from_secs(2),
            Some(SpawnedAttempt {
                daemon: &mut daemon,
                lock_path: &lock_path,
                token: "1:-:2:3",
                error_path: &error_path,
            }),
        )
        .await
        .unwrap_err();

        assert!(
            error
                .message
                .contains("daemon exited before becoming available"),
            "unexpected message: {}",
            error.message
        );
        assert!(
            error
                .message
                .contains("startup handoff already in progress"),
            "unexpected message: {}",
            error.message
        );
        assert!(!error_path.exists(), "the recorded reason is consumed once");
    }

    #[tokio::test]
    async fn connect_timeout_without_spawned_daemon_reports_the_socket_path() {
        let temp = tempfile::tempdir().unwrap();
        let socket_path = temp.path().join("default.sock");

        let error = wait_for_socket(&socket_path, Duration::from_millis(10), None)
            .await
            .unwrap_err();

        assert!(
            error.message.contains(&socket_path.display().to_string()),
            "unexpected message: {}",
            error.message
        );
    }
}

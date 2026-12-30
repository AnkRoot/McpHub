use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::domain::{ErrorCode, McpHubError, ProfileId, short_hash};

static STARTUP_TOKEN_SEQUENCE: AtomicU64 = AtomicU64::new(1);
pub(crate) const STARTUP_HANDOFF_TOKEN_TTL: Duration = Duration::from_secs(10);
/// Budget a starter gives another starter's in-flight daemon before taking over,
/// and the budget a handed-off daemon gives the starter to release the lock.
pub(crate) const STARTUP_HANDOFF_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const STARTUP_HANDOFF_TOKEN_LIMIT: usize = 256;
const STARTUP_ERROR_CHARS: usize = 2 * 1024;

#[derive(Debug, Clone)]
pub struct ProfilePaths {
    pub run_dir: PathBuf,
    pub socket_path: PathBuf,
    pub lock_path: PathBuf,
    /// Where a daemon launched through the startup handoff records why it
    /// failed to start, so the process that spawned it can report the cause
    /// instead of only its exit status.
    pub startup_error_path: PathBuf,
}

/// Best-effort probe for a live process. On Linux the recorded process start
/// time is checked as well, so a reused PID cannot keep an old handoff alive.
/// If the process identity cannot be read, the conservative result is `true`.
pub(crate) fn pid_is_alive(pid: u32, expected_start_time: Option<u64>) -> bool {
    #[cfg(target_os = "linux")]
    {
        let proc_path = format!("/proc/{pid}");
        if !Path::new(&proc_path).exists() {
            return false;
        }
        let Some(expected_start_time) = expected_start_time else {
            return true;
        };
        process_start_time(pid).is_none_or(|actual| actual == expected_start_time)
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let _ = (pid, expected_start_time);
        true
    }
    #[cfg(not(unix))]
    {
        let _ = (pid, expected_start_time);
        true
    }
}

#[cfg(target_os = "linux")]
fn process_start_time(pid: u32) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let after_command = stat.rsplit_once(')')?.1;
    after_command
        .split_whitespace()
        .nth(19)?
        .parse::<u64>()
        .ok()
}

pub(crate) struct StartupLock {
    path: PathBuf,
    file: File,
    acquired: bool,
}

impl StartupLock {
    pub(crate) fn acquire(path: &Path) -> Result<Self, McpHubError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(|err| {
                startup_lock_error(path, format!("failed to open daemon startup lock: {err}"))
            })?;
        let acquired = match file.try_lock() {
            Ok(()) => true,
            Err(TryLockError::WouldBlock) => false,
            Err(TryLockError::Error(err)) => {
                return Err(startup_lock_error(
                    path,
                    format!("failed to acquire daemon startup lock: {err}"),
                ));
            }
        };
        Ok(Self {
            path: path.to_path_buf(),
            file,
            acquired,
        })
    }

    pub(crate) fn acquired(&self) -> bool {
        self.acquired
    }

    pub(crate) fn write_handoff_token(&mut self) -> Result<String, McpHubError> {
        if !self.acquired {
            return Err(startup_lock_error(
                &self.path,
                "cannot write a handoff token without owning the startup lock",
            ));
        }
        let token = next_startup_handoff_token();
        self.file
            .set_len(0)
            .and_then(|()| self.file.seek(SeekFrom::Start(0)).map(|_| ()))
            .and_then(|()| self.file.write_all(token.as_bytes()))
            .and_then(|()| self.file.sync_data())
            .map_err(|err| {
                startup_lock_error(
                    &self.path,
                    format!("failed to write daemon startup handoff token: {err}"),
                )
            })?;
        Ok(token)
    }

    pub(crate) fn clear_handoff_token(&mut self) -> Result<(), McpHubError> {
        if !self.acquired {
            return Err(startup_lock_error(
                &self.path,
                "cannot clear a handoff token without owning the startup lock",
            ));
        }
        self.file
            .set_len(0)
            .and_then(|()| self.file.seek(SeekFrom::Start(0)).map(|_| ()))
            .and_then(|()| self.file.sync_data())
            .map_err(|err| {
                startup_lock_error(
                    &self.path,
                    format!("failed to clear daemon startup handoff token: {err}"),
                )
            })
    }

    pub(crate) fn active_handoff_token(
        &mut self,
        now: SystemTime,
        ttl: Duration,
    ) -> Result<Option<(u32, Option<u64>)>, McpHubError> {
        let Some(token) = parse_startup_handoff_token(&self.read_handoff_token()?) else {
            return Ok(None);
        };
        if !startup_handoff_token_is_fresh(token.timestamp, now, ttl) {
            return Ok(None);
        }
        Ok(Some((token.pid, token.process_start_time)))
    }

    pub(crate) fn clear_handoff_token_if_matches(
        &mut self,
        expected: &str,
    ) -> Result<bool, McpHubError> {
        if self.read_handoff_token()? != expected {
            return Ok(false);
        }
        self.clear_handoff_token()?;
        Ok(true)
    }

    pub(crate) fn consume_handoff_token(&mut self, expected: &str) -> Result<(), McpHubError> {
        if !self.acquired {
            return Err(startup_lock_error(
                &self.path,
                "cannot consume a handoff token without owning the startup lock",
            ));
        }
        let recorded_token = self.read_handoff_token()?;
        if recorded_token != expected {
            return Err(startup_lock_error(
                &self.path,
                "daemon startup handoff token does not match",
            ));
        }
        self.clear_handoff_token()
    }

    /// Reads the token file as text. Invalid UTF-8 is replaced instead of
    /// rejected so a corrupted token stays recoverable: callers clear and
    /// rewrite it before spawning, which must not require manual file surgery.
    /// Genuine I/O errors still surface.
    fn read_handoff_token(&mut self) -> Result<String, McpHubError> {
        let mut recorded_token = Vec::new();
        self.file
            .seek(SeekFrom::Start(0))
            .and_then(|_| {
                std::io::Read::by_ref(&mut self.file)
                    .take((STARTUP_HANDOFF_TOKEN_LIMIT + 1) as u64)
                    .read_to_end(&mut recorded_token)
                    .map(|_| ())
            })
            .map_err(|err| {
                startup_lock_error(
                    &self.path,
                    format!("failed to read daemon startup handoff token: {err}"),
                )
            })?;
        if recorded_token.len() > STARTUP_HANDOFF_TOKEN_LIMIT {
            return Ok(String::new());
        }
        Ok(String::from_utf8_lossy(&recorded_token).into_owned())
    }
}

struct StartupHandoffToken {
    pid: u32,
    process_start_time: Option<u64>,
    timestamp: u128,
}

#[cfg(not(target_os = "linux"))]
fn process_start_time(_pid: u32) -> Option<u64> {
    None
}

fn next_startup_handoff_token() -> String {
    let sequence = STARTUP_TOKEN_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let process_start_time = process_start_time(std::process::id())
        .map_or_else(|| "-".to_string(), |start| start.to_string());
    format!(
        "{}:{process_start_time}:{timestamp}:{sequence}",
        std::process::id()
    )
}

fn parse_startup_handoff_token(token: &str) -> Option<StartupHandoffToken> {
    let mut fields = token.split(':');
    let pid = fields.next()?.parse::<u32>().ok()?;
    let process_start_time = match fields.next()? {
        "-" => None,
        value => Some(value.parse::<u64>().ok()?),
    };
    let timestamp = fields.next()?.parse::<u128>().ok()?;
    fields.next()?.parse::<u64>().ok()?;
    fields.next().is_none().then_some(StartupHandoffToken {
        pid,
        process_start_time,
        timestamp,
    })
}

fn startup_handoff_token_is_fresh(timestamp: u128, now: SystemTime, ttl: Duration) -> bool {
    let Ok(now) = now.duration_since(UNIX_EPOCH) else {
        return false;
    };
    let now = now.as_nanos();
    timestamp <= now && now - timestamp <= ttl.as_nanos()
}

fn startup_lock_error(path: &Path, message: impl std::fmt::Display) -> McpHubError {
    McpHubError::daemon(
        ErrorCode::DaemonUnavailable,
        format!("{message}: {}", path.display()),
    )
}

pub fn profile_paths(profile: &ProfileId) -> Result<ProfilePaths, McpHubError> {
    profile_paths_from_parts(
        profile,
        std::env::var_os("XDG_RUNTIME_DIR")
            .filter(|path| !path.is_empty())
            .map(PathBuf::from),
        cache_home(),
        &std::env::temp_dir(),
    )
}

fn profile_paths_from_parts(
    profile: &ProfileId,
    runtime_dir: Option<PathBuf>,
    cache_home: Option<PathBuf>,
    temp_dir: &Path,
) -> Result<ProfilePaths, McpHubError> {
    let runtime_dir = runtime_dir.as_deref();
    let cache_home = cache_home.as_deref();
    let mut run_dir = if let Some(runtime_dir) = runtime_dir {
        runtime_dir.join("mcphub")
    } else {
        cache_home
            .ok_or_else(|| {
                McpHubError::daemon(
                    ErrorCode::DaemonUnavailable,
                    "HOME is not set for daemon run directory",
                )
            })?
            .join("mcphub/run")
    };
    let mut socket_path = run_dir.join(format!("{}.sock", profile.as_str()));
    if socket_path.as_os_str().len() > 100 {
        let user_hash = fallback_user_scope_hash(runtime_dir, cache_home, &run_dir);
        run_dir = temp_dir.join(format!("mcphub_{user_hash}"));
        socket_path = run_dir.join(format!("{}.sock", short_hash(profile.as_str())));
    }
    let lock_path = run_dir.join(format!("{}.lock", short_hash(profile.as_str())));
    let startup_error_path =
        run_dir.join(format!("{}.startup-error", short_hash(profile.as_str())));
    Ok(ProfilePaths {
        run_dir,
        socket_path,
        lock_path,
        startup_error_path,
    })
}

fn cache_home() -> Option<PathBuf> {
    std::env::var_os("XDG_CACHE_HOME")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|home| !home.is_empty())
                .map(|home| PathBuf::from(home).join(".cache"))
        })
}

fn fallback_user_scope_hash(
    runtime_dir: Option<&Path>,
    cache_home: Option<&Path>,
    run_dir: &Path,
) -> String {
    current_user_scope_hash()
        .or_else(|| path_owner_scope_hash(runtime_dir))
        .or_else(|| path_owner_scope_hash(cache_home))
        .unwrap_or_else(|| short_hash(run_dir.to_string_lossy().as_ref()))
}

#[cfg(unix)]
fn current_user_scope_hash() -> Option<String> {
    current_unix_uid().map(|uid| short_hash(&format!("uid:{uid}")))
}

#[cfg(unix)]
fn current_unix_uid() -> Option<String> {
    use std::os::unix::fs::MetadataExt;

    fs::metadata("/proc/self")
        .ok()
        .map(|metadata| metadata.uid().to_string())
        .or_else(current_unix_uid_from_id_command)
}

#[cfg(unix)]
fn current_unix_uid_from_id_command() -> Option<String> {
    ["/usr/bin/id", "/bin/id"].iter().find_map(|path| {
        let output = std::process::Command::new(path)
            .arg("-u")
            .stdin(std::process::Stdio::null())
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let uid = String::from_utf8(output.stdout).ok()?;
        let uid = uid.trim();
        if uid.is_empty() || !uid.chars().all(|ch| ch.is_ascii_digit()) {
            return None;
        }
        Some(uid.to_string())
    })
}

#[cfg(not(unix))]
fn current_user_scope_hash() -> Option<String> {
    let user = std::env::var("USERNAME")
        .or_else(|_| std::env::var("USER"))
        .ok()?;
    let user = user.trim();
    if user.is_empty() {
        return None;
    }
    let material = std::env::var("USERDOMAIN")
        .ok()
        .filter(|domain| !domain.trim().is_empty())
        .map(|domain| format!("user:{}\\{}", domain.trim(), user))
        .unwrap_or_else(|| format!("user:{user}"));
    Some(short_hash(&material))
}

fn path_owner_scope_hash(path: Option<&Path>) -> Option<String> {
    let metadata = fs::metadata(path?).ok()?;
    Some(short_hash(&path_owner_scope_material(&metadata)))
}

#[cfg(unix)]
fn path_owner_scope_material(metadata: &fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt;
    format!("uid:{}", metadata.uid())
}

#[cfg(not(unix))]
fn path_owner_scope_material(metadata: &fs::Metadata) -> String {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| format!("mtime:{}", duration.as_nanos()))
        .unwrap_or_else(|| "unknown-owner".to_string())
}

/// Best-effort record of why a handed-off daemon failed to start. The spawned
/// process has no stderr the starter can read, so it leaves the bounded reason
/// where the starter looks after the process exits. Creates the run directory
/// when startup failed before the daemon reached that step.
pub(crate) fn record_startup_error(paths: &ProfilePaths, message: &str) {
    let bounded: String = message
        .chars()
        .map(|character| match character {
            '\n' | '\r' => ' ',
            other => other,
        })
        .take(STARTUP_ERROR_CHARS)
        .collect();
    let _ = ensure_run_dir(paths);
    let _ = fs::write(&paths.startup_error_path, bounded);
}

/// Reads the recorded startup failure and removes it, so a later start never
/// reports a stale reason.
pub(crate) fn take_startup_error(path: &Path) -> Option<String> {
    let message = fs::read_to_string(path).ok()?;
    let _ = fs::remove_file(path);
    let message = message.trim();
    (!message.is_empty()).then(|| message.to_string())
}

pub fn ensure_run_dir(paths: &ProfilePaths) -> Result<(), McpHubError> {
    fs::create_dir_all(&paths.run_dir).map_err(|err| {
        McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!(
                "failed to create run directory {}: {err}",
                paths.run_dir.display()
            ),
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&paths.run_dir, fs::Permissions::from_mode(0o700)).map_err(|err| {
            McpHubError::daemon(
                ErrorCode::DaemonUnavailable,
                format!(
                    "failed to set run directory permissions {}: {err}",
                    paths.run_dir.display()
                ),
            )
        })?;
    }
    Ok(())
}

pub fn remove_stale_socket(path: &std::path::Path) -> Result<(), McpHubError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileTypeExt;
        let metadata = fs::symlink_metadata(path).map_err(|err| {
            McpHubError::daemon(
                ErrorCode::DaemonUnavailable,
                format!("failed to inspect stale socket {}: {err}", path.display()),
            )
        })?;
        if !metadata.file_type().is_socket() {
            return Err(McpHubError::daemon(
                ErrorCode::DaemonUnavailable,
                format!(
                    "refusing to remove non-socket stale path {}",
                    path.display()
                ),
            ));
        }
    }

    fs::remove_file(path).map_err(|err| {
        McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("failed to remove stale socket {}: {err}", path.display()),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn long_socket_path_falls_back_to_temp_dir() {
        let temp = tempfile::tempdir().unwrap();
        let profile = ProfileId::new(format!("p{}", "x".repeat(63))).unwrap();
        let runtime_dir = temp.path().join("very-long".repeat(16));
        std::fs::create_dir(&runtime_dir).unwrap();

        let paths =
            profile_paths_from_parts(&profile, Some(runtime_dir.clone()), None, temp.path())
                .unwrap();

        let expected_run_dir = temp.path().join(format!(
            "mcphub_{}",
            current_user_scope_hash().expect("unix user identity should be discoverable")
        ));
        assert_eq!(paths.run_dir, expected_run_dir);
        assert_eq!(
            paths.socket_path.file_name().and_then(|name| name.to_str()),
            Some(format!("{}.sock", short_hash(profile.as_str())).as_str())
        );
        assert_eq!(paths.socket_path.parent(), Some(paths.run_dir.as_path()));
    }

    #[cfg(unix)]
    #[test]
    fn current_user_scope_hash_uses_current_unix_uid() {
        let uid = current_unix_uid().expect("unix user identity should be discoverable");
        assert_eq!(
            current_user_scope_hash(),
            Some(short_hash(&format!("uid:{uid}")))
        );
    }

    #[test]
    fn startup_lock_allows_only_one_owner() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("default.lock");
        let first = StartupLock::acquire(&path).unwrap();
        let second = StartupLock::acquire(&path).unwrap();

        assert!(first.acquired());
        assert!(!second.acquired());

        drop(first);
        let third = StartupLock::acquire(&path).unwrap();
        assert!(third.acquired());
        drop(third);
        assert!(path.exists());
    }

    #[test]
    fn startup_lock_reuses_aged_file_without_unlinking_it() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("default.lock");
        std::fs::write(&path, b"stale").unwrap();
        std::fs::File::open(&path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(31))
            .unwrap();

        let lock = StartupLock::acquire(&path).unwrap();
        assert!(lock.acquired());
        drop(lock);
        assert!(path.exists());
        assert_eq!(std::fs::read(&path).unwrap(), b"stale");
    }

    #[test]
    fn concurrent_startup_lock_acquirers_have_one_owner() {
        use std::sync::{Arc, Barrier, mpsc};

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("default.lock");
        let barrier = Arc::new(Barrier::new(8));
        let (sender, receiver) = mpsc::channel();

        std::thread::scope(|scope| {
            for _ in 0..8 {
                let path = path.clone();
                let barrier = barrier.clone();
                let sender = sender.clone();
                scope.spawn(move || {
                    barrier.wait();
                    let lock = StartupLock::acquire(&path).unwrap();
                    assert!(sender.send(lock).is_ok());
                });
            }
            drop(sender);
            let locks = receiver.into_iter().collect::<Vec<_>>();
            assert_eq!(locks.iter().filter(|lock| lock.acquired()).count(), 1);
        });

        let next = StartupLock::acquire(&path).unwrap();
        assert!(next.acquired());
    }

    #[test]
    fn startup_handoff_token_requires_owner_and_consumes_once() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("default.lock");
        let mut owner = StartupLock::acquire(&path).unwrap();
        let token = owner.write_handoff_token().unwrap();
        let mut contender = StartupLock::acquire(&path).unwrap();

        assert!(!contender.acquired());
        assert!(contender.write_handoff_token().is_err());
        assert!(contender.clear_handoff_token().is_err());
        assert!(contender.consume_handoff_token(&token).is_err());

        owner.consume_handoff_token(&token).unwrap();
        assert!(owner.consume_handoff_token(&token).is_err());
        drop(contender);
        drop(owner);

        let mut manual = StartupLock::acquire(&path).unwrap();
        let cleared_token = manual.write_handoff_token().unwrap();
        manual.clear_handoff_token().unwrap();
        assert!(manual.consume_handoff_token(&cleared_token).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pid_identity_mismatch_is_not_considered_alive() {
        let pid = std::process::id();
        let start_time = process_start_time(pid).expect("current process should have a start time");

        assert!(pid_is_alive(pid, Some(start_time)));
        assert!(!pid_is_alive(pid, Some(start_time.saturating_add(1))));
    }

    #[test]
    fn active_handoff_token_reports_the_initiating_pid_until_it_expires() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("default.lock");
        let mut owner = StartupLock::acquire(&path).unwrap();
        let token = owner.write_handoff_token().unwrap();
        let now = SystemTime::now();

        assert_eq!(
            owner
                .active_handoff_token(now, STARTUP_HANDOFF_TOKEN_TTL)
                .unwrap()
                .map(|(pid, _)| pid),
            Some(std::process::id())
        );
        assert_eq!(
            owner
                .active_handoff_token(now + STARTUP_HANDOFF_TOKEN_TTL, Duration::ZERO)
                .unwrap(),
            None,
            "an expired token must not report a live initiator"
        );
        assert!(parse_startup_handoff_token(&token).is_some());
    }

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
    fn corrupted_handoff_token_is_treated_as_absent_and_recoverable() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("default.lock");
        std::fs::write(&path, b"\xff\xfe\x00broken").unwrap();
        let mut lock = StartupLock::acquire(&path).unwrap();

        assert!(lock.acquired());
        assert_eq!(
            lock.active_handoff_token(SystemTime::now(), STARTUP_HANDOFF_TOKEN_TTL)
                .unwrap(),
            None,
            "a corrupted token must not block the starter"
        );

        lock.clear_handoff_token().unwrap();
        let token = lock.write_handoff_token().unwrap();
        assert_eq!(
            lock.active_handoff_token(SystemTime::now(), STARTUP_HANDOFF_TOKEN_TTL)
                .unwrap()
                .map(|(pid, _)| pid),
            Some(std::process::id())
        );
        lock.consume_handoff_token(&token).unwrap();
    }

    #[test]
    fn oversized_handoff_token_is_treated_as_absent_without_unbounded_reading() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("default.lock");
        std::fs::write(&path, vec![b'x'; STARTUP_HANDOFF_TOKEN_LIMIT + 1]).unwrap();
        let mut lock = StartupLock::acquire(&path).unwrap();

        assert_eq!(
            lock.active_handoff_token(SystemTime::now(), STARTUP_HANDOFF_TOKEN_TTL)
                .unwrap(),
            None
        );
        lock.clear_handoff_token().unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"");
    }

    #[test]
    fn startup_error_is_bounded_single_line_and_consumed_once() {
        let temp = tempfile::tempdir().unwrap();
        let paths = temp_paths(temp.path());
        assert!(!paths.run_dir.exists());

        record_startup_error(&paths, "daemon startup handoff already\nin progress");
        assert_eq!(
            take_startup_error(&paths.startup_error_path).as_deref(),
            Some("daemon startup handoff already in progress")
        );
        assert_eq!(take_startup_error(&paths.startup_error_path), None);
        assert!(!paths.startup_error_path.exists());

        record_startup_error(&paths, &"x".repeat(STARTUP_ERROR_CHARS * 2));
        let recorded = take_startup_error(&paths.startup_error_path).unwrap();
        assert_eq!(recorded.chars().count(), STARTUP_ERROR_CHARS);

        assert_eq!(take_startup_error(&temp.path().join("missing")), None);
    }

    #[cfg(unix)]
    #[test]
    fn ensure_run_dir_sets_user_only_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let paths = temp_paths(temp.path());

        ensure_run_dir(&paths).unwrap();

        let mode = std::fs::metadata(&paths.run_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700);
    }

    #[cfg(unix)]
    #[test]
    fn stale_socket_removal_removes_socket_file() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("stale.sock");
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        drop(listener);

        remove_stale_socket(&path).unwrap();

        assert!(!path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn stale_socket_removal_refuses_regular_file() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("not-a-socket");
        std::fs::write(&path, b"not a socket").unwrap();

        let error = remove_stale_socket(&path).unwrap_err();

        assert_eq!(error.code, ErrorCode::DaemonUnavailable);
        assert!(path.exists());
    }
}

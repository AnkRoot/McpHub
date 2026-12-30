use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

#[path = "common/cli.rs"]
mod cli;
#[path = "common/serve.rs"]
mod serve;

use cli::run_json;
use mcphub::domain::short_hash;
use serve::DaemonGuard;

const CONCURRENT_STARTERS: usize = 6;

#[test]
fn concurrent_autostart_starts_single_daemon() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();
    let profile = format!("cli-autostart-race-{}", std::process::id());
    let _daemon_guard = DaemonGuard::new(&profile, &run_dir, &config_home);

    let results = std::thread::scope(|scope| {
        let handles = (0..CONCURRENT_STARTERS)
            .map(|_| {
                let args = vec![
                    "status".to_string(),
                    "--profile".to_string(),
                    profile.clone(),
                    "--cwd".to_string(),
                    temp.path().to_string_lossy().to_string(),
                    "--json".to_string(),
                ];
                let cwd = temp.path().to_path_buf();
                let run_dir = run_dir.clone();
                let config_home = config_home.clone();
                scope.spawn(move || run_json(&args, &cwd, &run_dir, &config_home))
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("status thread panicked"))
            .collect::<Vec<_>>()
    });

    for result in results {
        let status = result.unwrap_or_else(|err| panic!("concurrent autostart failed: {err}"));
        assert_eq!(status["isError"], false, "status={status}");
    }

    let socket = socket_path(&run_dir, &profile);
    assert!(
        socket.exists(),
        "daemon socket should exist at {}",
        socket.display()
    );

    // The daemon that won the race must be the one serving the profile: a single
    // stop acknowledges and removes the socket.
    let stop = run_json(
        &[
            "daemon".to_string(),
            "stop".to_string(),
            "--profile".to_string(),
            profile,
        ],
        temp.path(),
        &run_dir,
        &config_home,
    )
    .unwrap();
    assert_eq!(stop["ok"], true);
    assert!(!socket.exists(), "stop should remove the socket");
}

#[test]
fn daemon_start_rejects_second_instance() {
    let temp = tempfile::tempdir().unwrap();
    let run_dir = temp.path().join("run");
    let config_home = temp.path().join("config-home");
    std::fs::create_dir(&run_dir).unwrap();
    std::fs::create_dir(&config_home).unwrap();
    let profile = format!("cli-daemon-start-{}", std::process::id());
    let mut first = KillOnDrop::spawn(&profile, &run_dir, &config_home, temp.path());

    let socket = socket_path(&run_dir, &profile);
    wait_for_path(&socket);
    assert!(
        socket.exists(),
        "first daemon should bind {}",
        socket.display()
    );

    let second = Command::new(mcphub_bin())
        .args(["daemon", "start", "--profile", &profile])
        .env("XDG_RUNTIME_DIR", &run_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .current_dir(temp.path())
        .output()
        .unwrap();

    first.kill();

    assert!(
        !second.status.success(),
        "a second daemon start on a running profile must fail"
    );
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(stderr.contains("already running"), "stderr={stderr}");
}

#[test]
fn handoff_startup_failure_records_reason_for_the_starter() {
    let profile = TestProfile::new("handoff-failure");
    let mut child = Command::new(mcphub_bin())
        .args([
            "daemon",
            "start",
            "--profile",
            profile.name.as_str(),
            "--startup-handoff",
        ])
        .env("MCPHUB_MAX_OPEN_RUNTIMES", "0")
        .env("XDG_RUNTIME_DIR", &profile.run_dir)
        .env("XDG_CONFIG_HOME", &profile.config_home)
        .current_dir(profile.cwd())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().expect("handoff stdin should be piped");
    stdin.write_all(b"1000:-:1:1\n").unwrap();
    drop(stdin);

    let output = child.wait_with_output().unwrap();

    assert!(
        !output.status.success(),
        "invalid pool settings must fail the daemon"
    );
    let recorded = std::fs::read_to_string(profile.startup_error_path())
        .expect("the daemon records its startup failure for the starter");
    assert!(
        recorded.contains("daemon max_open_runtimes must be greater than 0"),
        "recorded={recorded}"
    );
    assert!(
        !profile.socket_path().exists(),
        "a rejected startup must not bind the socket"
    );
}

#[test]
fn invalid_handoff_input_records_reason_for_the_starter() {
    let profile = TestProfile::new("handoff-invalid-input");
    let mut child = Command::new(mcphub_bin())
        .args([
            "daemon",
            "start",
            "--profile",
            profile.name.as_str(),
            "--startup-handoff",
        ])
        .env("XDG_RUNTIME_DIR", &profile.run_dir)
        .env("XDG_CONFIG_HOME", &profile.config_home)
        .current_dir(profile.cwd())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().expect("handoff stdin should be piped");
    stdin.write_all(b"invalid-without-newline").unwrap();
    drop(stdin);

    let output = child.wait_with_output().unwrap();

    assert!(!output.status.success(), "invalid handoff input must fail");
    let recorded = std::fs::read_to_string(profile.startup_error_path())
        .expect("the daemon records malformed handoff input");
    assert!(
        recorded.contains("invalid daemon startup handoff token"),
        "recorded={recorded}"
    );
    assert!(!profile.socket_path().exists());
}

#[test]
fn autostart_takes_over_stale_handoff_token() {
    let profile = TestProfile::new("stale-handoff");
    let _daemon_guard = DaemonGuard::new(&profile.name, &profile.run_dir, &profile.config_home);
    std::fs::create_dir_all(profile.lock_path.parent().unwrap()).unwrap();
    // Expire the token through its TTL instead of probing the recorded pid, so
    // the takeover path is exercised the same way on every platform.
    std::fs::write(
        &profile.lock_path,
        handoff_token(u32::MAX, Duration::from_secs(60)),
    )
    .unwrap();

    let status = run_json(
        &status_args(&profile.name, profile.cwd()),
        profile.cwd(),
        &profile.run_dir,
        &profile.config_home,
    )
    .unwrap();

    assert_eq!(status["isError"], false, "status={status}");
    assert!(profile.socket_path().exists());
    assert_eq!(
        std::fs::read_to_string(&profile.lock_path).unwrap(),
        "",
        "the daemon consumes the handoff token it was given"
    );
}

#[test]
fn daemon_start_rejects_active_handoff_token() {
    let profile = TestProfile::new("active-handoff");
    std::fs::create_dir_all(profile.lock_path.parent().unwrap()).unwrap();
    let token = fresh_handoff_token(std::process::id());
    std::fs::write(&profile.lock_path, &token).unwrap();

    let output = Command::new(mcphub_bin())
        .args(["daemon", "start", "--profile", profile.name.as_str()])
        .env("XDG_RUNTIME_DIR", &profile.run_dir)
        .env("XDG_CONFIG_HOME", &profile.config_home)
        .current_dir(profile.cwd())
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("handoff already in progress"),
        "stderr={stderr}"
    );
    assert_eq!(
        std::fs::read_to_string(&profile.lock_path).unwrap(),
        token,
        "a non-owner must not clear another starter's token"
    );
}

struct TestProfile {
    _temp: tempfile::TempDir,
    name: String,
    run_dir: PathBuf,
    config_home: PathBuf,
    lock_path: PathBuf,
}

impl TestProfile {
    fn new(label: &str) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let run_dir = temp.path().join("run");
        let config_home = temp.path().join("config-home");
        std::fs::create_dir(&run_dir).unwrap();
        std::fs::create_dir(&config_home).unwrap();
        let name = format!("cli-{label}-{}", std::process::id());
        let lock_path = run_dir
            .join("mcphub")
            .join(format!("{}.lock", short_hash(&name)));
        Self {
            _temp: temp,
            name,
            run_dir,
            config_home,
            lock_path,
        }
    }

    fn cwd(&self) -> &Path {
        self._temp.path()
    }

    fn socket_path(&self) -> PathBuf {
        socket_path(&self.run_dir, &self.name)
    }

    fn startup_error_path(&self) -> PathBuf {
        self.run_dir
            .join("mcphub")
            .join(format!("{}.startup-error", short_hash(&self.name)))
    }
}

fn status_args(profile: &str, cwd: &Path) -> Vec<String> {
    vec![
        "status".to_string(),
        "--profile".to_string(),
        profile.to_string(),
        "--cwd".to_string(),
        cwd.to_string_lossy().to_string(),
        "--json".to_string(),
    ]
}

fn fresh_handoff_token(pid: u32) -> String {
    handoff_token(pid, Duration::ZERO)
}

fn handoff_token(pid: u32, age: Duration) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let issued_at = now.saturating_sub(age.as_nanos());
    format!("{pid}:-:{issued_at}:1")
}

struct KillOnDrop(Option<Child>);

impl KillOnDrop {
    fn spawn(profile: &str, run_dir: &Path, config_home: &Path, cwd: &Path) -> Self {
        let child = Command::new(mcphub_bin())
            .args(["daemon", "start", "--profile", profile])
            .env("XDG_RUNTIME_DIR", run_dir)
            .env("XDG_CONFIG_HOME", config_home)
            .current_dir(cwd)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        Self(Some(child))
    }

    fn kill(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        self.kill();
    }
}

fn socket_path(run_dir: &Path, profile: &str) -> PathBuf {
    run_dir.join("mcphub").join(format!("{profile}.sock"))
}

fn wait_for_path(path: &Path) {
    for _ in 0..200 {
        if path.exists() {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn mcphub_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mcphub")
}

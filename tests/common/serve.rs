use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};

#[allow(dead_code)]
pub struct ServeProcess {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

pub struct DaemonGuard {
    profile: String,
    run_dir: PathBuf,
    config_home: PathBuf,
}

impl DaemonGuard {
    pub fn new(profile: &str, run_dir: &Path, config_home: &Path) -> Self {
        Self {
            profile: profile.to_string(),
            run_dir: run_dir.to_path_buf(),
            config_home: config_home.to_path_buf(),
        }
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        stop_daemon(&self.profile, &self.run_dir, &self.config_home);
    }
}

#[allow(dead_code)]
impl ServeProcess {
    pub fn spawn(
        profile: &str,
        config_path: &Path,
        cwd: &Path,
        run_dir: &Path,
        config_home: &Path,
    ) -> Self {
        let mut child = Command::new(mcphub_bin())
            .arg("serve")
            .arg("--profile")
            .arg(profile)
            .arg("--config")
            .arg(config_path)
            .env("XDG_RUNTIME_DIR", run_dir)
            .env("XDG_CONFIG_HOME", config_home)
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().expect("missing serve stdin");
        let stdout = child.stdout.take().expect("missing serve stdout");
        Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
        }
    }

    pub fn request(&mut self, id: u64, method: &str, params: &Value) -> Result<Value, String> {
        self.send(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))?;
        self.read()
    }

    #[allow(dead_code)]
    pub fn notify(&mut self, method: &str, params: &Value) -> Result<(), String> {
        self.send(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
    }

    pub fn send(&mut self, value: &Value) -> Result<(), String> {
        write_mcp(&mut self.stdin, value)
    }

    pub fn send_with_body_pause(
        &mut self,
        value: &Value,
        body_prefix_len: usize,
        pause: Duration,
    ) -> Result<(), String> {
        write_mcp_with_body_pause(&mut self.stdin, value, body_prefix_len, pause)
    }

    pub fn send_raw_content_length_body(&mut self, body: &[u8]) -> Result<(), String> {
        write!(self.stdin, "Content-Length: {}\r\n\r\n", body.len())
            .map_err(|err| err.to_string())?;
        self.stdin.write_all(body).map_err(|err| err.to_string())?;
        self.stdin.flush().map_err(|err| err.to_string())
    }

    pub fn read(&mut self) -> Result<Value, String> {
        read_mcp(&mut self.stdout)
    }

    pub fn send_json_line(&mut self, value: &Value) -> Result<(), String> {
        let body = serde_json::to_vec(value).map_err(|err| err.to_string())?;
        self.stdin.write_all(&body).map_err(|err| err.to_string())?;
        self.stdin.write_all(b"\n").map_err(|err| err.to_string())?;
        self.stdin.flush().map_err(|err| err.to_string())
    }

    pub fn read_json_line(&mut self) -> Result<Value, String> {
        let mut line = String::new();
        let bytes = self
            .stdout
            .read_line(&mut line)
            .map_err(|err| err.to_string())?;
        if bytes == 0 {
            return Err("serve stdout closed while reading JSON line".to_string());
        }
        serde_json::from_str(line.trim_end_matches(['\r', '\n'])).map_err(|err| err.to_string())
    }

    pub fn kill_and_wait(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ServeProcess {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

pub fn stop_daemon(profile: &str, run_dir: &Path, config_home: &Path) {
    let _ = Command::new(mcphub_bin())
        .arg("daemon")
        .arg("stop")
        .arg("--profile")
        .arg(profile)
        .env("XDG_RUNTIME_DIR", run_dir)
        .env("XDG_CONFIG_HOME", config_home)
        .output();
}

fn mcphub_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mcphub")
}

fn write_mcp(stdin: &mut ChildStdin, value: &Value) -> Result<(), String> {
    let body = serde_json::to_vec(value).map_err(|err| err.to_string())?;
    write!(stdin, "Content-Length: {}\r\n\r\n", body.len()).map_err(|err| err.to_string())?;
    stdin.write_all(&body).map_err(|err| err.to_string())?;
    stdin.flush().map_err(|err| err.to_string())
}

fn write_mcp_with_body_pause(
    stdin: &mut ChildStdin,
    value: &Value,
    body_prefix_len: usize,
    pause: Duration,
) -> Result<(), String> {
    let body = serde_json::to_vec(value).map_err(|err| err.to_string())?;
    let prefix_len = body_prefix_len.min(body.len());
    write!(stdin, "Content-Length: {}\r\n\r\n", body.len()).map_err(|err| err.to_string())?;
    stdin
        .write_all(&body[..prefix_len])
        .map_err(|err| err.to_string())?;
    stdin.flush().map_err(|err| err.to_string())?;
    std::thread::sleep(pause);
    stdin
        .write_all(&body[prefix_len..])
        .map_err(|err| err.to_string())?;
    stdin.flush().map_err(|err| err.to_string())
}

#[allow(dead_code)]
fn read_mcp(stdout: &mut BufReader<ChildStdout>) -> Result<Value, String> {
    let mut content_length = None;
    loop {
        let mut line = String::new();
        let bytes = stdout.read_line(&mut line).map_err(|err| err.to_string())?;
        if bytes == 0 {
            return Err("serve stdout closed while reading MCP header".to_string());
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, value)) = trimmed.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = Some(
                value
                    .trim()
                    .parse::<usize>()
                    .map_err(|err| err.to_string())?,
            );
        }
    }
    let length = content_length.ok_or("missing Content-Length")?;
    let mut body = vec![0u8; length];
    stdout
        .read_exact(&mut body)
        .map_err(|err| err.to_string())?;
    serde_json::from_slice(&body).map_err(|err| err.to_string())
}

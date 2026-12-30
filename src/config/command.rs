use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::domain::{ErrorCode, McpHubError};

#[derive(Clone)]
pub struct ExecutableIdentity {
    pub path: PathBuf,
    pub device: u64,
    pub inode: u64,
    pub size: u64,
    pub mtime_ns: i128,
}

impl fmt::Debug for ExecutableIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecutableIdentity")
            .field("path", &"<redacted>")
            .field("device", &self.device)
            .field("inode", &self.inode)
            .field("size", &self.size)
            .field("mtime_ns", &self.mtime_ns)
            .finish()
    }
}

impl ExecutableIdentity {
    pub(super) fn fingerprint(&self) -> Value {
        json!({
            "path": self.path.to_string_lossy().to_string(),
            "device": self.device,
            "inode": self.inode,
            "size": self.size,
            "mtime_ns": self.mtime_ns,
        })
    }
}

pub(super) fn resolve_command(
    command: &str,
    server_cwd: Option<&Path>,
    config_dir: &Path,
    env: &BTreeMap<String, String>,
) -> Result<ExecutableIdentity, McpHubError> {
    let command_path = PathBuf::from(command);
    if command_path.is_absolute() {
        return executable_identity(&command_path).ok_or_else(|| {
            McpHubError::misconfigured(
                ErrorCode::CommandNotFound,
                "configured command not found or not executable",
            )
        });
    }

    if command.contains('/') {
        let base = server_cwd.unwrap_or(config_dir);
        let candidate = base.join(command_path);
        return executable_identity(&candidate).ok_or_else(|| {
            McpHubError::misconfigured(
                ErrorCode::CommandNotFound,
                "configured command not found or not executable",
            )
        });
    }

    let path_var = env.get("PATH").cloned().unwrap_or_default();
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(command);
        if let Some(identity) = executable_identity(&candidate) {
            return Ok(identity);
        }
    }

    Err(McpHubError::misconfigured(
        ErrorCode::CommandNotFound,
        "configured command not found in session PATH",
    ))
}

fn executable_identity(path: &Path) -> Option<ExecutableIdentity> {
    if !path.exists() || !path.is_file() || !is_executable(path) {
        return None;
    }
    let metadata = fs::metadata(path).ok()?;
    let canonical_path = path
        .canonicalize()
        .ok()
        .unwrap_or_else(|| path.to_path_buf());
    Some(ExecutableIdentity {
        path: canonical_path,
        device: metadata_device(&metadata),
        inode: metadata_inode(&metadata),
        size: metadata.len(),
        mtime_ns: metadata_mtime_ns(&metadata),
    })
}

#[cfg(unix)]
fn metadata_device(metadata: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    metadata.dev()
}

#[cfg(not(unix))]
fn metadata_device(_: &fs::Metadata) -> u64 {
    0
}

#[cfg(unix)]
fn metadata_inode(metadata: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    metadata.ino()
}

#[cfg(not(unix))]
fn metadata_inode(_: &fs::Metadata) -> u64 {
    0
}

#[cfg(unix)]
fn metadata_mtime_ns(metadata: &fs::Metadata) -> i128 {
    use std::os::unix::fs::MetadataExt;
    i128::from(metadata.mtime()) * 1_000_000_000 + i128::from(metadata.mtime_nsec())
}

#[cfg(not(unix))]
fn metadata_mtime_ns(metadata: &fs::Metadata) -> i128 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos() as i128)
        .unwrap_or_default()
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path)
        .map(|metadata| metadata.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.exists()
}

pub(super) fn is_self_reference(command_path: &Path, args: &[String]) -> bool {
    let Ok(current) = std::env::current_exe().and_then(|path| path.canonicalize()) else {
        return false;
    };
    let resolved = command_path
        .canonicalize()
        .unwrap_or_else(|_| command_path.to_path_buf());
    resolved == current && args.iter().any(|arg| arg == "serve")
}

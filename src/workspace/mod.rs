use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

pub(crate) use crate::core::WorkspaceSource;
use crate::domain::{ErrorCode, McpHubError, SessionOptions};
use crate::file_uri::file_uri_to_path;

const GIT_METADATA_FILE_LIMIT: u64 = 8 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceContext {
    pub workspace_root: Option<PathBuf>,
    pub workspace_id: String,
    pub execution_cwd: PathBuf,
    pub source: WorkspaceSource,
}

impl WorkspaceContext {
    pub fn display_root(&self) -> Option<String> {
        self.workspace_root
            .as_ref()
            .map(|path| path.to_string_lossy().to_string())
    }
}

pub fn daemon_safe_cwd() -> PathBuf {
    PathBuf::from("/")
}

pub fn resolve_workspace(
    request_cwd: Option<&str>,
    session: &SessionOptions,
    last_workspace: Option<PathBuf>,
) -> Result<WorkspaceContext, McpHubError> {
    if let Some(cwd) = request_cwd {
        let dir = parse_request_cwd(cwd)?;
        return workspace_from_existing_dir(&dir, WorkspaceSource::RequestCwd);
    }

    if let Some(path) = last_workspace
        && path.exists()
        && path.is_dir()
    {
        return workspace_from_existing_dir(&path, WorkspaceSource::SessionLastWorkspace);
    }

    for root in &session.client_roots {
        if root.exists() && root.is_dir() {
            return workspace_from_existing_dir(root, WorkspaceSource::ClientRoot);
        }
    }

    if session.launch_cwd.exists() && session.launch_cwd.is_dir() {
        return workspace_from_existing_dir(&session.launch_cwd, WorkspaceSource::LaunchCwd);
    }

    Ok(WorkspaceContext {
        workspace_root: None,
        workspace_id: "no_workspace".to_string(),
        execution_cwd: daemon_safe_cwd(),
        source: WorkspaceSource::NoWorkspace,
    })
}

pub fn parse_request_cwd(cwd: &str) -> Result<PathBuf, McpHubError> {
    let path = if cwd.starts_with("file://") {
        file_uri_to_path(cwd).map_err(|err| {
            McpHubError::workspace(
                ErrorCode::CwdNotFound,
                format!("invalid cwd file URI: {err}"),
            )
        })?
    } else {
        PathBuf::from(cwd)
    };

    if !path.is_absolute() {
        return Err(McpHubError::workspace(
            ErrorCode::CwdNotFound,
            format!("cwd must be absolute or file URI: {cwd}"),
        ));
    }
    if !path.exists() {
        return Err(McpHubError::workspace(
            ErrorCode::CwdNotFound,
            format!("cwd does not exist: {}", path.display()),
        ));
    }
    if !path.is_dir() {
        return Err(McpHubError::workspace(
            ErrorCode::CwdNotDirectory,
            format!("cwd is not a directory: {}", path.display()),
        ));
    }
    path.canonicalize().map_err(|err| {
        McpHubError::workspace(
            ErrorCode::CwdNotFound,
            format!("failed to canonicalize cwd {}: {err}", path.display()),
        )
    })
}

fn workspace_from_existing_dir(
    path: &Path,
    source: WorkspaceSource,
) -> Result<WorkspaceContext, McpHubError> {
    let input_cwd = path.canonicalize().map_err(|err| {
        McpHubError::workspace(
            ErrorCode::CwdNotFound,
            format!("failed to canonicalize cwd {}: {err}", path.display()),
        )
    })?;
    let root = find_vcs_root(&input_cwd).unwrap_or_else(|| input_cwd.clone());
    let execution_cwd = match source {
        WorkspaceSource::RequestCwd => input_cwd,
        WorkspaceSource::SessionLastWorkspace
        | WorkspaceSource::ClientRoot
        | WorkspaceSource::LaunchCwd => root.clone(),
        WorkspaceSource::NoWorkspace => daemon_safe_cwd(),
    };
    let workspace_id = root.to_string_lossy().to_string();
    Ok(WorkspaceContext {
        workspace_root: Some(root),
        workspace_id,
        execution_cwd,
        source,
    })
}

pub fn client_roots_cover_workspace(client_roots: &[PathBuf], workspace_root: &Path) -> bool {
    let Ok(workspace_root) = workspace_root.canonicalize() else {
        return false;
    };
    client_roots.iter().any(|root| {
        let Ok(root) = root.canonicalize() else {
            return false;
        };
        let root_workspace = find_vcs_root(&root).unwrap_or(root);
        root_workspace == workspace_root
    })
}

pub fn should_clear_last_workspace_after_roots_change(
    last_workspace: Option<&Path>,
    last_workspace_source: Option<&WorkspaceSource>,
    client_roots: &[PathBuf],
) -> bool {
    let Some(last_workspace) = last_workspace else {
        return false;
    };
    if matches!(last_workspace_source, Some(WorkspaceSource::RequestCwd)) {
        return false;
    }
    !client_roots_cover_workspace(client_roots, last_workspace)
}

pub fn find_vcs_root(start: &Path) -> Option<PathBuf> {
    let mut current = start.to_path_buf();
    loop {
        if is_git_metadata(&current.join(".git")) {
            return Some(current);
        }
        if !current.pop() {
            return None;
        }
    }
}

fn is_git_metadata(path: &Path) -> bool {
    let Ok(metadata) = fs::metadata(path) else {
        return false;
    };
    if metadata.is_dir() {
        return has_git_repository_layout(path);
    }
    if !metadata.is_file() {
        return false;
    }

    let Some(contents) = read_bounded_bytes(path) else {
        return false;
    };
    let Some(gitdir) = contents.split(|byte| *byte == b'\n').find_map(|line| {
        let line = trim_ascii_whitespace(line);
        let gitdir = line.strip_prefix(b"gitdir:")?;
        path_from_git_metadata(gitdir)
    }) else {
        return false;
    };
    let gitdir = if gitdir.is_absolute() {
        gitdir
    } else {
        path.parent().unwrap_or_else(|| Path::new(".")).join(gitdir)
    };
    has_git_repository_layout(&gitdir)
}

fn has_git_repository_layout(path: &Path) -> bool {
    if has_git_directory_layout(path) {
        return true;
    }
    let Some(commondir) = read_bounded_bytes(&path.join("commondir")) else {
        return false;
    };
    let Some(commondir) = path_from_git_metadata(&commondir) else {
        return false;
    };
    let commondir = if commondir.is_absolute() {
        commondir
    } else {
        path.join(commondir)
    };
    has_git_directory_layout(&commondir)
}

fn has_git_directory_layout(path: &Path) -> bool {
    path.join("HEAD").is_file()
        && path.join("config").is_file()
        && path.join("objects").is_dir()
        && (path.join("refs").is_dir() || path.join("reftable").is_dir())
}

fn read_bounded_bytes(path: &Path) -> Option<Vec<u8>> {
    let mut file = fs::File::open(path).ok()?;
    let mut contents = Vec::new();
    file.by_ref()
        .take(GIT_METADATA_FILE_LIMIT + 1)
        .read_to_end(&mut contents)
        .ok()?;
    (contents.len() as u64 <= GIT_METADATA_FILE_LIMIT).then_some(contents)
}

fn trim_ascii_whitespace(mut bytes: &[u8]) -> &[u8] {
    while bytes.first().is_some_and(u8::is_ascii_whitespace) {
        bytes = &bytes[1..];
    }
    while bytes.last().is_some_and(u8::is_ascii_whitespace) {
        bytes = &bytes[..bytes.len() - 1];
    }
    bytes
}

fn path_from_git_metadata(bytes: &[u8]) -> Option<PathBuf> {
    let bytes = trim_ascii_whitespace(bytes);
    if bytes.is_empty() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        Some(PathBuf::from(OsStr::from_bytes(bytes)))
    }
    #[cfg(not(unix))]
    {
        Some(PathBuf::from(std::str::from_utf8(bytes).ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{ErrorCode, IsolationMode, ProfileId, WorkspaceConfigMode};
    use std::collections::BTreeMap;

    fn options(launch_cwd: PathBuf) -> SessionOptions {
        SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: vec![],
            search_limit: 12,
            inline_response_limit: 1024,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd,
            env: BTreeMap::new(),
            client_roots: vec![],
        }
    }

    fn create_git_repository(path: &Path) {
        let git = path.join(".git");
        create_git_directory(&git);
    }

    fn create_git_directory(git: &Path) {
        std::fs::create_dir_all(git.join("objects")).unwrap();
        std::fs::create_dir_all(git.join("refs")).unwrap();
        std::fs::write(git.join("HEAD"), b"ref: refs/heads/main\n").unwrap();
        std::fs::write(
            git.join("config"),
            b"[core]\n\trepositoryformatversion = 0\n",
        )
        .unwrap();
    }

    #[test]
    fn request_cwd_must_be_absolute_existing_directory() {
        assert_eq!(
            parse_request_cwd("relative").unwrap_err().code,
            ErrorCode::CwdNotFound
        );
        assert_eq!(
            parse_request_cwd("/definitely/missing/mcphub-test")
                .unwrap_err()
                .code,
            ErrorCode::CwdNotFound
        );
    }

    #[test]
    fn launch_cwd_uses_vcs_root_for_workspace_and_execution() {
        let temp = tempfile::tempdir().unwrap();
        create_git_repository(temp.path());
        let subdir = temp.path().join("subdir");
        std::fs::create_dir(&subdir).unwrap();

        let ctx = resolve_workspace(None, &options(subdir), None).unwrap();

        let root = temp.path().canonicalize().unwrap();
        assert_eq!(ctx.workspace_root.unwrap(), root);
        assert_eq!(ctx.execution_cwd, temp.path().canonicalize().unwrap());
        assert!(matches!(ctx.source, WorkspaceSource::LaunchCwd));
    }

    #[test]
    fn request_cwd_uses_vcs_root_but_keeps_requested_execution_cwd() {
        let temp = tempfile::tempdir().unwrap();
        create_git_repository(temp.path());
        let subdir = temp.path().join("subdir");
        std::fs::create_dir(&subdir).unwrap();

        let ctx = resolve_workspace(
            Some(&subdir.to_string_lossy()),
            &options(temp.path().to_path_buf()),
            None,
        )
        .unwrap();

        assert_eq!(
            ctx.workspace_root.unwrap(),
            temp.path().canonicalize().unwrap()
        );
        assert_eq!(ctx.execution_cwd, subdir.canonicalize().unwrap());
        assert!(matches!(ctx.source, WorkspaceSource::RequestCwd));
    }

    #[test]
    fn roots_change_keeps_request_cwd_workspace_hint() {
        let temp = tempfile::tempdir().unwrap();
        create_git_repository(temp.path());

        assert!(!should_clear_last_workspace_after_roots_change(
            Some(temp.path()),
            Some(&WorkspaceSource::RequestCwd),
            &[],
        ));
    }

    #[test]
    fn roots_change_clears_non_request_workspace_hint_when_uncovered() {
        let temp = tempfile::tempdir().unwrap();
        create_git_repository(temp.path());

        assert!(should_clear_last_workspace_after_roots_change(
            Some(temp.path()),
            Some(&WorkspaceSource::LaunchCwd),
            &[],
        ));
    }

    #[test]
    fn ignores_invalid_git_marker() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp.path().join(".git")).unwrap();

        assert_eq!(find_vcs_root(temp.path()), None);
    }

    #[test]
    fn accepts_reftable_git_repository_layout() {
        let temp = tempfile::tempdir().unwrap();
        let git = temp.path().join(".git");
        create_git_directory(&git);
        std::fs::remove_dir(git.join("refs")).unwrap();
        std::fs::create_dir(git.join("reftable")).unwrap();
        std::fs::write(git.join("reftable/tables.list"), b"").unwrap();

        assert_eq!(find_vcs_root(temp.path()), Some(temp.path().to_path_buf()));
    }

    #[test]
    fn accepts_git_worktree_marker() {
        let temp = tempfile::tempdir().unwrap();
        let common = temp.path().join("common.git");
        create_git_directory(&common);
        let admin = temp.path().join("worktree-admin");
        std::fs::create_dir_all(&admin).unwrap();
        std::fs::write(admin.join("HEAD"), b"ref: refs/heads/main\n").unwrap();
        std::fs::write(admin.join("commondir"), b"../common.git\n").unwrap();
        std::fs::write(temp.path().join(".git"), b"gitdir: worktree-admin\n").unwrap();

        assert_eq!(find_vcs_root(temp.path()), Some(temp.path().to_path_buf()));
    }

    #[test]
    fn external_git_metadata_keeps_worktree_identity() {
        let worktree = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let common = external.path().join("common.git");
        create_git_directory(&common);

        let admin = external.path().join("worktree-admin");
        std::fs::create_dir_all(&admin).unwrap();
        std::fs::write(admin.join("HEAD"), b"ref: refs/heads/main\n").unwrap();
        std::fs::write(admin.join("commondir"), common.to_string_lossy().as_bytes()).unwrap();
        std::fs::write(
            worktree.path().join(".git"),
            format!("gitdir: {}\n", admin.display()),
        )
        .unwrap();

        let context =
            resolve_workspace(None, &options(worktree.path().to_path_buf()), None).unwrap();
        let root = worktree.path().canonicalize().unwrap();

        assert_eq!(context.workspace_root.as_deref(), Some(root.as_path()));
        assert_eq!(context.workspace_id, root.to_string_lossy());
        assert_eq!(find_vcs_root(worktree.path()), Some(root));
    }

    #[cfg(unix)]
    #[test]
    fn accepts_non_utf8_paths_in_git_metadata() {
        use std::ffi::OsString;
        use std::os::unix::ffi::{OsStrExt, OsStringExt};

        let worktree = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let common = external
            .path()
            .join(OsString::from_vec(b"common-\xff.git".to_vec()));
        create_git_directory(&common);

        let admin = external
            .path()
            .join(OsString::from_vec(b"worktree-admin-\xfe".to_vec()));
        std::fs::create_dir_all(&admin).unwrap();
        std::fs::write(admin.join("HEAD"), b"ref: refs/heads/main\n").unwrap();
        std::fs::write(admin.join("commondir"), common.as_os_str().as_bytes()).unwrap();

        let mut marker = b"gitdir: ".to_vec();
        marker.extend_from_slice(admin.as_os_str().as_bytes());
        marker.push(b'\n');
        std::fs::write(worktree.path().join(".git"), marker).unwrap();

        let root = worktree.path().canonicalize().unwrap();
        let context =
            resolve_workspace(None, &options(worktree.path().to_path_buf()), None).unwrap();

        assert_eq!(context.workspace_root.as_deref(), Some(root.as_path()));
        assert_eq!(find_vcs_root(worktree.path()), Some(root));
    }

    #[test]
    fn oversized_git_marker_is_bounded() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join(".git");
        let mut contents = b"gitdir: ".to_vec();
        contents.extend(std::iter::repeat_n(
            b'x',
            GIT_METADATA_FILE_LIMIT as usize + 1,
        ));
        std::fs::write(&marker, contents).unwrap();

        assert_eq!(find_vcs_root(temp.path()), None);
    }
}

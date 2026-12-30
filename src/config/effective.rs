use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

use serde_json::json;

use super::command::{is_self_reference, resolve_command};
use super::{ExecutableIdentity, ServerConfig, TransportKind};
use crate::domain::{
    Diagnostic, ErrorCode, IsolationScope, METADATA_SCHEMA_VERSION, McpHubError, MetadataKey,
    RuntimeKey, ServerId, SessionOptions, sha256_hex, stable_json_hash,
};
use crate::workspace::{WorkspaceContext, WorkspaceSource};

#[derive(Debug, Clone)]
pub enum EffectiveServerResolution {
    Usable(Box<EffectiveServerConfig>),
    Rejected(EffectiveServerRejection),
}

#[cfg(test)]
impl EffectiveServerResolution {
    pub fn into_usable(self) -> Result<EffectiveServerConfig, EffectiveServerRejection> {
        match self {
            Self::Usable(effective) => Ok(*effective),
            Self::Rejected(rejection) => Err(rejection),
        }
    }
}

#[derive(Debug, Clone)]
pub struct EffectiveServerRejection {
    pub server: String,
    pub code: ErrorCode,
    pub message: String,
}

impl EffectiveServerRejection {
    fn self_reference(server: &ServerId) -> Self {
        Self {
            server: server.as_str().to_string(),
            code: ErrorCode::SelfReferenceServer,
            message: format!("server {server} resolves to mcphub serve and was rejected"),
        }
    }

    pub fn diagnostic(&self) -> Diagnostic {
        Diagnostic::config_invalid(self.code.as_str(), self.message.clone())
            .server(self.server.clone())
    }

    pub fn into_error(self) -> McpHubError {
        McpHubError::config_invalid(self.code, self.message).server(self.server)
    }
}

#[derive(Clone)]
pub struct EffectiveServerConfig {
    pub id: ServerId,
    pub transport: TransportKind,
    pub command_path: Option<PathBuf>,
    pub command_identity: Option<ExecutableIdentity>,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub process_cwd: PathBuf,
    pub workspace_root: Option<PathBuf>,
    pub url: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub config_hash: String,
    pub process_context_hash: String,
    pub source_path: PathBuf,
}

impl fmt::Debug for EffectiveServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EffectiveServerConfig")
            .field("id", &self.id)
            .field("transport", &self.transport)
            .field(
                "command_path",
                &self.command_path.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "command_identity",
                &self.command_identity.as_ref().map(|_| "<redacted>"),
            )
            .field("args", &format_args!("<{} redacted>", self.args.len()))
            .field("env", &format_args!("<{} redacted>", self.env.len()))
            .field("process_cwd", &"<redacted>")
            .field("workspace_root", &self.workspace_root)
            .field("url", &self.url.as_ref().map(|_| "<redacted>"))
            .field(
                "headers",
                &format_args!("<{} redacted>", self.headers.len()),
            )
            .field("effective_server_config_hash", &"<redacted>")
            .field("process_context_hash", &"<redacted>")
            .field("source_path", &self.source_path)
            .finish()
    }
}

impl EffectiveServerConfig {
    pub fn runtime_key(&self, isolation_scope: &IsolationScope) -> RuntimeKey {
        let material = json!({
            "transport": self.transport.as_str(),
            "isolation_scope": isolation_scope.as_str(),
            "server": self.id.as_str(),
            "effective_server_config_hash": self.config_hash,
            "process_context_hash": if self.transport == TransportKind::Stdio { Some(self.process_context_hash.as_str()) } else { None },
        });
        RuntimeKey::new(stable_json_hash(&material))
    }

    pub fn metadata_key(&self, workspace_id: &str) -> MetadataKey {
        let material = json!({
            "workspace_id": workspace_id,
            "server": self.id.as_str(),
            "effective_server_config_hash": self.config_hash,
            "metadata_context_hash": self.metadata_context_hash(workspace_id),
            "schema_version": METADATA_SCHEMA_VERSION,
        });
        MetadataKey::new(stable_json_hash(&material))
    }

    fn metadata_context_hash(&self, workspace_id: &str) -> String {
        if self.transport == TransportKind::Stdio {
            return self.process_context_hash.clone();
        }
        let material = json!({
            "upstream_client": "mcphub",
            "workspace_id": workspace_id,
            "workspace_root": self.workspace_root.as_ref().map(|path| path.to_string_lossy().to_string()),
            "roots_capability": self.workspace_root.is_some(),
        });
        stable_json_hash(&material)
    }
}

pub fn resolve_effective_server(
    server: &ServerConfig,
    session: &SessionOptions,
    workspace: &WorkspaceContext,
) -> Result<EffectiveServerResolution, McpHubError> {
    let interpolation = InterpolationContext::new(session, workspace, &server.id);
    let inputs = resolve_server_inputs(server, session, workspace, &interpolation)?;

    if inputs.command_self_references() {
        return Ok(EffectiveServerResolution::Rejected(
            EffectiveServerRejection::self_reference(&server.id),
        ));
    }

    let hashes = build_server_hashes(server, session, workspace, &inputs);
    Ok(EffectiveServerResolution::Usable(Box::new(
        inputs.into_effective_config(server, workspace, hashes),
    )))
}

struct InterpolationContext<'a> {
    session_env: &'a BTreeMap<String, String>,
    workspace_root: Option<&'a Path>,
    server_id: &'a ServerId,
}

impl<'a> InterpolationContext<'a> {
    fn new(
        session: &'a SessionOptions,
        workspace: &'a WorkspaceContext,
        server_id: &'a ServerId,
    ) -> Self {
        Self {
            session_env: &session.env,
            workspace_root: workspace.workspace_root.as_deref(),
            server_id,
        }
    }

    fn interpolate(&self, value: &str) -> Result<String, McpHubError> {
        interpolate_value(
            value,
            self.session_env,
            self.workspace_root,
            self.server_id.as_str(),
        )
    }
}

struct ResolvedServerInputs {
    process_cwd: PathBuf,
    command_path: Option<PathBuf>,
    command_identity: Option<ExecutableIdentity>,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    url: Option<String>,
    headers: BTreeMap<String, String>,
}

impl ResolvedServerInputs {
    fn command_self_references(&self) -> bool {
        self.command_path
            .as_ref()
            .is_some_and(|path| is_self_reference(path, &self.args))
    }

    fn into_effective_config(
        self,
        server: &ServerConfig,
        workspace: &WorkspaceContext,
        hashes: ServerHashes,
    ) -> EffectiveServerConfig {
        EffectiveServerConfig {
            id: server.id.clone(),
            transport: server.transport,
            command_path: self.command_path,
            command_identity: self.command_identity,
            args: self.args,
            env: self.env,
            process_cwd: self.process_cwd,
            workspace_root: workspace.workspace_root.clone(),
            url: self.url,
            headers: self.headers,
            config_hash: hashes.effective_server_config_hash,
            process_context_hash: hashes.process_context_hash,
            source_path: server.source_path.clone(),
        }
    }
}

struct ServerHashes {
    effective_server_config_hash: String,
    process_context_hash: String,
}

fn resolve_server_inputs(
    server: &ServerConfig,
    session: &SessionOptions,
    workspace: &WorkspaceContext,
    interpolation: &InterpolationContext<'_>,
) -> Result<ResolvedServerInputs, McpHubError> {
    let configured_cwd = resolve_configured_cwd(server, interpolation)?;
    let process_cwd = resolve_process_cwd(configured_cwd.as_ref(), workspace);
    let env = resolve_effective_env(server, session, interpolation)?;
    let args = resolve_args(server, interpolation)?;
    let command_identity =
        resolve_command_identity(server, session, configured_cwd.as_deref(), interpolation)?;
    let command_path = command_identity
        .as_ref()
        .map(|identity| identity.path.clone());
    let url = resolve_url(server, interpolation)?;
    let headers = resolve_headers(server, interpolation)?;

    Ok(ResolvedServerInputs {
        process_cwd,
        command_path,
        command_identity,
        args,
        env,
        url,
        headers,
    })
}

fn resolve_configured_cwd(
    server: &ServerConfig,
    interpolation: &InterpolationContext<'_>,
) -> Result<Option<PathBuf>, McpHubError> {
    let Some(raw) = &server.cwd else {
        return Ok(None);
    };

    let interpolated = interpolation.interpolate(raw)?;
    let path = PathBuf::from(interpolated);
    let resolved = if path.is_absolute() {
        path
    } else {
        server.config_dir.join(path)
    };
    validate_configured_cwd(server, &resolved)?;
    Ok(Some(resolved.canonicalize().map_err(|err| {
        McpHubError::misconfigured(
            ErrorCode::MissingCwd,
            format!("failed to canonicalize cwd for server {}: {err}", server.id),
        )
        .server(server.id.as_str())
    })?))
}

fn validate_configured_cwd(
    server: &ServerConfig,
    resolved: &std::path::Path,
) -> Result<(), McpHubError> {
    if !resolved.exists() {
        return Err(McpHubError::misconfigured(
            ErrorCode::MissingCwd,
            format!("configured cwd does not exist for server {}", server.id),
        )
        .server(server.id.as_str()));
    }
    if !resolved.is_dir() {
        return Err(McpHubError::misconfigured(
            ErrorCode::MissingCwd,
            format!("configured cwd is not a directory for server {}", server.id),
        )
        .server(server.id.as_str()));
    }
    Ok(())
}

fn resolve_process_cwd(configured_cwd: Option<&PathBuf>, workspace: &WorkspaceContext) -> PathBuf {
    if matches!(&workspace.source, WorkspaceSource::RequestCwd) {
        workspace.execution_cwd.clone()
    } else {
        configured_cwd
            .cloned()
            .unwrap_or_else(|| workspace.execution_cwd.clone())
    }
}

fn resolve_effective_env(
    server: &ServerConfig,
    session: &SessionOptions,
    interpolation: &InterpolationContext<'_>,
) -> Result<BTreeMap<String, String>, McpHubError> {
    let mut env = session.env.clone();
    for (key, value) in &server.env {
        validate_env_key(server, key)?;
        env.insert(key.clone(), interpolation.interpolate(value)?);
    }
    validate_effective_env(server, &env)?;
    Ok(env)
}

fn validate_effective_env(
    server: &ServerConfig,
    env: &BTreeMap<String, String>,
) -> Result<(), McpHubError> {
    for (key, value) in env {
        validate_env_key(server, key)?;
        validate_env_value(server, key, value)?;
    }
    Ok(())
}

fn validate_env_key(server: &ServerConfig, key: &str) -> Result<(), McpHubError> {
    if key.is_empty() || key.contains('=') || key.contains('\0') {
        return Err(McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!(
                "invalid env key for server {}: keys must be non-empty and must not contain '=' or NUL",
                server.id
            ),
        )
        .server(server.id.as_str()));
    }
    Ok(())
}

fn validate_env_value(server: &ServerConfig, key: &str, value: &str) -> Result<(), McpHubError> {
    if value.contains('\0') {
        return Err(McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!(
                "invalid env value for server {} key `{}`: values must not contain NUL",
                server.id,
                key.escape_debug()
            ),
        )
        .server(server.id.as_str()));
    }
    Ok(())
}

fn resolve_args(
    server: &ServerConfig,
    interpolation: &InterpolationContext<'_>,
) -> Result<Vec<String>, McpHubError> {
    server
        .args
        .iter()
        .map(|arg| interpolation.interpolate(arg))
        .collect()
}

fn resolve_command_identity(
    server: &ServerConfig,
    session: &SessionOptions,
    configured_cwd: Option<&std::path::Path>,
    interpolation: &InterpolationContext<'_>,
) -> Result<Option<ExecutableIdentity>, McpHubError> {
    if server.transport != TransportKind::Stdio {
        return Ok(None);
    }
    let raw_command = server.command.as_ref().ok_or_else(|| {
        McpHubError::config_invalid(
            ErrorCode::TransportConflict,
            format!("stdio server {} missing command", server.id),
        )
        .server(server.id.as_str())
    })?;
    let command = interpolation.interpolate(raw_command)?;
    resolve_command(&command, configured_cwd, &server.config_dir, &session.env)
        .map(Some)
        .map_err(|err| err.server(server.id.as_str()))
}

fn resolve_url(
    server: &ServerConfig,
    interpolation: &InterpolationContext<'_>,
) -> Result<Option<String>, McpHubError> {
    let url = server
        .url
        .as_ref()
        .map(|url| interpolation.interpolate(url))
        .transpose()?;
    if server.transport != TransportKind::StreamableHttp {
        return Ok(url);
    }
    let Some(url) = &url else {
        return Err(McpHubError::config_invalid(
            ErrorCode::TransportConflict,
            format!("HTTP server {} missing url", server.id),
        )
        .server(server.id.as_str()));
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err(McpHubError::config_invalid(
            ErrorCode::UnsupportedTransport,
            format!(
                "Streamable HTTP server {} must use http or https URL",
                server.id
            ),
        )
        .server(server.id.as_str()));
    }
    Ok(Some(url.clone()))
}

fn resolve_headers(
    server: &ServerConfig,
    interpolation: &InterpolationContext<'_>,
) -> Result<BTreeMap<String, String>, McpHubError> {
    server
        .headers
        .iter()
        .map(|(key, value)| Ok((key.clone(), interpolation.interpolate(value)?)))
        .collect()
}

fn build_server_hashes(
    server: &ServerConfig,
    session: &SessionOptions,
    workspace: &WorkspaceContext,
    inputs: &ResolvedServerInputs,
) -> ServerHashes {
    let source_path = server.source_path.to_string_lossy().to_string();
    let process_cwd = inputs.process_cwd.to_string_lossy().to_string();
    let command_identity = inputs
        .command_identity
        .as_ref()
        .map(ExecutableIdentity::fingerprint);
    let argv_fingerprints = string_vec_fingerprints(&inputs.args);
    let env_fingerprints = string_map_fingerprints(&inputs.env);
    let path_fingerprint = session.env.get("PATH").map(|path| value_fingerprint(path));
    let workspace_root = workspace
        .workspace_root
        .as_ref()
        .map(|path| path.to_string_lossy().to_string());

    let effective_hash_material = match server.transport {
        TransportKind::Stdio => json!({
            "server": server.id.as_str(),
            "transport": server.transport.as_str(),
            "command_identity": &command_identity,
            "argv_fingerprints": &argv_fingerprints,
            "env_fingerprints": &env_fingerprints,
            "cwd": &process_cwd,
            "source_path": &source_path,
        }),
        TransportKind::StreamableHttp => json!({
            "server": server.id.as_str(),
            "transport": server.transport.as_str(),
            "url_fingerprint": inputs.url.as_deref().map(value_fingerprint),
            "header_fingerprints": string_map_fingerprints(&inputs.headers),
            "source_path": &source_path,
        }),
    };
    let process_hash_material = json!({
        "process_cwd": &process_cwd,
        "command_identity": &command_identity,
        "argv_fingerprints": &argv_fingerprints,
        "env_fingerprints": &env_fingerprints,
        "path_fingerprint": path_fingerprint,
        "upstream_client": "mcphub",
        "workspace": workspace.workspace_id,
        "workspace_root": workspace_root,
    });
    ServerHashes {
        effective_server_config_hash: stable_json_hash(&effective_hash_material),
        process_context_hash: stable_json_hash(&process_hash_material),
    }
}

fn value_fingerprint(value: &str) -> String {
    sha256_hex(value.as_bytes())
}

fn string_vec_fingerprints(values: &[String]) -> Vec<String> {
    values
        .iter()
        .map(|value| value_fingerprint(value))
        .collect()
}

fn string_map_fingerprints(values: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    values
        .iter()
        .map(|(key, value)| (key.clone(), value_fingerprint(value)))
        .collect()
}

fn interpolate_value(
    value: &str,
    session_env: &BTreeMap<String, String>,
    workspace_root: Option<&Path>,
    server_id: &str,
) -> Result<String, McpHubError> {
    let mut output = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(start) = rest.find("${") {
        output.push_str(&rest[..start]);
        let after_start = &rest[start + 2..];
        let Some(end) = after_start.find('}') else {
            return Err(McpHubError::misconfigured(
                ErrorCode::MissingEnv,
                format!("unterminated interpolation expression for server {server_id}"),
            )
            .server(server_id));
        };
        let name = &after_start[..end];
        if name.is_empty() {
            return Err(McpHubError::misconfigured(
                ErrorCode::MissingEnv,
                format!("empty interpolation variable for server {server_id}"),
            )
            .server(server_id));
        }
        let replacement = match name {
            "WORKSPACE_ROOT" => workspace_root.map(|path| path.to_string_lossy().into_owned()),
            _ => session_env.get(name).cloned(),
        }
        .ok_or_else(|| {
            McpHubError::misconfigured(
                ErrorCode::MissingEnv,
                format!("missing environment variable `{name}` for server {server_id}"),
            )
            .server(server_id)
        })?;
        output.push_str(&replacement);
        rest = &after_start[end + 1..];
    }
    output.push_str(rest);
    Ok(output)
}

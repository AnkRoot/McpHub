use std::path::{Path, PathBuf};

use clap::{Args, Parser, Subcommand, ValueEnum};
use serde_json::Value;

use mcphub::domain::{
    DEFAULT_PROFILE, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId, SessionOptions,
    WorkspaceConfigMode, current_env, parse_size,
};
use mcphub::invoke_once;

mod commands;
mod output;

pub(crate) use commands::run_cli;

const DEFAULT_INLINE_RESPONSE_LIMIT_ARG: &str = "256KiB";

pub(crate) enum CliOutput {
    Json,
    Human,
}

pub(crate) async fn invoke_and_print(
    options: SessionOptions,
    request: mcphub::domain::McpOpRequest,
    output: CliOutput,
) -> anyhow::Result<()> {
    let result = invoke_once(&options, request).await;
    match output {
        CliOutput::Json => print_json(&result),
        CliOutput::Human => {
            output::print_human(&result);
            Ok(())
        }
    }
}

pub(crate) fn print_json(value: &Value) -> anyhow::Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

pub(crate) fn session_options(
    profile: ProfileId,
    configs: Vec<PathBuf>,
    search_limit: usize,
    inline_response_limit: usize,
    isolate: IsolationMode,
    workspace_config: WorkspaceConfigMode,
) -> anyhow::Result<SessionOptions> {
    let launch_cwd = std::env::current_dir()?;
    let options = SessionOptions {
        profile,
        explicit_configs: resolve_explicit_configs(&launch_cwd, configs),
        search_limit,
        inline_response_limit,
        isolate,
        workspace_config,
        launch_cwd,
        env: current_env(),
        client_roots: Vec::new(),
    };
    options.validate_limits().map_err(anyhow::Error::msg)?;
    Ok(options)
}

pub(crate) fn parse_profile(input: &str) -> Result<ProfileId, String> {
    ProfileId::new(input.to_string()).map_err(|err| err.to_string())
}

pub(crate) fn parse_size_arg(input: &str) -> Result<usize, String> {
    parse_size(input).map_err(|err| err.to_string())
}

#[derive(Debug, Parser)]
#[command(name = "mcphub", version, about = "Local MCP hub for search -> call")]
pub(crate) struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    Serve(ServeArgs),
    Daemon {
        #[command(subcommand)]
        command: DaemonCommand,
    },
    Search(SearchArgs),
    Call(CallArgs),
    Refresh(RefreshArgs),
    Status(StatusArgs),
}

#[derive(Debug, Clone, Args)]
struct ProfileArgs {
    #[arg(long, env = "MCPHUB_PROFILE", default_value = DEFAULT_PROFILE, value_parser = parse_profile)]
    profile: ProfileId,
}

#[derive(Debug, Clone, Args)]
struct ConfigArgs {
    #[arg(long = "config")]
    configs: Vec<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct WorkspaceConfigArgs {
    #[arg(long, value_enum, default_value_t = CliWorkspaceConfig::Off)]
    workspace_config: CliWorkspaceConfig,
}

#[derive(Debug, Clone, Args)]
struct SearchLimitArgs {
    #[arg(long, default_value_t = DEFAULT_SEARCH_LIMIT)]
    search_limit: usize,
}

#[derive(Debug, Clone, Args)]
struct InlineResponseLimitArgs {
    #[arg(long, default_value = DEFAULT_INLINE_RESPONSE_LIMIT_ARG, value_parser = parse_size_arg)]
    inline_response_limit: usize,
}

#[derive(Debug, Clone, Args)]
struct CwdArgs {
    #[arg(long)]
    cwd: Option<String>,
}

#[derive(Debug, Clone, Args)]
struct SessionScopeArgs {
    #[command(flatten)]
    profile: ProfileArgs,
    #[command(flatten)]
    config: ConfigArgs,
    #[command(flatten)]
    workspace_config: WorkspaceConfigArgs,
}

impl SessionScopeArgs {
    fn into_session_options(
        self,
        search_limit: usize,
        inline_response_limit: usize,
        isolate: IsolationMode,
    ) -> anyhow::Result<SessionOptions> {
        session_options(
            self.profile.profile,
            self.config.configs,
            search_limit,
            inline_response_limit,
            isolate,
            self.workspace_config.workspace_config.into(),
        )
    }
}

#[derive(Debug, Args)]
struct ServeArgs {
    #[command(flatten)]
    session: SessionScopeArgs,
    #[command(flatten)]
    search_limit: SearchLimitArgs,
    #[command(flatten)]
    inline_response_limit: InlineResponseLimitArgs,
    #[arg(long, value_enum, default_value_t = CliIsolation::Workspace)]
    isolate: CliIsolation,
}

#[derive(Debug, Subcommand)]
enum DaemonCommand {
    Start(DaemonStartArgs),
    Stop(ProfileArgs),
}

#[derive(Debug, Args)]
struct DaemonStartArgs {
    #[command(flatten)]
    profile: ProfileArgs,
    #[arg(long, env = "MCPHUB_IDLE_TTL")]
    idle_ttl: Option<u64>,
    #[arg(long, env = "MCPHUB_MAX_OPEN_RUNTIMES")]
    max_open_runtimes: Option<usize>,
    #[arg(long = "startup-handoff", hide = true)]
    startup_handoff: bool,
}

#[derive(Debug, Args)]
struct SearchArgs {
    query: Option<String>,
    #[command(flatten)]
    session: SessionScopeArgs,
    #[arg(long)]
    server: Option<String>,
    #[command(flatten)]
    cwd: CwdArgs,
    #[arg(long)]
    refresh: bool,
    #[command(flatten)]
    search_limit: SearchLimitArgs,
    #[command(flatten)]
    inline_response_limit: InlineResponseLimitArgs,
}

#[derive(Debug, Args)]
struct CallArgs {
    server: String,
    tool: String,
    #[arg(long = "json")]
    json_args: String,
    #[command(flatten)]
    session: SessionScopeArgs,
    #[command(flatten)]
    cwd: CwdArgs,
    #[command(flatten)]
    inline_response_limit: InlineResponseLimitArgs,
}

#[derive(Debug, Args)]
struct RefreshArgs {
    #[command(flatten)]
    session: SessionScopeArgs,
    #[arg(long)]
    server: Option<String>,
    #[command(flatten)]
    cwd: CwdArgs,
    #[command(flatten)]
    inline_response_limit: InlineResponseLimitArgs,
}

#[derive(Debug, Args)]
struct StatusArgs {
    #[command(flatten)]
    session: SessionScopeArgs,
    #[command(flatten)]
    cwd: CwdArgs,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliIsolation {
    Workspace,
    Connection,
}

impl std::fmt::Display for CliIsolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Workspace => f.write_str("workspace"),
            Self::Connection => f.write_str("connection"),
        }
    }
}

impl From<CliIsolation> for IsolationMode {
    fn from(value: CliIsolation) -> Self {
        match value {
            CliIsolation::Workspace => IsolationMode::Workspace,
            CliIsolation::Connection => IsolationMode::Connection,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliWorkspaceConfig {
    Off,
    Auto,
}

impl std::fmt::Display for CliWorkspaceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Off => f.write_str("off"),
            Self::Auto => f.write_str("auto"),
        }
    }
}

impl From<CliWorkspaceConfig> for WorkspaceConfigMode {
    fn from(value: CliWorkspaceConfig) -> Self {
        match value {
            CliWorkspaceConfig::Off => WorkspaceConfigMode::Off,
            CliWorkspaceConfig::Auto => WorkspaceConfigMode::Auto,
        }
    }
}

fn resolve_explicit_configs(launch_cwd: &Path, configs: Vec<PathBuf>) -> Vec<PathBuf> {
    configs
        .into_iter()
        .map(|path| {
            if path.is_absolute() {
                path
            } else {
                launch_cwd.join(path)
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_explicit_configs_resolves_relative_paths_against_launch_cwd() {
        let launch_cwd = Path::new("/tmp/mcphub-launch");
        let absolute = std::env::temp_dir().join("mcphub-absolute.json");
        let resolved = resolve_explicit_configs(
            launch_cwd,
            vec![PathBuf::from("alpha.json"), absolute.clone()],
        );

        assert_eq!(resolved, vec![launch_cwd.join("alpha.json"), absolute]);

        let preserved = resolve_explicit_configs(launch_cwd, vec![PathBuf::from("../shared.json")]);
        assert_eq!(preserved, vec![launch_cwd.join("../shared.json")]);
    }
}

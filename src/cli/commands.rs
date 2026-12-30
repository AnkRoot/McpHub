use serde_json::Value;

use super::{
    CallArgs, Cli, CliOutput, Commands, DaemonCommand, RefreshArgs, SearchArgs, ServeArgs,
    StatusArgs,
};
use mcphub::domain::{
    DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, McpOp, McpOpRequest,
};
use mcphub::{
    DaemonOptions, run_daemon, run_daemon_with_startup_handoff, run_serve, shutdown_daemon,
};

pub(crate) async fn run_cli(cli: Cli) -> anyhow::Result<()> {
    match cli.command {
        Commands::Serve(args) => run_serve_command(args).await,
        Commands::Daemon { command } => run_daemon_command(command).await,
        Commands::Search(args) => run_search_command(args).await,
        Commands::Call(args) => run_call_command(args).await,
        Commands::Refresh(args) => run_refresh_command(args).await,
        Commands::Status(args) => run_status_command(args).await,
    }
}

async fn run_serve_command(args: ServeArgs) -> anyhow::Result<()> {
    let options = args.session.into_session_options(
        args.search_limit.search_limit,
        args.inline_response_limit.inline_response_limit,
        args.isolate.into(),
    )?;
    run_serve(options).await
}

async fn run_daemon_command(command: DaemonCommand) -> anyhow::Result<()> {
    match command {
        DaemonCommand::Start(args) => {
            let options =
                DaemonOptions::new(args.profile.profile, args.idle_ttl, args.max_open_runtimes);
            // Pool settings are validated by both daemon entry points, after the
            // handoff token is read, so a rejected start still records its reason
            // where the starter reads it.
            if args.startup_handoff {
                run_daemon_with_startup_handoff(options).await
            } else {
                run_daemon(options).await
            }
        }
        DaemonCommand::Stop(args) => {
            let result = shutdown_daemon(&args.profile).await?;
            super::print_json(&result)?;
            Ok(())
        }
    }
}

async fn run_search_command(args: SearchArgs) -> anyhow::Result<()> {
    let options = args.session.into_session_options(
        args.search_limit.search_limit,
        args.inline_response_limit.inline_response_limit,
        IsolationMode::Workspace,
    )?;
    super::invoke_and_print(
        options,
        McpOpRequest {
            query: args.query,
            server: args.server,
            cwd: args.cwd.cwd,
            force_refresh: if args.refresh { Some(true) } else { None },
            ..McpOpRequest::new(McpOp::Search)
        },
        CliOutput::Json,
    )
    .await
}

async fn run_call_command(args: CallArgs) -> anyhow::Result<()> {
    let parsed_args: Value = serde_json::from_str(&args.json_args)?;
    let options = args.session.into_session_options(
        DEFAULT_SEARCH_LIMIT,
        args.inline_response_limit.inline_response_limit,
        IsolationMode::Workspace,
    )?;
    super::invoke_and_print(
        options,
        McpOpRequest {
            server: Some(args.server),
            tool: Some(args.tool),
            args: Some(parsed_args),
            cwd: args.cwd.cwd,
            ..McpOpRequest::new(McpOp::Call)
        },
        CliOutput::Json,
    )
    .await
}

async fn run_refresh_command(args: RefreshArgs) -> anyhow::Result<()> {
    let options = args.session.into_session_options(
        DEFAULT_SEARCH_LIMIT,
        args.inline_response_limit.inline_response_limit,
        IsolationMode::Workspace,
    )?;
    super::invoke_and_print(
        options,
        McpOpRequest {
            server: args.server,
            cwd: args.cwd.cwd,
            ..McpOpRequest::new(McpOp::Refresh)
        },
        CliOutput::Json,
    )
    .await
}

async fn run_status_command(args: StatusArgs) -> anyhow::Result<()> {
    let options = args.session.into_session_options(
        DEFAULT_SEARCH_LIMIT,
        DEFAULT_INLINE_RESPONSE_LIMIT,
        IsolationMode::Workspace,
    )?;
    let output = if args.json {
        CliOutput::Json
    } else {
        CliOutput::Human
    };
    super::invoke_and_print(
        options,
        McpOpRequest {
            cwd: args.cwd.cwd,
            ..McpOpRequest::new(McpOp::Status)
        },
        output,
    )
    .await
}

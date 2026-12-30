use std::collections::BTreeMap;
use std::path::PathBuf;

use crate::domain::{Diagnostic, ErrorCode, SessionOptions, WorkspaceConfigMode};
use crate::workspace::WorkspaceContext;

#[derive(Debug, Clone)]
pub(super) enum SourceKind {
    Default,
    Workspace,
    Explicit,
}

#[derive(Debug, Clone)]
pub(super) struct ConfigSource {
    pub(super) kind: SourceKind,
    pub(super) path: PathBuf,
}

pub(super) fn collect_config_sources(
    session: &SessionOptions,
    workspace: &WorkspaceContext,
    diagnostics: &mut Vec<Diagnostic>,
) -> Vec<ConfigSource> {
    let mut sources = Vec::new();

    if let Some(default_path) = default_global_config_path(&session.env) {
        sources.push(ConfigSource {
            kind: SourceKind::Default,
            path: default_path,
        });
    }

    if session.workspace_config == WorkspaceConfigMode::Auto {
        if let Some(root) = &workspace.workspace_root {
            sources.push(ConfigSource {
                kind: SourceKind::Workspace,
                path: root.join(".mcp.json"),
            });
        } else {
            diagnostics.push(Diagnostic::workspace(
                ErrorCode::WorkspaceConfigSkipped.as_str(),
                "workspace .mcp.json skipped because no workspace is resolved",
            ));
        }
    }

    for path in &session.explicit_configs {
        sources.push(ConfigSource {
            kind: SourceKind::Explicit,
            path: path.clone(),
        });
    }

    sources
}

pub fn default_global_config_path(env: &BTreeMap<String, String>) -> Option<PathBuf> {
    if let Some(xdg_config_home) = non_empty_env(env, "XDG_CONFIG_HOME") {
        return Some(PathBuf::from(xdg_config_home).join("mcp/mcp.json"));
    }
    non_empty_env(env, "HOME")
        .map(PathBuf::from)
        .map(|home| home.join(".config/mcp/mcp.json"))
}

fn non_empty_env<'a>(env: &'a BTreeMap<String, String>, key: &str) -> Option<&'a str> {
    env.get(key)
        .map(String::as_str)
        .filter(|value| !value.is_empty())
}

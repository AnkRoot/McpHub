use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::transport::TransportKind;
use crate::domain::{Diagnostic, ServerId};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub id: ServerId,
    pub transport: TransportKind,
    pub command: Option<String>,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: Option<String>,
    pub url: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub source_path: PathBuf,
    pub config_dir: PathBuf,
    pub order: usize,
}

#[derive(Debug, Clone)]
pub struct ConfigLoadResult {
    pub servers: BTreeMap<String, ServerConfig>,
    pub diagnostics: Vec<Diagnostic>,
    pub sources: Vec<ConfigSourceSummary>,
}

#[derive(Debug, Clone)]
pub(super) struct ConfigServerEntry {
    pub(super) id: ServerId,
    pub(super) server: Option<ServerConfig>,
}

#[derive(Debug, Clone)]
pub struct ConfigSourceSummary {
    pub path: PathBuf,
}

impl ConfigLoadResult {
    pub fn valid_servers_in_order(&self) -> Vec<&ServerConfig> {
        let mut servers: Vec<_> = self.servers.values().collect();
        servers.sort_by_key(|server| server.order);
        servers
    }
}

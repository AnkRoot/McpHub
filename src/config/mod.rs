use std::collections::{BTreeMap, BTreeSet};

use crate::domain::{McpHubError, SessionOptions};
use crate::workspace::WorkspaceContext;

mod cache;
mod command;
mod effective;
mod parser;
mod read;
mod source;
mod transport;
mod types;

pub use command::ExecutableIdentity;
pub use effective::{EffectiveServerConfig, EffectiveServerResolution, resolve_effective_server};
use read::load_config_source;
use source::collect_config_sources;
pub use transport::TransportKind;
pub use types::{ConfigLoadResult, ConfigSourceSummary, ServerConfig};
pub fn load_merged_config(
    session: &SessionOptions,
    workspace: &WorkspaceContext,
) -> Result<ConfigLoadResult, McpHubError> {
    let mut diagnostics = Vec::new();
    let sources = collect_config_sources(session, workspace, &mut diagnostics);

    let mut seen_paths = BTreeSet::new();
    let mut merged = BTreeMap::new();
    let mut loaded_sources = Vec::new();
    let mut order_counter = 0usize;

    for source in sources {
        let Some(loaded) = load_config_source(&source, &mut seen_paths, &mut diagnostics)? else {
            continue;
        };

        for entry in loaded.entries {
            order_counter += 1;
            match entry.server {
                Some(mut server) => {
                    server.order = order_counter;
                    merged.insert(entry.id.as_str().to_string(), server);
                }
                None => {
                    merged.remove(entry.id.as_str());
                }
            }
        }

        loaded_sources.push(loaded.summary);
    }

    Ok(ConfigLoadResult {
        servers: merged,
        diagnostics,
        sources: loaded_sources,
    })
}

#[cfg(test)]
mod tests;

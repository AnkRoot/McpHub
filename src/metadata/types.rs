use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::domain::{DEFAULT_METADATA_TTL_SECS, MetadataKey};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolMetadata {
    pub server: String,
    pub tool: String,
    pub description: String,
    pub input: Value,
    pub schema_hash: Option<String>,
    #[serde(skip)]
    pub raw_schema: Option<Value>,
    pub schema_oversized: bool,
    #[serde(skip)]
    pub server_search_text: String,
    #[serde(skip)]
    pub tool_search_text: String,
    #[serde(skip)]
    pub description_search_text: String,
    #[serde(skip)]
    pub input_search_text_lower: String,
}

impl ToolMetadata {
    pub fn to_card(&self) -> Value {
        json!({
            "server": self.server,
            "tool": self.tool,
            "description": self.description,
            "input": self.input,
            "schema_hash": self.schema_hash,
            "schema_hash_unavailable": self.schema_hash.is_none(),
            "schema_oversized": self.schema_oversized,
        })
    }
}

#[derive(Debug, Clone)]
pub struct CachedMetadata {
    pub key: MetadataKey,
    pub server: String,
    pub workspace_id: String,
    pub fetched_at_ms: u128,
    pub tools: Vec<ToolMetadata>,
    pub state: MetadataState,
    pub last_error: Option<String>,
}

impl CachedMetadata {
    pub(crate) fn is_stale_at(&self, now_ms: u128) -> bool {
        let ttl_ms = u128::from(DEFAULT_METADATA_TTL_SECS) * 1_000;
        now_ms.saturating_sub(self.fetched_at_ms) > ttl_ms
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataState {
    Fresh,
    Partial,
    Failed,
}

impl MetadataState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::Partial => "partial",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheSummary {
    pub server: String,
    pub workspace_id: String,
    pub state: MetadataState,
    pub fetched_at: u128,
    pub tool_count: usize,
    pub stale: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

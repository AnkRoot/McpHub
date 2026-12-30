use std::path::PathBuf;
use std::sync::Arc;

use futures_util::future::join_all;

use crate::config::EffectiveServerConfig;
use crate::domain::{IsolationScope, McpHubError, MetadataKey, RefreshMode, RuntimeLimits};
use crate::metadata::{CachedMetadata, get_or_refresh_metadata};
use crate::workspace::WorkspaceContext;

pub(super) struct PendingMetadataRefresh {
    pub(super) server_id: String,
    pub(super) metadata_key: MetadataKey,
    pub(super) source_path: PathBuf,
    effective: EffectiveServerConfig,
}

impl PendingMetadataRefresh {
    pub(super) fn new(
        server_id: impl Into<String>,
        metadata_key: MetadataKey,
        effective: EffectiveServerConfig,
    ) -> Self {
        Self {
            server_id: server_id.into(),
            metadata_key,
            source_path: effective.source_path.clone(),
            effective,
        }
    }
}

pub(super) struct MetadataRefreshResult {
    pub(super) server_id: String,
    pub(super) metadata_key: MetadataKey,
    pub(super) source_path: PathBuf,
    pub(super) result: Result<Arc<CachedMetadata>, McpHubError>,
}

pub(super) async fn refresh_metadata_batch(
    services: &super::OperationServices,
    workspace: &WorkspaceContext,
    scope: &IsolationScope,
    limits: RuntimeLimits,
    refresh_mode: RefreshMode,
    pending_refreshes: Vec<PendingMetadataRefresh>,
) -> Vec<MetadataRefreshResult> {
    join_all(pending_refreshes.into_iter().map(|pending| async move {
        let result = get_or_refresh_metadata(
            services.metadata.clone(),
            services.runtimes.clone(),
            &pending.effective,
            workspace,
            scope,
            limits,
            refresh_mode,
        )
        .await;
        MetadataRefreshResult {
            server_id: pending.server_id,
            metadata_key: pending.metadata_key,
            source_path: pending.source_path,
            result,
        }
    }))
    .await
}

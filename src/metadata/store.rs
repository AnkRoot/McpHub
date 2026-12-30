use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use tokio::sync::{Mutex as TokioMutex, OwnedMutexGuard};

use crate::domain::MetadataKey;

use super::time::now_ms;
use super::types::{CacheSummary, CachedMetadata, MetadataState};

const METADATA_CACHE_MAX_ENTRIES: usize = 256;
const METADATA_REFRESH_LOCK_MAX_ENTRIES: usize = METADATA_CACHE_MAX_ENTRIES;

#[derive(Debug, Default)]
struct MetadataCache {
    entries: HashMap<MetadataKey, Arc<CachedMetadata>>,
    lru: VecDeque<MetadataKey>,
}

impl MetadataCache {
    fn get(&mut self, key: &MetadataKey) -> Option<Arc<CachedMetadata>> {
        let metadata = self.entries.get(key).cloned()?;
        self.touch(key);
        Some(metadata)
    }

    fn insert(&mut self, metadata: Arc<CachedMetadata>) -> Vec<MetadataKey> {
        let key = metadata.key.clone();
        self.entries.insert(key.clone(), metadata);
        self.touch(&key);
        self.evict_over_limit()
    }

    fn touch(&mut self, key: &MetadataKey) {
        if let Some(position) = self.lru.iter().position(|candidate| candidate == key) {
            let Some(key) = self.lru.remove(position) else {
                return;
            };
            self.lru.push_back(key);
        } else if self.entries.contains_key(key) {
            self.lru.push_back(key.clone());
        }
    }

    fn evict_over_limit(&mut self) -> Vec<MetadataKey> {
        let mut evicted = Vec::new();
        while self.entries.len() > METADATA_CACHE_MAX_ENTRIES {
            let Some(key) = self.lru.pop_front() else {
                break;
            };
            if self.entries.remove(&key).is_some() {
                evicted.push(key);
            }
        }
        evicted
    }
}

#[derive(Debug, Default)]
pub struct MetadataStore {
    inner: Mutex<MetadataCache>,
    refresh_locks: Mutex<HashMap<MetadataKey, Arc<TokioMutex<()>>>>,
}

impl MetadataStore {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(MetadataCache::default()),
            refresh_locks: Mutex::new(HashMap::new()),
        }
    }

    pub fn get(&self, key: &MetadataKey) -> Option<Arc<CachedMetadata>> {
        self.inner
            .lock()
            .expect("metadata store mutex poisoned")
            .get(key)
    }

    #[cfg(test)]
    pub(crate) fn put(&self, metadata: CachedMetadata) {
        self.put_arc(Arc::new(metadata));
    }

    pub(crate) fn put_arc(&self, metadata: Arc<CachedMetadata>) {
        let evicted = self
            .inner
            .lock()
            .expect("metadata store mutex poisoned")
            .insert(metadata);
        self.prune_refresh_locks(&evicted);
    }

    pub fn record_refresh_failure(
        &self,
        key: &MetadataKey,
        server: &str,
        workspace_id: &str,
        message: String,
    ) {
        let evicted = {
            let mut inner = self.inner.lock().expect("metadata store mutex poisoned");
            if let Some(existing) = inner.entries.get_mut(key) {
                let existing = Arc::make_mut(existing);
                if existing.tools.is_empty() {
                    existing.fetched_at_ms = now_ms();
                    existing.state = MetadataState::Failed;
                }
                existing.last_error = Some(message);
                inner.touch(key);
                Vec::new()
            } else {
                inner.insert(Arc::new(CachedMetadata {
                    key: key.clone(),
                    server: server.to_string(),
                    workspace_id: workspace_id.to_string(),
                    fetched_at_ms: now_ms(),
                    tools: Vec::new(),
                    state: MetadataState::Failed,
                    last_error: Some(message),
                }))
            }
        };
        self.prune_refresh_locks(&evicted);
    }

    pub(crate) async fn refresh_guard(&self, key: &MetadataKey) -> OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self
                .refresh_locks
                .lock()
                .expect("metadata refresh lock map mutex poisoned");
            let lock = locks
                .entry(key.clone())
                .or_insert_with(|| Arc::new(TokioMutex::new(())))
                .clone();
            prune_idle_refresh_locks_locked(&mut locks, &[]);
            lock
        };
        lock.lock_owned().await
    }

    fn prune_refresh_locks(&self, preferred: &[MetadataKey]) {
        let mut locks = self
            .refresh_locks
            .lock()
            .expect("metadata refresh lock map mutex poisoned");
        prune_idle_refresh_locks_locked(&mut locks, preferred);
    }

    #[cfg(test)]
    pub(crate) fn summaries(&self) -> Vec<CacheSummary> {
        let now = now_ms();
        let mut summaries: Vec<_> = self
            .inner
            .lock()
            .expect("metadata store mutex poisoned")
            .entries
            .values()
            .map(|metadata| metadata_summary(metadata, now))
            .collect();
        sort_summaries(&mut summaries);
        summaries
    }

    pub fn summaries_for_keys(&self, keys: &BTreeSet<MetadataKey>) -> Vec<CacheSummary> {
        let now = now_ms();
        let mut summaries: Vec<_> = self
            .inner
            .lock()
            .expect("metadata store mutex poisoned")
            .entries
            .iter()
            .filter(|(key, _)| keys.contains(key))
            .map(|(_, metadata)| metadata_summary(metadata, now))
            .collect();
        sort_summaries(&mut summaries);
        summaries
    }
}

fn metadata_summary(metadata: &CachedMetadata, now: u128) -> CacheSummary {
    CacheSummary {
        server: metadata.server.clone(),
        workspace_id: metadata.workspace_id.clone(),
        state: metadata.state.clone(),
        fetched_at: metadata.fetched_at_ms,
        tool_count: metadata.tools.len(),
        stale: !matches!(metadata.state, MetadataState::Failed) && metadata.is_stale_at(now),
        last_error: metadata.last_error.clone(),
    }
}

fn sort_summaries(summaries: &mut [CacheSummary]) {
    summaries.sort_by(|left, right| {
        left.server
            .cmp(&right.server)
            .then_with(|| left.workspace_id.cmp(&right.workspace_id))
    });
}

fn prune_idle_refresh_locks_locked(
    locks: &mut HashMap<MetadataKey, Arc<TokioMutex<()>>>,
    preferred: &[MetadataKey],
) {
    for key in preferred {
        if locks
            .get(key)
            .is_some_and(|lock| Arc::strong_count(lock) == 1)
        {
            locks.remove(key);
        }
    }

    while locks.len() > METADATA_REFRESH_LOCK_MAX_ENTRIES {
        let Some(key) = locks
            .iter()
            .find(|(_, lock)| Arc::strong_count(lock) == 1)
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        locks.remove(&key);
    }
}

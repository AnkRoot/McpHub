use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

use crate::domain::Diagnostic;

const CONFIG_CACHE_MAX_ENTRIES: usize = 128;

use super::types::ConfigServerEntry;

#[derive(Clone)]
pub(super) struct CachedSource {
    pub(super) content_hash: String,
    pub(super) entries: Vec<ConfigServerEntry>,
    pub(super) diagnostics: Vec<Diagnostic>,
}

#[derive(Default)]
pub(super) struct ConfigCache {
    entries: HashMap<PathBuf, CachedSource>,
    lru: VecDeque<PathBuf>,
}

impl ConfigCache {
    pub(super) fn get(&mut self, path: &Path, content_hash: &str) -> Option<CachedSource> {
        let cached = self.entries.get(path)?;
        if cached.content_hash != content_hash {
            return None;
        }
        let cached = cached.clone();
        self.touch(path);
        Some(cached)
    }

    pub(super) fn insert(&mut self, path: &Path, source: CachedSource) {
        self.entries.insert(path.to_path_buf(), source);
        self.touch(path);
        self.evict_over_limit();
    }

    fn touch(&mut self, path: &Path) {
        if let Some(position) = self
            .lru
            .iter()
            .position(|candidate| candidate.as_path() == path)
        {
            let Some(path) = self.lru.remove(position) else {
                return;
            };
            self.lru.push_back(path);
        } else if self.entries.contains_key(path) {
            self.lru.push_back(path.to_path_buf());
        }
    }

    fn evict_over_limit(&mut self) {
        while self.entries.len() > CONFIG_CACHE_MAX_ENTRIES {
            let Some(path) = self.lru.pop_front() else {
                break;
            };
            self.entries.remove(&path);
        }
    }
}

pub(super) static CONFIG_CACHE: LazyLock<Mutex<ConfigCache>> =
    LazyLock::new(|| Mutex::new(ConfigCache::default()));

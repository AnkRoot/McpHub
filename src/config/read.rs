use std::collections::BTreeSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use serde_json::Value;

use super::ConfigSourceSummary;
use super::cache::{CONFIG_CACHE, CachedSource};
use super::parser::parse_config_source;
use super::source::{ConfigSource, SourceKind};
use super::types::ConfigServerEntry;
use crate::domain::{
    DIAGNOSTIC_CODE_CONFIG_SOURCE_MISSING_SKIPPED, DIAGNOSTIC_CODE_DUPLICATE_CONFIG_SOURCE,
    Diagnostic, ErrorCode, McpHubError, sha256_hex,
};

const CONFIG_FILE_SIZE_LIMIT: u64 = 16 * 1024 * 1024;

pub(super) struct LoadedConfigSource {
    pub(super) entries: Vec<ConfigServerEntry>,
    pub(super) summary: ConfigSourceSummary,
}

pub(super) fn load_config_source(
    source: &ConfigSource,
    seen_paths: &mut BTreeSet<String>,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<Option<LoadedConfigSource>, McpHubError> {
    reject_proprietary_config(&source.path)?;
    if missing_source_was_reported(source, diagnostics)? {
        return Ok(None);
    }

    let canonical_path = canonicalize_for_source(&source.path);
    if duplicate_source_was_reported(source, &canonical_path, seen_paths, diagnostics) {
        return Ok(None);
    }

    let content = read_bounded_config_file(&source.path)?;
    let content_hash = sha256_hex(&content);
    let (entries, file_diagnostics) =
        cached_or_parse_config(&canonical_path, &source.path, &content, &content_hash)?;

    diagnostics.extend(file_diagnostics);
    Ok(Some(LoadedConfigSource {
        entries,
        summary: ConfigSourceSummary {
            path: canonical_path,
        },
    }))
}

fn reject_proprietary_config(path: &Path) -> Result<(), McpHubError> {
    if is_proprietary_mcphub_config(path) {
        return Err(McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!(
                "proprietary .mcphub.* config files are not supported: {}",
                path.display()
            ),
        ));
    }
    Ok(())
}

fn missing_source_was_reported(
    source: &ConfigSource,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<bool, McpHubError> {
    if source.path.exists() {
        return Ok(false);
    }

    match source.kind {
        SourceKind::Default => {
            diagnostics.push(
                Diagnostic::config_source(
                    DIAGNOSTIC_CODE_CONFIG_SOURCE_MISSING_SKIPPED,
                    format!(
                        "default config source missing and skipped: {}",
                        source.path.display()
                    ),
                )
                .path(source.path.to_string_lossy()),
            );
            Ok(true)
        }
        SourceKind::Workspace => {
            diagnostics.push(
                Diagnostic::workspace(
                    ErrorCode::WorkspaceConfigSkipped.as_str(),
                    format!(
                        "workspace config source missing and skipped: {}",
                        source.path.display()
                    ),
                )
                .path(source.path.to_string_lossy()),
            );
            Ok(true)
        }
        SourceKind::Explicit => Err(McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!("explicit config does not exist: {}", source.path.display()),
        )),
    }
}

fn duplicate_source_was_reported(
    source: &ConfigSource,
    canonical_path: &Path,
    seen_paths: &mut BTreeSet<String>,
    diagnostics: &mut Vec<Diagnostic>,
) -> bool {
    let key = canonical_path.to_string_lossy().to_string();
    if seen_paths.insert(key) {
        return false;
    }
    diagnostics.push(
        Diagnostic::config_source(
            DIAGNOSTIC_CODE_DUPLICATE_CONFIG_SOURCE,
            format!("duplicate config source ignored: {}", source.path.display()),
        )
        .path(source.path.to_string_lossy()),
    );
    true
}

fn read_bounded_config_file(path: &Path) -> Result<Vec<u8>, McpHubError> {
    let metadata = fs::metadata(path).map_err(|err| {
        McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!("failed to stat config {}: {err}", path.display()),
        )
    })?;
    if !metadata.is_file() {
        return Err(McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!("config {} is not a regular file", path.display()),
        ));
    }
    if metadata.len() > CONFIG_FILE_SIZE_LIMIT {
        return Err(config_size_error(path));
    }

    let mut file = fs::File::open(path).map_err(|err| {
        McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!("failed to open config {}: {err}", path.display()),
        )
    })?;
    let capacity = usize::try_from(metadata.len()).map_err(|_| config_size_error(path))?;
    let mut content = Vec::with_capacity(capacity);
    file.by_ref()
        .take(CONFIG_FILE_SIZE_LIMIT + 1)
        .read_to_end(&mut content)
        .map_err(|err| {
            McpHubError::config_invalid(
                ErrorCode::InvalidConfigShape,
                format!("failed to read config {}: {err}", path.display()),
            )
        })?;
    if content.len() as u64 > CONFIG_FILE_SIZE_LIMIT {
        return Err(config_size_error(path));
    }
    Ok(content)
}

fn config_size_error(path: &Path) -> McpHubError {
    McpHubError::config_invalid(
        ErrorCode::InvalidConfigShape,
        format!(
            "config {} exceeds size limit {} bytes",
            path.display(),
            CONFIG_FILE_SIZE_LIMIT
        ),
    )
}

fn cached_or_parse_config(
    canonical_path: &Path,
    display_path: &Path,
    content: &[u8],
    content_hash: &str,
) -> Result<(Vec<ConfigServerEntry>, Vec<Diagnostic>), McpHubError> {
    let cached = {
        let mut cache = CONFIG_CACHE.lock().expect("config cache mutex poisoned");
        cache.get(canonical_path, content_hash)
    };
    if let Some(cached) = cached {
        return Ok((cached.entries, cached.diagnostics));
    }

    let json: Value = serde_json::from_slice(content).map_err(|err| {
        McpHubError::config_invalid(
            ErrorCode::InvalidConfigShape,
            format!("failed to parse config {}: {err}", display_path.display()),
        )
    })?;
    let mut file_diagnostics = Vec::new();
    let entries = parse_config_source(canonical_path, &json, &mut file_diagnostics)?;

    {
        let mut cache = CONFIG_CACHE.lock().expect("config cache mutex poisoned");
        cache.insert(
            canonical_path,
            CachedSource {
                content_hash: content_hash.to_string(),
                entries: entries.clone(),
                diagnostics: file_diagnostics.clone(),
            },
        );
    }
    Ok((entries, file_diagnostics))
}

fn canonicalize_for_source(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

fn is_proprietary_mcphub_config(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with(".mcphub."))
}

#[cfg(test)]
pub(super) const TEST_CONFIG_FILE_SIZE_LIMIT: u64 = CONFIG_FILE_SIZE_LIMIT;

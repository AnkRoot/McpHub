use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::{
    DEFAULT_CALL_TIMEOUT_SECS, DEFAULT_INITIALIZE_TIMEOUT_SECS, DEFAULT_METADATA_RESPONSE_LIMIT,
    DEFAULT_SINGLE_RAW_SCHEMA_LIMIT, ErrorCode, HARD_SEARCH_LIMIT, MAX_INLINE_RESPONSE_LIMIT,
    MIN_INLINE_RESPONSE_LIMIT, McpHubError, ProfileId, ValidationError,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IsolationMode {
    #[default]
    Workspace,
    Connection,
}

impl fmt::Display for IsolationMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Workspace => f.write_str("workspace"),
            Self::Connection => f.write_str("connection"),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceConfigMode {
    #[default]
    Off,
    Auto,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RefreshMode {
    #[default]
    Auto,
    CacheOnly,
    Force,
}

impl From<Option<bool>> for RefreshMode {
    fn from(force_refresh: Option<bool>) -> Self {
        match force_refresh {
            None => Self::Auto,
            Some(false) => Self::CacheOnly,
            Some(true) => Self::Force,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct SessionOptions {
    pub profile: ProfileId,
    pub explicit_configs: Vec<PathBuf>,
    pub search_limit: usize,
    pub inline_response_limit: usize,
    pub isolate: IsolationMode,
    pub workspace_config: WorkspaceConfigMode,
    pub launch_cwd: PathBuf,
    pub env: BTreeMap<String, String>,
    pub client_roots: Vec<PathBuf>,
}

impl fmt::Debug for SessionOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionOptions")
            .field("profile", &self.profile)
            .field("explicit_configs", &self.explicit_configs)
            .field("search_limit", &self.search_limit)
            .field("inline_response_limit", &self.inline_response_limit)
            .field("isolate", &self.isolate)
            .field("workspace_config", &self.workspace_config)
            .field("launch_cwd", &self.launch_cwd)
            .field("env", &format_args!("<{} redacted>", self.env.len()))
            .field("client_roots", &self.client_roots)
            .finish()
    }
}

impl SessionOptions {
    pub fn validate_limits(&self) -> Result<(), McpHubError> {
        if self.search_limit == 0 || self.search_limit > HARD_SEARCH_LIMIT {
            return Err(McpHubError::facade_argument(
                ErrorCode::InvalidArgsType,
                format!(
                    "search limit must be between 1 and {HARD_SEARCH_LIMIT}, got {}",
                    self.search_limit
                ),
            ));
        }
        if self.inline_response_limit < MIN_INLINE_RESPONSE_LIMIT
            || self.inline_response_limit > MAX_INLINE_RESPONSE_LIMIT
        {
            return Err(McpHubError::facade_argument(
                ErrorCode::InvalidArgsType,
                format!(
                    "inline response limit must be between {MIN_INLINE_RESPONSE_LIMIT} and {MAX_INLINE_RESPONSE_LIMIT} bytes, got {}",
                    self.inline_response_limit
                ),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RuntimeLimits {
    pub inline_response_limit: usize,
    pub metadata_response_limit: usize,
    pub single_raw_schema_limit: usize,
    pub initialize_timeout: Duration,
    pub call_timeout: Duration,
}

impl RuntimeLimits {
    pub fn for_session(session: &SessionOptions) -> Self {
        Self {
            inline_response_limit: session.inline_response_limit,
            metadata_response_limit: DEFAULT_METADATA_RESPONSE_LIMIT,
            single_raw_schema_limit: DEFAULT_SINGLE_RAW_SCHEMA_LIMIT,
            initialize_timeout: Duration::from_secs(DEFAULT_INITIALIZE_TIMEOUT_SECS),
            call_timeout: Duration::from_secs(DEFAULT_CALL_TIMEOUT_SECS),
        }
    }

    #[must_use]
    pub fn with_initialize_timeout(self, initialize_timeout: Duration) -> Self {
        Self {
            initialize_timeout,
            ..self
        }
    }

    #[must_use]
    pub fn with_call_timeout(self, call_timeout: Duration) -> Self {
        Self {
            call_timeout,
            ..self
        }
    }
}

pub fn parse_size(input: &str) -> Result<usize, ValidationError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ValidationError::InvalidByteSize(input.to_string()));
    }

    let split_at = trimmed
        .find(|ch: char| !ch.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (number, suffix) = trimmed.split_at(split_at);
    if number.is_empty() {
        return Err(ValidationError::InvalidByteSize(input.to_string()));
    }
    let base: usize = number
        .parse()
        .map_err(|_| ValidationError::InvalidByteSize(input.to_string()))?;
    let multiplier = match suffix.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        _ => return Err(ValidationError::InvalidByteSize(input.to_string())),
    };
    base.checked_mul(multiplier)
        .ok_or_else(|| ValidationError::InvalidByteSize(input.to_string()))
}

pub fn current_env() -> BTreeMap<String, String> {
    collect_unicode_env(std::env::vars_os())
}

fn collect_unicode_env(
    vars: impl IntoIterator<Item = (OsString, OsString)>,
) -> BTreeMap<String, String> {
    vars.into_iter()
        .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::domain::{DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT};

    use super::*;

    #[test]
    fn parse_size_accepts_supported_binary_units() {
        assert_eq!(parse_size("512").unwrap(), 512);
        assert_eq!(parse_size("1B").unwrap(), 1);
        assert_eq!(parse_size("2 KiB").unwrap(), 2 * 1024);
        assert_eq!(parse_size("3mb").unwrap(), 3 * 1024 * 1024);
        assert_eq!(parse_size("1G").unwrap(), 1024 * 1024 * 1024);
    }

    #[test]
    fn parse_size_rejects_empty_unknown_and_overflowing_values() {
        for value in [
            "",
            "MiB",
            "1.5MiB",
            "1tb",
            "999999999999999999999999999999999999999G",
        ] {
            assert!(parse_size(value).is_err(), "value: {value}");
        }
    }

    #[test]
    fn session_limits_fail_fast_instead_of_clamping() {
        let mut options = SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: Vec::new(),
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd: std::path::PathBuf::from("/"),
            env: BTreeMap::new(),
            client_roots: Vec::new(),
        };
        assert!(options.validate_limits().is_ok());

        options.inline_response_limit = MIN_INLINE_RESPONSE_LIMIT - 1;
        assert_eq!(
            options.validate_limits().unwrap_err().code,
            ErrorCode::InvalidArgsType
        );
        options.inline_response_limit = DEFAULT_INLINE_RESPONSE_LIMIT;

        options.search_limit = HARD_SEARCH_LIMIT + 1;
        assert_eq!(
            options.validate_limits().unwrap_err().code,
            ErrorCode::InvalidArgsType
        );

        options.search_limit = DEFAULT_SEARCH_LIMIT;
        options.inline_response_limit = MAX_INLINE_RESPONSE_LIMIT + 1;
        assert_eq!(
            options.validate_limits().unwrap_err().code,
            ErrorCode::InvalidArgsType
        );
    }

    #[cfg(unix)]
    #[test]
    fn collect_unicode_env_skips_non_unicode_entries_instead_of_panicking() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let env = collect_unicode_env([
            (OsString::from("GOOD"), OsString::from("ok")),
            (OsString::from_vec(vec![0xff]), OsString::from("bad-key")),
            (OsString::from("BAD_VALUE"), OsString::from_vec(vec![0xff])),
        ]);

        assert_eq!(env.get("GOOD").map(String::as_str), Some("ok"));
        assert!(!env.contains_key("BAD_VALUE"));
        assert_eq!(env.len(), 1);
    }
}

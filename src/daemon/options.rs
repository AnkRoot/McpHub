use crate::domain::{
    DEFAULT_IDLE_TTL_SECS, DEFAULT_MAX_OPEN_RUNTIMES, ErrorCode, McpHubError, ProfileId,
};

#[derive(Debug, Clone)]
pub struct DaemonOptions {
    pub profile: ProfileId,
    pub idle_ttl_secs: u64,
    pub max_open_runtimes: usize,
}

impl DaemonOptions {
    pub fn new(
        profile: ProfileId,
        idle_ttl_secs: Option<u64>,
        max_open_runtimes: Option<usize>,
    ) -> Self {
        Self {
            profile,
            idle_ttl_secs: idle_ttl_secs.unwrap_or(DEFAULT_IDLE_TTL_SECS),
            max_open_runtimes: max_open_runtimes.unwrap_or(DEFAULT_MAX_OPEN_RUNTIMES),
        }
    }

    pub fn validate(&self) -> Result<(), McpHubError> {
        if self.idle_ttl_secs == 0 {
            return Err(McpHubError::facade_argument(
                ErrorCode::InvalidArgsType,
                "daemon idle_ttl must be greater than 0",
            ));
        }
        if self.max_open_runtimes == 0 {
            return Err(McpHubError::facade_argument(
                ErrorCode::InvalidArgsType,
                "daemon max_open_runtimes must be greater than 0",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daemon_options_fail_fast_on_zero_pool_settings() {
        assert_eq!(
            DaemonOptions::new(ProfileId::default(), Some(0), None)
                .validate()
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgsType
        );
        assert_eq!(
            DaemonOptions::new(ProfileId::default(), None, Some(0))
                .validate()
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgsType
        );
        assert!(
            DaemonOptions::new(ProfileId::default(), Some(1), Some(1))
                .validate()
                .is_ok()
        );
    }
}

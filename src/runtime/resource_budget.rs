use std::collections::HashSet;
use std::fs;

use serde::Serialize;

use super::failure::RuntimeFailure;

pub(crate) const DEFAULT_PROCESS_GROUP_MEMORY_TARGET_BYTES: u64 = 200 * 1024 * 1024;
const DEVICE_SAFETY_RESERVE_BYTES: u64 = 128 * 1024 * 1024;
const RUNTIME_OPEN_RESERVATION_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, Serialize)]
pub struct ProcessResourceSummary {
    pub target_bytes: u64,
    pub process_group_rss_bytes: Option<u64>,
    pub device_available_bytes: Option<u64>,
    pub safety_reserve_bytes: u64,
    pub tracked_processes: usize,
    pub state: &'static str,
}

#[derive(Debug, Clone, Copy)]
struct ProcessMemorySnapshot {
    rss_bytes: Option<u64>,
    available_bytes: Option<u64>,
    tracked_processes: usize,
}

#[derive(Debug)]
pub(super) struct ProcessResourceBudget {
    target_bytes: u64,
    safety_reserve_bytes: u64,
    open_reservation_bytes: u64,
    #[cfg(test)]
    test_available_bytes: Option<u64>,
}

impl Default for ProcessResourceBudget {
    fn default() -> Self {
        Self {
            target_bytes: DEFAULT_PROCESS_GROUP_MEMORY_TARGET_BYTES,
            safety_reserve_bytes: DEVICE_SAFETY_RESERVE_BYTES,
            open_reservation_bytes: RUNTIME_OPEN_RESERVATION_BYTES,
            #[cfg(test)]
            test_available_bytes: None,
        }
    }
}

impl ProcessResourceBudget {
    fn snapshot(&self, child_pids: &[u32]) -> ProcessMemorySnapshot {
        let snapshot = process_memory_snapshot(child_pids);
        #[cfg(test)]
        let snapshot = match self.test_available_bytes {
            Some(available_bytes) => ProcessMemorySnapshot {
                available_bytes: Some(available_bytes),
                ..snapshot
            },
            None => snapshot,
        };
        snapshot
    }

    #[cfg(test)]
    pub(super) fn set_test_available_bytes(&mut self, available_bytes: Option<u64>) {
        self.test_available_bytes = available_bytes;
    }

    pub(super) fn summary(&self, child_pids: &[u32]) -> ProcessResourceSummary {
        let snapshot = self.snapshot(child_pids);
        let state = match (snapshot.rss_bytes, snapshot.available_bytes) {
            (_, Some(available)) if available <= self.safety_reserve_bytes => "memory_pressure",
            (None, _) => "unavailable",
            (Some(rss), Some(_)) if rss <= self.target_bytes => "within_target",
            (Some(_), Some(available))
                if available > self.safety_reserve_bytes + self.open_reservation_bytes =>
            {
                "above_target_safe"
            }
            (Some(_), None) => "above_target_unknown",
            (Some(_), Some(_)) => "memory_pressure",
        };
        ProcessResourceSummary {
            target_bytes: self.target_bytes,
            process_group_rss_bytes: snapshot.rss_bytes,
            device_available_bytes: snapshot.available_bytes,
            safety_reserve_bytes: self.safety_reserve_bytes,
            tracked_processes: snapshot.tracked_processes,
            state,
        }
    }

    pub(super) fn ensure_open_safe(&self, child_pids: &[u32]) -> Result<(), RuntimeFailure> {
        let snapshot = self.snapshot(child_pids);
        ensure_available_memory_safe(
            snapshot.available_bytes,
            self.safety_reserve_bytes,
            self.open_reservation_bytes,
        )
    }

    pub(super) fn under_memory_pressure(&self, child_pids: &[u32]) -> bool {
        self.snapshot(child_pids)
            .available_bytes
            .is_some_and(|available| available <= self.safety_reserve_bytes)
    }
}

#[cfg(target_os = "linux")]
fn ensure_available_memory_safe(
    available_bytes: Option<u64>,
    safety_reserve_bytes: u64,
    open_reservation_bytes: u64,
) -> Result<(), RuntimeFailure> {
    let Some(available_bytes) = available_bytes else {
        return Err(RuntimeFailure::resource_budget(
            "device memory headroom is unavailable; refusing to start another MCP runtime",
        ));
    };
    let required = safety_reserve_bytes.saturating_add(open_reservation_bytes);
    if available_bytes <= required {
        return Err(RuntimeFailure::resource_budget(format!(
            "device memory headroom is too low to start another MCP runtime: available={} bytes, required_reserve={} bytes",
            available_bytes, required
        )));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn ensure_available_memory_safe(
    _available_bytes: Option<u64>,
    _safety_reserve_bytes: u64,
    _open_reservation_bytes: u64,
) -> Result<(), RuntimeFailure> {
    Ok(())
}

#[cfg(target_os = "linux")]
fn process_memory_snapshot(root_pids: &[u32]) -> ProcessMemorySnapshot {
    let mut selected = HashSet::new();
    let mut pending = root_pids
        .iter()
        .copied()
        .chain(std::iter::once(std::process::id()))
        .collect::<Vec<_>>();

    while let Some(pid) = pending.pop() {
        if !selected.insert(pid) {
            continue;
        }
        if let Ok(children) = fs::read_to_string(format!("/proc/{pid}/task/{pid}/children")) {
            pending.extend(
                children
                    .split_whitespace()
                    .filter_map(|child| child.parse::<u32>().ok()),
            );
        }
    }

    let rss_bytes = selected
        .iter()
        .filter_map(|pid| process_rss_bytes(*pid))
        .fold(0u64, u64::saturating_add);
    let host_available = fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|contents| meminfo_bytes(&contents, "MemAvailable:"));
    let cgroup_available = cgroup_v2_available_bytes();
    let available_bytes = match (host_available, cgroup_available) {
        (Some(host), Some(cgroup)) => Some(host.min(cgroup)),
        (Some(host), None) => Some(host),
        (None, Some(cgroup)) => Some(cgroup),
        (None, None) => None,
    };

    ProcessMemorySnapshot {
        rss_bytes: (!selected.is_empty()).then_some(rss_bytes),
        available_bytes,
        tracked_processes: selected.len(),
    }
}

#[cfg(target_os = "linux")]
fn cgroup_v2_available_bytes() -> Option<u64> {
    let cgroup = fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = cgroup.lines().find_map(|line| line.strip_prefix("0::"))?;
    let relative = std::path::Path::new(path.trim_start_matches('/'));
    let mut directory = std::path::PathBuf::from("/sys/fs/cgroup");
    let mut available = cgroup_limit_remaining(&directory);
    for component in relative.components() {
        if !matches!(component, std::path::Component::Normal(_)) {
            continue;
        }
        directory.push(component.as_os_str());
        if let Some(remaining) = cgroup_limit_remaining(&directory) {
            available = Some(available.map_or(remaining, |current: u64| current.min(remaining)));
        }
    }
    available
}

#[cfg(target_os = "linux")]
fn cgroup_limit_remaining(directory: &std::path::Path) -> Option<u64> {
    let limit = fs::read_to_string(directory.join("memory.max")).ok()?;
    let limit = limit.trim().parse::<u64>().ok()?;
    let current = fs::read_to_string(directory.join("memory.current"))
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    Some(limit.saturating_sub(current))
}

#[cfg(not(target_os = "linux"))]
fn process_memory_snapshot(_root_pids: &[u32]) -> ProcessMemorySnapshot {
    ProcessMemorySnapshot {
        rss_bytes: None,
        available_bytes: None,
        tracked_processes: 0,
    }
}

#[cfg(target_os = "linux")]
fn process_rss_bytes(pid: u32) -> Option<u64> {
    let contents = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    meminfo_bytes(&contents, "VmRSS:")
}

#[cfg(target_os = "linux")]
fn meminfo_bytes(contents: &str, key: &str) -> Option<u64> {
    contents.lines().find_map(|line| {
        let rest = line.strip_prefix(key)?.trim();
        let value = rest.split_whitespace().next()?.parse::<u64>().ok()?;
        let unit = rest.split_whitespace().nth(1).unwrap_or("bytes");
        Some(match unit {
            "kB" => value.saturating_mul(1024),
            "MB" => value.saturating_mul(1024 * 1024),
            _ => value,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(target_os = "linux")]
    fn memory_admission_fails_closed_when_headroom_cannot_be_read() {
        let error = ensure_available_memory_safe(None, 100, 50).unwrap_err();
        assert_eq!(error.code, crate::domain::ErrorCode::ResourceBudgetExceeded);
    }

    #[test]
    #[cfg(not(target_os = "linux"))]
    fn memory_admission_does_not_block_when_observation_is_unavailable() {
        assert!(ensure_available_memory_safe(None, 100, 50).is_ok());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn linux_memory_admission_reserves_safety_margin_and_runtime_open_budget() {
        let budget = ProcessResourceBudget::default();
        let required = budget
            .safety_reserve_bytes
            .saturating_add(budget.open_reservation_bytes);
        assert!(
            ensure_available_memory_safe(
                Some(required + 1),
                budget.safety_reserve_bytes,
                budget.open_reservation_bytes
            )
            .is_ok()
        );
        let error = ensure_available_memory_safe(
            Some(required),
            budget.safety_reserve_bytes,
            budget.open_reservation_bytes,
        )
        .unwrap_err();
        assert_eq!(error.code, crate::domain::ErrorCode::ResourceBudgetExceeded);
    }

    #[test]
    fn default_budget_targets_200_mib_and_keeps_device_reserve() {
        let budget = ProcessResourceBudget::default();
        assert_eq!(budget.target_bytes, 200 * 1024 * 1024);
        assert!(budget.safety_reserve_bytes > 0);
        assert!(budget.open_reservation_bytes > 0);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn cgroup_v2_remaining_uses_memory_limit_minus_current() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("memory.max"), "2048\n").unwrap();
        std::fs::write(temp.path().join("memory.current"), "512\n").unwrap();
        assert_eq!(cgroup_limit_remaining(temp.path()), Some(1536));
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn meminfo_bytes_parses_kibibytes() {
        assert_eq!(
            meminfo_bytes("MemAvailable: 123 kB\n", "MemAvailable:"),
            Some(123 * 1024)
        );
    }
}

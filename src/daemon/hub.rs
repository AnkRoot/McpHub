use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::{Notify, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::core::SessionSnapshot;
use crate::core::WorkspaceSource;
use crate::domain::{
    ConnectionId, DEFAULT_INLINE_RESPONSE_LIMIT, ErrorCode, McpHubError, McpOpRequest, ServerId,
    SessionId, SessionOptions, short_hash,
};
use crate::facade;
use crate::metadata::MetadataStore;
use crate::result::generated_error_bounded;
use crate::runtime::RuntimePool;
use crate::workspace::should_clear_last_workspace_after_roots_change;

use super::options::DaemonOptions;
use super::protocol::SessionReplayHints;

const MAX_LAST_USED_SERVERS: usize = 16;
const IN_FLIGHT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(8);
const CONNECTION_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
// Upper bound for a client waiting on graceful-shutdown completion. It is
// generous compared to the daemon's own shutdown budget (in-flight drain +
// runtime closes + connection drain) so a normal stop still observes the
// completion signal instead of timing out.
pub(crate) const SHUTDOWN_COMPLETE_WAIT_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShutdownPhase {
    Running,
    Draining,
    Forced,
    CleanupComplete { clean: bool, forced: bool },
    Complete { clean: bool, forced: bool },
}

impl ShutdownPhase {
    fn rank(self) -> u8 {
        match self {
            Self::Running => 0,
            Self::Draining => 1,
            Self::Forced => 2,
            Self::CleanupComplete { .. } => 3,
            Self::Complete { .. } => 4,
        }
    }

    pub(crate) fn is_shutting_down(self) -> bool {
        !matches!(self, Self::Running)
    }

    pub(crate) fn is_force_requested(self) -> bool {
        matches!(
            self,
            Self::Forced
                | Self::CleanupComplete { forced: true, .. }
                | Self::Complete { forced: true, .. }
        )
    }

    fn completion(self) -> Option<ShutdownCompletion> {
        match self {
            Self::CleanupComplete { clean, .. } | Self::Complete { clean, .. } => Some(if clean {
                ShutdownCompletion::Clean
            } else {
                ShutdownCompletion::Unclean
            }),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShutdownCompletion {
    Clean,
    Unclean,
    TimedOut,
}

type Sessions = HashMap<SessionId, SessionState>;

#[derive(Debug, Clone)]
struct SessionState {
    connection_id: ConnectionId,
    client_pid: Option<u32>,
    options: SessionOptions,
    last_workspace: Option<PathBuf>,
    last_workspace_source: Option<WorkspaceSource>,
    last_used_servers: Vec<String>,
}

#[derive(Debug)]
pub(crate) struct Hub {
    pub(crate) options: DaemonOptions,
    pub(crate) metadata: Arc<MetadataStore>,
    pub(crate) runtimes: Arc<RuntimePool>,
    sessions: StdMutex<HashMap<SessionId, SessionState>>,
    next_session: StdMutex<u64>,
    shutdown_phase: watch::Sender<ShutdownPhase>,
    in_flight_ops: AtomicUsize,
    in_flight_drained: Notify,
}

impl Hub {
    pub(crate) fn new(options: DaemonOptions) -> Arc<Self> {
        let (shutdown_phase, _shutdown_phase_rx) = watch::channel(ShutdownPhase::Running);
        Arc::new(Self {
            runtimes: Arc::new(RuntimePool::new(
                options.idle_ttl_secs,
                options.max_open_runtimes,
            )),
            metadata: Arc::new(MetadataStore::new()),
            sessions: StdMutex::new(HashMap::new()),
            next_session: StdMutex::new(1),
            shutdown_phase,
            in_flight_ops: AtomicUsize::new(0),
            in_flight_drained: Notify::new(),
            options,
        })
    }

    #[cfg(test)]
    pub(crate) fn open_session(&self, options: SessionOptions) -> Result<SessionId, McpHubError> {
        self.open_session_with_hints(options, SessionReplayHints::default())
    }

    #[cfg(test)]
    pub(crate) fn open_session_with_hints(
        &self,
        options: SessionOptions,
        hints: SessionReplayHints,
    ) -> Result<SessionId, McpHubError> {
        self.open_session_with_client_pid(options, hints, None)
    }

    pub(crate) fn open_session_with_client_pid(
        &self,
        options: SessionOptions,
        hints: SessionReplayHints,
        client_pid: Option<u32>,
    ) -> Result<SessionId, McpHubError> {
        if self.phase().is_shutting_down() {
            return Err(daemon_stopped_error());
        }
        options.validate_limits()?;
        let session_number = self.next_session_number();
        let id = SessionId::new(format!("s{session_number}"));
        let connection_id = ConnectionId::new(format!(
            "c{}",
            short_hash(&format!("{}:{}", id, session_number + 1))
        ));
        let last_workspace = valid_replay_workspace(hints.last_workspace);
        let last_workspace_source = last_workspace
            .as_ref()
            .map(|_| WorkspaceSource::SessionLastWorkspace);
        let mut sessions = self.session_map();
        if self.phase().is_shutting_down() {
            return Err(daemon_stopped_error());
        }
        sessions.insert(
            id.clone(),
            SessionState {
                connection_id,
                client_pid,
                options,
                last_workspace,
                last_workspace_source,
                last_used_servers: sanitize_last_used_servers(hints.last_used_servers),
            },
        );
        if let Some(client_pid) = client_pid {
            self.runtimes.register_client_pid(client_pid);
        }
        Ok(id)
    }

    pub(crate) async fn close_session(&self, session_id: &SessionId) {
        let removed = self.session_map().remove(session_id);
        self.runtimes.close_session(session_id.as_str());
        if let Some(session) = removed {
            if let Some(client_pid) = session.client_pid {
                self.runtimes.unregister_client_pid(client_pid);
            }
            self.runtimes
                .close_connection(session.connection_id.as_str())
                .await;
        }
    }

    pub(crate) fn session_replay_hints(
        &self,
        session_id: &SessionId,
    ) -> Result<SessionReplayHints, McpHubError> {
        self.with_session(session_id, |session| SessionReplayHints {
            last_workspace: session.last_workspace.clone(),
            last_used_servers: session.last_used_servers.clone(),
        })
    }

    pub(crate) fn session_snapshot(
        &self,
        session_id: &SessionId,
    ) -> Result<SessionSnapshot, McpHubError> {
        self.with_session(session_id, |session| SessionSnapshot {
            id: session_id.clone(),
            connection_id: session.connection_id.clone(),
            options: session.options.clone(),
            last_workspace: session.last_workspace.clone(),
            last_used_servers: session.last_used_servers.clone(),
        })
    }

    pub(crate) fn update_last_workspace(
        &self,
        session_id: &SessionId,
        workspace: Option<PathBuf>,
        source: WorkspaceSource,
    ) {
        if let Some(root) = workspace {
            let update_source = !matches!(source, WorkspaceSource::SessionLastWorkspace);
            let source = source.clone();
            self.with_session_mut(session_id, move |session| {
                session.last_workspace = Some(root);
                if update_source {
                    session.last_workspace_source = Some(source.clone());
                }
            });
        }
    }

    pub(crate) fn update_last_used_servers(&self, session_id: &SessionId, servers: Vec<String>) {
        if servers.is_empty() {
            return;
        }
        self.with_session_mut(session_id, move |session| {
            for server in servers.into_iter().rev() {
                session
                    .last_used_servers
                    .retain(|existing| existing != &server);
                session.last_used_servers.insert(0, server);
            }
            session.last_used_servers.truncate(MAX_LAST_USED_SERVERS);
        });
    }

    pub(crate) fn update_client_roots(&self, session_id: &SessionId, client_roots: Vec<PathBuf>) {
        self.with_session_mut(session_id, move |session| {
            let roots_changed = session.options.client_roots != client_roots;
            session.options.client_roots = client_roots;
            if roots_changed
                && should_clear_last_workspace_after_roots_change(
                    session.last_workspace.as_deref(),
                    session.last_workspace_source.as_ref(),
                    &session.options.client_roots,
                )
            {
                session.last_workspace = None;
                session.last_workspace_source = None;
            }
        });
    }

    pub(crate) async fn handle_op(
        self: Arc<Self>,
        session_id: &SessionId,
        request: McpOpRequest,
    ) -> Value {
        let Some(_guard) = InFlightOpGuard::try_new(self.clone()) else {
            return self.generated_error_for_session(session_id, daemon_stopped_error());
        };
        let snapshot = match self.session_snapshot(session_id) {
            Ok(snapshot) => snapshot,
            Err(error) => return self.generated_error_for_session(session_id, error),
        };
        let services = facade::OperationServices::new(
            self.metadata.clone(),
            self.runtimes.clone(),
            self.options.idle_ttl_secs,
            self.options.max_open_runtimes,
        );
        let result = facade::dispatch_operation(&services, &snapshot, request).await;
        match result {
            Ok(result) => {
                self.apply_session_update(session_id, result.session_update);
                result.value
            }
            Err(failure) => {
                self.apply_session_update(session_id, failure.session_update);
                self.generated_error_for_session(session_id, failure.error)
            }
        }
    }

    fn apply_session_update(&self, session_id: &SessionId, update: crate::core::SessionUpdate) {
        if let Some((workspace, source)) = update.last_workspace {
            self.update_last_workspace(session_id, Some(workspace), source);
        }
        self.update_last_used_servers(session_id, update.last_used_servers);
    }

    fn generated_error_for_session(&self, session_id: &SessionId, error: McpHubError) -> Value {
        generated_error_bounded(error, self.inline_response_limit_for_session(session_id))
    }

    fn inline_response_limit_for_session(&self, session_id: &SessionId) -> usize {
        self.with_session(session_id, |session| session.options.inline_response_limit)
            .unwrap_or(DEFAULT_INLINE_RESPONSE_LIMIT)
    }

    fn next_session_number(&self) -> u64 {
        let mut next = self
            .next_session
            .lock()
            .expect("daemon next_session mutex poisoned");
        let session_number = *next;
        *next += 1;
        session_number
    }

    fn session_map(&self) -> MutexGuard<'_, Sessions> {
        self.sessions
            .lock()
            .expect("daemon sessions mutex poisoned")
    }

    fn with_session<R>(
        &self,
        session_id: &SessionId,
        f: impl FnOnce(&SessionState) -> R,
    ) -> Result<R, McpHubError> {
        self.session_map()
            .get(session_id)
            .map(f)
            .ok_or_else(|| unknown_session_error(session_id))
    }

    fn with_session_mut<R>(
        &self,
        session_id: &SessionId,
        f: impl FnOnce(&mut SessionState) -> R,
    ) -> Option<R> {
        self.session_map().get_mut(session_id).map(f)
    }

    pub(crate) fn phase(&self) -> ShutdownPhase {
        *self.shutdown_phase.borrow()
    }

    pub(crate) fn subscribe_shutdown(&self) -> watch::Receiver<ShutdownPhase> {
        self.shutdown_phase.subscribe()
    }

    fn transition_shutdown(&self, next: ShutdownPhase) {
        let current = self.phase();
        if next.rank() <= current.rank() {
            return;
        }
        self.shutdown_phase.send_if_modified(|current| {
            if next.rank() <= current.rank() {
                return false;
            }
            *current = next;
            true
        });
    }

    pub(crate) fn begin_shutdown(&self) {
        {
            let _sessions = self.session_map();
            self.transition_shutdown(ShutdownPhase::Draining);
        }
        self.runtimes.begin_shutdown();
    }

    pub(crate) fn force_shutdown(&self) {
        self.transition_shutdown(ShutdownPhase::Forced);
    }

    pub(crate) fn shutdown_completion(&self) -> Option<ShutdownCompletion> {
        self.phase().completion()
    }

    #[cfg(test)]
    pub(crate) fn complete_shutdown(&self) {
        self.complete_shutdown_with_result(true);
    }

    #[cfg(test)]
    pub(crate) fn complete_shutdown_with_result(&self, clean: bool) {
        self.publish_shutdown_result(clean);
        self.finish_shutdown(clean);
    }

    pub(crate) fn publish_shutdown_result(&self, clean: bool) {
        let forced = self.phase().is_force_requested();
        self.transition_shutdown(ShutdownPhase::CleanupComplete { clean, forced });
    }

    pub(crate) fn finish_shutdown(&self, clean: bool) {
        let forced = self.phase().is_force_requested();
        self.transition_shutdown(ShutdownPhase::Complete { clean, forced });
    }

    pub(crate) async fn shutdown_with_connections(&self, connection_tasks: &mut JoinSet<()>) {
        self.begin_shutdown();
        let shutdown_deadline = Instant::now() + SHUTDOWN_COMPLETE_WAIT_TIMEOUT;
        let runtime_deadline = shutdown_deadline
            .checked_sub(CONNECTION_DRAIN_TIMEOUT)
            .unwrap_or_else(Instant::now);
        let in_flight_budget = IN_FLIGHT_SHUTDOWN_TIMEOUT.min(
            runtime_deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_default(),
        );
        let mut operations_drained = self.wait_for_in_flight(in_flight_budget).await;
        let operations_completed_gracefully = operations_drained;
        if !operations_drained {
            self.force_shutdown();
            let forced_drain_budget = runtime_deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_default();
            operations_drained = self.wait_for_in_flight(forced_drain_budget).await;
        }
        if !operations_drained {
            let _ = wait_for_connections(connection_tasks, Duration::ZERO).await;
            self.wait_for_in_flight_forever().await;
            operations_drained = true;
        }

        let runtimes_clean = self.runtimes.close_all_until(runtime_deadline).await;
        let shutdown_clean =
            runtimes_clean && operations_drained && operations_completed_gracefully;
        self.publish_shutdown_result(shutdown_clean);
        let connection_budget = shutdown_deadline
            .checked_duration_since(Instant::now())
            .unwrap_or_default();
        let connections_drained = wait_for_connections(connection_tasks, connection_budget).await;
        let runtime_cleanup_finished = self
            .runtimes
            .finish_shutdown_cleanup_until(shutdown_deadline)
            .await;
        let final_shutdown_clean =
            shutdown_clean && connections_drained && runtime_cleanup_finished;
        self.finish_shutdown(final_shutdown_clean);
    }

    async fn wait_for_shutdown_phase(&self, final_only: bool) -> ShutdownCompletion {
        let mut phase = self.subscribe_shutdown();
        let wait = async {
            loop {
                let current = *phase.borrow();
                if let Some(completion) = current.completion()
                    && (!final_only || matches!(current, ShutdownPhase::Complete { .. }))
                {
                    return Ok::<ShutdownCompletion, ()>(completion);
                }
                phase.changed().await.map_err(|_| ())?;
            }
        };
        match timeout(SHUTDOWN_COMPLETE_WAIT_TIMEOUT, wait).await {
            Ok(Ok(completion)) => completion,
            _ => ShutdownCompletion::TimedOut,
        }
    }

    pub(crate) async fn wait_for_shutdown_cleanup(&self) -> ShutdownCompletion {
        self.wait_for_shutdown_phase(false).await
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_shutdown_complete(&self) -> ShutdownCompletion {
        self.wait_for_shutdown_phase(true).await
    }

    pub(crate) async fn wait_for_in_flight(&self, shutdown_timeout: Duration) -> bool {
        let wait = async {
            while self.in_flight_ops.load(Ordering::Acquire) > 0 {
                // Register before re-checking so a drain that lands between the
                // check and the await cannot be missed.
                let notified = self.in_flight_drained.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.in_flight_ops.load(Ordering::Acquire) > 0 {
                    notified.await;
                }
            }
        };
        timeout(shutdown_timeout, wait).await.is_ok()
    }

    pub(crate) async fn wait_for_in_flight_forever(&self) {
        loop {
            if self.in_flight_ops.load(Ordering::Acquire) == 0 {
                return;
            }
            let notified = self.in_flight_drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.in_flight_ops.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn in_flight_operations_drained(&self) -> bool {
        self.in_flight_ops.load(Ordering::Acquire) == 0
    }
}

fn valid_replay_workspace(path: Option<PathBuf>) -> Option<PathBuf> {
    path.filter(|path| path.exists() && path.is_dir())
}

fn sanitize_last_used_servers(servers: Vec<String>) -> Vec<String> {
    let mut sanitized = Vec::new();
    for server in servers {
        if ServerId::new(server.as_str()).is_err() || sanitized.contains(&server) {
            continue;
        }
        sanitized.push(server);
        if sanitized.len() >= MAX_LAST_USED_SERVERS {
            break;
        }
    }
    sanitized
}

fn unknown_session_error(session_id: &SessionId) -> McpHubError {
    McpHubError::daemon(
        ErrorCode::DaemonUnavailable,
        format!("unknown session: {session_id}"),
    )
}

struct InFlightOpGuard {
    hub: Arc<Hub>,
}

impl InFlightOpGuard {
    fn try_new(hub: Arc<Hub>) -> Option<Self> {
        {
            let _sessions = hub.session_map();
            if hub.phase().is_shutting_down() {
                return None;
            }
            hub.in_flight_ops.fetch_add(1, Ordering::AcqRel);
        }
        Some(Self { hub })
    }
}

impl Drop for InFlightOpGuard {
    fn drop(&mut self) {
        if self.hub.in_flight_ops.fetch_sub(1, Ordering::Release) == 1 {
            self.hub.in_flight_drained.notify_waiters();
        }
    }
}

pub(super) fn daemon_stopped_error() -> McpHubError {
    McpHubError::daemon(ErrorCode::DaemonStopped, "daemon is shutting down")
        .phase("shutdown")
        .retryable(false)
}

pub(super) async fn wait_for_connections(
    connection_tasks: &mut JoinSet<()>,
    shutdown_timeout: Duration,
) -> bool {
    let deadline = Instant::now() + shutdown_timeout;
    let mut drained = true;
    while !connection_tasks.is_empty() {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            connection_tasks.abort_all();
            drained = false;
            break;
        };
        match timeout(remaining, connection_tasks.join_next()).await {
            Ok(result) => handle_finished_connection_task(result),
            Err(_) => {
                connection_tasks.abort_all();
                drained = false;
                break;
            }
        }
    }

    while !connection_tasks.is_empty() {
        handle_finished_connection_task(connection_tasks.join_next().await);
    }
    drained
}

pub(super) fn handle_finished_connection_task(result: Option<Result<(), tokio::task::JoinError>>) {
    if let Some(Err(err)) = result
        && !err.is_cancelled()
    {
        eprintln!("mcphub daemon connection task failed: {err}");
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, IsolationMode, ProfileId,
        SessionOptions, WorkspaceConfigMode,
    };

    use super::*;

    #[tokio::test]
    async fn open_session_replays_valid_session_hints() {
        let workspace = tempfile::tempdir().unwrap();
        let workspace_root = workspace.path().canonicalize().unwrap();
        let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));

        let session_id = hub
            .open_session_with_hints(
                test_session_options(workspace_root.clone()),
                SessionReplayHints {
                    last_workspace: Some(workspace_root.clone()),
                    last_used_servers: vec![
                        "b".to_string(),
                        "a".to_string(),
                        "b".to_string(),
                        String::new(),
                    ],
                },
            )
            .unwrap();

        let snapshot = hub.session_snapshot(&session_id).unwrap();
        assert_eq!(snapshot.last_workspace, Some(workspace_root));
        assert_eq!(snapshot.last_used_servers, ["b", "a"]);
    }

    #[test]
    fn opening_session_after_shutdown_is_rejected() {
        let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
        hub.begin_shutdown();

        let error = hub
            .open_session(test_session_options(PathBuf::from("/")))
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::DaemonStopped);
        assert_eq!(hub.sessions.lock().unwrap().len(), 0);
    }
    #[tokio::test]
    async fn wait_for_in_flight_reports_when_the_budget_expires() {
        let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
        let guard = InFlightOpGuard::try_new(hub.clone()).unwrap();

        assert!(!hub.wait_for_in_flight(Duration::from_millis(1)).await);

        drop(guard);
        assert!(hub.wait_for_in_flight(Duration::from_millis(1)).await);
        assert!(hub.in_flight_operations_drained());
    }

    #[tokio::test]
    async fn shutdown_completion_waits_for_connection_drain() {
        let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
        hub.publish_shutdown_result(true);
        let wait = hub.wait_for_shutdown_complete();
        tokio::pin!(wait);

        assert!(
            timeout(Duration::from_millis(20), &mut wait).await.is_err(),
            "final shutdown completion must wait for connection tasks"
        );

        hub.finish_shutdown(true);
        assert_eq!(wait.await, ShutdownCompletion::Clean);
    }

    #[tokio::test]
    async fn shutdown_completion_distinguishes_unclean_cleanup() {
        let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));

        hub.publish_shutdown_result(false);
        assert_eq!(
            hub.wait_for_shutdown_cleanup().await,
            ShutdownCompletion::Unclean
        );
    }

    #[test]
    fn sanitize_last_used_servers_deduplicates_validates_and_caps_length() {
        let servers = std::iter::once("bad/server".to_string())
            .chain(std::iter::once(format!("s{}", "x".repeat(128))))
            .chain(
                (0..(MAX_LAST_USED_SERVERS + 4))
                    .flat_map(|index| [format!("s{index}"), format!("s{index}")]),
            )
            .collect();

        let sanitized = sanitize_last_used_servers(servers);

        assert_eq!(sanitized.len(), MAX_LAST_USED_SERVERS);
        assert_eq!(sanitized.first().map(String::as_str), Some("s0"));
        let expected_last = format!("s{}", MAX_LAST_USED_SERVERS - 1);
        assert_eq!(
            sanitized.last().map(String::as_str),
            Some(expected_last.as_str())
        );
    }

    fn test_session_options(launch_cwd: PathBuf) -> SessionOptions {
        SessionOptions {
            profile: ProfileId::default(),
            explicit_configs: Vec::new(),
            search_limit: DEFAULT_SEARCH_LIMIT,
            inline_response_limit: DEFAULT_INLINE_RESPONSE_LIMIT,
            isolate: IsolationMode::Workspace,
            workspace_config: WorkspaceConfigMode::Off,
            launch_cwd,
            env: BTreeMap::new(),
            client_roots: Vec::new(),
        }
    }
}

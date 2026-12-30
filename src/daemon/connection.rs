use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use serde_json::json;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::domain::{
    DAEMON_PROTOCOL_VERSION, DAEMON_RPC_MESSAGE_LIMIT, ErrorCode, McpHubError, McpOpRequest,
    SessionId,
};
use crate::framing::{read_line_bounded, trim_ascii_crlf};

use super::hub::{Hub, ShutdownCompletion, ShutdownPhase, daemon_stopped_error};
use super::protocol::{DaemonRequest, DaemonResponse, SessionReplayHints};

const DAEMON_MAX_PENDING_OPS: usize = 64;
const OP_RUNNING: u8 = 0;
const OP_COMPLETED: u8 = 1;
const OP_CANCELLED: u8 = 2;

type DaemonReader = BufReader<OwnedReadHalf>;
type DaemonWriter = OwnedWriteHalf;

struct PendingOp {
    task: JoinHandle<()>,
    state: Arc<AtomicU8>,
}

#[derive(Default)]
struct PendingOps(HashMap<u64, PendingOp>);

impl PendingOps {
    fn contains_key(&self, id: &u64) -> bool {
        self.0.contains_key(id)
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn insert(&mut self, id: u64, operation: PendingOp) -> Option<PendingOp> {
        self.0.insert(id, operation)
    }

    fn remove(&mut self, id: &u64) -> Option<PendingOp> {
        self.0.remove(id)
    }

    fn take_all(&mut self) -> Vec<PendingOp> {
        std::mem::take(&mut self.0).into_values().collect()
    }
}

impl Drop for PendingOps {
    fn drop(&mut self) {
        for operation in self.0.values() {
            operation.state.store(OP_CANCELLED, Ordering::Release);
            operation.task.abort();
        }
    }
}

#[derive(Debug)]
enum ReaderEvent {
    Request(Box<DaemonRequest>),
    DecodeError(McpHubError),
    ReadError(String),
    Eof,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoopAction {
    Continue,
    Close,
}

struct RequestContext<'a> {
    hub: &'a Arc<Hub>,
    session_id: &'a SessionId,
    response_tx: &'a mpsc::Sender<DaemonResponse>,
}

pub(super) async fn handle_connection(stream: UnixStream, hub: Arc<Hub>) -> anyhow::Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let Some(session_id) = establish_session(&mut reader, &mut write_half, &hub).await? else {
        return Ok(());
    };

    let (mut request_rx, reader_task) = spawn_request_reader(reader);
    let (response_tx, mut response_rx) = mpsc::channel(DAEMON_MAX_PENDING_OPS);
    let mut pending = PendingOps::default();
    let mut shutdown_request_ids = Vec::new();
    let mut shutdown_rx = hub.subscribe_shutdown();
    let mut shutdown_notified = false;
    let mut shutdown_close_retry = false;
    if shutdown_rx.borrow().is_shutting_down() {
        // A connection can subscribe after shutdown has started. Mark the
        // current value so the phase handler runs on the first select turn.
        shutdown_rx.mark_changed();
    }

    let loop_result: anyhow::Result<()> = loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                let phase = *shutdown_rx.borrow();
                if phase.is_shutting_down() {
                    match handle_shutdown_signal(&mut pending, &mut shutdown_notified, phase).await {
                        Ok(LoopAction::Continue) => {
                            shutdown_close_retry = hub.shutdown_completion().is_some();
                        }
                        Ok(LoopAction::Close) => break Ok(()),
                        Err(err) => break Err(err),
                    }
                }
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(10)), if shutdown_close_retry => {
                shutdown_close_retry = false;
                match close_if_shutdown_drained(
                    &mut write_half,
                    &pending,
                    shutdown_notified,
                    &mut shutdown_request_ids,
                    &hub,
                )
                .await
                {
                    Ok(LoopAction::Continue) => {}
                    Ok(LoopAction::Close) => break Ok(()),
                    Err(err) => break Err(err),
                }
            }
            response = response_rx.recv() => {
                let Some(response) = response else {
                    break Ok(());
                };
                match handle_daemon_response(
                    &mut write_half,
                    response,
                    &mut pending,
                    shutdown_notified,
                    &mut shutdown_request_ids,
                    &hub,
                )
                .await
                {
                    Ok(LoopAction::Continue) => {}
                    Ok(LoopAction::Close) => break Ok(()),
                    Err(err) => break Err(err),
                }
            }
            event = request_rx.recv() => {
                let Some(event) = event else {
                    break Ok(());
                };
                let request = match event {
                    ReaderEvent::Request(request) => *request,
                    ReaderEvent::DecodeError(error) => {
                        if let Err(write_err) =
                            write_error_response(&mut write_half, None, error).await
                        {
                            break Err(write_err);
                        }
                        continue;
                    }
                    ReaderEvent::ReadError(message) => break Err(anyhow::anyhow!(message)),
                    ReaderEvent::Eof => break Ok(()),
                };
                let context = RequestContext {
                    hub: &hub,
                    session_id: &session_id,
                    response_tx: &response_tx,
                };
                match handle_daemon_request(
                    request,
                    &context,
                    &mut pending,
                    &mut shutdown_notified,
                    &mut shutdown_request_ids,
                    &mut write_half,
                )
                .await
                {
                    Ok(LoopAction::Continue) => {}
                    Ok(LoopAction::Close) => break Ok(()),
                    Err(err) => break Err(err),
                }
            }
        }
    };

    reader_task.abort();
    let _ = reader_task.await;
    abort_pending(&mut pending).await;
    hub.close_session(&session_id).await;
    loop_result
}

async fn read_request_event(reader: &mut DaemonReader) -> ReaderEvent {
    match read_line_bounded(reader, DAEMON_RPC_MESSAGE_LIMIT).await {
        Ok(Some(line)) => match decode_daemon_request(&line) {
            Ok(request) => ReaderEvent::Request(Box::new(request)),
            Err(error) => ReaderEvent::DecodeError(error),
        },
        Ok(None) => ReaderEvent::Eof,
        Err(err) => ReaderEvent::ReadError(err.to_string()),
    }
}

fn spawn_request_reader(mut reader: DaemonReader) -> (mpsc::Receiver<ReaderEvent>, JoinHandle<()>) {
    let (event_tx, event_rx) = mpsc::channel(DAEMON_MAX_PENDING_OPS);
    let task = tokio::spawn(async move {
        loop {
            let event = read_request_event(&mut reader).await;
            let done = matches!(event, ReaderEvent::Eof | ReaderEvent::ReadError(_));
            if event_tx.send(event).await.is_err() || done {
                break;
            }
        }
    });
    (event_rx, task)
}

async fn establish_session(
    reader: &mut DaemonReader,
    writer: &mut DaemonWriter,
    hub: &Arc<Hub>,
) -> anyhow::Result<Option<SessionId>> {
    let Some(line) = read_line_bounded(reader, DAEMON_RPC_MESSAGE_LIMIT).await? else {
        return Ok(None);
    };
    let first: DaemonRequest = serde_json::from_slice(trim_ascii_crlf(&line))?;
    match first {
        DaemonRequest::Hello {
            protocol_version,
            client_pid,
            session_options,
            session_hints,
        } => {
            open_session_for_hello(
                writer,
                hub,
                protocol_version,
                client_pid,
                session_options,
                session_hints,
            )
            .await
        }
        DaemonRequest::Shutdown { id } => {
            acknowledge_shutdown_request(hub, writer, id).await?;
            Ok(None)
        }
        DaemonRequest::Op { id, .. }
        | DaemonRequest::Cancel { id, .. }
        | DaemonRequest::UpdateSessionContext { id, .. } => {
            write_error_response(
                writer,
                Some(id),
                McpHubError::daemon(
                    ErrorCode::DaemonUnavailable,
                    "session hello required before op",
                ),
            )
            .await?;
            Ok(None)
        }
    }
}

async fn open_session_for_hello(
    writer: &mut DaemonWriter,
    hub: &Arc<Hub>,
    protocol_version: u32,
    client_pid: u32,
    session_options: crate::domain::SessionOptions,
    session_hints: SessionReplayHints,
) -> anyhow::Result<Option<SessionId>> {
    if protocol_version != DAEMON_PROTOCOL_VERSION {
        write_error_response(
            writer,
            None,
            McpHubError::daemon(
                ErrorCode::RpcVersionMismatch,
                format!(
                    "adapter protocol {protocol_version} != daemon protocol {DAEMON_PROTOCOL_VERSION}"
                ),
            ),
        )
        .await?;
        return Ok(None);
    }

    let session_id =
        match hub.open_session_with_client_pid(session_options, session_hints, Some(client_pid)) {
            Ok(session_id) => session_id,
            Err(error) => {
                write_error_response(writer, None, error).await?;
                return Ok(None);
            }
        };
    write_response(
        writer,
        &DaemonResponse::Hello {
            protocol_version: DAEMON_PROTOCOL_VERSION,
            session_id: session_id.clone(),
        },
    )
    .await?;
    Ok(Some(session_id))
}

fn decode_daemon_request(line: &[u8]) -> Result<DaemonRequest, McpHubError> {
    serde_json::from_slice(trim_ascii_crlf(line)).map_err(|err| {
        McpHubError::daemon(
            ErrorCode::DaemonUnavailable,
            format!("invalid daemon request: {err}"),
        )
    })
}

async fn handle_daemon_request(
    request: DaemonRequest,
    context: &RequestContext<'_>,
    pending: &mut PendingOps,
    shutdown_notified: &mut bool,
    shutdown_request_ids: &mut Vec<u64>,
    writer: &mut DaemonWriter,
) -> anyhow::Result<LoopAction> {
    match request {
        DaemonRequest::Op { id, request } => {
            handle_op_request(id, request, context, pending, *shutdown_notified, writer).await
        }
        DaemonRequest::Cancel { id, target_id } => {
            handle_cancel_request(
                id,
                target_id,
                pending,
                *shutdown_notified,
                shutdown_request_ids,
                writer,
                context.hub,
            )
            .await
        }
        DaemonRequest::UpdateSessionContext { id, client_roots } => {
            handle_update_session_context(
                id,
                client_roots,
                context.hub,
                context.session_id,
                *shutdown_notified,
                writer,
            )
            .await
        }
        DaemonRequest::Shutdown { id } => {
            context.hub.begin_shutdown();
            *shutdown_notified = true;
            shutdown_request_ids.push(id);
            close_if_shutdown_drained(writer, pending, true, shutdown_request_ids, context.hub)
                .await
        }
        DaemonRequest::Hello { .. } => {
            write_error_response(
                writer,
                None,
                McpHubError::daemon(ErrorCode::DaemonUnavailable, "duplicate session hello"),
            )
            .await?;
            Ok(LoopAction::Continue)
        }
    }
}

async fn handle_op_request(
    id: u64,
    request: McpOpRequest,
    context: &RequestContext<'_>,
    pending: &mut PendingOps,
    shutdown_notified: bool,
    writer: &mut DaemonWriter,
) -> anyhow::Result<LoopAction> {
    if write_daemon_stopped_if_shutdown(writer, shutdown_notified, Some(id)).await? {
        return Ok(LoopAction::Continue);
    }
    if pending.contains_key(&id) {
        write_error_response(
            writer,
            Some(id),
            McpHubError::daemon(
                ErrorCode::DaemonUnavailable,
                format!("duplicate daemon request id: {id}"),
            ),
        )
        .await?;
        return Ok(LoopAction::Continue);
    }
    if pending.len() >= DAEMON_MAX_PENDING_OPS {
        write_error_response(
            writer,
            Some(id),
            McpHubError::runtime(
                ErrorCode::RuntimeBusy,
                "daemon connection pending op limit reached",
            ),
        )
        .await?;
        return Ok(LoopAction::Continue);
    }

    let state = Arc::new(AtomicU8::new(OP_RUNNING));
    let task = spawn_op_task(
        context.hub.clone(),
        context.session_id.clone(),
        id,
        request,
        context.response_tx.clone(),
        state.clone(),
    );
    pending.insert(id, PendingOp { task, state });
    Ok(LoopAction::Continue)
}

fn spawn_op_task(
    hub: Arc<Hub>,
    session_id: SessionId,
    id: u64,
    request: McpOpRequest,
    response_tx: mpsc::Sender<DaemonResponse>,
    state: Arc<AtomicU8>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let result = hub.clone().handle_op(&session_id, request).await;
        let session_hints = hub.session_replay_hints(&session_id).ok();
        if state
            .compare_exchange(
                OP_RUNNING,
                OP_COMPLETED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return;
        }
        let _ = response_tx
            .send(op_result_response(id, result, session_hints))
            .await;
    })
}

async fn handle_cancel_request(
    id: u64,
    target_id: u64,
    pending: &mut PendingOps,
    shutdown_notified: bool,
    shutdown_request_ids: &mut Vec<u64>,
    writer: &mut DaemonWriter,
    hub: &Arc<Hub>,
) -> anyhow::Result<LoopAction> {
    let cancelled = cancel_pending_operation(pending, target_id).await;
    write_response(
        writer,
        &op_result_response(
            id,
            json!({"cancelled": cancelled, "target_id": target_id}),
            None,
        ),
    )
    .await?;
    close_if_shutdown_drained(
        writer,
        pending,
        shutdown_notified,
        shutdown_request_ids,
        hub,
    )
    .await
}

async fn cancel_pending_operation(pending: &mut PendingOps, target_id: u64) -> bool {
    let Some(operation) = pending.remove(&target_id) else {
        return false;
    };
    if operation
        .state
        .compare_exchange(
            OP_RUNNING,
            OP_CANCELLED,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .is_err()
    {
        // Completion already won the race. Restore the record so the response
        // path can remove it after writing the result.
        pending.insert(target_id, operation);
        return false;
    }
    operation.task.abort();
    let _ = operation.task.await;
    true
}

async fn handle_update_session_context(
    id: u64,
    client_roots: Vec<std::path::PathBuf>,
    hub: &Arc<Hub>,
    session_id: &SessionId,
    shutdown_notified: bool,
    writer: &mut DaemonWriter,
) -> anyhow::Result<LoopAction> {
    if write_daemon_stopped_if_shutdown(writer, shutdown_notified, Some(id)).await? {
        return Ok(LoopAction::Continue);
    }
    hub.update_client_roots(session_id, client_roots);
    let session_hints = hub.session_replay_hints(session_id).ok();
    write_response(
        writer,
        &op_result_response(id, json!({"ok": true}), session_hints),
    )
    .await?;
    Ok(LoopAction::Continue)
}

async fn handle_shutdown_signal(
    pending: &mut PendingOps,
    shutdown_notified: &mut bool,
    phase: ShutdownPhase,
) -> anyhow::Result<LoopAction> {
    *shutdown_notified = true;
    if phase.is_force_requested() {
        abort_pending(pending).await;
    }
    Ok(LoopAction::Continue)
}

async fn handle_daemon_response(
    writer: &mut DaemonWriter,
    response: DaemonResponse,
    pending: &mut PendingOps,
    shutdown_notified: bool,
    shutdown_request_ids: &mut Vec<u64>,
    hub: &Arc<Hub>,
) -> anyhow::Result<LoopAction> {
    if let Some(id) = response.id() {
        pending.remove(&id);
    }
    write_response(writer, &response).await?;
    close_if_shutdown_drained(
        writer,
        pending,
        shutdown_notified,
        shutdown_request_ids,
        hub,
    )
    .await
}

async fn close_if_shutdown_drained(
    writer: &mut DaemonWriter,
    pending: &PendingOps,
    shutdown_notified: bool,
    shutdown_request_ids: &mut Vec<u64>,
    hub: &Arc<Hub>,
) -> anyhow::Result<LoopAction> {
    if !shutdown_notified || !pending.is_empty() {
        return Ok(LoopAction::Continue);
    }
    let Some(completion) = hub.shutdown_completion() else {
        return Ok(LoopAction::Continue);
    };
    match completion {
        ShutdownCompletion::Clean => {
            if shutdown_request_ids.is_empty() {
                write_daemon_stopped(writer, None).await?;
            } else {
                for id in shutdown_request_ids.drain(..) {
                    write_response(writer, &op_result_response(id, json!({"ok": true}), None))
                        .await?;
                }
            }
        }
        ShutdownCompletion::Unclean => {
            let had_shutdown_request = !shutdown_request_ids.is_empty();
            for id in shutdown_request_ids.drain(..) {
                write_error_response(writer, Some(id), shutdown_unclean_error()).await?;
            }
            if !had_shutdown_request {
                write_daemon_stopped(writer, None).await?;
            }
        }
        ShutdownCompletion::TimedOut => unreachable!("timeout is only produced by waiters"),
    }
    Ok(LoopAction::Close)
}

async fn acknowledge_shutdown_request(
    hub: &Arc<Hub>,
    writer: &mut DaemonWriter,
    id: u64,
) -> anyhow::Result<()> {
    hub.begin_shutdown();
    match hub.wait_for_shutdown_cleanup().await {
        ShutdownCompletion::Clean => {
            write_response(writer, &op_result_response(id, json!({"ok": true}), None)).await?;
        }
        ShutdownCompletion::Unclean => {
            write_error_response(writer, Some(id), shutdown_unclean_error()).await?;
        }
        ShutdownCompletion::TimedOut => {
            // Cleanup outlived the daemon's wait budget. Report the uncertainty
            // so the client can retry instead of assuming the stop finished.
            write_error_response(writer, Some(id), shutdown_draining_error()).await?;
        }
    }
    Ok(())
}

fn shutdown_draining_error() -> McpHubError {
    McpHubError::daemon(
        ErrorCode::DaemonUnavailable,
        "daemon cleanup is still running after the shutdown wait budget",
    )
    .phase("shutdown")
    .retryable(true)
}

fn shutdown_unclean_error() -> McpHubError {
    McpHubError::daemon(
        ErrorCode::DaemonUnavailable,
        "daemon shutdown did not complete cleanly; cleanup may still be running in the background",
    )
    .phase("shutdown")
    .retryable(true)
}

fn op_result_response(
    id: u64,
    result: serde_json::Value,
    session_hints: Option<SessionReplayHints>,
) -> DaemonResponse {
    DaemonResponse::OpResult {
        id,
        result,
        session_hints,
    }
}

async fn write_error_response(
    writer: &mut DaemonWriter,
    id: Option<u64>,
    error: McpHubError,
) -> anyhow::Result<()> {
    write_response(writer, &DaemonResponse::Error { id, error }).await
}

async fn write_daemon_stopped_if_shutdown(
    writer: &mut DaemonWriter,
    shutdown_notified: bool,
    id: Option<u64>,
) -> anyhow::Result<bool> {
    if shutdown_notified {
        write_daemon_stopped(writer, id).await?;
        return Ok(true);
    }
    Ok(false)
}

async fn abort_pending(pending: &mut PendingOps) {
    let mut operations = pending.take_all();
    for operation in &operations {
        operation.state.store(OP_CANCELLED, Ordering::Release);
        operation.task.abort();
    }
    // Runtime cleanup must happen after cancelled operations have unwound their
    // use guards; otherwise an operation can race close_connection and mutate a
    // runtime that is already being closed.
    for operation in operations.drain(..) {
        let _ = operation.task.await;
    }
}

async fn write_daemon_stopped(writer: &mut DaemonWriter, id: Option<u64>) -> anyhow::Result<()> {
    write_error_response(writer, id, daemon_stopped_error()).await
}

async fn write_response(
    writer: &mut DaemonWriter,
    response: &DaemonResponse,
) -> anyhow::Result<()> {
    let line = serde_json::to_string(response)?;
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::Value;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
    use tokio::sync::oneshot;

    use super::*;
    use crate::daemon::{DaemonOptions, SessionReplayHints};
    use crate::domain::{
        DEFAULT_INLINE_RESPONSE_LIMIT, DEFAULT_SEARCH_LIMIT, ErrorCode, IsolationMode, McpOp,
        McpOpRequest, ProfileId, SessionOptions, WorkspaceConfigMode,
    };

    #[tokio::test]
    async fn cancel_does_not_claim_operation_after_completion_wins() {
        let mut pending = PendingOps::default();
        let state = Arc::new(AtomicU8::new(OP_COMPLETED));
        let task = tokio::spawn(async { tokio::task::yield_now().await });
        pending.insert(7, PendingOp { task, state });

        assert!(!cancel_pending_operation(&mut pending, 7).await);
        let operation = pending
            .remove(&7)
            .expect("completed operation stays pending");
        operation.task.abort();
        let _ = operation.task.await;
    }

    #[tokio::test]
    async fn connection_handles_pipelined_ops_without_dropping_second_frame() {
        let temp = tempfile::tempdir().unwrap();
        let mut connection = TestConnection::open(temp.path().to_path_buf()).await;

        connection.write_status(1).await;
        connection.write_status(2).await;

        let mut ids = vec![
            response_id(connection.read().await),
            response_id(connection.read().await),
        ];
        ids.sort_unstable();
        assert_eq!(ids, [1, 2]);

        connection.close().await;
    }

    #[tokio::test]
    async fn request_reader_preserves_split_daemon_line() {
        let (client, server) = UnixStream::pair().unwrap();
        let (client_read, _client_write) = client.into_split();
        let (_server_read, mut server_write) = server.into_split();
        let (mut event_rx, reader_task) = spawn_request_reader(BufReader::new(client_read));
        let line = serde_json::to_string(&DaemonRequest::Cancel {
            id: 5,
            target_id: 1,
        })
        .unwrap();

        server_write.write_all(&line.as_bytes()[..1]).await.unwrap();
        server_write.flush().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        server_write.write_all(&line.as_bytes()[1..]).await.unwrap();
        server_write.write_all(b"\n").await.unwrap();
        server_write.flush().await.unwrap();

        match event_rx.recv().await.unwrap() {
            ReaderEvent::Request(request) => match *request {
                DaemonRequest::Cancel { id, target_id } => {
                    assert_eq!(id, 5);
                    assert_eq!(target_id, 1);
                }
                other => panic!("unexpected request: {other:?}"),
            },
            other => panic!("unexpected reader event: {other:?}"),
        }

        reader_task.abort();
        let _ = reader_task.await;
    }

    #[tokio::test]
    async fn cancel_aborts_pending_daemon_op() {
        let temp = tempfile::tempdir().unwrap();
        let mut connection = TestConnection::open(temp.path().to_path_buf()).await;

        connection.write_status(1).await;
        connection
            .write(&DaemonRequest::Cancel {
                id: 2,
                target_id: 1,
            })
            .await;

        match connection.read().await {
            DaemonResponse::OpResult { id, result, .. } => {
                assert_eq!(id, 2);
                assert_eq!(result["cancelled"], true);
                assert_eq!(result["target_id"], 1);
            }
            other => panic!("unexpected response: {other:?}"),
        }

        connection.close().await;
    }

    #[tokio::test]
    async fn connection_reports_daemon_stopped_on_shutdown_signal() {
        let temp = tempfile::tempdir().unwrap();
        let mut connection = TestConnection::open(temp.path().to_path_buf()).await;

        connection.hub.begin_shutdown();
        connection.hub.publish_shutdown_result(true);

        match connection.read().await {
            DaemonResponse::Error { id: None, error } => {
                assert_eq!(error.code, ErrorCode::DaemonStopped);
            }
            other => panic!("unexpected response: {other:?}"),
        }

        connection.close().await;
    }

    #[tokio::test]
    async fn unclean_shutdown_reports_completed_cleanup() {
        let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
        hub.begin_shutdown();
        hub.complete_shutdown_with_result(false);
        let (client, server) = UnixStream::pair().unwrap();
        let (client_read, _client_write) = client.into_split();
        let (_server_read, mut server_write) = server.into_split();
        let mut reader = BufReader::new(client_read);
        let pending = PendingOps::default();
        let mut shutdown_request_ids = vec![7];

        let action = close_if_shutdown_drained(
            &mut server_write,
            &pending,
            true,
            &mut shutdown_request_ids,
            &hub,
        )
        .await
        .unwrap();

        assert_eq!(action, LoopAction::Close);
        assert!(pending.is_empty());
        assert!(shutdown_request_ids.is_empty());
        match read_response(&mut reader).await {
            DaemonResponse::Error { id: Some(7), error } => {
                assert_eq!(error.code, ErrorCode::DaemonUnavailable);
                assert!(error.message.contains("did not complete cleanly"));
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[tokio::test]
    async fn force_shutdown_aborts_pending_operation_before_runtime_close() {
        let temp = tempfile::tempdir().unwrap();
        let (url, request_seen) = spawn_hanging_http_server().await;
        let config_path = temp.path().join("servers.json");
        std::fs::write(
            &config_path,
            format!(r#"{{"mcpServers":{{"docs":{{"url":"{url}"}}}}}}"#),
        )
        .unwrap();
        let mut options = test_session_options(temp.path().to_path_buf());
        options.explicit_configs.push(config_path);
        let mut connection = TestConnection::open_with_options(options).await;

        connection
            .write(&DaemonRequest::Op {
                id: 1,
                request: McpOpRequest::new(McpOp::Search),
            })
            .await;
        tokio::time::timeout(Duration::from_secs(1), request_seen)
            .await
            .expect("upstream should receive the pending operation")
            .expect("hanging upstream should report the request");
        assert!(
            !connection
                .hub
                .wait_for_in_flight(Duration::from_millis(10))
                .await,
            "the operation must remain in flight while the upstream is hanging"
        );

        connection.hub.begin_shutdown();
        connection.hub.force_shutdown();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !connection.hub.in_flight_operations_drained() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("force shutdown should abort the pending operation");

        let summaries = connection.hub.runtimes.summaries();
        assert!(
            summaries
                .iter()
                .any(|summary| summary.server == "docs" && summary.state == "retiring"),
            "cancelled runtime must wait in retiring until cleanup is published: {summaries:?}"
        );
        assert!(
            summaries.iter().all(|summary| summary.state != "closing"),
            "runtime close must not start while the operation is being drained: {summaries:?}"
        );

        connection.hub.publish_shutdown_result(true);
        match tokio::time::timeout(Duration::from_secs(1), connection.read())
            .await
            .expect("connection should report forced shutdown")
        {
            DaemonResponse::Error { id: None, error } => {
                assert_eq!(error.code, ErrorCode::DaemonStopped);
            }
            other => panic!("unexpected response: {other:?}"),
        }
        connection.close().await;
    }

    #[tokio::test]
    async fn session_hello_is_required_before_op_request() {
        let mut connection = TestConnection::spawn_raw().await;

        connection.write_status(1).await;

        match connection.read().await {
            DaemonResponse::Error { id: Some(1), error } => {
                assert_eq!(error.code, ErrorCode::DaemonUnavailable);
                assert!(error.message.contains("session hello required"));
            }
            other => panic!("unexpected response: {other:?}"),
        }

        connection.close().await;
    }

    #[tokio::test]
    async fn initial_shutdown_request_acknowledges_and_closes_connection() {
        let mut connection = TestConnection::spawn_raw().await;

        connection.write(&DaemonRequest::Shutdown { id: 7 }).await;

        let response = tokio::time::timeout(Duration::from_millis(50), connection.read()).await;
        assert!(
            response.is_err(),
            "shutdown should wait for daemon cleanup before acknowledging"
        );
        connection.hub.complete_shutdown();

        match connection.read().await {
            DaemonResponse::OpResult { id, result, .. } => {
                assert_eq!(id, 7);
                assert_eq!(result["ok"], true);
            }
            other => panic!("unexpected response: {other:?}"),
        }

        connection.close().await;
    }

    #[tokio::test]
    async fn duplicate_hello_is_rejected_without_closing_session() {
        let temp = tempfile::tempdir().unwrap();
        let mut connection = TestConnection::open(temp.path().to_path_buf()).await;

        connection.write_hello(temp.path().to_path_buf()).await;

        match connection.read().await {
            DaemonResponse::Error { id: None, error } => {
                assert_eq!(error.code, ErrorCode::DaemonUnavailable);
                assert!(error.message.contains("duplicate session hello"));
            }
            other => panic!("unexpected response: {other:?}"),
        }

        connection.write_status(1).await;
        response_result(connection.read().await, 1);

        connection.close().await;
    }

    #[tokio::test]
    async fn shutdown_ack_follows_last_in_flight_response_on_same_connection() {
        let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
        hub.begin_shutdown();
        hub.complete_shutdown();
        let (client, server) = UnixStream::pair().unwrap();
        let (client_read, _client_write) = client.into_split();
        let (_server_read, mut server_write) = server.into_split();
        let mut reader = BufReader::new(client_read);
        let mut pending = PendingOps::default();
        let state = Arc::new(AtomicU8::new(OP_RUNNING));
        let task = tokio::spawn(async { tokio::task::yield_now().await });
        pending.insert(1, PendingOp { task, state });
        let mut shutdown_request_ids = vec![9];

        let action = handle_daemon_response(
            &mut server_write,
            op_result_response(1, json!({"completed": true}), None),
            &mut pending,
            true,
            &mut shutdown_request_ids,
            &hub,
        )
        .await
        .unwrap();

        assert_eq!(action, LoopAction::Close);
        assert!(pending.is_empty());
        assert!(shutdown_request_ids.is_empty());
        assert!(matches!(
            read_response(&mut reader).await,
            DaemonResponse::OpResult { id: 1, .. }
        ));
        assert!(matches!(
            read_response(&mut reader).await,
            DaemonResponse::OpResult { id: 9, result, .. } if result["ok"] == true
        ));
    }

    #[tokio::test]
    async fn established_shutdown_request_acknowledges_and_closes_connection() {
        let temp = tempfile::tempdir().unwrap();
        let mut connection = TestConnection::open(temp.path().to_path_buf()).await;

        connection.write(&DaemonRequest::Shutdown { id: 9 }).await;
        connection.hub.complete_shutdown();

        match connection.read().await {
            DaemonResponse::OpResult { id, result, .. } => {
                assert_eq!(id, 9);
                assert_eq!(result["ok"], true);
            }
            other => panic!("unexpected response: {other:?}"),
        }

        connection.close().await;
    }

    #[tokio::test]
    async fn roots_change_clears_launch_workspace_hint() {
        let launch = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let launch_root = launch
            .path()
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string();
        let expected_root = root
            .path()
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .to_string();
        let mut connection = TestConnection::open(launch.path().to_path_buf()).await;

        connection.write_status(1).await;
        let initial = response_result(connection.read().await, 1);
        assert_eq!(
            initial["structuredContent"]["workspace"]["root"],
            launch_root
        );

        connection
            .write(&DaemonRequest::UpdateSessionContext {
                id: 2,
                client_roots: vec![root.path().to_path_buf()],
            })
            .await;
        assert_eq!(response_id(connection.read().await), 2);
        connection.write_status(3).await;

        let status = response_result(connection.read().await, 3);
        assert_eq!(
            status["structuredContent"]["workspace"]["root"],
            expected_root
        );

        connection.close().await;
    }

    struct TestConnection {
        hub: Arc<Hub>,
        reader: BufReader<OwnedReadHalf>,
        writer: OwnedWriteHalf,
        server_task: JoinHandle<anyhow::Result<()>>,
    }

    impl TestConnection {
        async fn spawn_raw() -> Self {
            let hub = Hub::new(DaemonOptions::new(ProfileId::default(), None, None));
            let (client, server) = UnixStream::pair().unwrap();
            let server_task = tokio::spawn(handle_connection(server, hub.clone()));
            let (read_half, write_half) = client.into_split();
            Self {
                hub,
                reader: BufReader::new(read_half),
                writer: write_half,
                server_task,
            }
        }

        async fn open(launch_cwd: PathBuf) -> Self {
            Self::open_with_options(test_session_options(launch_cwd)).await
        }

        async fn open_with_options(session_options: SessionOptions) -> Self {
            let mut connection = Self::spawn_raw().await;
            connection
                .write(&DaemonRequest::Hello {
                    protocol_version: DAEMON_PROTOCOL_VERSION,
                    client_pid: std::process::id(),
                    session_options,
                    session_hints: SessionReplayHints::default(),
                })
                .await;
            assert!(matches!(
                connection.read().await,
                DaemonResponse::Hello { .. }
            ));
            connection
        }

        async fn write_hello(&mut self, launch_cwd: PathBuf) {
            self.write(&DaemonRequest::Hello {
                protocol_version: DAEMON_PROTOCOL_VERSION,
                client_pid: std::process::id(),
                session_options: test_session_options(launch_cwd),
                session_hints: SessionReplayHints::default(),
            })
            .await;
        }

        async fn write_status(&mut self, id: u64) {
            self.write(&DaemonRequest::Op {
                id,
                request: status_request(),
            })
            .await;
        }

        async fn write(&mut self, request: &DaemonRequest) {
            write_request(&mut self.writer, request).await;
        }

        async fn read(&mut self) -> DaemonResponse {
            read_response(&mut self.reader).await
        }

        async fn close(self) {
            drop(self.writer);
            self.server_task.await.unwrap().unwrap();
        }
    }

    async fn write_request(writer: &mut OwnedWriteHalf, request: &DaemonRequest) {
        let line = serde_json::to_string(request).unwrap();
        writer.write_all(line.as_bytes()).await.unwrap();
        writer.write_all(b"\n").await.unwrap();
        writer.flush().await.unwrap();
    }

    async fn read_response(reader: &mut BufReader<OwnedReadHalf>) -> DaemonResponse {
        let line = read_line_bounded(reader, DAEMON_RPC_MESSAGE_LIMIT)
            .await
            .unwrap()
            .unwrap();
        serde_json::from_slice(trim_ascii_crlf(&line)).unwrap()
    }

    async fn spawn_hanging_http_server() -> (String, oneshot::Receiver<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (request_seen_tx, request_seen_rx) = oneshot::channel();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buffer = [0u8; 4096];
                let _ = stream.read(&mut buffer).await;
                let _ = request_seen_tx.send(());
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        });
        (format!("http://{address}/mcp"), request_seen_rx)
    }

    fn response_id(response: DaemonResponse) -> u64 {
        match response {
            DaemonResponse::OpResult { id, .. } => id,
            other => panic!("unexpected response: {other:?}"),
        }
    }

    fn response_result(response: DaemonResponse, expected_id: u64) -> Value {
        match response {
            DaemonResponse::OpResult { id, result, .. } => {
                assert_eq!(id, expected_id);
                assert_eq!(result["isError"], false);
                result
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    fn status_request() -> McpOpRequest {
        McpOpRequest {
            op: McpOp::Status,
            query: None,
            server: None,
            tool: None,
            expected_schema_hash: None,
            args: None,
            cwd: None,
            limit: None,
            force_refresh: None,
        }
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

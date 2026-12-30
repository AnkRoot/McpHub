use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex as TokioMutex, Notify};
use tokio::time::{Instant, timeout, timeout_at};

use crate::config::EffectiveServerConfig;
use crate::domain::{
    ErrorCategory, ErrorCode, PER_RUNTIME_QUEUE_LIMIT, RuntimeLimits, STDIO_MAX_IN_FLIGHT,
    truncate_chars,
};
use crate::framing::{FrameReadError, read_content_length_body, write_content_length_body};

use super::protocol::{initialize_params, jsonrpc_error_summary, upstream_request_response};
use super::transport_runtime::{RuntimeActivity, SentRequestGuard};
use super::{
    RuntimeCallPermit, RuntimeFailure, RuntimeQueueReservation, UpstreamTool, parse_tools_list,
};

const MCP_HEADER_LINE_LIMIT: usize = 8 * 1024;
const MCP_HEADER_TOTAL_LIMIT: usize = 64 * 1024;
const MAX_STDIO_STDERR_BYTES: usize = 4 * 1024;
const MAX_STDIO_STDERR_CHARS: usize = 512;
const STDIO_STDERR_READ_BYTES: usize = 512;
const STDIO_STDERR_REDACTION_LOOKBEHIND: usize = MAX_STDIO_STDERR_BYTES;
const STDIO_STDERR_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);
const STDERR_REDACTED_MARKER: &[u8] = b"[redacted]";
// Values shorter than this are never treated as secrets, whether they come from
// `key=value` argv or environment values. Short values would be matched inside
// unrelated stderr text (for example an inherited `SHLVL=3` turning every `3`
// into a marker, or `--port=8080` masking the port) and mangle diagnostics.
// Credentials parsed out of an explicit Authorization scheme are exempt because
// they are known to be secrets whatever their length.
const MIN_REDACTION_BYTES: usize = 8;
const CREDENTIAL_ENV_KEY_MARKERS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "PASSPHRASE",
    "CREDENTIAL",
    "COOKIE",
    "AUTH",
    "KEY",
];

#[derive(Debug)]
pub(super) struct StdioRuntime {
    effective: EffectiveServerConfig,
    process_id: u32,
    child: TokioMutex<Child>,
    io: TokioMutex<StdioIo>,
    activity: RuntimeActivity,
    stderr_tail: Arc<StdMutex<Vec<u8>>>,
    stderr_pending: Arc<StdMutex<Vec<u8>>>,
    stderr_redactions: Arc<Vec<Vec<u8>>>,
    stderr_reader_finished: Arc<AtomicBool>,
    stderr_reader_done: Arc<Notify>,
}

#[derive(Debug)]
struct StdioIo {
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
    initialized: bool,
}

impl StdioRuntime {
    pub(super) fn spawn(effective: EffectiveServerConfig) -> Result<Self, RuntimeFailure> {
        let command_path = effective.command_path.clone().ok_or_else(|| {
            RuntimeFailure::transport(ErrorCode::SpawnFailed, "stdio runtime missing command path")
        })?;
        let mut command = Command::new(&command_path);
        command
            .args(&effective.args)
            .current_dir(&effective.process_cwd)
            .env_clear()
            .envs(&effective.env)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());

        let mut child = command.spawn().map_err(|err| {
            RuntimeFailure::transport(
                ErrorCode::SpawnFailed,
                format!("failed to spawn stdio command: {err}"),
            )
        })?;
        let stdin = child.stdin.take().ok_or_else(|| {
            RuntimeFailure::transport(ErrorCode::SpawnFailed, "failed to open child stdin")
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            RuntimeFailure::transport(ErrorCode::SpawnFailed, "failed to open child stdout")
        })?;
        let stderr = child.stderr.take().ok_or_else(|| {
            RuntimeFailure::transport(ErrorCode::SpawnFailed, "failed to open child stderr")
        })?;
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let stderr_pending = Arc::new(StdMutex::new(Vec::new()));
        let stderr_reader_finished = Arc::new(AtomicBool::new(false));
        let stderr_reader_done = Arc::new(Notify::new());
        let stderr_redactions = Arc::new(configured_stderr_redactions(
            &effective.args,
            &effective.env,
        ));
        spawn_stderr_reader(
            stderr,
            StderrReaderSinks {
                tail: stderr_tail.clone(),
                pending: stderr_pending.clone(),
                redactions: stderr_redactions.clone(),
                finished: stderr_reader_finished.clone(),
                done: stderr_reader_done.clone(),
            },
        );

        Ok(Self {
            effective,
            process_id: child.id().ok_or_else(|| {
                RuntimeFailure::transport(
                    ErrorCode::SpawnFailed,
                    "spawned stdio command did not expose a process id",
                )
            })?,
            child: TokioMutex::new(child),
            io: TokioMutex::new(StdioIo {
                stdin,
                stdout: BufReader::new(stdout),
                next_id: 1,
                initialized: false,
            }),
            activity: RuntimeActivity::new(PER_RUNTIME_QUEUE_LIMIT, STDIO_MAX_IN_FLIGHT),
            stderr_tail,
            stderr_pending,
            stderr_redactions,
            stderr_reader_finished,
            stderr_reader_done,
        })
    }

    pub(super) async fn list_tools(
        &self,
        limits: RuntimeLimits,
    ) -> Result<Vec<UpstreamTool>, RuntimeFailure> {
        if self.is_poisoned() {
            return Err(self.enrich_failure(RuntimeFailure::runtime_non_reusable(
                ErrorCode::RuntimeBusy,
                "stdio runtime is poisoned",
            )));
        }
        let _guard = self.activity.active_guard();
        self.run_timed(
            limits.initialize_timeout,
            RuntimeFailure::timeout(ErrorCode::InitializeTimeout, "tools/list timed out"),
            self.list_tools_inner(limits),
        )
        .await
    }

    pub(super) fn try_reserve_call_queue(&self) -> Result<RuntimeQueueReservation, RuntimeFailure> {
        self.activity
            .try_reserve_queue("stdio runtime queue is full")
    }

    pub(super) async fn acquire_call_permit(
        &self,
        reservation: RuntimeQueueReservation,
        wait_timeout: Duration,
    ) -> Result<RuntimeCallPermit, RuntimeFailure> {
        self.activity
            .acquire_in_flight(
                reservation,
                wait_timeout,
                ErrorCode::CallTimeout,
                "timed out waiting for stdio runtime",
                "stdio runtime is closed",
            )
            .await
    }

    pub(super) async fn acquire_metadata_permit(
        &self,
        wait_timeout: Duration,
    ) -> Result<RuntimeCallPermit, RuntimeFailure> {
        self.activity
            .acquire_permit(
                wait_timeout,
                ErrorCode::InitializeTimeout,
                "stdio metadata queue is full",
                "timed out waiting for stdio metadata operation",
                "stdio runtime is closed",
            )
            .await
    }

    pub(super) async fn ensure_initialized_for_call(
        &self,
        limits: RuntimeLimits,
    ) -> Result<(), RuntimeFailure> {
        if self.is_poisoned() {
            return Err(self.enrich_failure(RuntimeFailure::runtime_non_reusable(
                ErrorCode::RuntimeBusy,
                "stdio runtime is poisoned",
            )));
        }
        let _guard = self.activity.active_guard();
        self.run_timed(
            limits.initialize_timeout,
            RuntimeFailure::timeout(
                ErrorCode::InitializeTimeout,
                "initialize timed out before tools/call was sent",
            ),
            self.ensure_initialized_inner(limits),
        )
        .await
    }

    pub(super) async fn call_tool(
        &self,
        tool: &str,
        args: Value,
        limits: RuntimeLimits,
    ) -> Result<Value, RuntimeFailure> {
        if self.is_poisoned() {
            return Err(self.enrich_failure(RuntimeFailure::runtime_non_reusable(
                ErrorCode::RuntimeBusy,
                "stdio runtime is poisoned",
            )));
        }
        let _guard = self.activity.active_guard();
        self.run_timed(
            limits.call_timeout,
            RuntimeFailure::timeout(
                ErrorCode::TimeoutUnknown,
                format!("tools/call timed out after request may have been sent: {tool}"),
            ),
            self.call_tool_inner(tool, args, limits),
        )
        .await
    }

    pub(super) fn process_id(&self) -> Option<u32> {
        Some(self.process_id)
    }

    pub(super) fn in_flight(&self) -> usize {
        self.activity.in_flight()
    }

    pub(super) fn busy(&self) -> usize {
        self.activity.busy()
    }

    pub(super) fn is_poisoned(&self) -> bool {
        self.activity.is_poisoned()
    }

    pub(super) async fn close(&self) {
        let mut child = self.child.lock().await;
        let _ = child.kill().await;
        let _ = child.wait().await;
        drop(child);
    }

    async fn list_tools_inner(
        &self,
        limits: RuntimeLimits,
    ) -> Result<Vec<UpstreamTool>, RuntimeFailure> {
        let response = {
            let mut io = self.io.lock().await;
            self.ensure_initialized(&mut io, limits).await?;
            send_request_locked(
                &mut io,
                "tools/list",
                json!({}),
                limits.metadata_response_limit,
                &self.effective,
                self.activity.sent_request_guard(),
            )
            .await?
        };
        parse_tools_list(&response)
    }

    async fn ensure_initialized_inner(&self, limits: RuntimeLimits) -> Result<(), RuntimeFailure> {
        let mut io = self.io.lock().await;
        self.ensure_initialized(&mut io, limits).await
    }

    async fn call_tool_inner(
        &self,
        tool: &str,
        args: Value,
        limits: RuntimeLimits,
    ) -> Result<Value, RuntimeFailure> {
        let mut io = self.io.lock().await;
        debug_assert!(
            io.initialized,
            "call_tool_inner requires initialized stdio runtime"
        );
        let response = send_request_locked(
            &mut io,
            "tools/call",
            json!({ "name": tool, "arguments": args }),
            limits.inline_response_limit,
            &self.effective,
            self.activity.sent_request_guard(),
        )
        .await?;
        drop(io);
        Ok(response)
    }

    async fn ensure_initialized(
        &self,
        io: &mut StdioIo,
        limits: RuntimeLimits,
    ) -> Result<(), RuntimeFailure> {
        if io.initialized {
            return Ok(());
        }
        let _initialize_result = send_request_locked(
            io,
            "initialize",
            initialize_params(&self.effective),
            limits.metadata_response_limit,
            &self.effective,
            self.activity.sent_request_guard(),
        )
        .await?;
        send_notification_locked(io, "notifications/initialized", json!({})).await?;
        io.initialized = true;
        Ok(())
    }

    fn enrich_failure(&self, mut failure: RuntimeFailure) -> RuntimeFailure {
        if !should_attach_stderr_tail(&failure) || failure.message.contains("stderr tail:") {
            return failure;
        }
        let Some(stderr_tail) = snapshot_stderr_tail(&self.stderr_tail) else {
            return failure;
        };
        failure.message = format!("{}; stderr tail: {stderr_tail}", failure.message);
        failure
    }

    async fn enrich_failure_after_stderr_drain(
        &self,
        failure: RuntimeFailure,
        deadline: Instant,
    ) -> RuntimeFailure {
        let now = Instant::now();
        let drain_timeout = if now >= deadline {
            STDIO_STDERR_DRAIN_TIMEOUT
        } else {
            deadline
                .saturating_duration_since(now)
                .min(STDIO_STDERR_DRAIN_TIMEOUT)
        };
        self.flush_stderr_pending();
        let has_tail = snapshot_stderr_tail(&self.stderr_tail).is_some();
        if !self.stderr_reader_finished.load(Ordering::Acquire) && !has_tail {
            let notified = self.stderr_reader_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.stderr_reader_finished.load(Ordering::Acquire) && !drain_timeout.is_zero() {
                let _ = timeout(drain_timeout, notified).await;
            }
        }
        self.flush_stderr_pending();
        self.enrich_failure(failure)
    }

    fn flush_stderr_pending(&self) {
        let mut pending = self
            .stderr_pending
            .lock()
            .expect("stdio stderr pending mutex poisoned");
        let safe_len = stderr_safe_prefix_len(&pending, self.stderr_redactions.as_ref());
        redact_stderr_prefix(
            &mut pending,
            safe_len,
            self.stderr_redactions.as_ref(),
            &self.stderr_tail,
        );
    }

    async fn run_timed<T, F>(
        &self,
        duration: Duration,
        timeout_failure: RuntimeFailure,
        operation: F,
    ) -> Result<T, RuntimeFailure>
    where
        F: Future<Output = Result<T, RuntimeFailure>>,
    {
        let deadline = Instant::now() + duration;
        match timeout_at(deadline, operation).await {
            Ok(result) => match result {
                Ok(value) => Ok(value),
                Err(failure) => Err(self
                    .enrich_failure_after_stderr_drain(failure, deadline)
                    .await),
            },
            Err(_) => {
                self.activity.poison();
                Err(self
                    .enrich_failure_after_stderr_drain(timeout_failure, deadline)
                    .await)
            }
        }
    }
}

async fn send_request_locked(
    io: &mut StdioIo,
    method: &str,
    params: Value,
    response_limit: usize,
    effective: &EffectiveServerConfig,
    mut sent_guard: SentRequestGuard<'_>,
) -> Result<Value, RuntimeFailure> {
    let id = io.next_id;
    io.next_id += 1;
    let request = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    write_framed_json(&mut io.stdin, &request).await?;

    loop {
        let message = read_framed_json(&mut io.stdout, response_limit).await?;
        if let Some(request_id) = message.get("id").cloned()
            && message.get("method").is_some()
        {
            handle_upstream_request(io, request_id, &message, effective).await?;
            continue;
        }
        if message.get("id").and_then(Value::as_u64) != Some(id) {
            continue;
        }
        sent_guard.disarm();
        if let Some(error) = message.get("error") {
            return Err(RuntimeFailure::transport(
                ErrorCode::TransportUnknown,
                format!(
                    "upstream JSON-RPC error for {method}: {}",
                    jsonrpc_error_summary(error)
                ),
            ));
        }
        return Ok(message.get("result").cloned().unwrap_or(Value::Null));
    }
}

async fn send_notification_locked(
    io: &mut StdioIo,
    method: &str,
    params: Value,
) -> Result<(), RuntimeFailure> {
    let notification = json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
    });
    write_framed_json(&mut io.stdin, &notification).await
}

async fn handle_upstream_request(
    io: &mut StdioIo,
    request_id: Value,
    message: &Value,
    effective: &EffectiveServerConfig,
) -> Result<(), RuntimeFailure> {
    let response = upstream_request_response(effective, &request_id, message);
    write_framed_json(&mut io.stdin, &response).await
}

async fn write_framed_json(writer: &mut ChildStdin, value: &Value) -> Result<(), RuntimeFailure> {
    let bytes = serde_json::to_vec(value).map_err(|err| {
        RuntimeFailure::transport(
            ErrorCode::TransportUnknown,
            format!("failed to serialize JSON-RPC message: {err}"),
        )
    })?;
    write_content_length_body(writer, &bytes)
        .await
        .map_err(|err| {
            RuntimeFailure::transport(
                ErrorCode::BrokenPipe,
                format!("failed to write JSON-RPC message: {err}"),
            )
        })
}

async fn read_framed_json(
    reader: &mut BufReader<ChildStdout>,
    limit: usize,
) -> Result<Value, RuntimeFailure> {
    let body =
        read_content_length_body(reader, MCP_HEADER_LINE_LIMIT, MCP_HEADER_TOTAL_LIMIT, limit)
            .await
            .map_err(jsonrpc_frame_read_failure)?
            .ok_or_else(|| {
                RuntimeFailure::transport(ErrorCode::BrokenPipe, "upstream closed stdout")
            })?;
    serde_json::from_slice(&body).map_err(|err| {
        RuntimeFailure::transport(
            ErrorCode::TransportUnknown,
            format!("invalid JSON-RPC body: {err}"),
        )
    })
}

fn jsonrpc_frame_read_failure(error: FrameReadError) -> RuntimeFailure {
    match error {
        FrameReadError::Io(err) => RuntimeFailure::transport(
            ErrorCode::BrokenPipe,
            format!("failed to read JSON-RPC header: {err}"),
        ),
        FrameReadError::BodyRead(err) => RuntimeFailure::transport(
            ErrorCode::BrokenPipe,
            format!("failed to read JSON-RPC body: {err}"),
        ),
        FrameReadError::HeaderTooLarge(message) => {
            RuntimeFailure::oversized(ErrorCode::OversizedResponse, format!("JSON-RPC {message}"))
        }
        FrameReadError::BodyTooLarge { length, limit } => RuntimeFailure::oversized(
            ErrorCode::OversizedResponse,
            format!("upstream response length {length} exceeds limit {limit}"),
        ),
        FrameReadError::InvalidHeader(message) => {
            RuntimeFailure::transport(ErrorCode::TransportUnknown, message)
        }
    }
}

/// Collect configured values that must never appear in a stderr tail.
///
/// Argument values are limited to embedded `key=value` halves, URL query values
/// with credential-shaped keys, values after credential-shaped options, and
/// Authorization-style credentials so ordinary command arguments remain
/// readable; a generic `key=value` value is only redacted when it is at least 8
/// bytes long. Environment values are redacted in full only when the key looks
/// credential-shaped and the value is long enough to be a real secret: the
/// effective environment also carries inherited values such as `PATH` or
/// `SHLVL`, and redacting those would replace ordinary diagnostic text with
/// markers. `command_path`/`process_cwd` are deliberately excluded because
/// paths in a diagnostic are useful.
fn configured_stderr_redactions(args: &[String], env: &BTreeMap<String, String>) -> Vec<Vec<u8>> {
    let mut secrets = Vec::new();
    let mut url_secrets = Vec::new();
    secrets.extend(
        args.iter()
            .filter_map(|arg| arg.split_once('=').map(|(_, value)| value))
            .filter(|value| value.len() >= MIN_REDACTION_BYTES),
    );
    secrets.extend(
        env.iter()
            .filter(|(key, value)| value.len() >= MIN_REDACTION_BYTES && credential_env_key(key))
            .map(|(_, value)| value.as_str()),
    );
    // Authorization credentials can hide in any argument or environment value,
    // including composite values, so they are parsed regardless of key name.
    // Adjacent argv values are scanned together because a scheme and its token
    // can sit in separate arguments (`--header Authorization Bearer <secret>`).
    for (index, value) in args.iter().enumerate() {
        let next_value = args.get(index + 1).map(String::as_str);
        if is_credential_arg_key(value)
            && let Some(secret) = next_value.filter(|secret| !secret.is_empty())
        {
            secrets.push(secret);
        }
        extend_url_query_credentials(&mut url_secrets, value);
        extend_auth_credentials(&mut secrets, value, next_value);
    }
    for value in env.values() {
        extend_url_query_credentials(&mut url_secrets, value);
        extend_auth_credentials(&mut secrets, value, None);
    }

    let mut redactions: Vec<String> = secrets
        .into_iter()
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect();
    redactions.extend(url_secrets);
    // Longest first, then lexicographic so equal values are adjacent and fully
    // deduplicated. Matching scans and KMP tables then never repeat a secret.
    redactions.sort_by(|left, right| {
        right
            .len()
            .cmp(&left.len())
            .then_with(|| left.as_str().cmp(right.as_str()))
    });
    redactions.dedup();
    redactions
        .into_iter()
        .flat_map(|value| bounded_redaction_chunks(value.into_bytes()))
        .collect()
}

/// Splits a secret longer than the redaction lookbehind into contiguous chunks
/// that each fit the window. Every chunk keeps at least `MIN_REDACTION_BYTES`:
/// a shorter leftover would become a pattern of its own and replace unrelated
/// stderr bytes across the whole tail.
fn bounded_redaction_chunks(mut value: Vec<u8>) -> Vec<Vec<u8>> {
    if value.len() <= STDIO_STDERR_REDACTION_LOOKBEHIND {
        return vec![value];
    }
    let mut chunks = Vec::new();
    while value.len() > STDIO_STDERR_REDACTION_LOOKBEHIND {
        let tail = value.len() % STDIO_STDERR_REDACTION_LOOKBEHIND;
        let take = if tail != 0 && tail < MIN_REDACTION_BYTES {
            STDIO_STDERR_REDACTION_LOOKBEHIND - (MIN_REDACTION_BYTES - tail)
        } else {
            STDIO_STDERR_REDACTION_LOOKBEHIND
        };
        let rest = value.split_off(take);
        chunks.push(value);
        value = rest;
    }
    chunks.push(value);
    chunks
}

fn credential_env_key(key: &str) -> bool {
    let key = key.to_ascii_uppercase();
    CREDENTIAL_ENV_KEY_MARKERS
        .iter()
        .any(|marker| key.contains(marker))
}

fn extend_url_query_credentials(redactions: &mut Vec<String>, value: &str) {
    let url_value = if value.starts_with('-') {
        value.split_once('=').map(|(_, url)| url).unwrap_or(value)
    } else {
        value
    };
    let Ok(url) = reqwest::Url::parse(url_value) else {
        return;
    };
    let Some(raw_query) = url.query() else {
        return;
    };

    let raw_pairs = raw_query.split('&').filter(|pair| !pair.is_empty());
    for ((key, decoded_value), raw_pair) in url.query_pairs().zip(raw_pairs) {
        if credential_env_key(&key) {
            let raw_value = raw_pair
                .split_once('=')
                .map(|(_, value)| value)
                .unwrap_or_default();
            if !raw_value.is_empty() {
                redactions.push(raw_value.to_owned());
            }
            if !decoded_value.is_empty() {
                redactions.push(decoded_value.into_owned());
            }
        }
    }
}

fn is_credential_arg_key(arg: &str) -> bool {
    if !arg.starts_with('-') || arg.contains('=') {
        return false;
    }
    credential_env_key(arg.trim_start_matches('-'))
}

fn extend_auth_credentials<'a>(
    redactions: &mut Vec<&'a str>,
    value: &'a str,
    next_value: Option<&'a str>,
) {
    let fragments: Vec<_> = value.split_ascii_whitespace().collect();
    for (index, fragment) in fragments.iter().enumerate() {
        if is_auth_scheme(fragment) && fragments.len() == index + 2 {
            // A bare scheme only marks a credential when exactly one token
            // follows it. Otherwise ordinary prose such as "basic verbose
            // output" would turn its words into secrets and mangle every later
            // occurrence in the stderr tail.
            redactions.push(fragments[index + 1]);
        }
        if is_authorization_key(fragment)
            && let Some(token) = fragments.get(index + 1)
            && !is_auth_scheme(token)
        {
            redactions.push(token);
        }
        if index + 1 == fragments.len()
            && let Some(token) = single_fragment(next_value)
            && (is_auth_scheme(fragment)
                || (is_authorization_key(fragment) && !is_auth_scheme(token)))
        {
            // A scheme or a bare `Authorization` key closes this argument,
            // so the credential is the single token in the next one. Requiring
            // a lone token keeps prose such as `--mode basic "verbose output"`
            // readable.
            redactions.push(token);
        }
        if let Some(header_value) = authorization_header_value(fragment) {
            let mut header_fragments = header_value
                .split_ascii_whitespace()
                .chain(fragments[index + 1..].iter().copied());
            match header_fragments.next() {
                // A scheme marks every credential token that follows it.
                Some(token) if is_auth_scheme(token) => {
                    if let Some(credential) = header_fragments.next() {
                        redactions.push(credential);
                        redactions.extend(header_fragments);
                    } else if let Some(credential) = single_fragment(next_value)
                        && !is_auth_scheme(credential)
                    {
                        redactions.push(credential);
                    }
                }
                // Without a scheme the fragment after the Authorization key is
                // the credential itself.
                Some(token) => redactions.push(token),
                None => {}
            }
        }
    }
}

fn single_fragment(value: Option<&str>) -> Option<&str> {
    let mut fragments = value?.split_ascii_whitespace();
    let token = fragments.next()?;
    fragments.next().is_none().then_some(token)
}

fn authorization_header_value(fragment: &str) -> Option<&str> {
    let fragment = match fragment.rsplit_once('=') {
        Some((name, value)) if !name.eq_ignore_ascii_case("authorization") => value,
        _ => fragment,
    };
    strip_prefix_ascii_case_insensitive(fragment, "authorization:")
        .or_else(|| strip_prefix_ascii_case_insensitive(fragment, "authorization="))
}

fn strip_prefix_ascii_case_insensitive<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    value
        .get(..prefix.len())
        .filter(|candidate| candidate.eq_ignore_ascii_case(prefix))
        .map(|_| &value[prefix.len()..])
}

fn is_auth_scheme(value: &str) -> bool {
    let value = value.trim_end_matches(':');
    value.eq_ignore_ascii_case("bearer") || value.eq_ignore_ascii_case("basic")
}

fn is_authorization_key(value: &str) -> bool {
    value
        .trim_end_matches(':')
        .eq_ignore_ascii_case("authorization")
}

struct StderrReaderSinks {
    tail: Arc<StdMutex<Vec<u8>>>,
    pending: Arc<StdMutex<Vec<u8>>>,
    redactions: Arc<Vec<Vec<u8>>>,
    finished: Arc<AtomicBool>,
    done: Arc<Notify>,
}

fn spawn_stderr_reader(mut stderr: ChildStderr, sinks: StderrReaderSinks) {
    let StderrReaderSinks {
        tail: stderr_tail,
        pending: stderr_pending,
        redactions,
        finished,
        done,
    } = sinks;
    tokio::spawn(async move {
        let max_redaction_len = redactions
            .iter()
            .map(Vec::len)
            .max()
            .unwrap_or_default()
            .min(STDIO_STDERR_REDACTION_LOOKBEHIND);
        let mut buffer = [0u8; STDIO_STDERR_READ_BYTES];
        while let Ok(read) = stderr.read(&mut buffer).await {
            if read == 0 {
                break;
            }
            let mut pending = stderr_pending
                .lock()
                .expect("stdio stderr pending mutex poisoned");
            pending.extend_from_slice(&buffer[..read]);
            // Keep a fixed maximum suffix so matches split across reads stay detectable.
            let safe_len = pending
                .len()
                .saturating_sub(max_redaction_len.saturating_sub(1));
            redact_stderr_prefix(&mut pending, safe_len, redactions.as_ref(), &stderr_tail);
        }
        let mut pending = stderr_pending
            .lock()
            .expect("stdio stderr pending mutex poisoned");
        finish_stderr_pending(&mut pending, redactions.as_ref(), &stderr_tail);
        finished.store(true, Ordering::Release);
        done.notify_waiters();
    });
}

fn redact_stderr_prefix(
    pending: &mut Vec<u8>,
    safe_len: usize,
    redactions: &[Vec<u8>],
    stderr_tail: &Arc<StdMutex<Vec<u8>>>,
) {
    let mut redacted = Vec::with_capacity(safe_len);
    let mut index = 0;
    while index < safe_len {
        if let Some(secret) = redactions
            .iter()
            .find(|secret| pending[index..].starts_with(secret))
        {
            // Adjacent matches (for example the chunks of one oversized
            // secret) share a single marker, so internal chunking stays
            // invisible in the diagnostic.
            if !redacted.ends_with(STDERR_REDACTED_MARKER) {
                redacted.extend_from_slice(STDERR_REDACTED_MARKER);
            }
            index += secret.len();
        } else {
            redacted.push(pending[index]);
            index += 1;
        }
    }
    pending.drain(..index);
    record_stderr_chunk(stderr_tail, &redacted);
}

/// Longest suffix of `pending` that could still grow into one of `redactions`,
/// capped by the lookbehind window. Redactions whose first byte does not appear
/// anywhere in the suffix cannot contribute a partial match, so KMP is only run
/// for the plausible candidates instead of every secret.
fn stderr_safe_prefix_len(pending: &[u8], redactions: &[Vec<u8>]) -> usize {
    if pending.is_empty() {
        return 0;
    }
    let window = &pending[pending
        .len()
        .saturating_sub(STDIO_STDERR_REDACTION_LOOKBEHIND)..];
    let cap = STDIO_STDERR_REDACTION_LOOKBEHIND.saturating_sub(1);
    let ambiguous_suffix_len = redactions
        .iter()
        .filter(|secret| secret.first().is_some_and(|first| window.contains(first)))
        .map(|secret| longest_redaction_prefix_suffix(pending, secret))
        .max()
        .unwrap_or_default()
        .min(cap);
    pending.len().saturating_sub(ambiguous_suffix_len)
}

fn finish_stderr_pending(
    pending: &mut Vec<u8>,
    redactions: &[Vec<u8>],
    stderr_tail: &Arc<StdMutex<Vec<u8>>>,
) {
    let safe_len = stderr_safe_prefix_len(pending, redactions);
    redact_stderr_prefix(pending, safe_len, redactions, stderr_tail);
    // The remaining suffix may be a sensitive value prefix, so discard it at EOF.
    pending.clear();
}

fn longest_redaction_prefix_suffix(input: &[u8], pattern: &[u8]) -> usize {
    if input.is_empty() || pattern.is_empty() {
        return 0;
    }

    let mut prefix_table = vec![0; pattern.len()];
    for index in 1..pattern.len() {
        let mut matched = prefix_table[index - 1];
        while matched > 0 && pattern[index] != pattern[matched] {
            matched = prefix_table[matched - 1];
        }
        if pattern[index] == pattern[matched] {
            matched += 1;
        }
        prefix_table[index] = matched;
    }

    let mut matched = 0;
    for byte in input {
        while matched > 0 && *byte != pattern[matched] {
            matched = prefix_table[matched - 1];
        }
        if *byte == pattern[matched] {
            matched += 1;
        }
        if matched == pattern.len() {
            matched = prefix_table[matched - 1];
        }
    }
    matched
}

fn record_stderr_chunk(stderr_tail: &Arc<StdMutex<Vec<u8>>>, chunk: &[u8]) {
    let mut tail = stderr_tail
        .lock()
        .expect("stdio stderr tail mutex poisoned");
    let chunk =
        if tail.ends_with(STDERR_REDACTED_MARKER) && chunk.starts_with(STDERR_REDACTED_MARKER) {
            &chunk[STDERR_REDACTED_MARKER.len()..]
        } else {
            chunk
        };
    if chunk.is_empty() {
        return;
    }
    if chunk.len() >= MAX_STDIO_STDERR_BYTES {
        tail.clear();
        tail.extend_from_slice(&chunk[chunk.len() - MAX_STDIO_STDERR_BYTES..]);
        return;
    }

    let overflow = tail
        .len()
        .saturating_add(chunk.len())
        .saturating_sub(MAX_STDIO_STDERR_BYTES);
    if overflow > 0 {
        tail.drain(..overflow);
    }
    tail.extend_from_slice(chunk);
}

fn snapshot_stderr_tail(stderr_tail: &Arc<StdMutex<Vec<u8>>>) -> Option<String> {
    let bytes = {
        let tail = stderr_tail
            .lock()
            .expect("stdio stderr tail mutex poisoned");
        if tail.is_empty() {
            None
        } else {
            Some(tail.clone())
        }
    }?;
    let compact = String::from_utf8_lossy(&bytes)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" | ");
    if compact.is_empty() {
        return None;
    }
    Some(truncate_chars(&compact, MAX_STDIO_STDERR_CHARS))
}

fn should_attach_stderr_tail(failure: &RuntimeFailure) -> bool {
    matches!(
        failure.category,
        ErrorCategory::Transport | ErrorCategory::Timeout | ErrorCategory::Oversized
    ) || failure.non_reusable
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capture_split_secret(secret: &[u8], split: usize) -> String {
        let redactions = vec![secret.to_vec()];
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let mut pending = Vec::new();
        let prefix = b"before: ";
        let suffix = b" :after";
        let mut input = Vec::with_capacity(prefix.len() + secret.len() + suffix.len());
        input.extend_from_slice(prefix);
        input.extend_from_slice(secret);
        input.extend_from_slice(suffix);

        for chunk in [
            &input[..prefix.len() + split],
            &input[prefix.len() + split..],
        ] {
            pending.extend_from_slice(chunk);
            let max_redaction_len = redactions.iter().map(Vec::len).max().unwrap_or_default();
            let safe_len = pending
                .len()
                .saturating_sub(max_redaction_len.saturating_sub(1));
            redact_stderr_prefix(&mut pending, safe_len, &redactions, &stderr_tail);
        }

        let pending_len = pending.len();
        redact_stderr_prefix(&mut pending, pending_len, &redactions, &stderr_tail);
        assert!(pending.is_empty());
        snapshot_stderr_tail(&stderr_tail).expect("stderr tail should contain the test input")
    }

    #[test]
    fn split_secret_stderr_is_redacted_at_every_logical_boundary() {
        let secret = b"configured-secret";

        for split in 0..=secret.len() {
            let tail = capture_split_secret(secret, split);
            assert_eq!(tail, "before: [redacted] :after", "split point: {split}");
            assert!(!tail.contains(std::str::from_utf8(secret).unwrap()));
        }
    }

    #[test]
    fn eof_partial_secret_prefix_is_discarded() {
        let redactions = vec![b"configured-secret".to_vec()];
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let mut pending = b"before: configured-se".to_vec();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert!(pending.is_empty());
        assert_eq!(
            snapshot_stderr_tail(&stderr_tail).as_deref(),
            Some("before:")
        );
    }

    #[test]
    fn embedded_argument_value_is_redacted_when_logged_alone() {
        let secret = "configured-secret";
        let args = vec![format!("--token={secret}")];
        let redactions = configured_stderr_redactions(&args, &env(&[]));
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let mut pending = format!("before: {secret} :after").into_bytes();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert!(pending.is_empty());
        let tail = snapshot_stderr_tail(&stderr_tail).expect("stderr tail should be present");
        assert_eq!(tail, "before: [redacted] :after");
        assert!(!tail.contains(secret));
    }

    #[test]
    fn authorization_argument_credentials_are_redacted_when_logged_alone() {
        for scheme in ["Bearer", "Basic"] {
            let secret = "configured-secret";
            let headers = [
                format!("Authorization: {scheme} {secret}"),
                format!("Authorization:{scheme} {secret}"),
                format!("Authorization={scheme} {secret}"),
                format!("--header=Authorization:{scheme} {secret}"),
            ];
            for header in headers {
                let redactions =
                    configured_stderr_redactions(std::slice::from_ref(&header), &env(&[]));
                let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
                let mut pending = format!("before: {secret} :after").into_bytes();

                finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

                assert!(pending.is_empty());
                let tail =
                    snapshot_stderr_tail(&stderr_tail).expect("stderr tail should be present");
                assert_eq!(tail, "before: [redacted] :after", "header: {header}");
                assert!(!tail.contains(secret), "header: {header}");
            }
        }
    }

    #[test]
    fn authorization_credentials_split_across_arguments_are_redacted() {
        let secret = "configured-secret";
        let cases: [&[&str]; 4] = [
            &["--header", "Authorization", "Bearer", secret],
            &["--header", "Authorization:", "Bearer", secret],
            &["--header", "Authorization: Bearer", secret],
            &["-H", "Bearer", secret],
        ];
        for case in cases {
            let args = case
                .iter()
                .map(|value| (*value).to_string())
                .collect::<Vec<_>>();
            let redactions = configured_stderr_redactions(&args, &env(&[]));
            let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
            let mut pending = format!("before: Bearer {secret} :after").into_bytes();

            finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

            assert!(pending.is_empty());
            assert!(
                !redactions.contains(&b"Bearer".to_vec()),
                "authorization scheme must remain readable: {case:?}"
            );
            let tail = snapshot_stderr_tail(&stderr_tail).expect("stderr tail should be present");
            assert_eq!(tail, "before: Bearer [redacted] :after", "args: {case:?}");
        }
    }

    #[test]
    fn composite_environment_value_redacts_embedded_secret_even_without_credential_key() {
        let secret = "configured-secret";
        let redactions = configured_stderr_redactions(
            &[],
            &env(&[("UPSTREAM_ENV", &format!("Authorization=Bearer {secret}"))]),
        );
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let mut pending = format!("before: {secret} :after").into_bytes();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert!(pending.is_empty());
        let tail = snapshot_stderr_tail(&stderr_tail).expect("stderr tail should be present");
        assert_eq!(tail, "before: [redacted] :after");
        assert!(!tail.contains(secret));
    }

    #[test]
    fn authorization_environment_value_without_scheme_is_redacted() {
        let secret = "configured-secret";
        let redactions = configured_stderr_redactions(
            &[],
            &env(&[("UPSTREAM_ENV", &format!("Authorization={secret}"))]),
        );
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let mut pending = format!("before: {secret} :after").into_bytes();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert!(pending.is_empty());
        let tail = snapshot_stderr_tail(&stderr_tail).expect("stderr tail should be present");
        assert_eq!(tail, "before: [redacted] :after");
    }

    #[test]
    fn credential_environment_value_is_redacted_when_logged_alone() {
        let secret = "configured-secret";
        let redactions = configured_stderr_redactions(&[], &env(&[("GITHUB_TOKEN", secret)]));
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let mut pending = format!("before: {secret} :after").into_bytes();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert!(pending.is_empty());
        let tail = snapshot_stderr_tail(&stderr_tail).expect("stderr tail should be present");
        assert_eq!(tail, "before: [redacted] :after");
        assert!(!tail.contains(secret));
    }

    #[test]
    fn ordinary_and_short_environment_values_stay_readable() {
        let redactions = configured_stderr_redactions(
            &[],
            &env(&[
                ("SHLVL", "3"),
                ("TERM", "xterm-256color"),
                ("PATH", "/usr/local/bin:/usr/bin"),
                ("LANG", "en_US.UTF-8"),
                ("UPSTREAM_HOST", "127.0.0.1:3001"),
                ("GPG_KEY", "ABCD"),
            ]),
        );
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let message = "server listening on 127.0.0.1:3001 (v3), term=xterm-256color";
        let mut pending = message.as_bytes().to_vec();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert!(redactions.is_empty(), "no value should be redacted");
        assert_eq!(snapshot_stderr_tail(&stderr_tail).as_deref(), Some(message));
    }

    #[test]
    fn short_argument_values_stay_readable() {
        let args = vec!["--port=8080".to_string(), "--depth=1".to_string()];
        let redactions = configured_stderr_redactions(&args, &env(&[]));
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let message = "listening on 127.0.0.1:8080, pid 18080, depth 1";
        let mut pending = message.as_bytes().to_vec();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert!(
            redactions.is_empty(),
            "short argument values must not become redactions"
        );
        assert_eq!(snapshot_stderr_tail(&stderr_tail).as_deref(), Some(message));
    }

    #[test]
    fn auth_scheme_words_in_ordinary_values_stay_readable() {
        let args = vec![
            "--mode".to_string(),
            "basic verbose output".to_string(),
            "--description".to_string(),
            "bearer of good news".to_string(),
        ];
        let redactions = configured_stderr_redactions(&args, &env(&[]));
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let message = "basic verbose output from a bearer of good news";
        let mut pending = message.as_bytes().to_vec();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert!(
            redactions.is_empty(),
            "prose after a scheme word must not become a redaction"
        );
        assert_eq!(snapshot_stderr_tail(&stderr_tail).as_deref(), Some(message));

        // A scheme closing one argument only marks a lone token in the next.
        let split_prose = configured_stderr_redactions(
            &[
                "--desc".to_string(),
                "basic".to_string(),
                "verbose output".to_string(),
            ],
            &env(&[]),
        );
        assert!(
            split_prose.is_empty(),
            "a prose value after a scheme word must stay readable"
        );
    }

    #[test]
    fn short_authorization_credentials_are_still_redacted() {
        let args = vec!["Bearer x1".to_string()];
        let redactions = configured_stderr_redactions(&args, &env(&[]));
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let mut pending = b"before: x1 :after".to_vec();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert_eq!(
            snapshot_stderr_tail(&stderr_tail).as_deref(),
            Some("before: [redacted] :after")
        );
    }

    #[test]
    fn authorization_key_split_from_credential_is_redacted() {
        let secret = "configured-secret";
        let cases: [&[&str]; 3] = [
            &["--header", "Authorization", secret],
            &["--header", "Authorization:", secret],
            &["--header", "authorization", secret],
        ];
        for case in cases {
            let args = case
                .iter()
                .map(|value| (*value).to_string())
                .collect::<Vec<_>>();
            let redactions = configured_stderr_redactions(&args, &env(&[]));
            let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
            let mut pending = format!("before: {secret} :after").into_bytes();

            finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

            let tail = snapshot_stderr_tail(&stderr_tail).expect("stderr tail should be present");
            assert_eq!(tail, "before: [redacted] :after", "args: {case:?}");
        }
    }

    #[test]
    fn oversized_redaction_chunks_stay_long_enough_to_match() {
        // A short leftover chunk would become a pattern of its own and replace
        // unrelated stderr bytes everywhere.
        let secret = "s".repeat(STDIO_STDERR_REDACTION_LOOKBEHIND * 2 + 1);
        let args = vec![format!("--token={secret}")];
        let redactions = configured_stderr_redactions(&args, &env(&[]));

        assert!(redactions.len() > 1, "the secret should be split");
        assert!(
            redactions
                .iter()
                .all(|chunk| chunk.len() >= MIN_REDACTION_BYTES),
            "chunk lengths: {:?}",
            redactions.iter().map(Vec::len).collect::<Vec<_>>()
        );
        assert_eq!(
            redactions.iter().map(Vec::len).sum::<usize>(),
            secret.len(),
            "chunks stay contiguous and complete"
        );
    }

    #[test]
    fn oversized_secret_redaction_markers_merge_across_reads() {
        let secret = "s".repeat(STDIO_STDERR_REDACTION_LOOKBEHIND + 3);
        let args = vec![format!("--token={secret}")];
        let redactions = configured_stderr_redactions(&args, &env(&[]));
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let input = format!("before: {secret} :after");
        let mut pending = Vec::new();
        let max_redaction_len = redactions.iter().map(Vec::len).max().unwrap_or_default();

        for chunk in input.as_bytes().chunks(STDIO_STDERR_READ_BYTES) {
            pending.extend_from_slice(chunk);
            let safe_len = pending
                .len()
                .saturating_sub(max_redaction_len.saturating_sub(1));
            redact_stderr_prefix(&mut pending, safe_len, &redactions, &stderr_tail);
        }
        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        assert_eq!(
            snapshot_stderr_tail(&stderr_tail).as_deref(),
            Some("before: [redacted] :after")
        );
    }

    #[test]
    fn oversized_secret_is_redacted_across_chunk_boundaries() {
        let secret = "s".repeat(STDIO_STDERR_REDACTION_LOOKBEHIND + 3);
        let args = vec![format!("--token={secret}")];
        let redactions = configured_stderr_redactions(&args, &env(&[]));
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let mut pending = format!("before: {secret} :after").into_bytes();

        finish_stderr_pending(&mut pending, &redactions, &stderr_tail);

        let tail = snapshot_stderr_tail(&stderr_tail).expect("stderr tail should be present");
        assert_eq!(tail, "before: [redacted] :after");
    }

    fn env(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    #[tokio::test]
    async fn existing_stderr_tail_does_not_wait_for_reader_eof() {
        use crate::config::TransportKind;
        use crate::domain::ServerId;

        let temp = tempfile::tempdir().unwrap();
        let effective = EffectiveServerConfig {
            id: ServerId::new("test").unwrap(),
            transport: TransportKind::Stdio,
            command_path: Some("sh".into()),
            command_identity: None,
            args: vec![
                "-c".to_string(),
                "i=0; while [ \"$i\" -lt 40 ]; do printf 'diagnostic output\\n' >&2; i=$((i + 1)); done; sleep 30".to_string(),
                "mcphub".to_string(),
                "--token=long-configured-secret".to_string(),
            ],
            env: BTreeMap::new(),
            process_cwd: temp.path().to_path_buf(),
            workspace_root: None,
            url: None,
            headers: BTreeMap::new(),
            config_hash: "cfg".to_string(),
            process_context_hash: "ctx".to_string(),
            source_path: temp.path().join("test"),
        };
        let runtime = StdioRuntime::spawn(effective).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while snapshot_stderr_tail(&runtime.stderr_tail).is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("stderr reader should record the diagnostic");

        let started = Instant::now();
        let failure = runtime
            .enrich_failure_after_stderr_drain(
                RuntimeFailure::transport(ErrorCode::BrokenPipe, "test failure"),
                Instant::now(),
            )
            .await;

        assert!(failure.message.contains("diagnostic output"));
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "existing tail should not wait for stderr EOF: {:?}",
            started.elapsed()
        );
        runtime.close().await;
    }

    #[test]
    fn stderr_pending_has_a_fixed_redaction_lookbehind() {
        let redactions = vec![vec![b'x'; STDIO_STDERR_REDACTION_LOOKBEHIND * 8]];
        let stderr_tail = Arc::new(StdMutex::new(Vec::new()));
        let mut pending = Vec::new();
        let max_redaction_len = redactions
            .iter()
            .map(Vec::len)
            .max()
            .unwrap_or_default()
            .min(STDIO_STDERR_REDACTION_LOOKBEHIND);

        for _ in 0..32 {
            pending.extend(std::iter::repeat_n(b'a', STDIO_STDERR_READ_BYTES));
            let safe_len = pending
                .len()
                .saturating_sub(max_redaction_len.saturating_sub(1));
            redact_stderr_prefix(&mut pending, safe_len, &redactions, &stderr_tail);
            assert!(
                pending.len() <= STDIO_STDERR_REDACTION_LOOKBEHIND - 1 + STDIO_STDERR_READ_BYTES
            );
        }
    }
}

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, oneshot, watch};

use crate::config::{EffectiveServerConfig, ExecutableIdentity, TransportKind};
use crate::domain::{
    ConnectionId, DEFAULT_SINGLE_RAW_SCHEMA_LIMIT, ErrorCode, GLOBAL_CALL_ADMISSION_LIMIT,
    HTTP_MAX_IN_FLIGHT, IsolationScope, PER_RUNTIME_QUEUE_LIMIT, RuntimeKey, RuntimeLimits,
    ServerId,
};

use super::failure::RuntimeFailure;
use super::handle::RuntimeHandle;
use super::pool::RuntimePool;
use super::state::{
    ClosingRuntime, OpeningRuntime, OpeningSignal, RetiringRuntime, RuntimeBackoff,
    RuntimeCloseReason, RuntimeEntry, RuntimeRetireReason, RuntimeSlot,
};
use super::streamable_http::StreamableHttpRuntime;

fn insert_opening(
    pool: &RuntimePool,
    key: RuntimeKey,
    server: &str,
    isolation_scope: IsolationScope,
    signal: Arc<OpeningSignal>,
) {
    pool.lock_registry().begin_opening(
        key,
        OpeningRuntime {
            server: server.to_string(),
            isolation_scope,
            signal,
            started_at: Instant::now(),
        },
    );
}

#[tokio::test]
async fn close_connection_removes_only_connection_scoped_slots() {
    let pool = RuntimePool::new(60, 4);
    let connection = ConnectionId::new("c1");
    let connection_key = RuntimeKey::new("connection-key");
    let workspace_key = RuntimeKey::new("workspace-key");
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            connection_key.clone(),
            RuntimeSlot::Backoff(RuntimeBackoff {
                server: "fs".to_string(),
                isolation_scope: IsolationScope::connection(&connection, "repo"),
                until: Instant::now() + Duration::from_secs(30),
                failure: RuntimeFailure::runtime(ErrorCode::RuntimeBusy, "busy"),
            }),
        );
        runtimes.insert_test_slot(
            workspace_key.clone(),
            RuntimeSlot::Backoff(RuntimeBackoff {
                server: "fs".to_string(),
                isolation_scope: IsolationScope::workspace("repo"),
                until: Instant::now() + Duration::from_secs(30),
                failure: RuntimeFailure::runtime(ErrorCode::RuntimeBusy, "busy"),
            }),
        );
    }

    pool.close_connection(connection.as_str()).await;

    let runtimes = pool.lock_registry();
    assert!(!runtimes.contains_slot(&connection_key));
    assert!(runtimes.contains_slot(&workspace_key));
}

#[tokio::test]
async fn summaries_include_transient_runtimes() {
    let pool = RuntimePool::new(60, 4);
    let retiring_key = RuntimeKey::new("docs-retiring-key");
    let closing_key = RuntimeKey::new("docs-closing-key");
    let opening_key = RuntimeKey::new("docs-opening-key");
    let (done_tx, _done_rx) = watch::channel(false);
    {
        let mut registry = pool.lock_registry();
        registry.push_retiring(RetiringRuntime {
            key: retiring_key.clone(),
            entry: RuntimeEntry {
                server: "docs-retiring".to_string(),
                isolation_scope: IsolationScope::workspace("repo"),
                handle: http_handle("docs-retiring", "http://127.0.0.1:1/mcp"),
                last_used: Instant::now(),
            },
            reason: RuntimeRetireReason::NonReusableFailure,
            since: Instant::now(),
        });
        registry.insert_closing(ClosingRuntime {
            id: 1,
            key: closing_key.clone(),
            entry: RuntimeEntry {
                server: "docs-closing".to_string(),
                isolation_scope: IsolationScope::workspace("repo"),
                handle: http_handle("docs-closing", "http://127.0.0.1:2/mcp"),
                last_used: Instant::now(),
            },
            reason: RuntimeCloseReason::Shutdown,
            since: Instant::now(),
        });
        registry.insert_test_slot(
            opening_key.clone(),
            RuntimeSlot::Opening(OpeningRuntime {
                server: "docs-opening".to_string(),
                isolation_scope: IsolationScope::workspace("repo"),
                signal: Arc::new(super::state::OpeningSignal::new(
                    done_tx,
                    Arc::new(Semaphore::new(1)),
                )),
                started_at: Instant::now(),
            }),
        );
    }

    let summaries = pool.summaries();

    assert_eq!(
        pool.state_for_key(&retiring_key).as_deref(),
        Some("retiring")
    );
    assert_eq!(pool.state_for_key(&closing_key).as_deref(), Some("closing"));
    assert_eq!(pool.state_for_key(&opening_key).as_deref(), Some("opening"));
    assert_eq!(pool.lock_registry().occupied_count(), 3);
    assert_eq!(summaries.len(), 3);

    let retiring = summaries
        .iter()
        .find(|summary| summary.state == "retiring")
        .expect("missing retiring runtime summary");
    assert_eq!(retiring.server, "docs-retiring");
    assert_eq!(retiring.reason.as_deref(), Some("non_reusable_failure"));
    assert!(retiring.state_age_ms.is_some());

    let closing = summaries
        .iter()
        .find(|summary| summary.state == "closing")
        .expect("missing closing runtime summary");
    assert_eq!(closing.server, "docs-closing");
    assert_eq!(closing.reason.as_deref(), Some("shutdown"));
    assert!(closing.state_age_ms.is_some());

    let opening = summaries
        .iter()
        .find(|summary| summary.state == "opening")
        .expect("missing opening runtime summary");
    assert_eq!(opening.server, "docs-opening");
    assert!(opening.state_age_ms.is_some());
    assert_eq!(opening.idle_for_ms, 0);
}

#[tokio::test]
async fn idle_non_reusable_failure_removes_runtime_without_retiring() {
    let pool = RuntimePool::new(60, 4);
    let key = RuntimeKey::new("idle-failed-key");
    let handle = http_handle("docs", "http://127.0.0.1:1/mcp");
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "docs".to_string(),
                isolation_scope: IsolationScope::workspace("repo"),
                handle: handle.clone(),
                last_used: Instant::now(),
            }),
        );
    }

    let result: Result<(), RuntimeFailure> = Err(RuntimeFailure::transport(
        ErrorCode::TransportUnknown,
        "connection lost",
    ));
    pool.after_use(&key, &handle, &result, false);

    assert!(!pool.lock_registry().contains_slot(&key));
    pool.wait_for_closing_until(Instant::now() + Duration::from_secs(60))
        .await;
    assert_eq!(pool.state_for_key(&key), None);
}

#[tokio::test]
async fn non_reusable_failure_retires_active_runtime_without_blocking_fresh_open() {
    let pool = RuntimePool::new(60, 4);
    let key = RuntimeKey::new("docs-key");
    let runtime = std::sync::Arc::new(
        StreamableHttpRuntime::new(http_effective("docs", "http://127.0.0.1:1/mcp".to_string()))
            .unwrap(),
    );
    let _active = runtime.test_active_guard();
    let handle = RuntimeHandle::StreamableHttp(runtime.clone());
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "docs".to_string(),
                isolation_scope: IsolationScope::workspace("repo"),
                handle: handle.clone(),
                last_used: Instant::now(),
            }),
        );
    }

    let result: Result<(), RuntimeFailure> = Err(RuntimeFailure::transport(
        ErrorCode::TransportUnknown,
        "connection lost",
    ));
    pool.after_use(&key, &handle, &result, false);

    assert!(
        !pool.lock_registry().contains_slot(&key),
        "retired runtime must not occupy the active runtime key"
    );
    assert_eq!(pool.state_for_key(&key).as_deref(), Some("retiring"));
}

#[tokio::test]
async fn runtime_with_reserved_ticket_for_different_server_is_not_evicted_as_idle() {
    let pool = RuntimePool::new(60, 1);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let handle = initialized_http_handle("http", "http://127.0.0.1:1/mcp").await;
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope.clone(),
                handle,
                last_used: Instant::now(),
            }),
        );
    }

    let ticket = pool
        .acquire_call_ticket("s1", test_limits(), effective, scope.clone())
        .await
        .unwrap();
    assert_eq!(ticket.handle.busy(), 1);

    let other = http_effective("other", "http://127.0.0.1:2/mcp".to_string());
    let other_key = other.runtime_key(&scope);
    let error = pool
        .get_or_open(
            other_key.clone(),
            scope.clone(),
            other.clone(),
            Instant::now() + Duration::from_millis(50),
            ErrorCode::CallTimeout,
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ErrorCode::CallTimeout);
    assert!(
        !pool.lock_registry().contains_slot(&other_key),
        "a runtime holding a reserved ticket must not be evicted before the wait ends"
    );
    assert!(
        pool.lock_registry().contains_slot(&key),
        "runtime with a reserved ticket for another server must remain in the active pool"
    );

    drop(ticket);
    pool.get_or_open(
        other_key.clone(),
        scope,
        other,
        test_deadline(),
        ErrorCode::CallTimeout,
    )
    .await
    .unwrap();
    let runtimes = pool.lock_registry();
    assert!(!runtimes.contains_slot(&key));
    assert!(runtimes.contains_slot(&other_key));
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn low_headroom_rejects_new_runtime_before_opening_it() {
    let mut pool = RuntimePool::new(60, 4);
    pool.resource_budget.set_test_available_bytes(Some(0));
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("new", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);

    let error = pool
        .get_or_open(
            key.clone(),
            scope,
            effective,
            test_deadline(),
            ErrorCode::InitializeTimeout,
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ErrorCode::ResourceBudgetExceeded);
    assert!(!pool.lock_registry().contains_slot(&key));
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn memory_pressure_closes_idle_runtime_and_keeps_in_flight_runtime() {
    let mut pool = RuntimePool::new(60, 4);
    pool.resource_budget.set_test_available_bytes(Some(0));
    let scope = IsolationScope::workspace("repo");

    let idle_key = RuntimeKey::new("idle-http-key");
    let idle_handle = initialized_http_handle("idle", "http://127.0.0.1:1/mcp").await;
    pool.lock_registry().insert_test_slot(
        idle_key.clone(),
        RuntimeSlot::Open(RuntimeEntry {
            server: "idle".to_string(),
            isolation_scope: scope.clone(),
            handle: idle_handle,
            last_used: Instant::now(),
        }),
    );

    let active_key = RuntimeKey::new("active-http-key");
    let active_runtime = Arc::new(
        StreamableHttpRuntime::new(http_effective(
            "active",
            "http://127.0.0.1:2/mcp".to_string(),
        ))
        .unwrap(),
    );
    let _in_flight = active_runtime.test_active_guard();
    let active_handle = RuntimeHandle::StreamableHttp(active_runtime.clone());
    pool.lock_registry().insert_test_slot(
        active_key.clone(),
        RuntimeSlot::Open(RuntimeEntry {
            server: "active".to_string(),
            isolation_scope: scope,
            handle: active_handle,
            last_used: Instant::now(),
        }),
    );

    pool.sweep_memory_pressure().await;

    let registry = pool.lock_registry();
    assert!(!registry.contains_slot(&idle_key));
    assert!(registry.contains_slot(&active_key));
}

#[tokio::test]
async fn dropped_call_ticket_wakes_capacity_waiters() {
    let pool = Arc::new(RuntimePool::new(60, 1));
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let handle = initialized_http_handle("http", "http://127.0.0.1:1/mcp").await;
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope.clone(),
                handle,
                last_used: Instant::now(),
            }),
        );
    }

    let ticket = pool
        .acquire_call_ticket("s1", test_limits(), effective, scope.clone())
        .await
        .unwrap();

    let other = http_effective("other", "http://127.0.0.1:2/mcp".to_string());
    let other_key = other.runtime_key(&scope);
    let mut open = Box::pin(pool.get_or_open(
        other_key.clone(),
        scope,
        other,
        test_deadline(),
        ErrorCode::CallTimeout,
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut open)
            .await
            .is_err(),
        "opening must wait while the ticket keeps the only runtime busy"
    );

    // Dropped without after_use, so the capacity tick has to come from the
    // ticket itself; otherwise the waiter sleeps until its deadline.
    drop(ticket);

    tokio::time::timeout(Duration::from_secs(1), &mut open)
        .await
        .expect("capacity waiter should wake when the ticket is released")
        .expect("new runtime should open after the runtime became evictable");
    assert_eq!(pool.state_for_key(&other_key).as_deref(), Some("open"));
}

#[tokio::test]
async fn call_ticket_rejects_existing_runtime_after_pool_shutdown() {
    let pool = RuntimePool::new(60, 1);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let handle = RuntimeHandle::StreamableHttp(Arc::new(
        StreamableHttpRuntime::new(effective.clone()).unwrap(),
    ));
    pool.lock_registry().insert_test_slot(
        key,
        RuntimeSlot::Open(RuntimeEntry {
            server: "http".to_string(),
            isolation_scope: scope.clone(),
            handle,
            last_used: Instant::now(),
        }),
    );
    pool.begin_shutdown();

    let error = match pool
        .acquire_call_ticket("s1", test_limits(), effective, scope)
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("shutdown must reject a call ticket for an existing runtime"),
    };

    assert_eq!(error.code, ErrorCode::RuntimeBusy);
    assert!(error.message.contains("runtime pool is shutting down"));
}

#[tokio::test]
async fn opening_wait_respects_call_deadline() {
    let pool = RuntimePool::new(60, 4);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let (done_tx, _done_rx) = watch::channel(false);
    insert_opening(
        &pool,
        key.clone(),
        "http",
        scope.clone(),
        Arc::new(OpeningSignal::new(done_tx, Arc::new(Semaphore::new(1)))),
    );

    let error = pool
        .get_or_open(
            key,
            scope,
            effective,
            Instant::now() + Duration::from_millis(1),
            ErrorCode::CallTimeout,
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ErrorCode::CallTimeout);
}

#[tokio::test]
async fn connection_close_keeps_opening_capacity_reserved_until_open_finishes() {
    let pool = RuntimePool::new(60, 1);
    let connection = ConnectionId::new("c1");
    let scope = IsolationScope::connection(&connection, "repo");
    let key = RuntimeKey::new("opening-connection-key");
    let (done_tx, _done_rx) = watch::channel(false);
    let signal = Arc::new(OpeningSignal::new(done_tx, Arc::new(Semaphore::new(1))));
    insert_opening(&pool, key.clone(), "opening", scope, signal);

    pool.close_connection(connection.as_str()).await;

    assert_eq!(pool.state_for_key(&key), None);
    assert_eq!(pool.lock_registry().occupied_count(), 1);
    let other_scope = IsolationScope::workspace("repo");
    let other = http_effective("other", "http://127.0.0.1:2/mcp".to_string());
    let error = pool
        .get_or_open(
            other.runtime_key(&other_scope),
            other_scope,
            other,
            Instant::now() + Duration::from_millis(30),
            ErrorCode::CallTimeout,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::CallTimeout);

    pool.lock_registry().finish_test_opening();
    pool.tick_capacity();
}

#[tokio::test]
async fn config_change_cancels_superseded_opening_and_keeps_its_capacity_reserved() {
    let pool = RuntimePool::new(60, 1);
    let scope = IsolationScope::workspace("repo");
    let old_effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let old_key = old_effective.runtime_key(&scope);
    let (done_tx, _done_rx) = watch::channel(false);
    let signal = Arc::new(OpeningSignal::new(done_tx, Arc::new(Semaphore::new(1))));
    insert_opening(
        &pool,
        old_key.clone(),
        "http",
        scope.clone(),
        signal.clone(),
    );

    let mut new_effective = http_effective("http", "http://127.0.0.1:2/mcp".to_string());
    new_effective.config_hash = "cfg2".to_string();
    let new_key = new_effective.runtime_key(&scope);
    let mut opening = Box::pin(pool.get_or_open(
        new_key.clone(),
        scope,
        new_effective,
        test_deadline(),
        ErrorCode::CallTimeout,
    ));

    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut opening)
            .await
            .is_err(),
        "new configuration must wait for the superseded opening operation to finish"
    );
    assert!(signal.is_cancelled());
    assert_eq!(pool.state_for_key(&old_key), None);
    assert_eq!(pool.lock_registry().occupied_count(), 1);

    pool.lock_registry().finish_test_opening();
    pool.tick_capacity();
    tokio::time::timeout(Duration::from_secs(1), &mut opening)
        .await
        .expect("replacement should open when the superseded opener releases capacity")
        .expect("replacement runtime should open");
    assert_eq!(pool.state_for_key(&new_key).as_deref(), Some("open"));
}

#[tokio::test]
async fn shutdown_waits_for_opening_removed_by_connection_close() {
    let pool = Arc::new(RuntimePool::new(60, 1));
    let connection = ConnectionId::new("c1");
    let scope = IsolationScope::connection(&connection, "repo");
    let key = RuntimeKey::new("opening-connection-key");
    let (done_tx, _done_rx) = watch::channel(false);
    let signal = Arc::new(OpeningSignal::new(done_tx, Arc::new(Semaphore::new(1))));
    insert_opening(&pool, key, "opening", scope, signal);
    pool.close_connection(connection.as_str()).await;

    let closing_pool = pool.clone();
    let mut close_all = tokio::spawn(async move {
        closing_pool
            .close_all_until(Instant::now() + Duration::from_secs(60))
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut close_all)
            .await
            .is_err(),
        "shutdown must wait for an open operation without a visible opening slot"
    );

    pool.lock_registry().finish_test_opening();
    pool.tick_capacity();
    tokio::time::timeout(Duration::from_secs(1), close_all)
        .await
        .expect("shutdown should finish after the open operation is accounted for")
        .expect("close task should not panic");
}

#[tokio::test]
async fn call_get_or_open_checks_opening_waiter_gate_before_waiting() {
    let pool = RuntimePool::new(60, 4);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let (done_tx, _done_rx) = watch::channel(false);
    let call_waiters = Arc::new(Semaphore::new(1));
    let _held_call_waiter = call_waiters.clone().try_acquire_owned().unwrap();
    insert_opening(
        &pool,
        key.clone(),
        "http",
        scope.clone(),
        Arc::new(OpeningSignal::new(done_tx, call_waiters)),
    );
    let mut opening_call_waiter = None;

    let error = pool
        .get_or_open_for_call(
            key,
            scope,
            effective,
            test_deadline(),
            ErrorCode::CallTimeout,
            &mut opening_call_waiter,
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ErrorCode::RuntimeBusy);
    assert!(opening_call_waiter.is_none());
}

#[tokio::test]
async fn full_opening_call_waiters_do_not_consume_global_or_session_admission() {
    let pool = RuntimePool::new(60, 4);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let (done_tx, _done_rx) = watch::channel(false);
    let call_waiters = Arc::new(Semaphore::new(1));
    let _held_call_waiter = call_waiters.clone().try_acquire_owned().unwrap();
    insert_opening(
        &pool,
        key,
        "http",
        scope.clone(),
        Arc::new(OpeningSignal::new(done_tx, call_waiters)),
    );

    let Err(error) = pool
        .acquire_call_ticket("s1", test_limits(), effective, scope)
        .await
    else {
        panic!("call ticket unexpectedly acquired while opening call waiters are full");
    };

    assert_eq!(error.code, ErrorCode::RuntimeBusy);
    assert_eq!(
        pool.admission.available_permits(),
        GLOBAL_CALL_ADMISSION_LIMIT,
        "opening gate should reject before consuming global admission"
    );
    assert!(
        pool.session_admission
            .lock()
            .expect("runtime session admission mutex poisoned")
            .is_empty(),
        "opening gate should reject before creating session admission"
    );
}

#[tokio::test]
async fn full_global_admission_does_not_open_runtime() {
    let pool = RuntimePool::new(60, 4);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let global_permits: Vec<_> = (0..GLOBAL_CALL_ADMISSION_LIMIT)
        .map(|_| pool.admission.clone().try_acquire_owned().unwrap())
        .collect();

    let Err(error) = pool
        .acquire_call_ticket("s1", test_limits(), effective, scope)
        .await
    else {
        panic!("call ticket unexpectedly acquired while global admission is full");
    };

    assert_eq!(error.code, ErrorCode::RuntimeBusy);
    assert!(
        !pool.lock_registry().contains_slot(&key),
        "global admission preflight should reject before opening a runtime"
    );
    drop(global_permits);
}

#[tokio::test]
async fn full_global_admission_does_not_reserve_existing_runtime_queue() {
    let pool = RuntimePool::new(60, 4);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let handle = initialized_http_handle("http", "http://127.0.0.1:1/mcp").await;
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            key,
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope.clone(),
                handle: handle.clone(),
                last_used: Instant::now(),
            }),
        );
    }
    let global_permits: Vec<_> = (0..GLOBAL_CALL_ADMISSION_LIMIT)
        .map(|_| pool.admission.clone().try_acquire_owned().unwrap())
        .collect();

    let Err(error) = pool
        .acquire_call_ticket("s1", test_limits(), effective.clone(), scope.clone())
        .await
    else {
        panic!("call ticket unexpectedly acquired while global admission is full");
    };

    assert_eq!(error.code, ErrorCode::RuntimeBusy);
    assert_eq!(
        handle.busy(),
        0,
        "global admission preflight must not reserve the target runtime queue"
    );
    drop(global_permits);

    let ticket = pool
        .acquire_call_ticket("s1", test_limits(), effective, scope)
        .await
        .unwrap();
    assert_eq!(ticket.handle.busy(), 1);
}

#[tokio::test]
async fn full_existing_runtime_queue_rejects_before_initialize() {
    let pool = RuntimePool::new(60, 4);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let handle = http_handle("http", "http://127.0.0.1:1/mcp");
    let _reservations: Vec<_> = (0..(PER_RUNTIME_QUEUE_LIMIT + HTTP_MAX_IN_FLIGHT))
        .map(|_| handle.try_reserve_call_queue().unwrap())
        .collect();
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope.clone(),
                handle,
                last_used: Instant::now(),
            }),
        );
    }

    let Err(error) = pool
        .acquire_call_ticket("s1", test_limits(), effective, scope)
        .await
    else {
        panic!("call ticket unexpectedly acquired while runtime queue is full");
    };

    assert_eq!(error.code, ErrorCode::RuntimeBusy);
    assert_eq!(
        pool.admission.available_permits(),
        GLOBAL_CALL_ADMISSION_LIMIT,
        "runtime queue preflight should reject before consuming global admission"
    );
    assert!(
        pool.session_admission
            .lock()
            .expect("runtime session admission mutex poisoned")
            .is_empty(),
        "runtime queue preflight should reject before creating session admission"
    );
    assert_eq!(pool.state_for_key(&key).as_deref(), Some("open"));
}

#[tokio::test]
async fn config_change_waits_for_retiring_runtime_capacity() {
    let pool = RuntimePool::new(60, 1);
    let scope = IsolationScope::workspace("repo");
    let old_effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let old_key = old_effective.runtime_key(&scope);
    let runtime = std::sync::Arc::new(StreamableHttpRuntime::new(old_effective).unwrap());
    let active = runtime.test_active_guard();
    let handle = RuntimeHandle::StreamableHttp(runtime.clone());
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            old_key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope.clone(),
                handle,
                last_used: Instant::now(),
            }),
        );
    }

    let mut new_effective = http_effective("http", "http://127.0.0.1:2/mcp".to_string());
    new_effective.config_hash = "cfg2".to_string();
    let new_key = new_effective.runtime_key(&scope);
    let error = pool
        .get_or_open(
            new_key.clone(),
            scope,
            new_effective,
            Instant::now() + Duration::from_millis(50),
            ErrorCode::CallTimeout,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::CallTimeout);
    assert!(
        error.retryable,
        "waiting for capacity must stay retryable for clients"
    );

    {
        let runtimes = pool.lock_registry();
        assert!(!runtimes.contains_slot(&old_key));
        assert!(!runtimes.contains_slot(&new_key));
    }
    assert_eq!(pool.state_for_key(&old_key).as_deref(), Some("retiring"));
    let summaries = pool.summaries();
    let retiring = summaries
        .iter()
        .find(|summary| summary.state == "retiring")
        .expect("missing retiring old runtime");
    assert_eq!(retiring.reason.as_deref(), Some("config_invalidated"));
    drop(active);
}

#[tokio::test]
async fn capacity_wait_reopens_once_retiring_runtime_goes_idle() {
    let pool = Arc::new(RuntimePool::new(60, 1));
    let scope = IsolationScope::workspace("repo");
    let old_effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let old_key = old_effective.runtime_key(&scope);
    let runtime = std::sync::Arc::new(StreamableHttpRuntime::new(old_effective).unwrap());
    let active = runtime.test_active_guard();
    let handle = RuntimeHandle::StreamableHttp(runtime.clone());
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            old_key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope.clone(),
                handle: handle.clone(),
                last_used: Instant::now(),
            }),
        );
    }

    let mut new_effective = http_effective("http", "http://127.0.0.1:2/mcp".to_string());
    new_effective.config_hash = "cfg2".to_string();
    let new_key = new_effective.runtime_key(&scope);
    let mut open = Box::pin(pool.get_or_open(
        new_key.clone(),
        scope,
        new_effective,
        test_deadline(),
        ErrorCode::CallTimeout,
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut open)
            .await
            .is_err(),
        "opening must wait while the retired runtime still holds an in-flight call"
    );
    assert_eq!(pool.state_for_key(&old_key).as_deref(), Some("retiring"));

    drop(active);
    let succeeded: Result<(), RuntimeFailure> = Ok(());
    pool.after_use(&old_key, &handle, &succeeded, false);

    tokio::time::timeout(Duration::from_secs(1), &mut open)
        .await
        .expect("capacity wait should end once the retired runtime is idle")
        .expect("new runtime should open after capacity is freed");
    assert_eq!(pool.state_for_key(&new_key).as_deref(), Some("open"));
    assert_eq!(pool.state_for_key(&old_key), None);
}

#[tokio::test]
async fn shutdown_waits_for_opening_runtime_then_closes_it() {
    let pool = Arc::new(RuntimePool::new(60, 1));
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("opening", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let (done_tx, _done_rx) = watch::channel(false);
    let signal = Arc::new(OpeningSignal::new(done_tx, Arc::new(Semaphore::new(1))));
    insert_opening(&pool, key.clone(), "opening", scope.clone(), signal.clone());

    let closing_pool = pool.clone();
    let mut close_all = tokio::spawn(async move {
        closing_pool
            .close_all_until(Instant::now() + Duration::from_secs(60))
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut close_all)
            .await
            .is_err(),
        "shutdown must not finish while an opening slot is unresolved"
    );

    let runtime = Arc::new(StreamableHttpRuntime::new(effective).unwrap());
    {
        let mut registry = pool.lock_registry();
        registry.finish_test_opening_with_open(
            key.clone(),
            RuntimeEntry {
                server: "opening".to_string(),
                isolation_scope: scope,
                handle: RuntimeHandle::StreamableHttp(runtime),
                last_used: Instant::now(),
            },
        );
    }
    pool.tick_capacity();
    signal.done_tx.send(true).unwrap();

    tokio::time::timeout(Duration::from_secs(1), close_all)
        .await
        .expect("shutdown should continue after the opener publishes its runtime")
        .expect("close task should not panic");
    assert_eq!(pool.state_for_key(&key), None);
}

#[tokio::test]
async fn shutdown_wakes_capacity_waiter_without_reopening_runtime() {
    let pool = Arc::new(RuntimePool::new(60, 1));
    let scope = IsolationScope::workspace("repo");
    let existing_effective = http_effective("existing", "http://127.0.0.1:1/mcp".to_string());
    let existing_key = existing_effective.runtime_key(&scope);
    let existing_runtime =
        Arc::new(StreamableHttpRuntime::new(existing_effective.clone()).unwrap());
    let active = existing_runtime.test_active_guard();
    pool.lock_registry().insert_test_slot(
        existing_key.clone(),
        RuntimeSlot::Open(RuntimeEntry {
            server: "existing".to_string(),
            isolation_scope: scope.clone(),
            handle: RuntimeHandle::StreamableHttp(existing_runtime.clone()),
            last_used: Instant::now(),
        }),
    );

    let new_effective = http_effective("new", "http://127.0.0.1:2/mcp".to_string());
    let new_key = new_effective.runtime_key(&scope);
    let mut opening = Box::pin(pool.get_or_open(
        new_key.clone(),
        scope,
        new_effective,
        test_deadline(),
        ErrorCode::CallTimeout,
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut opening)
            .await
            .is_err(),
        "opening should wait while the only runtime is busy"
    );

    pool.begin_shutdown();
    let error = tokio::time::timeout(Duration::from_secs(1), &mut opening)
        .await
        .expect("shutdown should wake the capacity waiter")
        .expect_err("shutdown must reject a replacement runtime");

    assert_eq!(error.code, ErrorCode::RuntimeBusy);
    assert_eq!(pool.state_for_key(&new_key), None);
    assert_eq!(pool.state_for_key(&existing_key).as_deref(), Some("open"));

    drop(active);
    pool.close_all_until(Instant::now() + Duration::from_secs(60))
        .await;
    assert_eq!(pool.state_for_key(&existing_key), None);
}

#[tokio::test]
async fn waits_for_existing_close_before_evicting_idle_runtime() {
    let pool = Arc::new(RuntimePool::new(60, 2));
    let scope = IsolationScope::workspace("repo");
    let existing_effective = http_effective("existing", "http://127.0.0.1:1/mcp".to_string());
    let existing_key = existing_effective.runtime_key(&scope);
    let existing_handle = http_handle("existing", "http://127.0.0.1:1/mcp");
    pool.lock_registry().insert_test_slot(
        existing_key.clone(),
        RuntimeSlot::Open(RuntimeEntry {
            server: "existing".to_string(),
            isolation_scope: scope.clone(),
            handle: existing_handle,
            last_used: Instant::now(),
        }),
    );

    let closing_guard = {
        let mut registry = pool.lock_registry();
        let (id, _) = registry.begin_close(
            RuntimeKey::new("already-closing"),
            RuntimeEntry {
                server: "already-closing".to_string(),
                isolation_scope: scope.clone(),
                handle: http_handle("already-closing", "http://127.0.0.1:3/mcp"),
                last_used: Instant::now(),
            },
            RuntimeCloseReason::Shutdown,
        );
        pool.recorded_close_guard(id)
    };
    let new_effective = http_effective("new", "http://127.0.0.1:2/mcp".to_string());
    let new_key = new_effective.runtime_key(&scope);
    let mut open = Box::pin(pool.get_or_open(
        new_key.clone(),
        scope,
        new_effective,
        test_deadline(),
        ErrorCode::CallTimeout,
    ));

    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut open)
            .await
            .is_err(),
        "opening should wait for the runtime that is already closing"
    );
    assert_eq!(pool.lock_registry().closing_count(), 1);
    assert_eq!(pool.state_for_key(&existing_key).as_deref(), Some("open"));

    drop(closing_guard);
    tokio::time::timeout(Duration::from_secs(1), &mut open)
        .await
        .expect("opening should proceed once the existing close completes")
        .expect("new runtime should open");
    assert_eq!(pool.state_for_key(&existing_key).as_deref(), Some("open"));
    assert_eq!(pool.state_for_key(&new_key).as_deref(), Some("open"));
}

#[tokio::test]
async fn poisoned_active_runtime_retires_instead_of_closing_immediately() {
    let pool = RuntimePool::new(60, 1);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let runtime = std::sync::Arc::new(StreamableHttpRuntime::new(effective.clone()).unwrap());
    let _active = runtime.test_active_guard();
    runtime.test_poison();
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope.clone(),
                handle: RuntimeHandle::StreamableHttp(runtime.clone()),
                last_used: Instant::now(),
            }),
        );
    }

    let error = pool
        .get_or_open(
            key.clone(),
            scope,
            effective,
            Instant::now() + Duration::from_millis(50),
            ErrorCode::CallTimeout,
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ErrorCode::CallTimeout);
    assert_eq!(pool.state_for_key(&key).as_deref(), Some("retiring"));
    let summaries = pool.summaries();
    assert!(summaries.iter().any(|summary| {
        summary.state == "retiring" && summary.reason.as_deref() == Some("non_reusable_failure")
    }));
}

#[tokio::test]
async fn stale_after_use_does_not_mutate_reopened_runtime_for_same_key() {
    let pool = RuntimePool::new(60, 2);
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let key = effective.runtime_key(&scope);
    let old_runtime = std::sync::Arc::new(StreamableHttpRuntime::new(effective.clone()).unwrap());
    let _active = old_runtime.test_active_guard();
    old_runtime.test_poison();
    let old_handle = RuntimeHandle::StreamableHttp(old_runtime.clone());
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope.clone(),
                handle: old_handle.clone(),
                last_used: Instant::now(),
            }),
        );
    }

    let fresh_handle = pool
        .get_or_open(
            key.clone(),
            scope,
            effective,
            test_deadline(),
            ErrorCode::CallTimeout,
        )
        .await
        .unwrap();
    assert!(!fresh_handle.same_instance(&old_handle));

    let old_result: Result<(), RuntimeFailure> = Err(RuntimeFailure::transport(
        ErrorCode::TransportUnknown,
        "old runtime failed after replacement",
    ));
    pool.after_use(&key, &old_handle, &old_result, false);

    let runtimes = pool.lock_registry();
    match runtimes.slot(&key) {
        Some(RuntimeSlot::Open(entry)) => {
            assert!(entry.handle.same_instance(&fresh_handle));
        }
        other => panic!("fresh runtime must remain open, got {other:?}"),
    }
}

#[tokio::test]
async fn idle_sweep_closes_expired_idle_runtime() {
    let pool = RuntimePool::new(1, 4);
    let key = RuntimeKey::new("idle-http-key");
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: IsolationScope::workspace("repo"),
                handle: http_handle("http", "http://127.0.0.1:1/mcp"),
                last_used: Instant::now().checked_sub(Duration::from_secs(5)).unwrap(),
            }),
        );
    }

    pool.sweep_idle().await;

    assert!(!pool.lock_registry().contains_slot(&key));
    assert_eq!(pool.state_for_key(&key), None);
}

#[tokio::test]
async fn aborted_metadata_use_does_not_record_backoff() {
    let pool = Arc::new(RuntimePool::new(60, 4));
    let (url, request_seen) = spawn_hanging_http_server().await;
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", url);
    let key = effective.runtime_key(&scope);
    let task_pool = pool.clone();
    let task =
        tokio::spawn(async move { task_pool.list_tools(effective, scope, test_limits()).await });
    tokio::time::timeout(Duration::from_secs(1), request_seen)
        .await
        .expect("hanging server should receive initialize request")
        .expect("hanging server should notify request receipt");

    task.abort();
    let _ = task.await;

    assert_ne!(pool.state_for_key(&key).as_deref(), Some("backoff"));
    assert!(
        !pool.lock_registry().contains_slot(&key),
        "aborted metadata use must not leave the runtime in the active pool"
    );
}

#[tokio::test]
async fn aborted_call_ticket_acquisition_removes_runtime_from_active_key() {
    let pool = Arc::new(RuntimePool::new(60, 4));
    let (url, request_seen) = spawn_hanging_http_server().await;
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", url);
    let key = effective.runtime_key(&scope);
    let task_pool = pool.clone();
    let task = tokio::spawn(async move {
        task_pool
            .acquire_call_ticket("s1", test_limits(), effective, scope)
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), request_seen)
        .await
        .expect("hanging server should receive initialize request")
        .expect("hanging server should notify request receipt");

    task.abort();
    let _ = task.await;

    assert!(
        !pool.lock_registry().contains_slot(&key),
        "aborted call ticket acquisition must not leave the runtime in the active pool"
    );
}

#[tokio::test]
async fn call_ticket_initialize_timeout_records_backoff_before_call_is_sent() {
    let pool = RuntimePool::new(60, 4);
    let (url, _request_seen) = spawn_hanging_http_server().await;
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", url);
    let key = effective.runtime_key(&scope);

    let error = match pool
        .acquire_call_ticket("s1", test_limits(), effective, scope)
        .await
    {
        Ok(_) => panic!("call ticket unexpectedly acquired before initialize completed"),
        Err(error) => error,
    };

    assert_eq!(error.code, ErrorCode::InitializeTimeout);
    assert_eq!(pool.state_for_key(&key).as_deref(), Some("backoff"));
}

#[tokio::test]
async fn call_ticket_initialize_uses_initialize_timeout_not_call_timeout() {
    let pool = RuntimePool::new(60, 4);
    let (url, _request_seen) = spawn_hanging_http_server().await;
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", url);
    let key = effective.runtime_key(&scope);
    let mut limits = test_limits();
    limits.initialize_timeout = Duration::from_millis(50);
    limits.call_timeout = Duration::from_secs(2);

    let error = match tokio::time::timeout(
        Duration::from_millis(500),
        pool.acquire_call_ticket("s1", limits, effective, scope),
    )
    .await
    .expect("initialize-before-call must not wait for the full call timeout")
    {
        Ok(_) => panic!("call ticket unexpectedly acquired before initialize completed"),
        Err(error) => error,
    };

    assert_eq!(error.code, ErrorCode::InitializeTimeout);
    assert_eq!(pool.state_for_key(&key).as_deref(), Some("backoff"));
}

#[tokio::test]
async fn connection_isolation_scopes_use_distinct_runtime_keys() {
    let pool = RuntimePool::new(60, 4);
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let first_scope = IsolationScope::connection(&ConnectionId::new("c1"), "repo");
    let second_scope = IsolationScope::connection(&ConnectionId::new("c2"), "repo");
    let first_key = effective.runtime_key(&first_scope);
    let second_key = effective.runtime_key(&second_scope);
    let first_handle = initialized_http_handle("http", "http://127.0.0.1:1/mcp").await;
    let second_handle = initialized_http_handle("http", "http://127.0.0.1:1/mcp").await;
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            first_key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: first_scope.clone(),
                handle: first_handle,
                last_used: Instant::now(),
            }),
        );
        runtimes.insert_test_slot(
            second_key.clone(),
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: second_scope.clone(),
                handle: second_handle,
                last_used: Instant::now(),
            }),
        );
    }

    let first_ticket = pool
        .acquire_call_ticket("s1", test_limits(), effective.clone(), first_scope)
        .await
        .unwrap();
    let second_ticket = pool
        .acquire_call_ticket("s2", test_limits(), effective, second_scope)
        .await
        .unwrap();

    assert_ne!(first_key, second_key);
    let runtimes = pool.lock_registry();
    assert!(runtimes.contains_slot(&first_key));
    assert!(runtimes.contains_slot(&second_key));
    drop(runtimes);
    drop(first_ticket);
    drop(second_ticket);
}

#[tokio::test]
async fn connection_isolation_scopes_survive_concurrent_admission() {
    let pool = std::sync::Arc::new(RuntimePool::new(60, 16));
    let effective = http_effective("http", "http://127.0.0.1:1/mcp".to_string());
    let mut seeded = Vec::new();
    for index in 0..8 {
        let connection_id = ConnectionId::new(format!("c{index}"));
        let scope = IsolationScope::connection(&connection_id, "repo");
        let key = effective.runtime_key(&scope);
        let handle = initialized_http_handle("http", "http://127.0.0.1:1/mcp").await;
        seeded.push((key, scope, handle));
    }
    {
        let mut runtimes = pool.lock_registry();
        for (key, scope, handle) in &seeded {
            runtimes.insert_test_slot(
                key.clone(),
                RuntimeSlot::Open(RuntimeEntry {
                    server: "http".to_string(),
                    isolation_scope: scope.clone(),
                    handle: handle.clone(),
                    last_used: Instant::now(),
                }),
            );
        }
    }

    let mut tasks = Vec::new();
    for index in 0..8 {
        let pool = pool.clone();
        let effective = effective.clone();
        tasks.push(tokio::spawn(async move {
            let connection_id = ConnectionId::new(format!("c{index}"));
            let scope = IsolationScope::connection(&connection_id, "repo");
            let key = effective.runtime_key(&scope);
            let ticket = pool
                .acquire_call_ticket(&format!("s{index}"), test_limits(), effective, scope)
                .await
                .unwrap();
            assert_eq!(&ticket.key, &key);
            key
        }));
    }

    let mut keys = BTreeSet::new();
    for task in tasks {
        keys.insert(task.await.unwrap());
    }

    assert_eq!(keys.len(), 8);
    let runtimes = pool.lock_registry();
    for key in keys {
        assert!(runtimes.contains_slot(&key));
    }
}

#[tokio::test]
async fn failed_runtime_open_records_backoff() {
    let effective = missing_stdio_effective();
    let scope = IsolationScope::workspace("no_workspace");
    let pool = RuntimePool::new(60, 4);

    let first = pool
        .list_tools(effective.clone(), scope.clone(), test_limits())
        .await
        .unwrap_err();
    assert_eq!(first.code, ErrorCode::SpawnFailed);

    let summaries = pool.summaries();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].server, "stdio");
    assert_eq!(summaries[0].state, "backoff");

    let second = pool
        .list_tools(effective, scope, test_limits())
        .await
        .unwrap_err();
    assert_eq!(second.code, ErrorCode::SpawnFailed);
}

#[tokio::test]
async fn close_all_waits_for_registered_close_until_delete_releases() {
    let pool = Arc::new(RuntimePool::new(60, 1));
    let (url, request_seen, release_response) = spawn_blocking_delete_server().await;
    let scope = IsolationScope::workspace("repo");
    let old_effective = http_effective("http", url.clone());
    let old_key = old_effective.runtime_key(&scope);
    let old_runtime = Arc::new(StreamableHttpRuntime::new(old_effective).unwrap());
    old_runtime.test_mark_initialized().await;
    old_runtime.test_set_session_id("session-1").await;
    {
        let mut runtimes = pool.lock_registry();
        runtimes.insert_test_slot(
            old_key,
            RuntimeSlot::Open(RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope.clone(),
                handle: RuntimeHandle::StreamableHttp(old_runtime),
                last_used: Instant::now(),
            }),
        );
    }

    let mut new_effective = http_effective("http", url);
    new_effective.config_hash = "cfg2".to_string();
    let new_key = new_effective.runtime_key(&scope);
    let error = pool
        .get_or_open(
            new_key,
            scope,
            new_effective,
            Instant::now() + Duration::from_millis(100),
            ErrorCode::CallTimeout,
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ErrorCode::CallTimeout);
    let request_line = tokio::time::timeout(Duration::from_secs(1), request_seen)
        .await
        .expect("replacement close should send a DELETE request")
        .expect("DELETE request notification should arrive");
    assert_eq!(request_line, "DELETE /mcp HTTP/1.1");
    assert_eq!(pool.lock_registry().closing_count(), 1);

    let mut close_all = Box::pin(pool.close_all_until(Instant::now() + Duration::from_secs(60)));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut close_all)
            .await
            .is_err(),
        "shutdown must wait while DELETE is held"
    );

    release_response
        .send(())
        .expect("test server should still be holding the DELETE response");
    tokio::time::timeout(Duration::from_secs(1), close_all)
        .await
        .expect("registered close should finish after DELETE response release");
    assert_eq!(pool.lock_registry().closing_count(), 0);
}

#[tokio::test]
async fn shutdown_cleanup_aborts_hanging_registered_close() {
    let pool = Arc::new(RuntimePool::new(60, 1));
    let (url, request_seen) = spawn_hanging_delete_server().await;
    let scope = IsolationScope::workspace("repo");
    let effective = http_effective("http", url);
    let runtime = Arc::new(StreamableHttpRuntime::new(effective).unwrap());
    runtime.test_mark_initialized().await;
    runtime.test_set_session_id("session-1").await;
    let (id, handle) = {
        let mut registry = pool.lock_registry();
        registry.begin_close(
            RuntimeKey::new("hanging-close"),
            RuntimeEntry {
                server: "http".to_string(),
                isolation_scope: scope,
                handle: RuntimeHandle::StreamableHttp(runtime),
                last_used: Instant::now(),
            },
            RuntimeCloseReason::Shutdown,
        )
    };
    pool.spawn_registered_close(id, handle);

    tokio::time::timeout(Duration::from_secs(1), request_seen)
        .await
        .expect("hanging DELETE server should receive the close request")
        .expect("hanging DELETE server should notify request receipt");
    let clean = pool
        .finish_shutdown_cleanup_until(Instant::now() + Duration::from_millis(50))
        .await;

    assert!(!clean, "aborting a close after the deadline is unclean");
    assert_eq!(pool.lock_registry().closing_count(), 0);
    assert!(pool.close_tasks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn closing_waiter_stays_pending_until_last_guard_drops() {
    let pool = RuntimePool::new(60, 4);
    let (first, second) = {
        let mut registry = pool.lock_registry();
        let (first_id, _) = registry.begin_close(
            RuntimeKey::new("closing-one"),
            RuntimeEntry {
                server: "closing-one".to_string(),
                isolation_scope: IsolationScope::workspace("repo"),
                handle: http_handle("closing-one", "http://127.0.0.1:1/mcp"),
                last_used: Instant::now(),
            },
            RuntimeCloseReason::Shutdown,
        );
        let (second_id, _) = registry.begin_close(
            RuntimeKey::new("closing-two"),
            RuntimeEntry {
                server: "closing-two".to_string(),
                isolation_scope: IsolationScope::workspace("repo"),
                handle: http_handle("closing-two", "http://127.0.0.1:2/mcp"),
                last_used: Instant::now(),
            },
            RuntimeCloseReason::Shutdown,
        );
        (
            pool.recorded_close_guard(first_id),
            pool.recorded_close_guard(second_id),
        )
    };
    let mut waiter =
        Box::pin(pool.wait_for_closing_until(Instant::now() + Duration::from_secs(60)));

    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut waiter)
            .await
            .is_err(),
        "waiter must observe both active close guards"
    );
    drop(first);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut waiter)
            .await
            .is_err(),
        "waiter must remain pending while one close guard remains"
    );
    drop(second);
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter should finish after the final close guard drops");
}

async fn spawn_blocking_delete_server() -> (String, oneshot::Receiver<String>, oneshot::Sender<()>)
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (request_seen_tx, request_seen_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut reader = BufReader::new(stream);
            let mut request_line = Vec::new();
            let _ = reader.read_until(b'\n', &mut request_line).await;
            let request_line = String::from_utf8_lossy(&request_line)
                .trim_end_matches(&['\r', '\n'][..])
                .to_string();
            let _ = request_seen_tx.send(request_line);
            let _ = release_rx.await;
            let _ = reader
                .get_mut()
                .write_all(
                    b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
        }
    });
    (format!("http://{addr}/mcp"), request_seen_rx, release_tx)
}

async fn spawn_hanging_delete_server() -> (String, oneshot::Receiver<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (request_seen_tx, request_seen_rx) = oneshot::channel();
    tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buffer = [0u8; 1024];
            let _ = stream.read(&mut buffer).await;
            let _ = request_seen_tx.send(());
            std::future::pending::<()>().await;
        }
    });
    (format!("http://{addr}/mcp"), request_seen_rx)
}

async fn spawn_hanging_http_server() -> (String, oneshot::Receiver<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (request_seen_tx, request_seen_rx) = oneshot::channel();
    tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buffer = [0u8; 1024];
            let _ = stream.read(&mut buffer).await;
            let _ = request_seen_tx.send(());
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    });
    (format!("http://{addr}/mcp"), request_seen_rx)
}

fn test_deadline() -> Instant {
    Instant::now() + Duration::from_secs(2)
}

fn test_limits() -> RuntimeLimits {
    RuntimeLimits {
        inline_response_limit: 64 * 1024,
        metadata_response_limit: 64 * 1024,
        single_raw_schema_limit: DEFAULT_SINGLE_RAW_SCHEMA_LIMIT,
        initialize_timeout: Duration::from_secs(2),
        call_timeout: Duration::from_secs(2),
    }
}

fn http_handle(server_id: &str, url: &str) -> RuntimeHandle {
    RuntimeHandle::StreamableHttp(std::sync::Arc::new(
        StreamableHttpRuntime::new(http_effective(server_id, url.to_string())).unwrap(),
    ))
}

async fn initialized_http_handle(server_id: &str, url: &str) -> RuntimeHandle {
    let runtime = std::sync::Arc::new(
        StreamableHttpRuntime::new(http_effective(server_id, url.to_string())).unwrap(),
    );
    runtime.test_mark_initialized().await;
    RuntimeHandle::StreamableHttp(runtime)
}

fn http_effective(server_id: &str, url: String) -> EffectiveServerConfig {
    EffectiveServerConfig {
        id: ServerId::new(server_id).unwrap(),
        transport: TransportKind::StreamableHttp,
        command_path: None,
        command_identity: None::<ExecutableIdentity>,
        args: Vec::new(),
        env: BTreeMap::new(),
        process_cwd: PathBuf::from("/"),
        workspace_root: None,
        url: Some(url),
        headers: BTreeMap::new(),
        config_hash: "cfg".to_string(),
        process_context_hash: "ctx".to_string(),
        source_path: PathBuf::from("test"),
    }
}

fn missing_stdio_effective() -> EffectiveServerConfig {
    EffectiveServerConfig {
        id: ServerId::new("stdio").unwrap(),
        transport: TransportKind::Stdio,
        command_path: Some(PathBuf::from("/definitely/missing/mcphub-test-tool")),
        command_identity: None::<ExecutableIdentity>,
        args: Vec::new(),
        env: BTreeMap::new(),
        process_cwd: PathBuf::from("/"),
        workspace_root: None,
        url: None,
        headers: BTreeMap::new(),
        config_hash: "cfg".to_string(),
        process_context_hash: "ctx".to_string(),
        source_path: PathBuf::from("test"),
    }
}

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::{Mutex as TokioMutex, oneshot};
use tokio::task::AbortHandle;

use super::{
    ServeState, handler::handle_request, json_rpc_error, preprocess_request_state,
    response_writer::ResponseSink,
};
use crate::domain::{ErrorCategory, ErrorCode, McpHubError};

const ADAPTER_MAX_PENDING_REQUESTS: usize = 64;

pub(super) type RequestTasks = Arc<TokioMutex<HashMap<String, AbortHandle>>>;

pub(super) fn new_request_tasks() -> RequestTasks {
    Arc::new(TokioMutex::new(HashMap::new()))
}

pub(super) async fn spawn_request_task(
    state: Arc<TokioMutex<ServeState>>,
    request_tasks: RequestTasks,
    responses: ResponseSink,
    id_value: Value,
    method: String,
    message: Value,
) {
    let Some(request_key) = request_id_key(&id_value) else {
        let response = json_rpc_error(
            &Value::Null,
            -32600,
            "JSON-RPC request id must be a string, number, or null",
        );
        let _ = responses.send(response).await;
        return;
    };
    let task_id = id_value.clone();
    let error_id = id_value.clone();
    let task_responses = responses.clone();
    let task_state = state.clone();
    let preprocess_method = method.clone();
    let preprocess_message = message.clone();
    let (start_tx, start_rx) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let _ = start_rx.await;
        let response = match handle_request(task_state, &task_id, &method, &message).await {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": task_id, "result": result }),
            Err(error) => json_rpc_error(&task_id, json_rpc_error_code(&error), &error.message),
        };
        let _ = task_responses.send(response).await;
    });

    let abort_handle = task.abort_handle();
    let mut tasks = request_tasks.lock().await;
    if tasks.contains_key(&request_key) {
        drop(tasks);
        task.abort();
        let response = json_rpc_error(&error_id, -32600, "duplicate JSON-RPC request id");
        let _ = responses.send(response).await;
        return;
    }
    if tasks.len() >= ADAPTER_MAX_PENDING_REQUESTS {
        drop(tasks);
        task.abort();
        let response = json_rpc_error(&error_id, -32000, "adapter pending request limit reached");
        let _ = responses.send(response).await;
        return;
    }
    tasks.insert(request_key.clone(), abort_handle);
    drop(tasks);
    let cleanup_tasks = request_tasks.clone();
    tokio::spawn(async move {
        let _ = task.await;
        cleanup_tasks.lock().await.remove(&request_key);
    });

    preprocess_request_state(state, &preprocess_method, &preprocess_message).await;
    let _ = start_tx.send(());
}

pub(super) async fn cancel_request_task(request_tasks: RequestTasks, message: &Value) {
    let Some(request_key) = message
        .get("params")
        .and_then(|params| params.get("requestId"))
        .and_then(request_id_key)
    else {
        return;
    };

    let tasks = request_tasks.lock().await;
    if let Some(task) = tasks.get(&request_key) {
        task.abort();
    }
}

pub(super) async fn abort_request_tasks(request_tasks: &RequestTasks) {
    let tasks: Vec<_> = request_tasks
        .lock()
        .await
        .drain()
        .map(|(_, task)| task)
        .collect();
    for task in tasks {
        task.abort();
    }
}

fn json_rpc_error_code(error: &McpHubError) -> i64 {
    match (error.category, error.code) {
        (ErrorCategory::FacadeArgument, ErrorCode::UnknownOp) => -32601,
        (
            ErrorCategory::FacadeArgument,
            ErrorCode::InvalidArgsType | ErrorCode::MissingRequiredField,
        ) => -32602,
        _ => -32603,
    }
}

pub(super) fn request_id_key(id: &Value) -> Option<String> {
    match id {
        Value::String(value) => Some(format!("s:{value}")),
        Value::Number(value) => Some(format!("n:{value}")),
        Value::Null => Some("null".to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancellation_aborts_task_without_removing_registry_entry() {
        let request_tasks = new_request_tasks();
        let task = tokio::spawn(async {
            std::future::pending::<()>().await;
        });
        request_tasks
            .lock()
            .await
            .insert("n:1".to_string(), task.abort_handle());

        cancel_request_task(
            request_tasks.clone(),
            &json!({ "params": { "requestId": 1 } }),
        )
        .await;

        assert!(request_tasks.lock().await.contains_key("n:1"));
        assert!(task.await.unwrap_err().is_cancelled());
    }
}

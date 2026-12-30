use serde_json::{Value, json};

use super::OperationContext;
use super::selection::configured_server;
use super::validation::{guard_expected_schema, required_field, validate_args_against_schema};
use crate::config::{EffectiveServerResolution, resolve_effective_server};
use crate::core::{OperationResult, SessionUpdate};
use crate::domain::{ErrorCode, McpHubError, McpOpRequest, RefreshMode};
use crate::metadata::get_or_refresh_metadata;

pub(super) struct PreparedCall {
    server_id: String,
    tool: String,
    args: Value,
    ticket: crate::runtime::RuntimeCallTicket,
    session_update: SessionUpdate,
}

pub(super) async fn call(
    operation: &OperationContext,
    request: McpOpRequest,
) -> Result<OperationResult, McpHubError> {
    let prepared = prepare_call(operation, request).await?;
    execute_prepared_call(&operation.services, prepared).await
}

async fn prepare_call(
    operation: &OperationContext,
    request: McpOpRequest,
) -> Result<PreparedCall, McpHubError> {
    let server_id = required_field(&request, "server")?;
    let tool = required_field(&request, "tool")?;
    let args @ Value::Object(_) = request.args.clone().unwrap_or_else(|| json!({})) else {
        return Err(McpHubError::facade_argument(
            ErrorCode::InvalidArgsType,
            "call args must be a JSON object",
        ));
    };

    let server = configured_server(&operation.config, server_id)?;
    let resolution =
        resolve_effective_server(server, &operation.snapshot.options, &operation.workspace)?;
    let effective = match resolution {
        EffectiveServerResolution::Usable(effective) => *effective,
        EffectiveServerResolution::Rejected(rejection) => return Err(rejection.into_error()),
    };
    let metadata = get_or_refresh_metadata(
        operation.services.metadata.clone(),
        operation.services.runtimes.clone(),
        &effective,
        &operation.workspace,
        &operation.scope,
        operation.limits,
        RefreshMode::Auto,
    )
    .await?;
    guard_expected_schema(
        server_id,
        tool,
        &metadata,
        request.expected_schema_hash.as_deref(),
    )?;
    validate_args_against_schema(server_id, tool, &metadata, &args)?;

    let ticket = operation
        .services
        .runtimes
        .acquire_call_ticket(
            operation.snapshot.id.as_str(),
            operation.limits,
            effective,
            operation.scope.clone(),
        )
        .await
        .map_err(|err| err.with_server(server_id).into_mcp_error("call"))?;
    Ok(PreparedCall {
        server_id: server_id.to_string(),
        tool: tool.to_string(),
        args,
        ticket,
        session_update: operation.session_update.clone(),
    })
}

async fn execute_prepared_call(
    services: &super::OperationServices,
    prepared: PreparedCall,
) -> Result<OperationResult, McpHubError> {
    let server_id = prepared.server_id;
    let result = services
        .runtimes
        .call_tool_with_ticket(prepared.ticket, &prepared.tool, prepared.args)
        .await
        .map_err(|err| err.with_server(server_id.as_str()).into_mcp_error("call"))?;
    let mut session_update = prepared.session_update;
    session_update.last_used_servers = vec![server_id];
    Ok(OperationResult {
        value: result,
        session_update,
    })
}

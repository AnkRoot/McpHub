use std::collections::BTreeMap;
use std::path::Path;

use serde_json::{Map, Value};

use crate::domain::{DIAGNOSTIC_CODE_UNSUPPORTED_FIELD, Diagnostic, ErrorCode};

const SUPPORTED_SERVER_FIELDS: &[&str] = &[
    "command",
    "args",
    "env",
    "cwd",
    "url",
    "headers",
    "disabled",
    "transport",
];

pub(super) fn reject_unsupported_fields(
    server_id: &str,
    source_path: &Path,
    object: &Map<String, Value>,
    diagnostics: &mut Vec<Diagnostic>,
) -> bool {
    let mut rejected = false;
    for key in object.keys() {
        if !SUPPORTED_SERVER_FIELDS.contains(&key.as_str()) {
            rejected = true;
            diagnostics.push(
                Diagnostic::config_invalid(
                    DIAGNOSTIC_CODE_UNSUPPORTED_FIELD,
                    format!("field `{key}` for server `{server_id}` is not supported"),
                )
                .server(server_id)
                .path(source_path.to_string_lossy()),
            );
        }
    }
    rejected
}

pub(super) fn optional_string(
    object: &Map<String, Value>,
    key: &str,
    server_id: &str,
    source_path: &Path,
    diagnostics: &mut Vec<Diagnostic>,
    server_invalid: &mut bool,
) -> Option<String> {
    match object.get(key) {
        None => None,
        Some(Value::String(value)) => Some(value.clone()),
        Some(_) => {
            *server_invalid = true;
            diagnostics.push(
                Diagnostic::config_invalid(
                    ErrorCode::InvalidConfigShape.as_str(),
                    format!("field `{key}` for server `{server_id}` must be a string"),
                )
                .server(server_id)
                .path(source_path.to_string_lossy()),
            );
            None
        }
    }
}

pub(super) fn string_array(
    object: &Map<String, Value>,
    key: &str,
    server_id: &str,
    source_path: &Path,
    diagnostics: &mut Vec<Diagnostic>,
    server_invalid: &mut bool,
) -> Option<Vec<String>> {
    match object.get(key) {
        None => None,
        Some(Value::Array(values)) => {
            let mut out = Vec::new();
            for value in values {
                if let Some(text) = value.as_str() {
                    out.push(text.to_string());
                } else {
                    *server_invalid = true;
                    diagnostics.push(
                        Diagnostic::config_invalid(
                            ErrorCode::InvalidConfigShape.as_str(),
                            format!(
                                "field `{key}` for server `{server_id}` must be a string array"
                            ),
                        )
                        .server(server_id)
                        .path(source_path.to_string_lossy()),
                    );
                    return None;
                }
            }
            Some(out)
        }
        Some(_) => {
            *server_invalid = true;
            diagnostics.push(
                Diagnostic::config_invalid(
                    ErrorCode::InvalidConfigShape.as_str(),
                    format!("field `{key}` for server `{server_id}` must be a string array"),
                )
                .server(server_id)
                .path(source_path.to_string_lossy()),
            );
            None
        }
    }
}

pub(super) fn string_map(
    object: &Map<String, Value>,
    key: &str,
    server_id: &str,
    source_path: &Path,
    diagnostics: &mut Vec<Diagnostic>,
    server_invalid: &mut bool,
) -> Option<BTreeMap<String, String>> {
    match object.get(key) {
        None => None,
        Some(Value::Object(values)) => {
            let mut out = BTreeMap::new();
            for (map_key, value) in values {
                if let Some(text) = value.as_str() {
                    out.insert(map_key.clone(), text.to_string());
                } else {
                    *server_invalid = true;
                    diagnostics.push(
                        Diagnostic::config_invalid(
                            ErrorCode::InvalidConfigShape.as_str(),
                            format!("field `{key}` for server `{server_id}` must be a string map"),
                        )
                        .server(server_id)
                        .path(source_path.to_string_lossy()),
                    );
                    return None;
                }
            }
            Some(out)
        }
        Some(_) => {
            *server_invalid = true;
            diagnostics.push(
                Diagnostic::config_invalid(
                    ErrorCode::InvalidConfigShape.as_str(),
                    format!("field `{key}` for server `{server_id}` must be a string map"),
                )
                .server(server_id)
                .path(source_path.to_string_lossy()),
            );
            None
        }
    }
}

pub(super) fn optional_transport(
    object: &Map<String, Value>,
    server_id: &str,
    source_path: &Path,
    diagnostics: &mut Vec<Diagnostic>,
    server_invalid: &mut bool,
) -> Option<String> {
    match object.get("transport") {
        None => None,
        Some(Value::String(value)) => Some(value.clone()),
        Some(_) => {
            *server_invalid = true;
            diagnostics.push(
                Diagnostic::config_invalid(
                    ErrorCode::InvalidConfigShape.as_str(),
                    format!(
                        "field `transport` for server `{server_id}` must be a string transport selector"
                    ),
                )
                .server(server_id)
                .path(source_path.to_string_lossy()),
            );
            None
        }
    }
}

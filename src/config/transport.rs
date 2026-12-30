use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportKind {
    Stdio,
    StreamableHttp,
}

impl TransportKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stdio => "stdio",
            Self::StreamableHttp => "streamable-http",
        }
    }
}

pub(super) fn decide_transport(
    command: Option<&str>,
    url: Option<&str>,
    transport: Option<&str>,
) -> Result<TransportKind, (&'static str, String)> {
    if let Some(transport) = transport
        && !matches!(transport, "stdio" | "streamable-http")
    {
        return Err(match transport {
            "sse" => (
                "unsupported_transport",
                "SSE transport is not supported".to_string(),
            ),
            other => (
                "unsupported_transport",
                format!("unsupported transport `{other}`"),
            ),
        });
    }

    if command.is_some() && url.is_some() {
        return Err((
            "transport_conflict",
            "server cannot define both command and url".to_string(),
        ));
    }
    if command.is_none() && url.is_none() {
        return Err((
            "transport_conflict",
            "server must define command or url".to_string(),
        ));
    }

    match (command.is_some(), url.is_some(), transport) {
        (true, false, None | Some("stdio")) => Ok(TransportKind::Stdio),
        (true, false, Some("streamable-http")) => Err((
            "transport_conflict",
            "command server cannot use streamable-http transport".to_string(),
        )),
        (false, true, None | Some("streamable-http")) => Ok(TransportKind::StreamableHttp),
        (false, true, Some("stdio")) => Err((
            "transport_conflict",
            "url server cannot use stdio transport".to_string(),
        )),
        _ => Err((
            "transport_conflict",
            "invalid transport configuration".to_string(),
        )),
    }
}

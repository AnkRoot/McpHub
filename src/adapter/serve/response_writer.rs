use std::{error::Error, fmt};

use serde_json::Value;
use tokio::sync::mpsc;

use crate::adapter::mcp_stdio::{FramedMessage, McpReadError, McpStdioFraming};

/// Central outbound response binding for downstream stdio.
///
/// Request/session handlers should accept a `ResponseSink` and send JSON-RPC values through it.
/// They must not construct `FramedMessage` or choose `McpStdioFraming` directly; the serve read
/// loop binds the sink from the inbound frame or read error before dispatching to those handlers.
#[derive(Clone)]
pub(super) struct ResponseWriter {
    tx: mpsc::Sender<FramedMessage>,
}

impl ResponseWriter {
    pub(super) fn new(tx: mpsc::Sender<FramedMessage>) -> Self {
        Self { tx }
    }

    pub(super) fn for_inbound(&self, inbound: &FramedMessage) -> ResponseSink {
        self.bind(inbound.framing)
    }

    pub(super) fn for_read_error(&self, error: &McpReadError) -> ResponseSink {
        self.bind(error.framing)
    }

    #[cfg(test)]
    pub(super) fn for_framing_for_tests(&self, framing: McpStdioFraming) -> ResponseSink {
        self.bind(framing)
    }

    fn bind(&self, framing: McpStdioFraming) -> ResponseSink {
        ResponseSink {
            tx: self.tx.clone(),
            framing,
        }
    }
}

#[derive(Clone)]
pub(super) struct ResponseSink {
    tx: mpsc::Sender<FramedMessage>,
    framing: McpStdioFraming,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ResponseSendError;

impl fmt::Display for ResponseSendError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("downstream response writer is closed")
    }
}

impl Error for ResponseSendError {}

impl ResponseSink {
    /// Enqueue one JSON-RPC value using this sink's bound framing.
    ///
    /// This applies bounded-channel backpressure by awaiting queue capacity. Failure means the
    /// writer side has closed; a full queue is not silently dropped.
    pub(super) async fn send(&self, value: Value) -> Result<(), ResponseSendError> {
        self.tx
            .send(FramedMessage::new(value, self.framing))
            .await
            .map_err(|_| ResponseSendError)
    }
}

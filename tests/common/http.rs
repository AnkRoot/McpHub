#![allow(dead_code)]

use std::collections::BTreeMap;

use mcphub::domain::MCP_PROTOCOL_VERSION;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::{Duration, sleep};

#[derive(Clone, Copy, Debug)]
pub enum ResponseMode {
    Json,
    Sse,
}

#[derive(Clone, Debug)]
pub struct HttpRequestRecord {
    pub method: String,
    pub path: String,
    pub headers: BTreeMap<String, String>,
    pub body: Option<Value>,
}

struct HttpRequest {
    record: HttpRequestRecord,
    body: Option<Value>,
}

pub async fn spawn_http_mcp_server(mode: ResponseMode) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(handle_connection(stream, mode));
        }
    });
    format!("http://{addr}/mcp")
}

pub async fn spawn_recording_http_mcp_server(
    mode: ResponseMode,
    include_upstream_requests: bool,
) -> (String, mpsc::UnboundedReceiver<HttpRequestRecord>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(handle_recording_connection(
                stream,
                mode,
                include_upstream_requests,
                tx.clone(),
            ));
        }
    });
    (format!("http://{addr}/mcp"), rx)
}

pub async fn spawn_delayed_http_mcp_server(mode: ResponseMode, delay: Duration) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(handle_delayed_connection(stream, mode, delay));
        }
    });
    format!("http://{addr}/mcp")
}

pub async fn spawn_redirect_http_server() -> (String, mpsc::UnboundedReceiver<HttpRequestRecord>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let tx = tx.clone();
            tokio::spawn(async move {
                let Some(request) = read_http_request(&mut stream).await else {
                    return;
                };
                let _ = tx.send(request.record);
                let response = "HTTP/1.1 307 Temporary Redirect\r\nLocation: /redirected\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}/mcp"), rx)
}

async fn handle_connection(mut stream: TcpStream, mode: ResponseMode) {
    let Some(request) = read_http_request(&mut stream).await else {
        return;
    };
    handle_mcp_request(&mut stream, mode, false, request.body, None).await;
}

async fn handle_recording_connection(
    mut stream: TcpStream,
    mode: ResponseMode,
    include_upstream_requests: bool,
    records: mpsc::UnboundedSender<HttpRequestRecord>,
) {
    let Some(request) = read_http_request(&mut stream).await else {
        return;
    };
    let method = request.record.method.clone();
    let _ = records.send(request.record);
    if method == "DELETE" {
        write_http_empty(&mut stream, 200).await;
        return;
    }
    handle_mcp_request(
        &mut stream,
        mode,
        include_upstream_requests,
        request.body,
        None,
    )
    .await;
}

async fn handle_delayed_connection(mut stream: TcpStream, mode: ResponseMode, delay: Duration) {
    let Some(request) = read_http_request(&mut stream).await else {
        return;
    };
    handle_mcp_request(&mut stream, mode, false, request.body, Some(delay)).await;
}

async fn handle_mcp_request(
    stream: &mut TcpStream,
    mode: ResponseMode,
    include_upstream_requests: bool,
    request: Option<Value>,
    response_delay: Option<Duration>,
) {
    let Some(request) = request else {
        write_http_empty(stream, 202).await;
        return;
    };
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();

    if method == "notifications/initialized" {
        write_http_empty(stream, 202).await;
        return;
    }

    let Some(id) = request.get("id").cloned() else {
        write_http_empty(stream, 202).await;
        return;
    };
    if method.is_empty() && (request.get("result").is_some() || request.get("error").is_some()) {
        write_http_empty(stream, 202).await;
        return;
    }
    let result = match method {
        "initialize" => json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "serverInfo": { "name": "test-http", "version": "0.0.0" }
        }),
        "tools/list" => json!({
            "tools": [{
                "name": "echo",
                "description": "Echo a message",
                "inputSchema": {
                    "type": "object",
                    "required": ["message"],
                    "properties": {
                        "message": { "type": "string" }
                    }
                }
            }]
        }),
        "tools/call" => {
            let message = request
                .get("params")
                .and_then(|params| params.get("arguments"))
                .and_then(|args| args.get("message"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            json!({
                "content": [{ "type": "text", "text": message }],
                "isError": false
            })
        }
        _ => json!({}),
    };
    let response = if include_upstream_requests && method == "initialize" {
        json!([
            { "jsonrpc": "2.0", "id": "roots-1", "method": "roots/list" },
            { "jsonrpc": "2.0", "id": "ping-1", "method": "ping" },
            { "jsonrpc": "2.0", "id": id, "result": result }
        ])
    } else {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        })
    };
    if let Some(delay) = response_delay {
        sleep(delay).await;
    }
    write_json_rpc_message(stream, mode, response).await;
}

async fn write_json_rpc_message(stream: &mut TcpStream, mode: ResponseMode, message: Value) {
    match mode {
        ResponseMode::Json => write_http_json(stream, message).await,
        ResponseMode::Sse => write_http_sse(stream, message).await,
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Option<HttpRequest> {
    let mut buffer = Vec::new();
    let header_end = loop {
        if let Some(index) = find_header_end(&buffer) {
            break index;
        }
        let mut chunk = [0u8; 1024];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let headers = String::from_utf8_lossy(&buffer[..header_end]);
    let mut lines = headers.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut request_parts = request_line.split_whitespace();
    let method = request_parts.next().unwrap_or_default().to_string();
    let path = request_parts.next().unwrap_or_default().to_string();
    let mut header_map = BTreeMap::new();
    let mut content_length = 0usize;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let normalized_name = name.trim().to_ascii_lowercase();
        let normalized_value = value.trim().to_string();
        if normalized_name == "content-length" {
            content_length = normalized_value.parse::<usize>().unwrap_or(0);
        }
        header_map.insert(normalized_name, normalized_value);
    }
    let body_start = header_end + 4;
    let mut body = buffer[body_start..].to_vec();
    while body.len() < content_length {
        let mut chunk = vec![0u8; content_length - body.len()];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    let body = if content_length == 0 {
        None
    } else {
        serde_json::from_slice(&body[..content_length]).ok()
    };
    let record = HttpRequestRecord {
        method,
        path,
        headers: header_map,
        body: body.clone(),
    };
    Some(HttpRequest { record, body })
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

async fn write_http_empty(stream: &mut TcpStream, status: u16) {
    let reason = if status == 202 { "Accepted" } else { "OK" };
    let response =
        format!("HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn write_http_json(stream: &mut TcpStream, value: Value) {
    let body = serde_json::to_vec(&value).unwrap();
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: test-session\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(&body).await;
}

async fn write_http_sse(stream: &mut TcpStream, value: Value) {
    let body = format!("event: message\ndata: {value}\n\n");
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nMcp-Session-Id: test-session\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(body.as_bytes()).await;
}

use std::path::{Path, PathBuf};
use std::process::Command;

pub fn compile_stdio_helper(temp: &Path) -> PathBuf {
    compile_helper(temp, "stdio_helper", STDIO_HELPER_SOURCE)
}

#[allow(dead_code)]
pub fn compile_failing_stdio_helper(temp: &Path) -> PathBuf {
    compile_helper(temp, "stdio_helper_failing", FAILING_STDIO_HELPER_SOURCE)
}

#[allow(dead_code)]
pub fn compile_oversized_call_stdio_helper(temp: &Path) -> PathBuf {
    compile_helper(
        temp,
        "stdio_helper_oversized_call",
        OVERSIZED_CALL_STDIO_HELPER_SOURCE,
    )
}

fn compile_helper(temp: &Path, name: &str, source_code: &str) -> PathBuf {
    let source = temp.join(format!("{name}.rs"));
    let binary = temp.join(name);
    std::fs::write(&source, source_code).unwrap();
    let status = Command::new("rustc")
        .arg("--edition=2021")
        .arg(&source)
        .arg("-o")
        .arg(&binary)
        .status()
        .unwrap();
    assert!(status.success(), "failed to compile stdio helper");
    binary
}

const STDIO_HELPER_SOURCE: &str = r##"
use std::io::{Read, Write};

fn main() {
    while let Some(message) = read_message() {
        if message.contains("\"method\":\"notifications/initialized\"") {
            continue;
        }
        let Some(id) = jsonrpc_id(&message) else {
            continue;
        };
        let result = if message.contains("\"method\":\"initialize\"") {
            r#"{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"stdio-helper","version":"0.0.0"}}"#.to_string()
        } else if message.contains("\"method\":\"tools/list\"") {
            r#"{"tools":[{"name":"echo","description":"Echo from stdio helper","inputSchema":{"type":"object","required":["message"],"properties":{"message":{"type":"string"}}}}]}"#.to_string()
        } else if message.contains("\"method\":\"tools/call\"") {
            r#"{"content":[{"type":"text","text":"stdio-ok"}],"isError":false}"#.to_string()
        } else {
            "{}".to_string()
        };
        write_response(&id, &result);
    }
}

fn read_message() -> Option<String> {
    let mut stdin = std::io::stdin();
    let mut header = Vec::new();
    let mut byte = [0u8; 1];
    while !header.ends_with(b"\r\n\r\n") {
        if stdin.read(&mut byte).ok()? == 0 {
            return None;
        }
        header.push(byte[0]);
    }
    let header = String::from_utf8(header).ok()?;
    let length = header
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())?
        })?;
    let mut body = vec![0u8; length];
    stdin.read_exact(&mut body).ok()?;
    String::from_utf8(body).ok()
}

fn jsonrpc_id(message: &str) -> Option<String> {
    let start = message.find("\"id\":")? + 5;
    let rest = &message[start..];
    let digits: String = rest.chars().take_while(|ch| ch.is_ascii_digit()).collect();
    if digits.is_empty() { None } else { Some(digits) }
}

fn write_response(id: &str, result: &str) {
    let body = format!(r#"{{"jsonrpc":"2.0","id":{},"result":{}}}"#, id, result);
    let mut stdout = std::io::stdout();
    write!(stdout, "Content-Length: {}\r\n\r\n{}", body.len(), body).unwrap();
    stdout.flush().unwrap();
}
"##;

#[allow(dead_code)]
const FAILING_STDIO_HELPER_SOURCE: &str = r##"
use std::io::Read;

fn main() {
    let mut stdin = std::io::stdin();
    let mut byte = [0u8; 1];
    let _ = stdin.read(&mut byte);
    eprintln!("stdio helper failed before responding to initialize");
}
"##;

#[allow(dead_code)]
const OVERSIZED_CALL_STDIO_HELPER_SOURCE: &str = r##"
use std::io::{Read, Write};

fn main() {
    while let Some(message) = read_message() {
        if message.contains("\"method\":\"notifications/initialized\"") {
            continue;
        }
        let Some(id) = jsonrpc_id(&message) else {
            continue;
        };
        let result = if message.contains("\"method\":\"initialize\"") {
            r#"{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"stdio-helper-oversized","version":"0.0.0"}}"#.to_string()
        } else if message.contains("\"method\":\"tools/list\"") {
            r#"{"tools":[{"name":"echo","description":"Echo from oversized helper","inputSchema":{"type":"object","properties":{}}}]}"#.to_string()
        } else if message.contains("\"method\":\"tools/call\"") {
            format!(r#"{{"content":[{{"type":"text","text":"{}"}}],"isError":false}}"#, "x".repeat(2048))
        } else {
            "{}".to_string()
        };
        write_response(&id, &result);
    }
}

fn read_message() -> Option<String> {
    let mut stdin = std::io::stdin();
    let mut header = Vec::new();
    let mut byte = [0u8; 1];
    while !header.ends_with(b"\r\n\r\n") {
        if stdin.read(&mut byte).ok()? == 0 {
            return None;
        }
        header.push(byte[0]);
    }
    let header = String::from_utf8(header).ok()?;
    let length = header
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())?
        })?;
    let mut body = vec![0u8; length];
    stdin.read_exact(&mut body).ok()?;
    String::from_utf8(body).ok()
}

fn jsonrpc_id(message: &str) -> Option<String> {
    let start = message.find("\"id\":")? + 5;
    let rest = &message[start..];
    let digits: String = rest.chars().take_while(|ch| ch.is_ascii_digit()).collect();
    if digits.is_empty() { None } else { Some(digits) }
}

fn write_response(id: &str, result: &str) {
    let body = format!(r#"{{"jsonrpc":"2.0","id":{},"result":{}}}"#, id, result);
    let mut stdout = std::io::stdout();
    write!(stdout, "Content-Length: {}\r\n\r\n{}", body.len(), body).unwrap();
    stdout.flush().unwrap();
}
"##;

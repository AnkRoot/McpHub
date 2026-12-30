use std::path::{Path, PathBuf};

#[cfg(unix)]
use std::ffi::OsString;
#[cfg(unix)]
use std::os::unix::ffi::{OsStrExt, OsStringExt};

pub(crate) fn file_uri_to_path(uri: &str) -> Result<PathBuf, String> {
    let Some(rest) = uri.strip_prefix("file://") else {
        return Err("URI is not a file URI".to_string());
    };

    let local_path;
    let path_part = if rest.starts_with('/') {
        rest
    } else if let Some(path_after_host) = rest.strip_prefix("localhost/") {
        local_path = format!("/{path_after_host}");
        &local_path
    } else {
        return Err("file URI host must be empty or localhost".to_string());
    };

    let bytes = percent_decode(path_part)?;
    #[cfg(unix)]
    let path = path_from_bytes(bytes);
    #[cfg(not(unix))]
    let path = path_from_bytes(bytes)?;
    if !path.is_absolute() {
        return Err("file URI path must be absolute".to_string());
    }
    Ok(path)
}

pub(crate) fn path_to_file_uri(path: &Path) -> String {
    let bytes = path_bytes(path);
    let mut uri = String::from("file://");
    uri.push_str(&percent_encode_path(bytes.as_ref()));
    uri
}

fn percent_decode(input: &str) -> Result<Vec<u8>, String> {
    let bytes = input.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' => {
                if index + 2 >= bytes.len() {
                    return Err("incomplete percent escape in file URI".to_string());
                }
                let high = decode_hex(bytes[index + 1])?;
                let low = decode_hex(bytes[index + 2])?;
                output.push((high << 4) | low);
                index += 3;
            }
            byte => {
                output.push(byte);
                index += 1;
            }
        }
    }
    Ok(output)
}

fn decode_hex(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("invalid percent escape in file URI".to_string()),
    }
}

fn percent_encode_path(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len());
    for &byte in bytes {
        if is_unreserved(byte) || byte == b'/' {
            output.push(byte as char);
        } else {
            output.push('%');
            output.push(hex_digit(byte >> 4));
            output.push(hex_digit(byte & 0x0f));
        }
    }
    output
}

fn is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

fn hex_digit(value: u8) -> char {
    match value {
        0..=9 => (b'0' + value) as char,
        10..=15 => (b'A' + value - 10) as char,
        _ => unreachable!("hex nibble must be <= 15"),
    }
}

#[cfg(unix)]
fn path_from_bytes(bytes: Vec<u8>) -> PathBuf {
    PathBuf::from(OsString::from_vec(bytes))
}

#[cfg(not(unix))]
fn path_from_bytes(bytes: Vec<u8>) -> Result<PathBuf, String> {
    String::from_utf8(bytes)
        .map(PathBuf::from)
        .map_err(|err| format!("file URI path is not UTF-8: {err}"))
}

#[cfg(unix)]
fn path_bytes(path: &Path) -> Vec<u8> {
    path.as_os_str().as_bytes().to_vec()
}

#[cfg(not(unix))]
fn path_bytes(path: &Path) -> Vec<u8> {
    path.to_string_lossy().as_bytes().to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_local_absolute_file_uris() {
        let valid = [
            ("file:///tmp/a%20b", PathBuf::from("/tmp/a b")),
            ("file://localhost/tmp/a", PathBuf::from("/tmp/a")),
        ];
        for (uri, expected) in valid {
            assert_eq!(file_uri_to_path(uri).unwrap(), expected, "uri: {uri}");
        }

        for invalid in [
            "http:///tmp/a",
            "file://example.com/tmp/a",
            "file://localhostrelative",
            "file:///tmp/%ZZ",
        ] {
            assert!(file_uri_to_path(invalid).is_err(), "uri: {invalid}");
        }
    }
}

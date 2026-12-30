use std::io;

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(crate) async fn read_line_bounded<R>(
    reader: &mut R,
    limit: usize,
) -> io::Result<Option<Vec<u8>>>
where
    R: AsyncBufRead + Unpin,
{
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if line.is_empty() {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unexpected EOF before newline",
            ));
        }

        let consumed = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |position| position + 1);
        let Some(new_len) = line.len().checked_add(consumed) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "line length overflow",
            ));
        };
        if new_len > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("line exceeds limit {limit}"),
            ));
        }

        line.extend_from_slice(&available[..consumed]);
        reader.consume(consumed);
        if line.ends_with(b"\n") {
            return Ok(Some(line));
        }
    }
}

pub(crate) fn trim_ascii_crlf(mut line: &[u8]) -> &[u8] {
    while matches!(line.last(), Some(b'\r' | b'\n')) {
        line = &line[..line.len() - 1];
    }
    line
}

#[derive(Debug)]
pub(crate) enum FrameReadError {
    Io(io::Error),
    BodyRead(io::Error),
    HeaderTooLarge(String),
    BodyTooLarge { length: usize, limit: usize },
    InvalidHeader(String),
}

pub(crate) async fn read_content_length_body<R>(
    reader: &mut R,
    header_line_limit: usize,
    header_total_limit: usize,
    body_limit: usize,
) -> Result<Option<Vec<u8>>, FrameReadError>
where
    R: AsyncBufRead + Unpin,
{
    let mut content_length = None;
    let mut header_bytes = 0usize;
    loop {
        let line = read_line_bounded(reader, header_line_limit)
            .await
            .map_err(|err| {
                if err.kind() == io::ErrorKind::InvalidData {
                    FrameReadError::HeaderTooLarge(format!("failed to read header: {err}"))
                } else {
                    FrameReadError::Io(err)
                }
            })?;
        let Some(line) = line else {
            if header_bytes == 0 {
                return Ok(None);
            }
            return Err(FrameReadError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unexpected EOF before Content-Length header terminator",
            )));
        };
        header_bytes = header_bytes
            .checked_add(line.len())
            .ok_or_else(|| FrameReadError::HeaderTooLarge("header length overflow".to_string()))?;
        if header_bytes > header_total_limit {
            return Err(FrameReadError::HeaderTooLarge(format!(
                "header exceeds limit {header_total_limit}"
            )));
        }
        let trimmed = std::str::from_utf8(trim_ascii_crlf(&line))
            .map_err(|err| FrameReadError::InvalidHeader(format!("invalid header UTF-8: {err}")))?;
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, value)) = trimmed.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = Some(value.trim().parse::<usize>().map_err(|_| {
                FrameReadError::InvalidHeader(format!("invalid Content-Length: {value}"))
            })?);
        }
    }

    let length = content_length.ok_or_else(|| {
        FrameReadError::InvalidHeader("missing Content-Length header".to_string())
    })?;
    if length > body_limit {
        return Err(FrameReadError::BodyTooLarge {
            length,
            limit: body_limit,
        });
    }
    let mut body = vec![0u8; length];
    reader
        .read_exact(&mut body)
        .await
        .map_err(FrameReadError::BodyRead)?;
    Ok(Some(body))
}

pub(crate) async fn write_content_length_body<W>(writer: &mut W, body: &[u8]) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    writer
        .write_all(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes())
        .await?;
    writer.write_all(body).await?;
    writer.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    #[tokio::test]
    async fn bounded_line_rejects_long_input() {
        let input = b"abcdef\n".as_slice();
        let mut reader = BufReader::new(input);

        let err = read_line_bounded(&mut reader, 4).await.unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn content_length_body_rejects_oversized_body() {
        let input = b"Content-Length: 2\r\n\r\n{}";
        let mut reader = BufReader::new(input.as_slice());

        let err = read_content_length_body(&mut reader, 1024, 4096, 1)
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            FrameReadError::BodyTooLarge {
                length: 2,
                limit: 1
            }
        ));
    }

    #[tokio::test]
    async fn content_length_body_rejects_eof_after_partial_header() {
        let input = b"not-json\n";
        let mut reader = BufReader::new(input.as_slice());

        let err = read_content_length_body(&mut reader, 1024, 4096, 1024)
            .await
            .unwrap_err();

        assert!(matches!(err, FrameReadError::Io(_)));
    }
}

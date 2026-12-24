//! Shared HTTP/1.1 wire framing primitives for the managed forward plane.
//!
//! The plain relay path and the monitored path observe the same framing
//! boundaries — head terminator, chunk sizes, terminal chunk and trailers,
//! response body framing — with different release policies. Keeping the
//! parser in one place guarantees both paths cut at the same byte.

/// First value of one named header (case-insensitive) in an HTTP head
/// block: the first matching line wins, its value trimmed.
#[cfg(test)]
pub(crate) fn header_value<'a>(head: &'a [u8], name: &str) -> Option<&'a str> {
    let text = std::str::from_utf8(head).ok()?;
    text.split("\r\n").skip(1).find_map(|line| {
        let (candidate, value) = line.split_once(':')?;
        candidate.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

pub(crate) fn find_head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

pub(crate) fn trim_ascii_bytes(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(start, |index| index + 1);
    &bytes[start..end]
}

/// Parse one chunk-size line (without its terminating CRLF). Request-side
/// framing rejects chunk extensions and surrounding whitespace; response
/// framing accepts extensions and trimmed hex sizes.
pub(crate) fn parse_chunk_size(line: &[u8], request: bool) -> Option<u64> {
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let size_part = if request {
        line
    } else {
        match line.iter().position(|byte| *byte == b';') {
            Some(index) => &line[..index],
            None => line,
        }
    };
    let size_part = if request {
        size_part
    } else {
        trim_ascii_bytes(size_part)
    };
    if size_part.is_empty() || !size_part.iter().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let size_text = std::str::from_utf8(size_part).ok()?;
    u64::from_str_radix(size_text, 16).ok()
}

/// How the first request's body is framed: Content-Length, chunked
/// transfer, or unframed (no body). A non-numeric Content-Length is read
/// as unframed — the upstream answers the malformed request itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg(test)]
pub(crate) enum RequestFraming {
    Length(u64),
    Chunked,
    Complete,
}

#[cfg(test)]
pub(crate) fn request_framing(head: &[u8]) -> RequestFraming {
    if header_value(head, "transfer-encoding")
        .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"))
    {
        return RequestFraming::Chunked;
    }
    match header_value(head, "content-length").map(|value| value.parse::<u64>()) {
        Some(Ok(0)) | None => RequestFraming::Complete,
        Some(Ok(length)) => RequestFraming::Length(length),
        Some(Err(_)) => RequestFraming::Complete,
    }
}

/// How a final response's body is framed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResponseFraming {
    NoBody,
    Length(u64),
    Chunked,
    UntilClose,
}

/// Shared response framing rule: HEAD requests and 204/304 carry no body,
/// chunked wins over Content-Length, a zero Content-Length carries no body,
/// and a response with neither framing ends at the upstream's close.
pub(crate) fn response_framing(
    status: u16,
    head_request: bool,
    chunked: bool,
    content_length: Option<u64>,
) -> ResponseFraming {
    if head_request || status == 204 || status == 304 {
        ResponseFraming::NoBody
    } else if chunked {
        ResponseFraming::Chunked
    } else if let Some(length) = content_length {
        if length == 0 {
            ResponseFraming::NoBody
        } else {
            ResponseFraming::Length(length)
        }
    } else {
        ResponseFraming::UntilClose
    }
}

/// Incremental HTTP/1.1 chunked-transfer decoder. Consumes framed bytes
/// as they arrive, emits payload segments for monitor events, and reports
/// where the terminal chunk (with its trailer section) ends so the caller
/// can stop forwarding at the framing boundary. Malformed framing is an
/// error: the response direction treats it as a stream error, the request
/// direction keeps relaying raw.
#[derive(Default)]
#[cfg(test)]
pub(crate) struct ChunkedDecoder {
    state: ChunkedState,
    /// The size or trailer line accumulated across block boundaries.
    line: Vec<u8>,
    /// Payload bytes outstanding in the current chunk.
    remaining: u64,
    /// Bytes of the CRLF after a chunk's data already consumed.
    after_data: usize,
}

#[cfg(test)]
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum ChunkedState {
    #[default]
    Size,
    Data,
    DataEnd,
    Trailers,
    Done,
}

#[cfg(test)]
impl ChunkedDecoder {
    /// Consume `bytes`; append decoded payload to `payload`; return how
    /// many input bytes the framing consumed and whether the chunked
    /// body is now complete. Input bytes past completion belong to the
    /// caller (post-response bytes it must not forward).
    pub(crate) fn feed(
        &mut self,
        bytes: &[u8],
        payload: &mut Vec<u8>,
    ) -> std::result::Result<(usize, bool), ()> {
        let mut index = 0;
        while index < bytes.len() {
            match self.state {
                ChunkedState::Size => {
                    let Some(newline) = bytes[index..].iter().position(|&byte| byte == b'\n')
                    else {
                        self.line.extend_from_slice(&bytes[index..]);
                        index = bytes.len();
                        break;
                    };
                    self.line.extend_from_slice(&bytes[index..index + newline]);
                    index += newline + 1;
                    let line = std::mem::take(&mut self.line);
                    let size = parse_chunk_size(&line, false).ok_or(())?;
                    if size == 0 {
                        self.state = ChunkedState::Trailers;
                    } else {
                        self.remaining = size;
                        self.state = ChunkedState::Data;
                    }
                }
                ChunkedState::Data => {
                    let want = self.remaining.min((bytes.len() - index) as u64) as usize;
                    payload.extend_from_slice(&bytes[index..index + want]);
                    index += want;
                    self.remaining -= want as u64;
                    if self.remaining == 0 {
                        self.state = ChunkedState::DataEnd;
                        self.after_data = 0;
                    }
                }
                ChunkedState::DataEnd => {
                    while self.after_data < 2 && index < bytes.len() {
                        let expected = if self.after_data == 0 { b'\r' } else { b'\n' };
                        if bytes[index] != expected {
                            return Err(());
                        }
                        index += 1;
                        self.after_data += 1;
                    }
                    if self.after_data == 2 {
                        self.state = ChunkedState::Size;
                    }
                }
                ChunkedState::Trailers => {
                    let Some(newline) = bytes[index..].iter().position(|&byte| byte == b'\n')
                    else {
                        index = bytes.len();
                        break;
                    };
                    let end = index + newline;
                    let trailer = &bytes[index..end];
                    let trailer = trailer.strip_suffix(b"\r").unwrap_or(trailer);
                    index = end + 1;
                    if trailer.is_empty() {
                        self.state = ChunkedState::Done;
                    }
                }
                ChunkedState::Done => break,
            }
        }
        Ok((index, self.state == ChunkedState::Done))
    }
}

/// End offset of a complete chunked body within a buffered slice, including
/// the terminal chunk and trailer section; `None` until it is complete or
/// when the framing is malformed.
#[cfg(test)]
pub(crate) fn chunked_body_end(body: &[u8]) -> Option<usize> {
    let mut decoder = ChunkedDecoder::default();
    let mut payload = Vec::new();
    match decoder.feed(body, &mut payload) {
        Ok((consumed, true)) => Some(consumed),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunked_decoder_and_boundary_agree_across_extensions_and_trailers() {
        let encoded = b"4;ext=1\r\nWiki\r\n5\r\npedia\r\n0\r\nX-Trailer: 1\r\n\r\nnext";
        assert_eq!(chunked_body_end(encoded), Some(encoded.len() - 4));
        let mut decoder = ChunkedDecoder::default();
        let mut payload = Vec::new();
        let (consumed, done) = decoder.feed(encoded, &mut payload).unwrap();
        assert!(done);
        assert_eq!(consumed, encoded.len() - 4);
        assert_eq!(payload, b"Wikipedia");
    }

    #[test]
    fn chunk_size_modes_match_the_relay_rules() {
        assert_eq!(parse_chunk_size(b" a;ext ", false), Some(10));
        assert_eq!(parse_chunk_size(b" a;ext ", true), None);
        assert_eq!(parse_chunk_size(b"A", true), Some(10));
        assert_eq!(parse_chunk_size(b"", false), None);
    }

    #[test]
    fn framing_helpers_cover_zero_length_head_and_chunked_priority() {
        let head = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
        assert_eq!(
            response_framing(
                200,
                false,
                false,
                header_value(head, "content-length").and_then(|v| v.parse().ok())
            ),
            ResponseFraming::NoBody
        );
        assert_eq!(
            response_framing(200, true, true, Some(9)),
            ResponseFraming::NoBody
        );
        assert_eq!(
            response_framing(200, false, true, Some(9)),
            ResponseFraming::Chunked
        );
        let request = b"POST / HTTP/1.1\r\nTransfer-Encoding: Chunked\r\n\r\n";
        assert_eq!(request_framing(request), RequestFraming::Chunked);
    }
}

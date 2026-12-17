//! Incremental scanner for `Transfer-Encoding: chunked` bodies.

use crate::HeadError;
use crate::fields::{check_field_value, is_ows, is_token};

/// Longest chunk-size line (size plus extensions) accepted.
pub const MAX_CHUNK_LINE: usize = 1024;
/// Largest declared chunk size accepted (1 TiB).
pub const MAX_CHUNK_SIZE: u64 = 1 << 40;
/// Total trailer bytes accepted after the last chunk.
pub const MAX_TRAILER: usize = MAX_CHUNK_LINE * 8;

/// Finds where a chunked body ends without buffering it.
///
/// Contract the relay depends on: every byte `scan` reports consumed belongs
/// to this body and is forwarded verbatim. When `scan` returns `done == true`,
/// the consumed count ends exactly at the last byte of the body; anything
/// after it in the input belongs to the next message and must not be
/// forwarded as part of this one.
pub struct ChunkScanner {
    state: State,
    line: [u8; MAX_CHUNK_LINE],
    nline: usize,
    trailer_bytes: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Size,
    Data(u64),
    DataCrlf,
    Trailer,
    Done,
}

impl Default for ChunkScanner {
    fn default() -> Self {
        Self {
            state: State::Size,
            line: [0; MAX_CHUNK_LINE],
            nline: 0,
            trailer_bytes: 0,
        }
    }
}

impl ChunkScanner {
    pub fn reset(&mut self) {
        self.state = State::Size;
        self.nline = 0;
        self.trailer_bytes = 0;
    }

    /// Scan `input`, returning bytes consumed and whether the body ended.
    pub fn scan(&mut self, input: &[u8]) -> Result<(usize, bool), HeadError> {
        self.scan_with(input, |_| {})
    }

    /// `scan`, also appending the chunk payload bytes to `out` (for clients
    /// that cannot take chunked framing).
    pub fn decode(&mut self, input: &[u8], out: &mut Vec<u8>) -> Result<(usize, bool), HeadError> {
        self.scan_with(input, |data| out.extend_from_slice(data))
    }

    #[inline]
    fn scan_with(
        &mut self,
        input: &[u8],
        mut on_data: impl FnMut(&[u8]),
    ) -> Result<(usize, bool), HeadError> {
        let mut n = 0;
        while n < input.len() {
            match self.state {
                State::Size => {
                    let Some(adv) = self.read_line(&input[n..])? else {
                        return Ok((input.len(), false));
                    };
                    n += adv;
                    let size = parse_chunk_size(&self.line[..self.nline])?;
                    self.nline = 0;
                    self.state = if size == 0 {
                        State::Trailer
                    } else {
                        State::Data(size)
                    };
                }
                State::Data(remain) => {
                    let take = remain.min((input.len() - n) as u64);
                    on_data(&input[n..n + take as usize]);
                    n += take as usize;
                    self.state = if take == remain {
                        State::DataCrlf
                    } else {
                        State::Data(remain - take)
                    };
                }
                State::DataCrlf => {
                    let Some(adv) = self.read_line(&input[n..])? else {
                        return Ok((input.len(), false));
                    };
                    n += adv;
                    if self.nline != 0 {
                        return Err(HeadError::BadChunkSize);
                    }
                    self.state = State::Size;
                }
                State::Trailer => {
                    let line = self.read_line(&input[n..])?;
                    let adv = line.unwrap_or(input.len() - n);
                    self.trailer_bytes += adv;
                    if self.trailer_bytes > MAX_TRAILER {
                        return Err(HeadError::TrailerTooLarge);
                    }
                    let Some(adv) = line else {
                        return Ok((input.len(), false));
                    };
                    n += adv;
                    if self.nline == 0 {
                        self.state = State::Done;
                        return Ok((n, true));
                    }
                    if !valid_trailer_line(&self.line[..self.nline]) {
                        return Err(HeadError::BadChunkSize);
                    }
                    self.nline = 0;
                }
                State::Done => return Ok((n, true)),
            }
        }
        Ok((n, self.state == State::Done))
    }

    /// Accumulate one CRLF-terminated line. Returns the bytes of `p` consumed
    /// when the line completed (`self.line[..self.nline]` then holds it, CRLF
    /// stripped), or `None` after consuming all of `p` into a partial line.
    fn read_line(&mut self, p: &[u8]) -> Result<Option<usize>, HeadError> {
        let (chunk, complete) = match p.iter().position(|&c| c == b'\n') {
            Some(i) => (&p[..i], true),
            None => (p, false),
        };
        if self.nline + chunk.len() > MAX_CHUNK_LINE {
            return Err(HeadError::BadChunkSize);
        }
        self.line[self.nline..self.nline + chunk.len()].copy_from_slice(chunk);
        self.nline += chunk.len();
        if !complete {
            return Ok(None);
        }
        if self.nline == 0 || self.line[self.nline - 1] != b'\r' {
            return Err(HeadError::BadChunkSize);
        }
        self.nline -= 1;
        if self.line[..self.nline].contains(&b'\r') {
            return Err(HeadError::BadChunkSize);
        }
        Ok(Some(chunk.len() + 1))
    }
}

fn parse_chunk_size(line: &[u8]) -> Result<u64, HeadError> {
    let size = match line.iter().position(|&c| c == b';') {
        Some(i) => {
            check_field_value(&line[i + 1..]).map_err(|_| HeadError::BadChunkSize)?;
            &line[..i]
        }
        None => line,
    };
    let mut end = size.len();
    while end > 0 && is_ows(size[end - 1]) {
        end -= 1;
    }
    let size = &size[..end];
    if size.is_empty() || size.len() > 16 {
        return Err(HeadError::BadChunkSize);
    }
    let mut v: u64 = 0;
    for &c in size {
        let d = (c as char).to_digit(16).ok_or(HeadError::BadChunkSize)?;
        v = (v << 4) | u64::from(d);
        if v > MAX_CHUNK_SIZE {
            return Err(HeadError::ChunkTooLarge);
        }
    }
    Ok(v)
}

fn valid_trailer_line(line: &[u8]) -> bool {
    let Some(colon) = line.iter().position(|&c| c == b':') else {
        return false;
    };
    colon > 0 && is_token(&line[..colon]) && check_field_value(&line[colon + 1..]).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const BODY: &[u8] = b"5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\nX-Trailer: t\r\n\r\n";

    fn scan_all(input: &[u8]) -> Result<(usize, bool), HeadError> {
        ChunkScanner::default().scan(input)
    }

    #[test]
    fn single_read_whole_body() {
        assert_eq!(scan_all(BODY), Ok((BODY.len(), true)));
    }

    #[test]
    fn no_trailer_body() {
        let b = b"3\r\nabc\r\n0\r\n\r\n";
        assert_eq!(scan_all(b), Ok((b.len(), true)));
    }

    #[test]
    fn byte_at_a_time_matches_whole() {
        let mut s = ChunkScanner::default();
        let mut total = 0;
        for (i, byte) in BODY.iter().enumerate() {
            let (n, done) = s.scan(std::slice::from_ref(byte)).unwrap();
            total += n;
            assert_eq!(done, i == BODY.len() - 1, "done at byte {i}");
        }
        assert_eq!(total, BODY.len());
    }

    #[test]
    fn stops_exactly_at_end_with_pipelined_bytes_after() {
        let mut input = BODY.to_vec();
        input.extend_from_slice(b"GET /next HTTP/1.1\r\n");
        assert_eq!(scan_all(&input), Ok((BODY.len(), true)));
    }

    #[test]
    fn partial_body_not_done() {
        assert_eq!(scan_all(&BODY[..10]), Ok((10, false)));
    }

    #[test]
    fn chunk_extensions_allowed() {
        let b = b"1;a=b;c\r\nx\r\n0\r\n\r\n";
        assert_eq!(scan_all(b), Ok((b.len(), true)));
    }

    #[test]
    fn chunk_line_over_1024_rejected() {
        let mut b = b"1;".to_vec();
        b.extend(std::iter::repeat_n(b'a', 1100));
        b.extend_from_slice(b"\r\nx\r\n0\r\n\r\n");
        assert_eq!(scan_all(&b), Err(HeadError::BadChunkSize));
    }

    #[test]
    fn chunk_size_over_2_pow_40_rejected() {
        assert_eq!(scan_all(b"10000000001\r\n"), Err(HeadError::ChunkTooLarge));
        assert_eq!(
            scan_all(b"ffffffffffffffffff\r\n"),
            Err(HeadError::BadChunkSize)
        );
    }

    #[test]
    fn trailer_over_limit_rejected() {
        let mut b = b"0\r\n".to_vec();
        for _ in 0..200 {
            b.extend_from_slice(
                b"X-Long-Trailer: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\r\n",
            );
        }
        b.extend_from_slice(b"\r\n");
        assert_eq!(scan_all(&b), Err(HeadError::TrailerTooLarge));
    }

    #[test]
    fn non_hex_size_rejected() {
        assert_eq!(scan_all(b"zz\r\n"), Err(HeadError::BadChunkSize));
        assert_eq!(scan_all(b"\r\n"), Err(HeadError::BadChunkSize));
        assert_eq!(scan_all(b"-1\r\n"), Err(HeadError::BadChunkSize));
    }

    #[test]
    fn missing_crlf_after_data_rejected() {
        assert_eq!(
            scan_all(b"3\r\nabcX\r\n0\r\n\r\n"),
            Err(HeadError::BadChunkSize)
        );
    }

    #[test]
    fn bare_lf_line_rejected() {
        assert_eq!(scan_all(b"3\nabc\r\n"), Err(HeadError::BadChunkSize));
    }

    #[test]
    fn bad_trailer_line_rejected() {
        assert_eq!(
            scan_all(b"0\r\nnot a header\r\n\r\n"),
            Err(HeadError::BadChunkSize)
        );
    }

    #[test]
    fn reset_allows_reuse() {
        let mut s = ChunkScanner::default();
        assert_eq!(s.scan(BODY), Ok((BODY.len(), true)));
        s.reset();
        assert_eq!(s.scan(BODY), Ok((BODY.len(), true)));
    }
}

//! Response head parsing and body framing.

use crate::fields::{
    check_field_value, has_token, map_httparse, parse_content_length, scan_head, trim_ows,
};
use crate::{BodyFraming, HeadError, Header, MAX_HEADERS, Span};

/// A parsed response head. All byte fields are spans into the parse buffer.
#[derive(Debug, Clone)]
pub struct ResponseHead {
    pub status: u16,
    pub reason: Span,
    pub minor_version: u8,
    pub headers: [Header; MAX_HEADERS],
    pub header_count: u8,
    pub keep_alive: bool,
    /// `101` with `Connection: upgrade` and a non-empty `Upgrade` header.
    pub upgrade: bool,
    pub(crate) content_length: Option<u64>,
    pub(crate) chunked: bool,
}

impl ResponseHead {
    pub fn headers(&self) -> &[Header] {
        &self.headers[..self.header_count as usize]
    }

    /// How this response's body is delimited, given the request method.
    pub fn framing(&self, request_method: &[u8]) -> BodyFraming {
        if self.informational()
            || self.status == 204
            || self.status == 304
            || request_method == b"HEAD"
        {
            return BodyFraming::None;
        }
        match (self.chunked, self.content_length) {
            (true, _) => BodyFraming::Chunked,
            (false, Some(0)) => BodyFraming::None,
            (false, Some(n)) => BodyFraming::Length(n),
            (false, None) => BodyFraming::UntilClose,
        }
    }

    /// The declared body length, which a HEAD response or a 304 may carry too.
    pub fn content_length(&self) -> Option<u64> {
        self.content_length
    }

    /// The headers to pass on, as (name, value): no hop-by-hop ones, nothing a
    /// `Connection` header names, and no framing (Content-Length included,
    /// see [`content_length`](Self::content_length)).
    pub fn end_to_end<'b>(&self, buf: &'b [u8]) -> impl Iterator<Item = (&'b [u8], &'b [u8])> {
        self.headers().iter().filter_map(move |h| {
            let name = h.name.get(buf);
            let drop = name.eq_ignore_ascii_case(b"content-length")
                || crate::serialize::skip(name, buf, self.headers());
            (!drop).then(|| (name, h.value.get(buf)))
        })
    }

    pub fn informational(&self) -> bool {
        (100..200).contains(&self.status)
    }
}

/// Parse a response head from the start of `buf`. `Ok(None)` = incomplete.
pub fn parse_response(buf: &[u8]) -> Result<Option<(usize, ResponseHead)>, HeadError> {
    let Some(end) = scan_head(buf)? else {
        return Ok(None);
    };
    let mut raw = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut resp = httparse::Response::new(&mut raw);
    match resp.parse(&buf[..end]) {
        Ok(httparse::Status::Complete(n)) if n == end => {}
        Ok(_) => return Err(HeadError::BadStatusLine),
        // Any start-line fault in a response, version included, is the
        // origin's error: the client is answered 502.
        Err(httparse::Error::Version) => return Err(HeadError::BadStatusLine),
        Err(e) => return Err(map_httparse(e, HeadError::BadStatusLine)),
    }
    let status = resp.code.unwrap_or_default();
    if !(100..=999).contains(&status) {
        return Err(HeadError::BadStatusLine);
    }
    if let Some(reason) = resp.reason {
        check_field_value(reason.as_bytes()).map_err(|_| HeadError::BadStatusLine)?;
    }
    let minor_version = resp.version.unwrap_or_default();
    let reason = match resp.reason {
        Some(r) if !r.is_empty() => Span::of(buf, r.as_bytes()),
        _ => Span::default(),
    };

    let mut out = ResponseHead {
        status,
        reason,
        minor_version,
        headers: [Header::default(); MAX_HEADERS],
        header_count: 0,
        keep_alive: false,
        upgrade: false,
        content_length: None,
        chunked: false,
    };
    let (mut close, mut keep_alive_tok, mut conn_upgrade, mut upgrade_val) =
        (false, false, false, false);

    for (i, h) in resp.headers.iter().enumerate() {
        let name = h.name.as_bytes();
        let value = trim_ows(h.value);
        check_field_value(value)?;
        out.headers[i] = Header {
            name: Span::of(buf, name),
            value: Span::of(buf, value),
        };
        if name.eq_ignore_ascii_case(b"content-length") {
            if out.content_length.is_some() {
                return Err(HeadError::ConflictingContentLength);
            }
            out.content_length = Some(parse_content_length(value)?);
        } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
            if out.chunked || !value.eq_ignore_ascii_case(b"chunked") {
                return Err(HeadError::UnsupportedTransferEncoding);
            }
            out.chunked = true;
        } else if name.eq_ignore_ascii_case(b"connection") {
            close |= has_token(value, b"close");
            keep_alive_tok |= has_token(value, b"keep-alive");
            conn_upgrade |= has_token(value, b"upgrade");
        } else if name.eq_ignore_ascii_case(b"upgrade") {
            upgrade_val = !value.is_empty();
        }
    }
    out.header_count = resp.headers.len() as u8;
    if out.content_length.is_some() && out.chunked {
        return Err(HeadError::LengthAndTransferEncoding);
    }
    out.keep_alive = !close && (minor_version >= 1 || keep_alive_tok);
    out.upgrade = status == 101 && conn_upgrade && upgrade_val;
    Ok(Some((end, out)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(s: &str) -> ResponseHead {
        match parse_response(s.as_bytes()) {
            Ok(Some((n, h))) => {
                assert_eq!(n, s.len());
                h
            }
            other => panic!("expected Ok(Some), got {other:?} for {s:?}"),
        }
    }

    fn err(s: &str) -> HeadError {
        match parse_response(s.as_bytes()) {
            Err(e) => e,
            other => panic!("expected Err, got {other:?} for {s:?}"),
        }
    }

    #[test]
    fn basic_200() {
        let h = ok("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n");
        assert_eq!(h.status, 200);
        assert!(h.keep_alive);
        assert_eq!(h.headers().len(), 1);
    }

    #[test]
    fn incomplete_is_none() {
        let s = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n";
        for i in 0..s.len() {
            assert!(
                matches!(parse_response(&s.as_bytes()[..i]), Ok(None)),
                "prefix {i}"
            );
        }
    }

    #[test]
    fn framing_head_request_is_none() {
        assert_eq!(
            ok("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n").framing(b"HEAD"),
            BodyFraming::None
        );
    }

    #[test]
    fn framing_204_304_1xx_none() {
        for s in [
            "204 No Content",
            "304 Not Modified",
            "100 Continue",
            "103 Early Hints",
        ] {
            let h = ok(&format!("HTTP/1.1 {s}\r\nContent-Length: 5\r\n\r\n"));
            assert_eq!(h.framing(b"GET"), BodyFraming::None, "{s}");
        }
    }

    #[test]
    fn framing_content_length() {
        assert_eq!(
            ok("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n").framing(b"GET"),
            BodyFraming::Length(5)
        );
        assert_eq!(
            ok("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").framing(b"GET"),
            BodyFraming::None
        );
    }

    #[test]
    fn framing_chunked() {
        assert_eq!(
            ok("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n").framing(b"GET"),
            BodyFraming::Chunked
        );
    }

    #[test]
    fn framing_no_length_is_until_close() {
        assert_eq!(
            ok("HTTP/1.1 200 OK\r\n\r\n").framing(b"GET"),
            BodyFraming::UntilClose
        );
    }

    #[test]
    fn response_cl_and_te_rejected() {
        assert_eq!(
            err("HTTP/1.1 200 OK\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n"),
            HeadError::LengthAndTransferEncoding
        );
    }

    #[test]
    fn response_conflicting_cl_rejected() {
        assert_eq!(
            err("HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n"),
            HeadError::ConflictingContentLength
        );
    }

    #[test]
    fn bad_status_line_502() {
        for s in [
            "HTTP/1.1 2x0 OK\r\n\r\n",
            "HTTP/1.1 099 Low\r\n\r\n",
            "HTTP/2.0 200 OK\r\n\r\n",
            "FOO 200 OK\r\n\r\n",
        ] {
            let e = err(s);
            assert_eq!(e, HeadError::BadStatusLine, "{s:?}");
            assert_eq!(e.status(), 502);
        }
    }

    #[test]
    fn bare_lf_response_rejected() {
        assert_eq!(
            err("HTTP/1.1 200 OK\nContent-Length: 5\n\n"),
            HeadError::BareLf
        );
    }

    #[test]
    fn informational_100() {
        assert!(ok("HTTP/1.1 100 Continue\r\n\r\n").informational());
        assert!(!ok("HTTP/1.1 200 OK\r\n\r\n").informational());
    }

    #[test]
    fn http10_response_defaults_to_close() {
        assert!(!ok("HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n").keep_alive);
        assert!(!ok("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n").keep_alive);
    }

    #[test]
    fn upgrade_101_detected() {
        assert!(ok("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n").upgrade);
        assert!(!ok("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n").upgrade);
    }
}

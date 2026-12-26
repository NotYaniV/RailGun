//! Request head parsing.

use crate::fields::{
    check_field_value, has_token, map_httparse, parse_content_length, scan_head, trim_ows,
};
use crate::{BodyFraming, HeadError, Header, MAX_HEADERS, Span};

/// A parsed request head. All byte fields are spans into the parse buffer.
#[derive(Debug, Clone)]
pub struct RequestHead {
    pub method: Span,
    pub target: Span,
    pub minor_version: u8,
    pub headers: [Header; MAX_HEADERS],
    pub header_count: u8,
    pub host: Span,
    pub framing: BodyFraming,
    pub keep_alive: bool,
    pub upgrade: bool,
    pub expect_continue: bool,
    pub idempotent: bool,
}

impl RequestHead {
    pub fn headers(&self) -> &[Header] {
        &self.headers[..self.header_count as usize]
    }

    /// The Host header value with any port removed (IPv6 literals kept whole).
    pub fn host_no_port<'b>(&self, buf: &'b [u8]) -> &'b [u8] {
        strip_port(self.host.get(buf))
    }
}

/// `host` without its port, if it has one (IPv6 literals kept whole).
pub fn strip_port(host: &[u8]) -> &[u8] {
    match host.iter().rposition(|&c| c == b':') {
        Some(i) if !host[i..].contains(&b']') => &host[..i],
        _ => host,
    }
}

/// Parse a request head from the start of `buf`.
///
/// `Ok(None)` means the head is incomplete. On success returns the head length
/// in bytes; anything after it is body or the next pipelined request.
pub fn parse_request(buf: &[u8]) -> Result<Option<(usize, RequestHead)>, HeadError> {
    let Some(end) = scan_head(buf)? else {
        return Ok(None);
    };
    let head = &buf[..end];

    let mut raw = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut req = httparse::Request::new(&mut raw);
    match req.parse(head) {
        Ok(httparse::Status::Complete(n)) if n == end => {}
        Ok(_) => return Err(HeadError::BadRequestLine),
        Err(e) => return Err(map_httparse(e, HeadError::BadRequestLine)),
    }

    let method = req.method.unwrap_or_default().as_bytes();
    let target = req.path.unwrap_or_default().as_bytes();
    if target.is_empty() || target.iter().any(|&c| c <= 0x20 || c == 0x7f) {
        return Err(HeadError::BadRequestLine);
    }
    let minor_version = req.version.unwrap_or_default();

    let mut out = RequestHead {
        method: Span::of(buf, method),
        target: Span::of(buf, target),
        minor_version,
        headers: [Header::default(); MAX_HEADERS],
        header_count: 0,
        host: Span::default(),
        framing: BodyFraming::None,
        keep_alive: false,
        upgrade: false,
        expect_continue: false,
        idempotent: matches!(
            method,
            b"GET" | b"HEAD" | b"PUT" | b"DELETE" | b"OPTIONS" | b"TRACE"
        ),
    };

    let mut content_length: Option<u64> = None;
    let mut chunked = false;
    let mut saw_host = false;
    let (mut close, mut keep_alive_tok, mut conn_upgrade, mut upgrade_val) =
        (false, false, false, false);

    for (i, h) in req.headers.iter().enumerate() {
        let name = h.name.as_bytes();
        let value = trim_ows(h.value);
        check_field_value(value)?;
        out.headers[i] = Header {
            name: Span::of(buf, name),
            value: Span::of(buf, value),
        };

        if name.eq_ignore_ascii_case(b"host") {
            if saw_host {
                return Err(HeadError::DuplicateHost);
            }
            saw_host = true;
            out.host = Span::of(buf, value);
        } else if name.eq_ignore_ascii_case(b"content-length") {
            if content_length.is_some() {
                return Err(HeadError::ConflictingContentLength);
            }
            content_length = Some(parse_content_length(value)?);
        } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
            if chunked || !value.eq_ignore_ascii_case(b"chunked") {
                return Err(HeadError::UnsupportedTransferEncoding);
            }
            chunked = true;
        } else if name.eq_ignore_ascii_case(b"connection") {
            close |= has_token(value, b"close");
            keep_alive_tok |= has_token(value, b"keep-alive");
            conn_upgrade |= has_token(value, b"upgrade");
        } else if name.eq_ignore_ascii_case(b"upgrade") {
            upgrade_val = !value.is_empty();
        } else if name.eq_ignore_ascii_case(b"expect") {
            out.expect_continue |= has_token(value, b"100-continue");
        }
    }
    out.header_count = req.headers.len() as u8;

    if content_length.is_some() && chunked {
        return Err(HeadError::LengthAndTransferEncoding);
    }
    if minor_version >= 1 && !saw_host {
        return Err(HeadError::MissingHost);
    }
    out.framing = match (chunked, content_length) {
        (true, _) => BodyFraming::Chunked,
        (false, Some(n)) => BodyFraming::Length(n),
        _ => BodyFraming::None,
    };
    out.keep_alive = !close && (minor_version >= 1 || keep_alive_tok);
    out.upgrade = conn_upgrade && upgrade_val;
    // Absolute form (RFC 9112 3.2.2): the target's authority is the host and
    // Host is ignored, so routing and the origin agree on one vhost; the
    // origin is sent the origin form.
    if let Some((authority, path)) = absolute_form(target) {
        if authority.is_empty() || authority.contains(&b'@') {
            return Err(HeadError::BadRequestLine);
        }
        out.host = Span::of(buf, authority);
        out.target = Span::of(buf, path);
    }
    Ok(Some((end, out)))
}

/// Split an `http://` / `https://` target into (authority, rest). `rest` is
/// empty or starts with `/` or `?`.
fn absolute_form(target: &[u8]) -> Option<(&[u8], &[u8])> {
    let rest = [&b"http://"[..], b"https://"].iter().find_map(|scheme| {
        let n = scheme.len();
        (target.len() >= n && target[..n].eq_ignore_ascii_case(scheme)).then(|| &target[n..])
    })?;
    let end = rest
        .iter()
        .position(|&c| c == b'/' || c == b'?')
        .unwrap_or(rest.len());
    Some(rest.split_at(end))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(s: &str) -> Result<Option<(usize, RequestHead)>, HeadError> {
        parse_request(s.as_bytes())
    }

    fn ok(s: &str) -> RequestHead {
        match parse(s) {
            Ok(Some((n, h))) => {
                assert_eq!(n, s.len(), "head length");
                h
            }
            other => panic!("expected Ok(Some), got {other:?} for {s:?}"),
        }
    }

    fn err(s: &str) -> HeadError {
        match parse(s) {
            Err(e) => e,
            other => panic!("expected Err, got {other:?} for {s:?}"),
        }
    }

    #[test]
    fn ok_basic_get() {
        let s = "GET /a HTTP/1.1\r\nHost: x\r\n\r\n";
        let h = ok(s);
        assert_eq!(h.method.get(s.as_bytes()), b"GET");
        assert_eq!(h.target.get(s.as_bytes()), b"/a");
        assert_eq!(h.minor_version, 1);
        assert_eq!(h.framing, BodyFraming::None);
        assert!(h.keep_alive);
        assert_eq!(h.headers().len(), 1);
        assert_eq!(h.host.get(s.as_bytes()), b"x");
    }

    #[test]
    fn head_length_excludes_following_bytes() {
        let s = "GET / HTTP/1.1\r\nHost: x\r\n\r\nGET /next";
        let (n, _) = parse(s).unwrap().unwrap();
        assert_eq!(n, s.len() - "GET /next".len());
    }

    #[test]
    fn incomplete_returns_none() {
        let s = "POST /p HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\n";
        for i in 0..s.len() {
            assert!(
                matches!(parse(&s[..i]), Ok(None)),
                "prefix {i} {:?}",
                &s[..i]
            );
        }
    }

    #[test]
    fn too_many_headers_431() {
        let mut s = String::from("GET / HTTP/1.1\r\nHost: x\r\n");
        for i in 0..64 {
            s.push_str(&format!("X-{i}: v\r\n"));
        }
        s.push_str("\r\n");
        let e = err(&s);
        assert_eq!(e, HeadError::TooManyHeaders);
        assert_eq!(e.status(), 431);
    }

    #[test]
    fn exactly_max_headers_ok() {
        let mut s = String::from("GET / HTTP/1.1\r\nHost: x\r\n");
        for i in 0..63 {
            s.push_str(&format!("X-{i}: v\r\n"));
        }
        s.push_str("\r\n");
        assert_eq!(ok(&s).headers().len(), 64);
    }

    // Ported case-by-case from railgun-go TestParseRequestSmuggling.
    #[test]
    fn smuggling_cases() {
        use HeadError::*;
        let cases: &[(&str, &str, HeadError)] = &[
            (
                "CL.TE",
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 6\r\nTransfer-Encoding: chunked\r\n\r\n",
                LengthAndTransferEncoding,
            ),
            (
                "TE.CL",
                "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\nContent-Length: 6\r\n\r\n",
                LengthAndTransferEncoding,
            ),
            (
                "dup CL differing",
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 6\r\nContent-Length: 5\r\n\r\n",
                ConflictingContentLength,
            ),
            (
                "dup CL identical",
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 6\r\nContent-Length: 6\r\n\r\n",
                ConflictingContentLength,
            ),
            (
                "CL comma list",
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 6, 6\r\n\r\n",
                BadContentLength,
            ),
            (
                "signed CL",
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: +6\r\n\r\n",
                BadContentLength,
            ),
            (
                "empty CL",
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: \r\n\r\n",
                BadContentLength,
            ),
            (
                "CL 19 digits",
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 1000000000000000000\r\n\r\n",
                BadContentLength,
            ),
            (
                "obs-fold",
                "GET / HTTP/1.1\r\nHost: a\r\nX-Thing: one\r\n two\r\n\r\n",
                ObsFold,
            ),
            (
                "space before colon",
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length : 6\r\n\r\n",
                BadHeaderName,
            ),
            (
                "space in name",
                "GET / HTTP/1.1\r\nHo st: a\r\n\r\n",
                BadHeaderName,
            ),
            (
                "NUL in name",
                "GET / HTTP/1.1\r\nHost: a\r\nX\x00Thing: v\r\n\r\n",
                BadHeaderName,
            ),
            (
                "empty name",
                "GET / HTTP/1.1\r\nHost: a\r\n: v\r\n\r\n",
                BadHeaderName,
            ),
            (
                "bare LF header",
                "GET / HTTP/1.1\r\nHost: a\nContent-Length: 6\r\n\r\n",
                BareLf,
            ),
            (
                "bare LF request line",
                "GET / HTTP/1.1\nHost: a\r\n\r\n",
                BareLf,
            ),
            ("bare LF everywhere", "GET / HTTP/1.1\nHost: x\n\n", BareLf),
            ("bare CR", "GET / HTTP/1.1\r\nHost: a\rb\r\n\r\n", BareCr),
            (
                "TE last not chunked",
                "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked, gzip\r\n\r\n",
                UnsupportedTransferEncoding,
            ),
            (
                "TE gzip, chunked",
                "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: gzip, chunked\r\n\r\n",
                UnsupportedTransferEncoding,
            ),
            (
                "TE identity",
                "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: identity\r\n\r\n",
                UnsupportedTransferEncoding,
            ),
            (
                "TE twice",
                "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n",
                UnsupportedTransferEncoding,
            ),
            (
                "two Host",
                "GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
                DuplicateHost,
            ),
            ("no Host 1.1", "GET / HTTP/1.1\r\n\r\n", MissingHost),
            (
                "two spaces request line",
                "GET  / HTTP/1.1\r\nHost: a\r\n\r\n",
                BadRequestLine,
            ),
            (
                "tab separator",
                "GET\t/ HTTP/1.1\r\nHost: a\r\n\r\n",
                BadRequestLine,
            ),
            (
                "control in target",
                "GET /a\x01b HTTP/1.1\r\nHost: a\r\n\r\n",
                BadRequestLine,
            ),
            ("HTTP/2.0", "GET / HTTP/2.0\r\nHost: a\r\n\r\n", BadVersion),
            ("HTTP/1.2", "GET / HTTP/1.2\r\nHost: a\r\n\r\n", BadVersion),
            (
                "control in value",
                "GET / HTTP/1.1\r\nHost: a\r\nX-Thing: bad\x01value\r\n\r\n",
                BadHeaderValue,
            ),
            (
                "DEL in value",
                "GET / HTTP/1.1\r\nHost: a\r\nX-Thing: bad\x7fvalue\r\n\r\n",
                BadHeaderValue,
            ),
        ];
        for (name, input, want) in cases {
            assert_eq!(err(input), *want, "case {name}");
        }
    }

    #[test]
    fn statuses() {
        assert_eq!(HeadError::BadVersion.status(), 505);
        assert_eq!(HeadError::UnsupportedTransferEncoding.status(), 501);
        assert_eq!(HeadError::LengthAndTransferEncoding.status(), 400);
        assert_eq!(HeadError::HeadTooLarge.status(), 431);
    }

    #[test]
    fn content_length_framing() {
        let h = ok("POST / HTTP/1.1\r\nHost: a\r\ncontent-length: 42\r\n\r\n");
        assert_eq!(h.framing, BodyFraming::Length(42));
    }

    #[test]
    fn explicit_content_length_zero_is_kept() {
        let h = ok("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\n\r\n");
        assert_eq!(h.framing, BodyFraming::Length(0));
    }

    #[test]
    fn chunked_framing_case_insensitive() {
        let h = ok("POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: Chunked\r\n\r\n");
        assert_eq!(h.framing, BodyFraming::Chunked);
    }

    #[test]
    fn http10_without_host_ok() {
        let h = ok("GET / HTTP/1.0\r\n\r\n");
        assert_eq!(h.minor_version, 0);
        assert!(h.host.is_empty());
    }

    #[test]
    fn http10_defaults_to_close() {
        assert!(!ok("GET / HTTP/1.0\r\n\r\n").keep_alive);
    }

    #[test]
    fn connection_keep_alive_http10() {
        assert!(ok("GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n").keep_alive);
    }

    #[test]
    fn connection_close_http11() {
        assert!(!ok("GET / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n").keep_alive);
        assert!(!ok("GET / HTTP/1.1\r\nHost: a\r\nConnection: x-foo, Close\r\n\r\n").keep_alive);
    }

    #[test]
    fn upgrade_detected() {
        let h =
            ok("GET /ws HTTP/1.1\r\nHost: a\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n");
        assert!(h.upgrade);
        // Upgrade header without the Connection token is not an upgrade.
        assert!(!ok("GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\n\r\n").upgrade);
    }

    #[test]
    fn expect_continue_detected() {
        let h =
            ok("POST / HTTP/1.1\r\nHost: a\r\nExpect: 100-continue\r\nContent-Length: 3\r\n\r\n");
        assert!(h.expect_continue);
    }

    #[test]
    fn idempotent_methods() {
        for m in ["GET", "HEAD", "PUT", "DELETE", "OPTIONS", "TRACE"] {
            assert!(
                ok(&format!("{m} / HTTP/1.1\r\nHost: a\r\n\r\n")).idempotent,
                "{m}"
            );
        }
        for m in ["POST", "PATCH"] {
            assert!(
                !ok(&format!("{m} / HTTP/1.1\r\nHost: a\r\n\r\n")).idempotent,
                "{m}"
            );
        }
    }

    #[test]
    fn host_no_port() {
        let s = "GET / HTTP/1.1\r\nHost: [::1]:8080\r\n\r\n";
        assert_eq!(ok(s).host_no_port(s.as_bytes()), b"[::1]");
        let s = "GET / HTTP/1.1\r\nHost: [::1]\r\n\r\n";
        assert_eq!(ok(s).host_no_port(s.as_bytes()), b"[::1]");
        let s = "GET / HTTP/1.1\r\nHost: Example.COM:80\r\n\r\n";
        assert_eq!(ok(s).host_no_port(s.as_bytes()), b"Example.COM");
    }

    #[test]
    fn header_value_ows_trimmed() {
        let s = "GET / HTTP/1.1\r\nHost:  \t a.test \t\r\n\r\n";
        assert_eq!(ok(s).host.get(s.as_bytes()), b"a.test");
    }
}

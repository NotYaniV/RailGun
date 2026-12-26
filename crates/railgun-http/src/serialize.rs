//! Message-head serialisation for both hops.
//!
//! There are TWO `Connection` headers in play, and confusing them is the most
//! common misreading of this module (two reviewers of the Go predecessor each
//! wrote a test asserting the wrong one). The CLIENT's `Connection` header
//! describes the client-to-proxy hop: it is stripped, as is every header it
//! names. The `Connection` header emitted toward the origin describes the
//! proxy-to-origin hop, a pooled connection whose fate is the proxy's
//! decision. So the origin always sees a `Connection` header, and it is never
//! the client's.
//!
//! Framing headers are re-emitted from the parsed semantics rather than
//! copied, so the bytes on the upstream connection say exactly what this proxy
//! concluded the message meant. Copying the originals would leave room for the
//! origin to reach a different conclusion, which is the whole smuggling class.

use crate::fields::has_token;
use crate::{BodyFraming, Header, RequestHead, ResponseHead};

const HOP_BY_HOP: &[&[u8]] = &[
    b"connection",
    b"keep-alive",
    b"proxy-connection",
    b"te",
    b"trailer",
    b"transfer-encoding",
    b"upgrade",
];

/// Serialise `req` (parsed from `buf`) for the upstream hop: version
/// normalised to HTTP/1.1, hop-by-hop headers dropped, framing re-emitted,
/// and `Connection: keep-alive` (or the upgrade pair) for the pooled hop.
///
/// Precondition: `req.host` is non-empty. HTTP/1.0 permits omitting Host, but
/// the output is HTTP/1.1, which requires it; the proxy rejects host-less
/// requests before routing. The output may carry up to two more header fields
/// than the input (`Connection`, and `Transfer-Encoding` re-emitted).
pub fn append_request_head(dst: &mut Vec<u8>, buf: &[u8], req: &RequestHead) {
    dst.extend_from_slice(req.method.get(buf));
    dst.push(b' ');
    let target = req.target.get(buf);
    // Origin form of an absolute-form target with no path: "/" (or "/?q").
    if target.first().is_none_or(|&c| c == b'?') {
        dst.push(b'/');
    }
    dst.extend_from_slice(target);
    dst.extend_from_slice(b" HTTP/1.1\r\nHost: ");
    // Host comes from the parse (the vhost the proxy routed on), never from
    // the header list, which a `Connection: Host` could strip.
    dst.extend_from_slice(req.host.get(buf));
    dst.extend_from_slice(b"\r\n");

    let headers = req.headers();
    for h in headers {
        let name = h.name.get(buf);
        if name.eq_ignore_ascii_case(b"content-length")
            || name.eq_ignore_ascii_case(b"host")
            || skip(name, buf, headers)
        {
            continue;
        }
        push_header(dst, buf, h);
    }
    match req.framing {
        BodyFraming::Chunked => dst.extend_from_slice(b"Transfer-Encoding: chunked\r\n"),
        BodyFraming::Length(n) => {
            dst.extend_from_slice(b"Content-Length: ");
            push_u64(dst, n);
            dst.extend_from_slice(b"\r\n");
        }
        BodyFraming::None | BodyFraming::UntilClose => {}
    }
    if req.upgrade {
        // An upgrade asks to change the next hop's protocol, so the two
        // hop-by-hop headers that say so must be re-emitted, or the origin
        // sees an ordinary request and the upgrade silently never happens.
        let protocol = find(buf, headers, b"upgrade").unwrap_or_default();
        dst.extend_from_slice(b"Connection: Upgrade\r\nUpgrade: ");
        dst.extend_from_slice(protocol);
        dst.extend_from_slice(b"\r\n\r\n");
        return;
    }
    dst.extend_from_slice(b"Connection: keep-alive\r\n\r\n");
}

/// Serialise `resp` (parsed from `buf`) for the downstream hop.
///
/// Framing is re-emitted from the parse: `Content-Length` as parsed (a HEAD
/// response keeps it, the client is entitled to see it) and
/// `Transfer-Encoding: chunked`, so a `Connection` header naming either
/// cannot strip the framing the proxy relays by. A 101 upgrade is copied
/// verbatim so `Connection`/`Upgrade` survive.
pub fn append_response_head(dst: &mut Vec<u8>, buf: &[u8], resp: &ResponseHead, close: bool) {
    response_head(dst, buf, resp, close, true);
}

/// The head for an HTTP/1.0 client of a chunked response: no
/// Transfer-Encoding (1.0 has none, RFC 9112 6.1); the caller relays the
/// decoded body and closes the connection to end it.
pub fn append_response_head_dechunked(dst: &mut Vec<u8>, buf: &[u8], resp: &ResponseHead) {
    response_head(dst, buf, resp, true, false);
}

fn response_head(dst: &mut Vec<u8>, buf: &[u8], resp: &ResponseHead, close: bool, te: bool) {
    dst.extend_from_slice(b"HTTP/1.1 ");
    push_u64(dst, u64::from(resp.status));
    dst.push(b' ');
    dst.extend_from_slice(resp.reason.get(buf));
    dst.extend_from_slice(b"\r\n");

    let headers = resp.headers();
    if resp.upgrade {
        for h in headers {
            push_header(dst, buf, h);
        }
        dst.extend_from_slice(b"\r\n");
        return;
    }
    for h in headers {
        let name = h.name.get(buf);
        if name.eq_ignore_ascii_case(b"content-length") || skip(name, buf, headers) {
            continue;
        }
        push_header(dst, buf, h);
    }
    if resp.chunked {
        if te {
            dst.extend_from_slice(b"Transfer-Encoding: chunked\r\n");
        }
    } else if let Some(n) = resp.content_length {
        dst.extend_from_slice(b"Content-Length: ");
        push_u64(dst, n);
        dst.extend_from_slice(b"\r\n");
    }
    dst.extend_from_slice(if close {
        b"Connection: close\r\n\r\n".as_slice()
    } else {
        b"Connection: keep-alive\r\n\r\n".as_slice()
    });
}

/// A minimal body-less response the proxy generates itself; always closes.
pub fn append_error_response(dst: &mut Vec<u8>, status: u16) {
    dst.extend_from_slice(b"HTTP/1.1 ");
    push_u64(dst, u64::from(status));
    dst.push(b' ');
    dst.extend_from_slice(reason_phrase(status));
    dst.extend_from_slice(b"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
}

fn reason_phrase(status: u16) -> &'static [u8] {
    match status {
        400 => b"Bad Request",
        404 => b"Not Found",
        405 => b"Method Not Allowed",
        408 => b"Request Timeout",
        413 => b"Content Too Large",
        431 => b"Request Header Fields Too Large",
        500 => b"Internal Server Error",
        501 => b"Not Implemented",
        502 => b"Bad Gateway",
        503 => b"Service Unavailable",
        504 => b"Gateway Timeout",
        505 => b"HTTP Version Not Supported",
        _ => b"Error",
    }
}

/// Whether `name` describes a single hop by definition (RFC 9110 7.6.1).
pub fn is_hop_by_hop(name: &[u8]) -> bool {
    HOP_BY_HOP.iter().any(|h| name.eq_ignore_ascii_case(h))
}

/// Hop-by-hop, or named in any `Connection` header of the same message.
pub(crate) fn skip(name: &[u8], buf: &[u8], headers: &[Header]) -> bool {
    is_hop_by_hop(name)
        || headers.iter().any(|h| {
            h.name.get(buf).eq_ignore_ascii_case(b"connection") && has_token(h.value.get(buf), name)
        })
}

fn find<'b>(buf: &'b [u8], headers: &[Header], name: &[u8]) -> Option<&'b [u8]> {
    headers
        .iter()
        .find(|h| h.name.get(buf).eq_ignore_ascii_case(name))
        .map(|h| h.value.get(buf))
}

fn push_header(dst: &mut Vec<u8>, buf: &[u8], h: &Header) {
    dst.extend_from_slice(h.name.get(buf));
    dst.extend_from_slice(b": ");
    dst.extend_from_slice(h.value.get(buf));
    dst.extend_from_slice(b"\r\n");
}

fn push_u64(dst: &mut Vec<u8>, mut n: u64) {
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    loop {
        i -= 1;
        tmp[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    dst.extend_from_slice(&tmp[i..]);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{parse_request, parse_response};

    fn req_out(input: &str) -> String {
        let (_, h) = parse_request(input.as_bytes()).unwrap().unwrap();
        let mut out = Vec::new();
        append_request_head(&mut out, input.as_bytes(), &h);
        String::from_utf8(out).unwrap()
    }

    fn resp_out(input: &str, close: bool) -> String {
        let (_, h) = parse_response(input.as_bytes()).unwrap().unwrap();
        let mut out = Vec::new();
        append_response_head(&mut out, input.as_bytes(), &h, close);
        String::from_utf8(out).unwrap()
    }

    fn count(hay: &str, needle: &str) -> usize {
        hay.to_ascii_lowercase()
            .matches(&needle.to_ascii_lowercase())
            .count()
    }

    #[test]
    fn connection_named_headers_stripped() {
        let out = req_out(
            "GET / HTTP/1.1\r\nHost: a\r\nConnection: close, X-Secret\r\nX-Secret: s\r\nX-Keep: k\r\n\r\n",
        );
        assert_eq!(count(&out, "x-secret"), 0, "{out}");
        assert_eq!(count(&out, "x-keep: k"), 1, "{out}");
        assert_eq!(count(&out, "connection: close"), 0, "{out}");
    }

    #[test]
    fn hop_by_hop_headers_stripped() {
        let out = req_out(
            "GET / HTTP/1.1\r\nHost: a\r\nKeep-Alive: timeout=5\r\nProxy-Connection: keep-alive\r\nTE: trailers\r\nTrailer: X\r\nUpgrade: h2c\r\n\r\n",
        );
        for h in [
            "keep-alive: timeout",
            "proxy-connection",
            "te: trailers",
            "trailer:",
            "upgrade:",
        ] {
            assert_eq!(count(&out, h), 0, "{h} in {out}");
        }
    }

    #[test]
    fn single_content_length_forwarded() {
        let out = req_out("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 5\r\n\r\n");
        assert_eq!(count(&out, "content-length:"), 1, "{out}");
        assert_eq!(count(&out, "content-length: 5\r\n"), 1, "{out}");
    }

    #[test]
    fn explicit_zero_content_length_forwarded() {
        let out = req_out("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\n\r\n");
        assert_eq!(count(&out, "content-length: 0\r\n"), 1, "{out}");
    }

    #[test]
    fn chunked_reemitted_once() {
        let out = req_out("POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n");
        assert_eq!(count(&out, "transfer-encoding: chunked\r\n"), 1, "{out}");
    }

    #[test]
    fn upstream_hop_is_keep_alive() {
        let out = req_out("GET / HTTP/1.0\r\nHost: a\r\n\r\n");
        assert!(out.starts_with("GET / HTTP/1.1\r\n"), "{out}");
        assert_eq!(count(&out, "connection: keep-alive\r\n"), 1, "{out}");
        assert!(out.ends_with("\r\n\r\n"));
    }

    #[test]
    fn upgrade_request_reemits_connection_and_upgrade() {
        let out = req_out(
            "GET /ws HTTP/1.1\r\nHost: a\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: k\r\n\r\n",
        );
        assert_eq!(count(&out, "connection: upgrade\r\n"), 1, "{out}");
        assert_eq!(count(&out, "upgrade: websocket\r\n"), 1, "{out}");
        assert_eq!(count(&out, "keep-alive"), 0, "{out}");
        assert_eq!(count(&out, "sec-websocket-key: k"), 1, "{out}");
    }

    #[test]
    fn round_trip_preserves_method_target_and_end_to_end_headers() {
        let input = "PUT /x?y=1 HTTP/1.1\r\nHost: a.test\r\nX-A: 1\r\nContent-Length: 3\r\n\r\n";
        let out = req_out(input);
        let (_, h) = parse_request(out.as_bytes()).unwrap().unwrap();
        let b = out.as_bytes();
        assert_eq!(h.method.get(b), b"PUT");
        assert_eq!(h.target.get(b), b"/x?y=1");
        assert_eq!(h.host.get(b), b"a.test");
        assert_eq!(h.framing, BodyFraming::Length(3));
        assert_eq!(count(&out, "x-a: 1\r\n"), 1);
    }

    #[test]
    fn response_keeps_status_reason_and_length() {
        let out = resp_out(
            "HTTP/1.1 404 Not Found\r\nContent-Length: 3\r\nX-A: 1\r\n\r\n",
            false,
        );
        assert!(out.starts_with("HTTP/1.1 404 Not Found\r\n"), "{out}");
        assert_eq!(count(&out, "content-length: 3\r\n"), 1, "{out}");
        assert_eq!(count(&out, "connection: keep-alive\r\n"), 1, "{out}");
    }

    #[test]
    fn response_close_and_named_headers_stripped() {
        let out = resp_out(
            "HTTP/1.1 200 OK\r\nConnection: X-Internal\r\nX-Internal: i\r\nTransfer-Encoding: chunked\r\n\r\n",
            true,
        );
        assert_eq!(count(&out, "x-internal"), 0, "{out}");
        assert_eq!(count(&out, "connection: close\r\n"), 1, "{out}");
        assert_eq!(count(&out, "transfer-encoding: chunked\r\n"), 1, "{out}");
    }

    #[test]
    fn response_101_upgrade_kept_verbatim() {
        let out = resp_out(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: a\r\n\r\n",
            false,
        );
        assert_eq!(count(&out, "connection: upgrade\r\n"), 1, "{out}");
        assert_eq!(count(&out, "upgrade: websocket\r\n"), 1, "{out}");
        assert_eq!(count(&out, "keep-alive"), 0, "{out}");
    }

    #[test]
    fn error_response_is_closed_and_bodyless() {
        let mut out = Vec::new();
        append_error_response(&mut out, 431);
        let s = String::from_utf8(out).unwrap();
        assert!(
            s.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
            "{s}"
        );
        assert_eq!(count(&s, "content-length: 0\r\n"), 1);
        assert_eq!(count(&s, "connection: close\r\n"), 1);
        assert!(s.ends_with("\r\n\r\n"));
        let (_, h) = parse_response(s.as_bytes()).unwrap().unwrap();
        assert_eq!(h.status, 431);
        assert!(!h.keep_alive);
    }
}

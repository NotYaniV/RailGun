//! Header validation shared by request and response parsing.
//!
//! httparse tokenises; these checks enforce what httparse leaves lenient
//! (bare LF line endings, bare CR, obs-fold, control bytes in values).

use crate::HeadError;

/// Find the end of a message head (the index just past `\r\n\r\n`), rejecting
/// bare CR, bare LF and obs-fold as soon as they appear, even before the head
/// is complete — a peer sending `\n`-only line endings must get an error, not
/// a wait until the buffer fills.
pub(crate) fn scan_head(buf: &[u8]) -> Result<Option<usize>, HeadError> {
    let n = buf.len();
    let mut i = 0;
    while i < n {
        match buf[i] {
            b'\r' => {
                if i + 1 < n && buf[i + 1] != b'\n' {
                    return Err(HeadError::BareCr);
                }
            }
            b'\n' => {
                if i == 0 || buf[i - 1] != b'\r' {
                    return Err(HeadError::BareLf);
                }
                // Empty line: end of head.
                if i >= 3 && buf[i - 2] == b'\n' {
                    return Ok(Some(i + 1));
                }
                // A line starting with SP/HTAB continues the previous one.
                if i + 1 < n && (buf[i + 1] == b' ' || buf[i + 1] == b'\t') {
                    return Err(HeadError::ObsFold);
                }
            }
            _ => {}
        }
        i += 1;
    }
    Ok(None)
}

/// RFC 9110 token characters.
pub(crate) fn is_token(v: &[u8]) -> bool {
    !v.is_empty()
        && v.iter()
            .all(|&c| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c))
}

pub(crate) fn is_ows(c: u8) -> bool {
    c == b' ' || c == b'\t'
}

pub(crate) fn trim_ows(mut v: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = v {
        if !is_ows(*first) {
            break;
        }
        v = rest;
    }
    while let [rest @ .., last] = v {
        if !is_ows(*last) {
            break;
        }
        v = rest;
    }
    v
}

/// Field values may contain HTAB, visible ASCII, SP and obs-text (0x80+);
/// any other control byte or DEL is rejected.
pub(crate) fn check_field_value(v: &[u8]) -> Result<(), HeadError> {
    if v.iter().any(|&c| (c < 0x20 && c != b'\t') || c == 0x7f) {
        return Err(HeadError::BadHeaderValue);
    }
    Ok(())
}

/// Content-Length: 1 to 18 ASCII digits, nothing else (no sign, no list).
pub(crate) fn parse_content_length(v: &[u8]) -> Result<u64, HeadError> {
    if v.is_empty() || v.len() > 18 || !v.iter().all(u8::is_ascii_digit) {
        return Err(HeadError::BadContentLength);
    }
    Ok(v.iter()
        .fold(0u64, |acc, &d| acc * 10 + u64::from(d - b'0')))
}

/// Whether comma-separated list `v` contains `tok` (ASCII case-insensitive).
pub(crate) fn has_token(v: &[u8], tok: &[u8]) -> bool {
    v.split(|&c| c == b',')
        .any(|part| trim_ows(part).eq_ignore_ascii_case(tok))
}

pub(crate) fn map_httparse(e: httparse::Error, line_err: HeadError) -> HeadError {
    match e {
        httparse::Error::HeaderName => HeadError::BadHeaderName,
        httparse::Error::HeaderValue => HeadError::BadHeaderValue,
        httparse::Error::NewLine => HeadError::BareLf,
        httparse::Error::TooManyHeaders => HeadError::TooManyHeaders,
        httparse::Error::Version => HeadError::BadVersion,
        _ => line_err,
    }
}

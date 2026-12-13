#![no_main]
//! parse_response never panics, and re-parsing the downstream serialisation
//! yields the same status and framing.
use libfuzzer_sys::fuzz_target;
use railgun_http::{MAX_HEADERS, append_response_head, parse_response};

fuzz_target!(|data: &[u8]| {
    let Ok(Some((n, h))) = parse_response(data) else { return };
    assert!(n <= data.len());
    // The proxy adds up to two headers of its own (ledger F2).
    if h.headers().len() > MAX_HEADERS - 2 {
        return;
    }
    let mut out = Vec::new();
    append_response_head(&mut out, data, &h, false);
    let (_, h2) = match parse_response(&out) {
        Ok(Some(v)) => v,
        other => panic!("re-parse failed: {other:?}\n{}", String::from_utf8_lossy(&out)),
    };
    assert_eq!(h.status, h2.status);
    assert_eq!(h.framing(b"GET"), h2.framing(b"GET"));
});

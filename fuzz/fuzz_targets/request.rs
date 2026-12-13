#![no_main]
//! parse_request never panics, and a parsed request survives serialisation:
//! re-parsing what we would send upstream yields the same method, target,
//! host and framing. A mismatch means the origin could read a different
//! message than the proxy did — the smuggling class.
use libfuzzer_sys::fuzz_target;
use railgun_http::{BodyFraming, MAX_HEADERS, append_request_head, parse_request};

fuzz_target!(|data: &[u8]| {
    let Ok(Some((n, h))) = parse_request(data) else { return };
    assert!(n <= data.len());
    // Preconditions of append_request_head, enforced by the proxy before it
    // serialises (see the ledger: F1 host-less requests get 400, F2 the proxy
    // adds up to two headers of its own).
    if h.host.is_empty() || h.headers().len() > MAX_HEADERS - 2 {
        return;
    }
    let mut out = Vec::new();
    append_request_head(&mut out, data, &h);
    let (m, h2) = match parse_request(&out) {
        Ok(Some(v)) => v,
        other => panic!("re-parse failed: {other:?}\n{}", String::from_utf8_lossy(&out)),
    };
    assert_eq!(m, out.len());
    assert_eq!(h.method.get(data), h2.method.get(&out));
    assert_eq!(h.target.get(data), h2.target.get(&out));
    assert_eq!(h.host.get(data), h2.host.get(&out));
    assert_eq!(h.upgrade, h2.upgrade);
    // Bodyless HTTP/1.0 requests stay bodyless; everything else is preserved.
    match h.framing {
        BodyFraming::None => assert_eq!(h2.framing, BodyFraming::None),
        f => assert_eq!(f, h2.framing),
    }
});

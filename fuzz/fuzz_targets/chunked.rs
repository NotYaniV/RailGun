#![no_main]
//! Splitting the input at any point and scanning in two calls gives the same
//! result as one call: the scanner's state machine is split-invariant, so a
//! body's end is found identically however the network fragments it.
use libfuzzer_sys::fuzz_target;
use railgun_http::ChunkScanner;

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    let split = data[0] as usize % data.len();
    let input = &data[1..];
    let split = split.min(input.len());

    let whole = ChunkScanner::default().scan(input);

    let mut s = ChunkScanner::default();
    let two = s.scan(&input[..split]).and_then(|(n1, done)| {
        if done {
            return Ok((n1, true));
        }
        assert_eq!(n1, split, "partial scan must consume all input");
        s.scan(&input[split..]).map(|(n2, d)| (n1 + n2, d))
    });
    match (whole, two) {
        (Ok(a), Ok(b)) => assert_eq!(a, b),
        (Err(_), Err(_)) => {}
        (a, b) => panic!("whole {a:?} vs split {b:?}"),
    }
});

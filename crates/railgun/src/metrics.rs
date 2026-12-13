//! Per-core metrics. Each `CoreMetrics` has exactly one writer (its core), so
//! counters are bumped with a relaxed load + store rather than a locked
//! read-modify-write; the control thread only reads.
//!
//! Counters are always on. Latency needs two clock reads per request, so it is
//! sampled: 1 in `sample_every` requests (0 turns it off).

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Latency histogram buckets: bucket `i` holds samples below 2^i µs, so the
/// top bucket covers ~36 minutes and anything slower.
pub const LATENCY_BUCKETS: usize = 32;

/// Default sampling: 1 in 64 requests.
pub const DEFAULT_SAMPLE_EVERY: u64 = 64;

#[derive(Debug)]
#[repr(align(128))]
pub struct CoreMetrics {
    pub accepts: AtomicU64,
    pub requests: AtomicU64,
    pub responses_2xx: AtomicU64,
    pub responses_3xx: AtomicU64,
    pub responses_4xx: AtomicU64,
    pub responses_5xx: AtomicU64,
    pub upstream_connects: AtomicU64,
    pub upstream_errors: AtomicU64,
    pub bytes_in: AtomicU64,
    pub bytes_out: AtomicU64,
    pub latency_buckets: [AtomicU64; LATENCY_BUCKETS],
    pub latency_sum_us: AtomicU64,
    /// Record latency for 1 in `sample_every` requests; 0 = never.
    pub sample_every: u64,
}

impl Default for CoreMetrics {
    fn default() -> Self {
        Self::new(DEFAULT_SAMPLE_EVERY)
    }
}

/// Single-writer increment: no lock prefix, no cache-line contention.
#[inline]
pub fn bump(c: &AtomicU64, n: u64) {
    c.store(c.load(Ordering::Relaxed).wrapping_add(n), Ordering::Relaxed);
}

fn get(c: &AtomicU64) -> u64 {
    c.load(Ordering::Relaxed)
}

impl CoreMetrics {
    pub fn new(sample_every: u64) -> Self {
        Self {
            accepts: AtomicU64::new(0),
            requests: AtomicU64::new(0),
            responses_2xx: AtomicU64::new(0),
            responses_3xx: AtomicU64::new(0),
            responses_4xx: AtomicU64::new(0),
            responses_5xx: AtomicU64::new(0),
            upstream_connects: AtomicU64::new(0),
            upstream_errors: AtomicU64::new(0),
            bytes_in: AtomicU64::new(0),
            bytes_out: AtomicU64::new(0),
            latency_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            latency_sum_us: AtomicU64::new(0),
            sample_every,
        }
    }

    /// Count a new request; true if its latency should be sampled.
    #[inline]
    pub fn request(&self) -> bool {
        let n = get(&self.requests);
        self.requests.store(n.wrapping_add(1), Ordering::Relaxed);
        self.sample_every != 0 && n.is_multiple_of(self.sample_every)
    }

    #[inline]
    pub fn response(&self, status: u16) {
        match status {
            200..=299 => bump(&self.responses_2xx, 1),
            300..=399 => bump(&self.responses_3xx, 1),
            400..=499 => bump(&self.responses_4xx, 1),
            500..=599 => bump(&self.responses_5xx, 1),
            _ => {}
        }
    }

    pub fn latency(&self, d: Duration) {
        let us = d.as_micros().min(u64::MAX as u128) as u64;
        bump(&self.latency_buckets[bucket(us)], 1);
        bump(&self.latency_sum_us, us);
    }
}

/// The histogram bucket for `us` microseconds: the smallest `i` with
/// `us < 2^i`, capped at the top bucket.
fn bucket(us: u64) -> usize {
    ((u64::BITS - us.leading_zeros()) as usize).min(LATENCY_BUCKETS - 1)
}

/// Prometheus text exposition of all cores: counters summed, plus a `core`
/// label on `railgun_requests_total` (summing those gives the total, so no
/// unlabelled total is emitted to double-count under `sum()`).
pub fn render_prometheus(cores: &[Arc<CoreMetrics>], out: &mut String) {
    let sum = |f: fn(&CoreMetrics) -> &AtomicU64| cores.iter().map(|c| get(f(c))).sum::<u64>();

    let _ = writeln!(out, "# TYPE railgun_requests_total counter");
    for (i, c) in cores.iter().enumerate() {
        let _ = writeln!(
            out,
            "railgun_requests_total{{core=\"{i}\"}} {}",
            get(&c.requests)
        );
    }
    let _ = writeln!(out, "# TYPE railgun_responses_total counter");
    for (class, f) in [
        (
            "2xx",
            (|c| &c.responses_2xx) as fn(&CoreMetrics) -> &AtomicU64,
        ),
        ("3xx", |c| &c.responses_3xx),
        ("4xx", |c| &c.responses_4xx),
        ("5xx", |c| &c.responses_5xx),
    ] {
        let _ = writeln!(
            out,
            "railgun_responses_total{{class=\"{class}\"}} {}",
            sum(f)
        );
    }
    for (name, f) in [
        (
            "railgun_accepts_total",
            (|c| &c.accepts) as fn(&CoreMetrics) -> &AtomicU64,
        ),
        ("railgun_upstream_connects_total", |c| &c.upstream_connects),
        ("railgun_upstream_errors_total", |c| &c.upstream_errors),
        ("railgun_bytes_in_total", |c| &c.bytes_in),
        ("railgun_bytes_out_total", |c| &c.bytes_out),
    ] {
        let _ = writeln!(out, "# TYPE {name} counter\n{name} {}", sum(f));
    }

    let _ = writeln!(out, "# TYPE railgun_latency_seconds histogram");
    let mut cumulative = 0;
    for i in 0..LATENCY_BUCKETS - 1 {
        cumulative += cores
            .iter()
            .map(|c| get(&c.latency_buckets[i]))
            .sum::<u64>();
        let le = (1u64 << i) as f64 / 1e6;
        let _ = writeln!(
            out,
            "railgun_latency_seconds_bucket{{le=\"{le}\"}} {cumulative}"
        );
    }
    cumulative += cores
        .iter()
        .map(|c| get(&c.latency_buckets[LATENCY_BUCKETS - 1]))
        .sum::<u64>();
    let _ = writeln!(
        out,
        "railgun_latency_seconds_bucket{{le=\"+Inf\"}} {cumulative}"
    );
    let sum_s = sum(|c| &c.latency_sum_us) as f64 / 1e6;
    let _ = writeln!(out, "railgun_latency_seconds_sum {sum_s}");
    let _ = writeln!(out, "railgun_latency_seconds_count {cumulative}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_are_powers_of_two() {
        assert_eq!(bucket(0), 0);
        assert_eq!(bucket(1), 1);
        assert_eq!(bucket(3), 2);
        assert_eq!(bucket(4), 3);
        assert_eq!(bucket(u64::MAX), LATENCY_BUCKETS - 1);
    }

    #[test]
    fn sampling_is_one_in_n() {
        let m = CoreMetrics::new(4);
        let sampled = (0..100).filter(|_| m.request()).count();
        assert_eq!(sampled, 25);
        let off = CoreMetrics::new(0);
        assert!((0..100).all(|_| !off.request()));
    }
}

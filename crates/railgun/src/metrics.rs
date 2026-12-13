//! Per-core metrics. Each `CoreMetrics` has exactly one writer (its core), so
//! counters are bumped with a relaxed load + store rather than a locked
//! read-modify-write; the control thread only reads.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default, Debug)]
#[repr(align(128))]
pub struct CoreMetrics {
    pub accepts: AtomicU64,
}

/// Single-writer increment: no lock prefix, no cache-line contention.
#[inline]
pub fn bump(c: &AtomicU64, n: u64) {
    c.store(c.load(Ordering::Relaxed).wrapping_add(n), Ordering::Relaxed);
}

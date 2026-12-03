//! Issue #917: a fixed-bucket histogram the server renders on `/metrics`:
//! the store's commit time and the memory route's bytes per request.

use std::sync::atomic::{AtomicU64, Ordering};

/// `pulsus_recent_commit_seconds`' bounds, in nanoseconds: 0.0005, 0.001,
/// 0.002, 0.005, 0.01, 0.025, 0.05 and 0.1 s.
pub const COMMIT_SECONDS_BOUNDS_NS: [u64; 8] = [
    500_000,
    1_000_000,
    2_000_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
];

const MIB: u64 = 1 << 20;

/// `pulsus_recent_request_bytes`' bounds: 1, 4, 16, 32, 64 and 128 MiB.
pub const REQUEST_BYTES_BOUNDS: [u64; 6] = [MIB, 4 * MIB, 16 * MIB, 32 * MIB, 64 * MIB, 128 * MIB];

/// Counts per bucket (the last one past every bound), their sum and count.
#[derive(Debug)]
pub struct Buckets {
    bounds: &'static [u64],
    counts: Box<[AtomicU64]>,
    sum: AtomicU64,
}

/// What [`Buckets`] held when read: `counts[i]` the observations in bucket
/// `i` alone (not cumulative), `counts[bounds.len()]` those past every bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketsSnapshot {
    pub bounds: &'static [u64],
    pub counts: Vec<u64>,
    pub sum: u64,
    pub count: u64,
}

impl Buckets {
    pub fn new(bounds: &'static [u64]) -> Self {
        Buckets {
            bounds,
            counts: (0..=bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            sum: AtomicU64::new(0),
        }
    }

    /// Counts `value` in the first bucket whose bound is at least it.
    pub fn observe(&self, value: u64) {
        let i = self.bounds.partition_point(|b| *b < value);
        self.counts[i].fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(value, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> BucketsSnapshot {
        let counts: Vec<u64> = self
            .counts
            .iter()
            .map(|c| c.load(Ordering::Relaxed))
            .collect();
        BucketsSnapshot {
            bounds: self.bounds,
            count: counts.iter().sum(),
            counts,
            sum: self.sum.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A value on a bound falls in that bound's bucket; one past every
    /// bound in the last.
    #[test]
    fn a_value_lands_in_the_first_bucket_at_least_it() {
        let b = Buckets::new(&REQUEST_BYTES_BOUNDS);
        b.observe(1);
        b.observe(MIB);
        b.observe(MIB + 1);
        b.observe(32 * MIB);
        b.observe(129 * MIB);
        let s = b.snapshot();
        assert_eq!(s.counts, vec![2, 1, 0, 1, 0, 0, 1]);
        assert_eq!(s.count, 5);
        assert_eq!(s.sum, 1 + MIB + MIB + 1 + 32 * MIB + 129 * MIB);
    }
}

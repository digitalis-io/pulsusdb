//! Issue #917: the metric samples this server's own landing inserts
//! committed in the last [`WINDOW_MS`], per tenant and series id.
//!
//! A sample is held exactly as ClickHouse stores it: a float as its value
//! bits, a native histogram as its stored columns. Nothing else is held, so
//! a series costs its samples and one map slot.
//!
//! **What the store vouches for.** For a tenant, every sample this server
//! committed with a stamp from [`PromqlStore::complete_since`] onwards is
//! here. The bound is the latest of: the store's start plus [`FUTURE_MS`];
//! now less [`WINDOW_MS`]; one millisecond past a sample stamped more than
//! [`FUTURE_MS`] after it was received (not kept); one millisecond past the
//! newest sample of an insert whose outcome is unknown; and the end of a
//! minute dropped for the budget. A read reaching below the bound is
//! answered [`Gathered::Incomplete`] and goes to ClickHouse.

use std::collections::{HashMap, VecDeque};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use pulsus_model::{Fingerprint, HistogramColumns};

/// How far back the store holds samples (design D3).
pub const WINDOW_MS: i64 = 900_000;

/// How far past its receipt a sample may be stamped and still be held
/// (design §4). The store's start plus this is also the earliest stamp it
/// vouches for: a push received just before the start can land a sample up
/// to this far ahead of it.
pub const FUTURE_MS: i64 = 60_000;

/// How often the server drops what has left the window.
pub const EXPIRY_EVERY: Duration = Duration::from_secs(10);

/// The store's settings.
#[derive(Debug, Clone, Copy)]
pub struct StoreConfig {
    /// `PULSUS_RECENT_METRICS_BYTES`.
    pub budget_bytes: u64,
    /// When the store was built, wall-clock milliseconds.
    pub started_ms: i64,
}

/// One sample's value, as the landing row carries it.
#[derive(Debug, Clone, Copy)]
pub enum Value<'a> {
    /// A float sample's `f64::to_bits`.
    Float(u64),
    /// A native-histogram sample's stored columns.
    Hist(&'a HistogramColumns),
}

/// One committed (or uncertain) sample.
#[derive(Debug, Clone, Copy)]
pub struct Committed<'a> {
    pub tenant: &'a str,
    pub received_ms: i64,
    pub fingerprint: Fingerprint,
    pub unix_milli: i64,
    pub value: Value<'a>,
}

/// One selector's read: its series ids, ascending, and its window
/// `(lo, hi]`.
#[derive(Debug, Clone, Copy)]
pub struct Read<'a> {
    pub ids: &'a [Fingerprint],
    pub lo: i64,
    pub hi: i64,
}

/// How a [`PromqlStore::gather`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gathered {
    /// Every sample of every read was visited.
    Done,
    /// The callback ended the call.
    Stopped,
    /// A read reaches below the tenant's bound; nothing was visited.
    Incomplete,
}

/// The store. One lock: a read holds it shared for its whole gather, a
/// commit, expiry or eviction holds it exclusively.
pub struct PromqlStore {
    cfg: StoreConfig,
    inner: RwLock<Inner>,
    evictions_total: AtomicU64,
}

#[derive(Default)]
struct Inner {
    tenants: HashMap<Arc<str>, TenantStore>,
    /// [`charge_of_store`], kept current by the delta of each re-charge.
    bytes: u64,
}

struct TenantStore {
    series: HashMap<Fingerprint, SeriesBuf>,
    complete_since_ms: i64,
    /// This tenant's overhead plus every series' charge.
    bytes: u64,
}

#[derive(Default)]
struct SeriesBuf {
    /// `(unix_milli, value bits)`, ascending.
    floats: VecDeque<(i64, u64)>,
    /// `(unix_milli, columns)`, ascending by stamp.
    hists: VecDeque<(i64, Box<HistogramColumns>)>,
    charge: u64,
}

impl PromqlStore {
    pub fn new(cfg: StoreConfig) -> Self {
        PromqlStore {
            cfg,
            inner: RwLock::new(Inner::default()),
            evictions_total: AtomicU64::new(0),
        }
    }

    /// Holds `rows`, which the landing table has committed.
    pub fn commit(&self, rows: &[Committed<'_>]) {
        let _ = rows;
    }

    /// Raises each tenant's bound past the newest of its `rows`, whose
    /// insert ended with an unknown outcome. Holds nothing.
    pub fn uncertain(&self, rows: &[Committed<'_>]) {
        let _ = rows;
    }

    /// Drops every sample stamped before `now_ms - WINDOW_MS`.
    pub fn expire(&self, now_ms: i64) {
        let _ = now_ms;
    }

    /// The earliest stamp the store vouches for, for `tenant` at `now_ms`.
    pub fn complete_since(&self, tenant: &str, now_ms: i64) -> i64 {
        let _ = (tenant, now_ms);
        i64::MIN
    }

    /// Visits, under one shared lock, every sample of every read: per read
    /// and per id in order, its floats with `lo < t <= hi` in `(t, bits)`
    /// order, then its histograms in that window in `t` order.
    pub fn gather<F>(&self, tenant: &str, now_ms: i64, reads: &[Read<'_>], f: F) -> Gathered
    where
        F: FnMut(usize, Fingerprint, i64, Value<'_>) -> ControlFlow<()>,
    {
        let _ = (tenant, now_ms, reads, f);
        Gathered::Done
    }

    /// What the store holds, by §5.4 of the plan: every allocation it keeps.
    pub fn bytes(&self) -> u64 {
        self.inner.read().expect("recent store lock").bytes
    }

    /// The series held, over every tenant.
    pub fn series(&self) -> u64 {
        0
    }

    /// Times a minute was dropped for the budget.
    pub fn evictions_total(&self) -> u64 {
        self.evictions_total.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: i64 = 60_000;

    fn fp(n: u128) -> Fingerprint {
        Fingerprint::from_raw(n)
    }

    fn float(tenant: &str, id: u128, t: i64, v: f64) -> Committed<'_> {
        Committed {
            tenant,
            received_ms: t,
            fingerprint: fp(id),
            unix_milli: t,
            value: Value::Float(v.to_bits()),
        }
    }

    fn store(budget_bytes: u64) -> PromqlStore {
        PromqlStore::new(StoreConfig {
            budget_bytes,
            started_ms: 0,
        })
    }

    fn hist(count: u64) -> HistogramColumns {
        HistogramColumns {
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count,
            sum: 5.0,
            pos_span_offsets: vec![0],
            pos_span_lengths: vec![3],
            pos_bucket_deltas: vec![1, 1, -1],
            neg_span_offsets: vec![],
            neg_span_lengths: vec![],
            neg_bucket_deltas: vec![],
            custom_values: vec![],
            counter_reset_hint: 0,
        }
    }

    /// Every sample one gather visits, as `(read, id, t, value)`, a
    /// histogram by its count.
    fn visit(
        s: &PromqlStore,
        tenant: &str,
        now: i64,
        reads: &[Read<'_>],
    ) -> Vec<(usize, Fingerprint, i64, String)> {
        let mut out = Vec::new();
        let g = s.gather(tenant, now, reads, |i, id, t, v| {
            let v = match v {
                Value::Float(bits) => format!("f{:016x}", bits),
                Value::Hist(h) => format!("h{}", h.count),
            };
            out.push((i, id, t, v));
            ControlFlow::Continue(())
        });
        assert_eq!(g, Gathered::Done);
        out
    }

    fn f(v: f64) -> String {
        format!("f{:016x}", v.to_bits())
    }

    /// Everything the store holds, counted again from scratch by §5.4.
    fn recount(s: &PromqlStore) -> u64 {
        use std::mem::size_of;
        let g = s.inner.read().expect("lock");
        let mut total =
            g.tenants.capacity() as u64 * (size_of::<(Arc<str>, TenantStore)>() as u64 + 1);
        for (name, t) in &g.tenants {
            total += t.series.capacity() as u64 * (size_of::<(Fingerprint, SeriesBuf)>() as u64 + 1)
                + size_of::<TenantStore>() as u64
                + name.len() as u64
                + 64;
            for sb in t.series.values() {
                total += sb.floats.capacity() as u64 * 16
                    + sb.hists.capacity() as u64 * size_of::<(i64, Box<HistogramColumns>)>() as u64;
                for (_, h) in &sb.hists {
                    total += size_of::<HistogramColumns>() as u64
                        + (h.pos_span_offsets.capacity() * 4
                            + h.pos_span_lengths.capacity() * 4
                            + h.pos_bucket_deltas.capacity() * 8
                            + h.neg_span_offsets.capacity() * 4
                            + h.neg_span_lengths.capacity() * 4
                            + h.neg_bucket_deltas.capacity() * 8
                            + h.custom_values.capacity() * 8) as u64;
                }
            }
        }
        total
    }

    /// **U1**: commits out of order read back in `(t, bits)` order, a
    /// float before the same stamp's histogram, and the window is `(lo, hi]`.
    #[test]
    fn out_of_order_commits_read_back_in_order_over_an_open_closed_window() {
        let s = store(1 << 30);
        let base = 100 * MIN;
        let h = hist(9);
        s.commit(&[float("t", 1, base + 30_000, 5.0)]);
        s.commit(&[float("t", 1, base, 2.0), float("t", 1, base + 30_000, 1.0)]);
        s.commit(&[float("t", 1, base + 15_000, 3.0)]);
        s.commit(&[Committed {
            tenant: "t",
            received_ms: base,
            fingerprint: fp(1),
            unix_milli: base + 20_000,
            value: Value::Hist(&h),
        }]);
        s.commit(&[float("t", 2, base + 10_000, 7.0)]);
        let now = base + 2 * MIN;
        let ids = [fp(1), fp(2)];
        let got = visit(
            &s,
            "t",
            now,
            &[Read {
                ids: &ids,
                lo: base,
                hi: base + 30_000,
            }],
        );
        assert_eq!(
            got,
            vec![
                (0, fp(1), base + 15_000, f(3.0)),
                (0, fp(1), base + 30_000, f(1.0)),
                (0, fp(1), base + 30_000, f(5.0)),
                (0, fp(1), base + 20_000, "h9".to_string()),
                (0, fp(2), base + 10_000, f(7.0)),
            ],
            "the sample at lo is out, the two at hi are in, in value-bits order"
        );
        let only_two = [fp(2)];
        let got = visit(
            &s,
            "t",
            now,
            &[
                Read {
                    ids: &only_two,
                    lo: base + 10_000,
                    hi: base + 20_000,
                },
                Read {
                    ids: &only_two,
                    lo: base + 9_999,
                    hi: base + 10_000,
                },
            ],
        );
        assert_eq!(got, vec![(1, fp(2), base + 10_000, f(7.0))]);
    }

    /// **U2**: expiry drops what is older than the window, and the bound
    /// never falls below `now - W`.
    #[test]
    fn expiry_drops_what_left_the_window() {
        let s = store(1 << 30);
        let base = 100 * MIN;
        s.commit(&[
            float("t", 1, base, 1.0),
            float("t", 1, base + MIN, 2.0),
            float("t", 2, base, 3.0),
        ]);
        assert_eq!(s.series(), 2);
        let now = base + WINDOW_MS + 1;
        s.expire(now);
        assert_eq!(s.series(), 1, "series 2 held nothing in the window");
        assert!(s.complete_since("t", now) >= now - WINDOW_MS);
        let ids = [fp(1), fp(2)];
        assert_eq!(
            visit(
                &s,
                "t",
                now,
                &[Read {
                    ids: &ids,
                    lo: now - WINDOW_MS,
                    hi: now,
                }]
            ),
            vec![(0, fp(1), base + MIN, f(2.0))]
        );
        assert_eq!(s.bytes(), recount(&s));
    }

    /// **U3**: a sample stamped more than 60 s after it was received is
    /// not held and raises the bound past it; 60 s exactly is held.
    #[test]
    fn a_sample_too_far_ahead_is_not_held_and_raises_the_bound() {
        let s = store(1 << 30);
        let received = 100 * MIN;
        s.commit(&[Committed {
            tenant: "t",
            received_ms: received,
            fingerprint: fp(1),
            unix_milli: received + 60_000,
            value: Value::Float(1.0f64.to_bits()),
        }]);
        assert_eq!(s.series(), 1, "60 s ahead is held");
        let floor = s.complete_since("t", received);
        assert!(floor < received, "nothing raised the bound yet: {floor}");
        s.commit(&[Committed {
            tenant: "t",
            received_ms: received,
            fingerprint: fp(2),
            unix_milli: received + 60_001,
            value: Value::Float(1.0f64.to_bits()),
        }]);
        assert_eq!(s.series(), 1, "60.001 s ahead is not held");
        assert_eq!(s.complete_since("t", received), received + 60_002);
    }

    /// **U4**: an uncertain insert raises only its own tenants' bounds.
    #[test]
    fn an_uncertain_insert_raises_only_its_tenants() {
        let s = store(1 << 30);
        let now = 100 * MIN;
        let before_u = s.complete_since("u", now);
        s.uncertain(&[
            float("t", 1, now - 30_000, 1.0),
            float("t", 1, now - 20_000, 1.0),
            float("v", 3, now - 40_000, 1.0),
        ]);
        assert_eq!(s.complete_since("t", now), now - 20_000 + 1);
        assert_eq!(s.complete_since("v", now), now - 40_000 + 1);
        assert_eq!(s.complete_since("u", now), before_u);
        assert_eq!(s.series(), 0, "an uncertain insert holds nothing");
    }

    /// One minute of one series: 20 floats, 3 s apart, from `start`.
    fn minute(tenant: &str, id: u128, start: i64) -> Vec<Committed<'_>> {
        (0..20)
            .map(|j| float(tenant, id, start + j * 3_000, j as f64))
            .collect()
    }

    /// **U5**: past the budget the oldest minute is dropped, its end
    /// becomes the bound, and a tenant holding more than half loses its own
    /// minute first.
    #[test]
    fn past_the_budget_the_oldest_minute_goes() {
        let base = 100 * MIN;
        let three: Vec<Committed<'_>> = (0..3)
            .flat_map(|k| minute("t", 1, base + k * MIN))
            .collect();
        // The budget: exactly what three minutes cost.
        let probe = store(1 << 30);
        probe.commit(&three);
        let budget = probe.bytes();
        let s = store(budget);
        s.commit(&three);
        assert_eq!(s.evictions_total(), 0, "three minutes fit");
        s.commit(&minute("t", 1, base + 3 * MIN));
        assert_eq!(s.evictions_total(), 1, "a fourth minute drops one");
        assert!(s.bytes() <= budget, "{} > {budget}", s.bytes());
        let now = base + 4 * MIN;
        assert_eq!(s.complete_since("t", now), base + MIN);
        let ids = [fp(1)];
        let left = visit(
            &s,
            "t",
            now,
            &[Read {
                ids: &ids,
                lo: base + MIN - 1,
                hi: now,
            }],
        );
        assert_eq!(left.len(), 60, "minutes 2, 3 and 4 remain");
        assert_eq!(left[0].2, base + MIN);
        assert_eq!(s.bytes(), recount(&s));

        // Tenants: x holds most of the store, y a little.
        let x_three: Vec<Committed<'_>> = (0..3)
            .flat_map(|k| minute("x", 1, base + k * MIN))
            .collect();
        let y_rows = vec![float("y", 9, base, 1.0), float("y", 9, base + MIN, 2.0)];
        let probe = store(1 << 30);
        probe.commit(&x_three);
        probe.commit(&y_rows);
        let budget = probe.bytes();
        let s = store(budget);
        s.commit(&x_three);
        s.commit(&y_rows);
        s.commit(&minute("x", 1, base + 3 * MIN));
        {
            let g = s.inner.read().expect("lock");
            let x = g.tenants.get("x").expect("x").bytes;
            assert!(x * 10 >= budget * 7, "x holds at least 70 %: {x} of {budget}");
        }
        assert_eq!(s.evictions_total(), 1);
        assert_eq!(s.complete_since("x", now), base + MIN, "x lost its minute");
        assert!(s.complete_since("y", now) < base, "y lost nothing");
        let y_ids = [fp(9)];
        assert_eq!(
            visit(
                &s,
                "y",
                now,
                &[Read {
                    ids: &y_ids,
                    lo: base - 1,
                    hi: now,
                }]
            )
            .len(),
            2,
            "y keeps its rows"
        );
        assert_eq!(s.bytes(), recount(&s));
    }

    /// **U6**: after any sequence of operations, the running count is a
    /// recount over everything held.
    #[test]
    fn the_running_count_is_a_recount() {
        let base = 100 * MIN;
        let s = store(40_000);
        let h = hist(3);
        for k in 0..30i64 {
            let mut rows = Vec::new();
            for id in 0..(1 + k % 7) as u128 {
                let tenant = ["a", "b", "c"][(id % 3) as usize];
                rows.push(float(tenant, id, base + k * 10_000, k as f64));
                if k % 5 == 0 {
                    rows.push(Committed {
                        tenant,
                        received_ms: base + k * 10_000,
                        fingerprint: fp(id + 100),
                        unix_milli: base + k * 10_000 - 7,
                        value: Value::Hist(&h),
                    });
                }
            }
            s.commit(&rows);
            assert_eq!(s.bytes(), recount(&s), "after commit {k}");
            if k % 4 == 3 {
                s.uncertain(&rows[..1]);
                s.expire(base + k * 10_000 + WINDOW_MS - 120_000);
                assert_eq!(s.bytes(), recount(&s), "after expiry {k}");
            }
        }
        assert!(s.series() > 0);
        assert!(s.evictions_total() > 0, "the budget was reached");
        s.expire(base + 10 * WINDOW_MS);
        assert_eq!(s.series(), 0);
        assert_eq!(s.bytes(), recount(&s), "after everything expired");
    }

    /// The gather checks the bound and reads under one lock: a read below
    /// it visits nothing.
    #[test]
    fn a_read_below_the_bound_is_incomplete() {
        let s = store(1 << 30);
        let now = 100 * MIN;
        s.commit(&[float("t", 1, now - 10_000, 1.0)]);
        s.uncertain(&[float("t", 1, now - 5_000, 1.0)]);
        let ids = [fp(1)];
        let mut visited = 0;
        let g = s.gather(
            "t",
            now,
            &[Read {
                ids: &ids,
                lo: now - 15_000,
                hi: now,
            }],
            |_, _, _, _| {
                visited += 1;
                ControlFlow::Continue(())
            },
        );
        assert_eq!(g, Gathered::Incomplete);
        assert_eq!(visited, 0);
    }
}

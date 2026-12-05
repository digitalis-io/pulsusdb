//! Issue #917 stage 1 part 3: the memory gate, run before merge on the
//! developer's machine. It replays a busy server's 15 minutes of dev
//! samples through the store twice, then checks what the store charges per
//! sample in the window and that its answers equal a model of the rows.
//!
//! Inputs, both RowBinary `(UInt128, Int64, Int64, UInt64)` =
//! `(fingerprint, received_ms, unix_milli, value bits)`:
//!
//! - `PULSUS_RECENT_GATE_ROWS`: a tenth of every series of 15 minutes,
//!   `cityHash64(fingerprint) % 10 = 0`, in received order;
//! - `PULSUS_RECENT_GATE_BIG`: every series of the largest metric over the
//!   same 15 minutes.
//!
//! ```text
//! PULSUS_RECENT_GATE_ROWS=<rows.bin> PULSUS_RECENT_GATE_BIG=<big.bin> \
//!   cargo test --release -p pulsus-recent --test promql_compress_gate -- --ignored --nocapture
//! ```
//!
//! The fixture is the tenth repeated 4 times, plus the largest metric
//! widened to 45,000 series; each copy XORs one id bit below the name
//! prefix, so prefixes are kept. The rows go in received order in pushes
//! of 5,000 rows, twice, the second pass shifted by 15 minutes, with
//! `expire` every 10 s of received time. The denominator is every sample
//! of the second pass stamped in `(T - 15 min, T]`, `T` the newest stamp.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::atomic::Ordering;
use std::time::Instant;

use pulsus_model::Fingerprint;
use pulsus_recent::promql::{
    Committed, EXPIRE_HOLD_MAX_NS, GatherCounts, Gathered, PromqlStore, Read, StoreConfig, Value,
    WINDOW_MS,
};

/// The most the store may charge per sample in the window: the planned
/// 4.643 (three runs) plus 3 %.
const LIMIT_B_PER_SAMPLE: f64 = 4.79;
const REPLICAS: u128 = 4;
const BIG: usize = 45_000;
const PUSH_ROWS: usize = 5_000;
const SWEEP_EVERY_MS: i64 = 10_000;

#[derive(Clone, Copy)]
struct Row {
    fp: u128,
    received: i64,
    t: i64,
    bits: u64,
}

fn load(path: &str) -> Vec<Row> {
    let raw = std::fs::read(path).unwrap_or_else(|e| panic!("{path}: {e}"));
    assert_eq!(raw.len() % 40, 0, "{path}: not whole rows");
    raw.chunks_exact(40)
        .map(|c| Row {
            fp: u128::from_le_bytes(c[0..16].try_into().expect("16")),
            received: i64::from_le_bytes(c[16..24].try_into().expect("8")),
            t: i64::from_le_bytes(c[24..32].try_into().expect("8")),
            bits: u64::from_le_bytes(c[32..40].try_into().expect("8")),
        })
        .collect()
}

fn cpu_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid out-pointer for the call.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

fn heap() -> u64 {
    // SAFETY: `mallinfo2` reads the allocator's counters only.
    let m = unsafe { libc::mallinfo2() };
    (m.uordblks + m.hblkhd) as u64
}

fn pct(v: &mut [u64], p: usize) -> u64 {
    v.sort_unstable();
    v[(v.len() - 1) * p / 100]
}

fn load_avg() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .unwrap_or_default()
        .trim()
        .to_string()
}

struct Fixture {
    rows: Vec<Row>,
    big_ids: Vec<u128>,
    big_prefix: u32,
}

fn fixture(rows_path: &str, big_path: &str) -> Fixture {
    let pop = load(rows_path);
    let big = load(big_path);
    let mut rows = Vec::with_capacity(pop.len() * REPLICAS as usize + big.len() * 2);
    for r in &pop {
        for k in 0..REPLICAS {
            rows.push(Row {
                fp: r.fp ^ (k << 40),
                ..*r
            });
        }
    }
    let mut ids: Vec<u128> = big.iter().map(|r| r.fp).collect();
    ids.sort_unstable();
    ids.dedup();
    assert!(
        ids.len() <= BIG,
        "{} series in the largest metric",
        ids.len()
    );
    let copy: HashMap<u128, u128> = ids
        .iter()
        .take(BIG - ids.len())
        .map(|&f| (f, f ^ (1u128 << 41)))
        .collect();
    for r in &big {
        rows.push(*r);
        if let Some(&c) = copy.get(&r.fp) {
            rows.push(Row { fp: c, ..*r });
        }
    }
    rows.sort_by_key(|r| r.received);
    let mut big_ids: Vec<u128> = ids.iter().copied().chain(copy.values().copied()).collect();
    big_ids.sort_unstable();
    assert_eq!(big_ids.len(), BIG);
    let big_prefix = (big_ids[0] >> 96) as u32;
    Fixture {
        rows,
        big_ids,
        big_prefix,
    }
}

/// One gather's answer: `(id, t, bits)` in visit order, the unrequested
/// ids in the order handed over, and the float count handed to `admit`.
type Answer = (Vec<(Fingerprint, i64, u64)>, Vec<Fingerprint>, usize);

/// A gather with the route's callbacks: `admit` reserves, `unrequested`
/// pushes, `f` copies.
fn gather(s: &PromqlStore, now: i64, read: Read<'_>) -> Answer {
    let out = std::cell::RefCell::new((Vec::new(), Vec::new()));
    let admitted = std::cell::Cell::new(usize::MAX);
    let g = s.gather(
        "",
        now,
        &[read],
        |c: &GatherCounts| {
            admitted.set(c.floats[0]);
            let mut o = out.borrow_mut();
            o.0.reserve_exact(c.floats[0]);
            o.1.reserve_exact(c.unrequested[0]);
            true
        },
        |_, id| {
            out.borrow_mut().1.push(id);
            ControlFlow::Continue(())
        },
        |_, id, t, v| {
            if let Value::Float(bits) = v {
                out.borrow_mut().0.push((id, t, bits));
            }
            ControlFlow::Continue(())
        },
    );
    assert_eq!(g, Gathered::Done);
    let (floats, unrequested) = out.into_inner();
    (floats, unrequested, admitted.get())
}

#[test]
#[ignore = "needs PULSUS_RECENT_GATE_ROWS and PULSUS_RECENT_GATE_BIG; run before merge"]
fn the_store_holds_a_busy_server_within_the_limit_and_answers_exactly() {
    let rows_path = std::env::var("PULSUS_RECENT_GATE_ROWS").expect("PULSUS_RECENT_GATE_ROWS");
    let big_path = std::env::var("PULSUS_RECENT_GATE_BIG").expect("PULSUS_RECENT_GATE_BIG");
    let fx = fixture(&rows_path, &big_path);
    let pass1: Vec<Row> = fx.rows.clone();
    let pass2: Vec<Row> = fx
        .rows
        .iter()
        .map(|r| Row {
            received: r.received + WINDOW_MS,
            t: r.t + WINDOW_MS,
            ..*r
        })
        .collect();
    let t_end = pass2.iter().map(|r| r.t).max().expect("rows");
    let denom = pass2.iter().filter(|r| r.t > t_end - WINDOW_MS).count() as u64;
    let pushes: Vec<&[Row]> = pass1
        .chunks(PUSH_ROWS)
        .chain(pass2.chunks(PUSH_ROWS))
        .collect();
    let second_from = pass1.len().div_ceil(PUSH_ROWS);

    // The 12-id metric: the lowest prefix holding 10 to 14 series.
    let mut per_prefix: HashMap<u32, BTreeSet<u128>> = HashMap::new();
    for r in &pass2 {
        per_prefix
            .entry((r.fp >> 96) as u32)
            .or_default()
            .insert(r.fp);
    }
    let (small_prefix, small_ids) = per_prefix
        .iter()
        .filter(|(_, v)| (10..=14).contains(&v.len()))
        .min_by_key(|(k, _)| **k)
        .map(|(k, v)| (*k, v.iter().copied().collect::<Vec<u128>>()))
        .expect("a metric of 10 to 14 series");

    // Which series the store holds: a series is emptied by the sweep once
    // its newest float is below the cutoff, and held again by a commit.
    // Sized before the heap is read, so it does not count as the store's.
    let distinct: HashSet<u128> = pass1.iter().map(|r| r.fp).collect();
    let mut newest: HashMap<u128, i64> = HashMap::with_capacity(distinct.len());
    drop(distinct);
    let h0 = heap();
    let s = PromqlStore::new(StoreConfig {
        budget_bytes: 1 << 40,
        started_ms: 0,
    });
    let (mut commit_ns, mut sweep_ns) = (Vec::new(), Vec::new());
    let mut longest_sweep = (0u64, 0usize);
    let mut holds_reset = false;
    let mut next_sweep = pass1[0].received + SWEEP_EVERY_MS;
    for (k, push) in pushes.iter().enumerate() {
        let received = push[0].received;
        if k >= second_from && !holds_reset {
            EXPIRE_HOLD_MAX_NS.store(0, Ordering::Relaxed);
            holds_reset = true;
        }
        while received >= next_sweep {
            let cutoff = next_sweep - WINDOW_MS;
            let series = s.series() as usize;
            let (c, w) = (cpu_ns(), Instant::now());
            s.expire(next_sweep);
            let (c, w) = (cpu_ns() - c, w.elapsed().as_nanos() as u64);
            if k >= second_from {
                sweep_ns.push(c);
                if w > longest_sweep.0 {
                    longest_sweep = (w, series.div_ceil(pulsus_recent::promql::EXPIRE_CHUNK));
                }
            }
            newest.retain(|_, t| *t >= cutoff);
            next_sweep += SWEEP_EVERY_MS;
        }
        let rows: Vec<Committed<'_>> = push
            .iter()
            .map(|r| Committed {
                tenant: "",
                received_ms: r.received,
                fingerprint: Fingerprint::from_raw(r.fp),
                name_prefix: (r.fp >> 96) as u32,
                unix_milli: r.t,
                value: Value::Float(r.bits),
            })
            .collect();
        let c = cpu_ns();
        s.commit(&rows);
        if k >= second_from {
            commit_ns.push(cpu_ns() - c);
        }
        for r in push.iter() {
            let e = newest.entry(r.fp).or_insert(i64::MIN);
            *e = (*e).max(r.t);
        }
    }
    let h1 = heap();
    let bytes = s.bytes();
    let per_sample = bytes as f64 / denom as f64;
    let held: Vec<u128> = newest.keys().copied().collect();
    let sweep_total: u64 = sweep_ns.iter().sum();
    let commit_mean = commit_ns.iter().sum::<u64>() as f64 / commit_ns.len() as f64;
    println!(
        "denominator {denom}\tseries {}\tcharged {bytes} ({per_sample:.3} B/sample)\theap {} ({:.3} B/sample)",
        s.series(),
        h1.saturating_sub(h0),
        h1.saturating_sub(h0) as f64 / denom as f64,
    );
    println!(
        "commit CPU per push, second pass: p50 {} us, p99 {} us, mean {:.0} us; sweeps {}, CPU {:.2} s; longest sweep wall {:.2} ms over {} chunks; longest chunk hold {:.2} ms; load {}",
        pct(&mut commit_ns, 50) / 1_000,
        pct(&mut commit_ns, 99) / 1_000,
        commit_mean / 1_000.0,
        sweep_ns.len(),
        sweep_total as f64 / 1e9,
        longest_sweep.0 as f64 / 1e6,
        longest_sweep.1,
        EXPIRE_HOLD_MAX_NS.load(Ordering::Relaxed) as f64 / 1e6,
        load_avg(),
    );
    assert!(
        per_sample <= LIMIT_B_PER_SAMPLE,
        "{per_sample:.3} B/sample over {LIMIT_B_PER_SAMPLE}"
    );
    assert_eq!(bytes, s.recount_bytes(), "the running count is a recount");
    assert_eq!(s.series() as usize, held.len(), "series held");

    // The model: every committed row, per series, in `(t, bits)` order.
    let mut model: HashMap<Fingerprint, Vec<(i64, u64)>> = HashMap::new();
    for r in pass1.iter().chain(pass2.iter()) {
        model
            .entry(Fingerprint::from_raw(r.fp))
            .or_default()
            .push((r.t, r.bits));
    }
    for v in model.values_mut() {
        v.sort_unstable();
    }
    let now = t_end + 1;
    for (label, ids, prefix) in [
        ("45,000 ids", &fx.big_ids, fx.big_prefix),
        ("12-id metric", &small_ids, small_prefix),
    ] {
        let fps: Vec<Fingerprint> = ids.iter().map(|&i| Fingerprint::from_raw(i)).collect();
        let asked: HashSet<u128> = ids.iter().copied().collect();
        let mut want_un: Vec<Fingerprint> = held
            .iter()
            .copied()
            .filter(|f| (f >> 96) as u32 == prefix && !asked.contains(f))
            .map(Fingerprint::from_raw)
            .collect();
        want_un.sort_unstable();
        for (wn, w) in [
            ("1 min", 60_000i64),
            ("5 min", 300_000),
            ("14 min", 840_000),
        ] {
            let (lo, hi) = (t_end - w, t_end);
            let read = Read {
                ids: &fps,
                name_prefix: prefix,
                lo,
                hi,
            };
            let (floats, mut un, admitted) = gather(&s, now, read);
            un.sort_unstable();
            let want: Vec<(Fingerprint, i64, u64)> = fps
                .iter()
                .flat_map(|&id| {
                    model
                        .get(&id)
                        .into_iter()
                        .flatten()
                        .filter(move |e| lo < e.0 && e.0 <= hi)
                        .map(move |&(t, b)| (id, t, b))
                })
                .collect();
            assert_eq!(floats, want, "{label}, {wn}: samples");
            assert_eq!(un, want_un, "{label}, {wn}: unrequested ids");
            assert_eq!(admitted, floats.len(), "{label}, {wn}: admitted count");
            let reps = if ids.len() < 100 { 2_001 } else { 21 };
            let mut cpu: Vec<u64> = (0..reps)
                .map(|_| {
                    let c = cpu_ns();
                    std::hint::black_box(gather(&s, now, read));
                    cpu_ns() - c
                })
                .collect();
            println!(
                "{label}, {wn}: samples {}, unrequested {}, gather CPU median {:.2} us",
                floats.len(),
                un.len(),
                pct(&mut cpu, 50) as f64 / 1e3,
            );
        }
    }
}

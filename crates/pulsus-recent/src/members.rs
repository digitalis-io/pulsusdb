//! Issue #948: the member map one server holds. Pure state, no I/O; every
//! method takes the wall clock in milliseconds.
//!
//! Each entry is owned by the server it names: only that server changes
//! it, except an operator removal of a stopped server. The map spreads by
//! one call, `POST /peer/v1/members`, which carries the sender's map both
//! ways (`peer.rs`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// An entry's state. `Active` and `Leaving` are members, and asked;
/// `Left` is a tombstone, never asked. The order is the merge's tie rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Active,
    Leaving,
    Left,
}

impl State {
    pub fn label(self) -> &'static str {
        match self {
            State::Active => "active",
            State::Leaving => "leaving",
            State::Left => "left",
        }
    }

    /// A member: asked, and counted toward the quorum.
    pub fn is_member(self) -> bool {
        self != State::Left
    }
}

/// One server, as the map holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub name: String,
    /// The address in the server's own `PULSUS_PEERS` entry.
    pub addr: String,
    /// `<version> (<git sha>)`.
    pub build: String,
    /// Drawn at process start.
    pub incarnation: u64,
    pub state: State,
    /// Raised on every change to the entry.
    pub epoch: u64,
    /// `Left` only: when it was removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_ms: Option<i64>,
    /// `Left` only: no row it held is stamped at or after this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gone_ms: Option<i64>,
}

/// The timings membership runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timings {
    /// The call to every target.
    pub pull_every: Duration,
    /// Each call.
    pub call_timeout: Duration,
    /// A member is asked only with a summary this recent.
    pub ready_age_ms: i64,
    /// Silence before an operator removal is allowed.
    pub suspect_ms: i64,
    /// The load balancer's drain; the shortest leave.
    pub drain_ms: i64,
    /// Life of a `Left` entry.
    pub tombstone_ms: i64,
    /// The recent store's window, for the leave rule.
    pub window_ms: i64,
    /// How far past its receipt a held row may be stamped, for `gone_ms`.
    pub future_ms: i64,
}

impl Timings {
    /// The production timings.
    pub const fn production() -> Self {
        Timings {
            pull_every: Duration::from_secs(2),
            call_timeout: Duration::from_secs(1),
            ready_age_ms: 5_000,
            suspect_ms: 10_000,
            drain_ms: 20_000,
            tombstone_ms: crate::promql::WINDOW_MS + crate::promql::FUTURE_MS,
            window_ms: crate::promql::WINDOW_MS,
            future_ms: crate::promql::FUTURE_MS,
        }
    }

    /// TEST SEAM: short timings for in-process clusters.
    #[doc(hidden)]
    pub const fn for_tests() -> Self {
        Timings {
            pull_every: Duration::from_millis(100),
            call_timeout: Duration::from_millis(200),
            ready_age_ms: 500,
            suspect_ms: 300,
            drain_ms: 500,
            tombstone_ms: 4_000,
            window_ms: 1_000,
            future_ms: 0,
        }
    }
}

/// One other member a request asks.
#[derive(Debug, Clone)]
pub struct Asked {
    pub name: String,
    pub addr: String,
    pub build: String,
    /// When its last call answered `200`, shared with the map; `i64::MIN`
    /// before the first.
    pub last_ok_ms: Arc<AtomicI64>,
}

/// One immutable view of the map, taken once per request.
#[derive(Debug, Clone)]
pub struct View {
    /// The other `Active` and `Leaving` members, by name.
    pub asked: Vec<Asked>,
    /// The largest `gone_ms` among `Left` entries, else `i64::MIN`.
    pub floor_ms: i64,
    /// This server is accepted (§4.2).
    pub accepted: bool,
    /// The map's version.
    pub version: u64,
    /// This server's build.
    pub build: String,
    /// [`Timings::ready_age_ms`].
    pub ready_age_ms: i64,
}

impl View {
    /// Q4: this server is accepted, and every asked member answered within
    /// the last `ready_age_ms` and runs this build.
    pub fn fresh(&self, now_ms: i64) -> bool {
        let _ = now_ms;
        false
    }

    /// The asked member `i` answered within the last `ready_age_ms` and
    /// runs this build.
    pub fn fresh_one(&self, i: usize, now_ms: i64) -> bool {
        let _ = (i, now_ms);
        false
    }
}

/// The body of `POST /peer/v1/members`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallBody {
    pub from: String,
    pub members: Vec<Entry>,
}

/// Its `200` answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reply {
    pub name: String,
    pub build: String,
    pub incarnation: u64,
    /// The version of the receiver's installed map.
    pub version: u64,
    pub accepted: bool,
    /// The receiver's store start bound.
    pub store_from_ms: i64,
    pub members: Vec<Entry>,
}

/// Why an operator removal of another member did not happen here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Removal {
    /// Not a member of this map.
    Unknown,
    /// It answered within the last `suspect_ms`: it is asked to leave
    /// instead, and may be removed from `retry_at_ms`.
    Answering { retry_at_ms: i64 },
}

/// The last good reply from one member.
#[derive(Debug, Clone)]
struct Summary {
    at_ms: i64,
    members: Vec<Entry>,
}

/// The member map, with what this server learnt from each member's
/// replies.
#[derive(Debug)]
pub struct Members {
    me: String,
    addr: String,
    build: String,
    incarnation: u64,
    /// The names of this server's `PULSUS_PEERS`, itself included.
    config: Vec<String>,
    timings: Timings,
    entries: BTreeMap<String, Entry>,
    summaries: HashMap<String, Summary>,
    last_ok: HashMap<String, Arc<AtomicI64>>,
    accepted: bool,
    leaving_since: Option<i64>,
}

impl Members {
    /// A process's map at start: its own entry, `Active` at epoch 1.
    pub fn new(
        me: &str,
        addr: &str,
        build: &str,
        incarnation: u64,
        config: Vec<String>,
        timings: Timings,
    ) -> Self {
        let mut entries = BTreeMap::new();
        entries.insert(
            me.to_string(),
            Entry {
                name: me.to_string(),
                addr: addr.to_string(),
                build: build.to_string(),
                incarnation,
                state: State::Active,
                epoch: 1,
                removed_ms: None,
                gone_ms: None,
            },
        );
        Members {
            me: me.to_string(),
            addr: addr.to_string(),
            build: build.to_string(),
            incarnation,
            config,
            timings,
            entries,
            summaries: HashMap::new(),
            last_ok: HashMap::new(),
            accepted: false,
            leaving_since: None,
        }
    }

    pub fn me(&self) -> &str {
        &self.me
    }

    pub fn timings(&self) -> Timings {
        self.timings
    }

    /// This server's own entry.
    pub fn own(&self) -> &Entry {
        &self.entries[&self.me]
    }

    /// Every entry, by name.
    pub fn entries(&self) -> Vec<Entry> {
        self.entries.values().cloned().collect()
    }

    /// The entry for `name`.
    pub fn entry(&self, name: &str) -> Option<&Entry> {
        self.entries.get(name)
    }

    /// The map's version: `xxh3_64` of the canonical JSON of the entries,
    /// sorted by name.
    pub fn version(&self) -> u64 {
        0
    }

    pub fn accepted(&self) -> bool {
        self.accepted
    }

    /// When `name`'s last call answered `200`, `i64::MIN` before the first.
    pub fn last_ok_ms(&self, name: &str) -> i64 {
        self.last_ok
            .get(name)
            .map_or(i64::MIN, |a| a.load(Ordering::Relaxed))
    }

    /// Merges `incoming` by the merge rules. Returns whether the version
    /// changed.
    pub fn merge(&mut self, incoming: &[Entry], now_ms: i64) -> bool {
        let _ = (incoming, now_ms);
        false
    }

    /// A call from `from` carrying `incoming`: merged, and the members the
    /// reply carries. When `incoming` holds `from`'s entry with another
    /// incarnation, address or build than the one held for it, the reply
    /// carries the one held before the merge. Returns those members and
    /// whether the version changed.
    pub fn on_call(&mut self, from: &str, incoming: &[Entry], now_ms: i64) -> (Vec<Entry>, bool) {
        let _ = (from, incoming, now_ms);
        (self.entries(), false)
    }

    /// A `200` reply: its map merged, and kept as its sender's summary.
    /// Returns whether the version changed.
    pub fn observe_reply(&mut self, reply: &Reply, now_ms: i64) -> bool {
        let _ = (reply, now_ms);
        false
    }

    /// Records that `name` answered `200` at `now_ms`, without a map.
    pub fn observe_ok(&mut self, name: &str, now_ms: i64) {
        let _ = (name, now_ms);
    }

    /// The periodic step: drops expired tombstones, ends a leave when its
    /// rule holds, and latches acceptance. `drained` is read before
    /// `newest_ms`. Returns whether the version changed.
    pub fn tick(&mut self, now_ms: i64, newest_ms: Option<i64>, drained: bool) -> bool {
        let _ = (now_ms, newest_ms, drained);
        false
    }

    /// This server begins leaving. `Err` once it has left.
    pub fn begin_leave(&mut self, now_ms: i64) -> Result<bool, ()> {
        let _ = now_ms;
        Ok(false)
    }

    /// An operator removal of `name`, a stopped server.
    pub fn remove_stopped(&mut self, name: &str, now_ms: i64) -> Result<(), Removal> {
        let _ = (name, now_ms);
        Err(Removal::Unknown)
    }

    /// TEST SEAM: marks `name` `Left` at once, as a removal does, with no
    /// silence check.
    #[doc(hidden)]
    pub fn force_left(&mut self, name: &str, now_ms: i64) -> bool {
        let _ = (name, now_ms);
        false
    }

    /// The names to call: every member and every `PULSUS_PEERS` entry, not
    /// this server; each with the member's address, else the configured one.
    pub fn targets(&self, configured: &[(String, String)]) -> Vec<(String, String)> {
        let _ = configured;
        Vec::new()
    }

    /// The other members a fan-out reaches, `except` left out.
    pub fn fan_out_targets(&self, except: &str) -> Vec<(String, String)> {
        let _ = except;
        Vec::new()
    }

    /// The view of the map now.
    pub fn view(&self) -> View {
        View {
            asked: Vec::new(),
            floor_ms: i64::MIN,
            accepted: false,
            version: 0,
            build: self.build.clone(),
            ready_age_ms: self.timings.ready_age_ms,
        }
    }

    /// `/ready`'s membership rows (§5): `None` when accepted, else the
    /// first failing row's body.
    pub fn ready_reason(&self, now_ms: i64) -> Option<String> {
        let _ = now_ms;
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: i64 = 1_000_000_000_000;

    fn entry(name: &str, state: State, epoch: u64, inc: u64) -> Entry {
        Entry {
            name: name.to_string(),
            addr: format!("{name}:1"),
            build: "b1".to_string(),
            incarnation: inc,
            state,
            epoch,
            removed_ms: None,
            gone_ms: None,
        }
    }

    fn left(name: &str, epoch: u64, removed: i64, gone: i64) -> Entry {
        Entry {
            removed_ms: Some(removed),
            gone_ms: Some(gone),
            ..entry(name, State::Left, epoch, 7)
        }
    }

    fn members(me: &str, inc: u64, config: &[&str], timings: Timings) -> Members {
        Members::new(
            me,
            &format!("{me}:1"),
            "b1",
            inc,
            config.iter().map(|s| s.to_string()).collect(),
            timings,
        )
    }

    fn reply_from(m: &Members, name: &str, version: u64, list: Vec<Entry>) -> Reply {
        let _ = m;
        Reply {
            name: name.to_string(),
            build: "b1".to_string(),
            incarnation: 1,
            version,
            accepted: true,
            store_from_ms: 0,
            members: list,
        }
    }

    /// **M1**: every merge order gives one map and one version; two `left`
    /// entries at one epoch keep the larger `gone_ms`.
    #[test]
    fn m1_every_merge_order_gives_one_map() {
        let maps = [
            vec![left("c", 3, T, 100), entry("e", State::Active, 1, 4)],
            vec![left("c", 3, T + 5, 200), entry("d", State::Leaving, 2, 5)],
            vec![entry("d", State::Active, 1, 5), entry("e", State::Active, 1, 4)],
        ];
        let orders = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]];
        let mut seen: Vec<(Vec<Entry>, u64)> = Vec::new();
        for order in orders {
            let mut m = members("a", 1, &["a"], Timings::production());
            for i in order {
                m.merge(&maps[i], T);
            }
            seen.push((m.entries(), m.version()));
        }
        for s in &seen[1..] {
            assert_eq!(s, &seen[0], "orders differ");
        }
        let c = seen[0].0.iter().find(|e| e.name == "c").expect("c held");
        assert_eq!(c.gone_ms, Some(200), "c's gone_ms");
        assert_eq!(c.removed_ms, Some(T), "c's removed_ms");
        let d = seen[0].0.iter().find(|e| e.name == "d").expect("d held");
        assert_eq!((d.state, d.epoch), (State::Leaving, 2), "d");
        assert_ne!(seen[0].1, 0, "a version");
    }

    /// **M2**: a server republishes itself above a higher or equal epoch
    /// held for its name with another incarnation; a call's reply carries
    /// the entry held before the merge for its sender.
    #[test]
    fn m2_the_own_entry() {
        let own = |m: &Members| (m.own().state, m.own().epoch, m.own().incarnation);
        let i = 10;
        // (i)
        let mut d = members("d", i, &["d"], Timings::production());
        d.merge(&[entry("d", State::Active, 5, 20)], T);
        assert_eq!(own(&d), (State::Active, 6, i), "(i)");
        // (ii)
        let mut d = members("d", i, &["d"], Timings::production());
        d.merge(&[entry("d", State::Left, 7, 20)], T);
        assert_eq!(own(&d), (State::Active, 8, i), "(ii)");
        // (iii)
        let mut l = left("d", 9, T, T);
        l.incarnation = i;
        let mut d = members("d", i, &["d"], Timings::production());
        d.merge(&[l], T);
        assert_eq!(own(&d).0, State::Left, "(iii)");
        // (iv), j above and below i.
        for j in [i + 1, i - 1] {
            let mut d = members("d", i, &["d"], Timings::production());
            d.merge(&[entry("d", State::Active, 1, j)], T);
            assert_eq!(own(&d), (State::Active, 2, i), "(iv) j={j}");
        }
        // The receiver: A holds d at j, epoch 1; a call from d holds d at i.
        for (i, j) in [(10, 11), (11, 10)] {
            let mut a = members("a", 1, &["a"], Timings::production());
            a.merge(&[entry("d", State::Active, 1, j)], T);
            let (reply, _) = a.on_call("d", &[entry("d", State::Active, 1, i)], T);
            let rd = reply.iter().find(|e| e.name == "d").expect("d in the reply");
            assert_eq!((rd.incarnation, rd.epoch), (j, 1), "i={i} j={j}: the reply's d");
            let installed = a.entry("d").expect("d held").incarnation;
            assert_eq!(installed, i.max(j), "the tie's winner is installed");
            // The version describes the installed map, not the reply.
            let mut mirror = members("a", 1, &["a"], Timings::production());
            mirror.merge(&[entry("d", State::Active, 1, installed)], T);
            assert_eq!(a.version(), mirror.version(), "i={i} j={j}: version");
            if i > j {
                let mut other = members("a", 1, &["a"], Timings::production());
                other.merge(&reply, T);
                assert_ne!(a.version(), other.version(), "the reply's entries differ");
            }
            // D, holding i at epoch 1, sees j at epoch 1 and moves to 2.
            let mut d = members("d", i, &["d"], Timings::production());
            d.merge(&reply, T);
            assert_eq!(own(&d), (State::Active, 2, i), "i={i} j={j}: D after the reply");
        }
    }

    /// **M3**: acceptance needs a quorum of the configured names and every
    /// other member listing this server; once accepted it stays.
    #[test]
    fn m3_acceptance() {
        let tm = Timings::production();
        let listing = |names: &[&str]| -> Vec<Entry> {
            names
                .iter()
                .map(|n| {
                    if *n == "a" {
                        entry("a", State::Active, 1, 1)
                    } else {
                        entry(n, State::Active, 1, 2)
                    }
                })
                .collect()
        };
        // (i) members {a,b}, b lists a.
        let mut a = members("a", 1, &["a", "b", "c"], tm);
        let r = reply_from(&a, "b", 1, listing(&["a", "b"]));
        a.observe_reply(&r, T);
        a.tick(T, None, true);
        assert!(a.accepted(), "(i) accepted");
        assert_eq!(a.ready_reason(T), None, "(i)");
        // (ii) members {a}.
        let mut a = members("a", 1, &["a", "b", "c"], tm);
        a.tick(T, None, true);
        assert!(!a.accepted(), "(ii) not accepted");
        assert_eq!(
            a.ready_reason(T).as_deref(),
            Some("cluster: joining, 1 of 3 configured names are members"),
            "(ii)"
        );
        // (iii) members {a,b,c}, c's summary lacks a.
        let mut a = members("a", 1, &["a", "b", "c"], tm);
        a.observe_reply(&reply_from(&a, "b", 1, listing(&["a", "b", "c"])), T);
        a.observe_reply(&reply_from(&a, "c", 1, listing(&["b", "c"])), T);
        a.tick(T, None, true);
        assert!(!a.accepted(), "(iii) not accepted");
        assert_eq!(
            a.ready_reason(T).as_deref(),
            Some("cluster: waiting for c to list this server"),
            "(iii)"
        );
        // (iv) (i), then b silent for 60 s.
        let mut a = members("a", 1, &["a", "b", "c"], tm);
        a.observe_reply(&reply_from(&a, "b", 1, listing(&["a", "b"])), T);
        a.tick(T, None, true);
        assert!(a.accepted(), "(iv) accepted");
        a.tick(T + 60_000, None, true);
        assert!(a.accepted(), "(iv) still accepted");
        assert_eq!(a.ready_reason(T + 60_000), None, "(iv)");
        assert!(a.view().accepted, "(iv) the view");
    }

    /// **M4**: a leave ends only after the drain, with the writer drained,
    /// and with the newest stamp older than the window.
    #[test]
    fn m4_leave() {
        let tm = Timings::production();
        let w = tm.window_ms;
        let t = T;
        let newest = t - w - 1;
        let mut d = members("d", 1, &["d"], tm);
        d.tick(t - 1, None, true);
        assert_eq!(d.begin_leave(t), Ok(true), "began");
        assert_eq!(d.own().state, State::Leaving);
        d.tick(t + 19_000, Some(newest), true);
        assert_eq!(d.own().state, State::Leaving, "t + 19 s: drain not over");
        d.tick(t + 21_000, Some(newest), false);
        assert_eq!(d.own().state, State::Leaving, "t + 21 s: not drained");
        d.tick(t + 22_000, Some(newest), true);
        assert_eq!(d.own().state, State::Left, "t + 22 s: left");
        assert_eq!(d.own().gone_ms, Some(newest + 1), "gone_ms");
        assert_eq!(d.own().removed_ms, Some(t + 22_000), "removed_ms");
        assert_eq!(d.ready_reason(t + 22_000).as_deref(), Some("cluster: left"));
        // A stamp inside the window holds it.
        let mut d = members("d", 1, &["d"], tm);
        d.begin_leave(t).expect("began");
        assert_eq!(d.ready_reason(t).as_deref(), Some("cluster: leaving"));
        d.tick(t + 22_000, Some(t + 22_000 - w + 1_000), true);
        assert_eq!(d.own().state, State::Leaving, "a stamp in the window");
    }

    /// **M5**: an operator removal needs `SUSPECT_MS` of silence, and sets
    /// the floor at its time plus `FUTURE_MS`.
    #[test]
    fn m5_removal_floor() {
        let tm = Timings::production();
        let t = T;
        let mut c_list = vec![entry("a", State::Active, 1, 1), entry("c", State::Active, 1, 3)];
        c_list.sort_by(|x, y| x.name.cmp(&y.name));
        // Last answer at t − 9.999 s: refused, retry at t + 1 ms.
        let mut a = members("a", 1, &["a", "c"], tm);
        a.observe_reply(&reply_from(&a, "c", 1, c_list.clone()), t - 9_999);
        assert_eq!(
            a.remove_stopped("c", t),
            Err(Removal::Answering { retry_at_ms: t + 1 }),
            "9.999 s of silence"
        );
        assert_eq!(a.entry("c").map(|e| e.state), Some(State::Active));
        // Last answer at exactly t − 10 s: removed.
        let mut a = members("a", 1, &["a", "c"], tm);
        a.observe_reply(&reply_from(&a, "c", 1, c_list), t - 10_000);
        assert_eq!(a.remove_stopped("c", t), Ok(()), "10 s of silence");
        let c = a.entry("c").expect("c held").clone();
        assert_eq!(c.state, State::Left);
        assert_eq!(c.epoch, 2, "epoch + 1");
        assert_eq!(c.gone_ms, Some(t + 60_000), "gone_ms");
        assert_eq!(c.removed_ms, Some(t), "removed_ms");
        let v = a.view();
        assert_eq!(v.floor_ms, t + 60_000, "floor_ms");
        assert!(v.asked.iter().all(|x| x.name != "c"), "c not asked");
        assert_eq!(a.remove_stopped("x", t), Err(Removal::Unknown), "unknown");
        // Dropped at t + 960 s, not before.
        a.tick(t + 959_999, None, true);
        assert!(a.entry("c").is_some(), "kept at t + 959.999 s");
        a.tick(t + 960_000, None, true);
        assert!(a.entry("c").is_none(), "dropped at t + 960 s");
        assert_eq!(a.view().floor_ms, i64::MIN, "no floor once dropped");
    }
}

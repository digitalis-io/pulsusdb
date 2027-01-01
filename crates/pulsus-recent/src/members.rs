//! Issue #948: the member map one server holds. Pure state, no I/O; every
//! method takes [`crate::peer::Peers::now_ms`], on which all ages are
//! measured. The times other servers read, `removed_ms` and `gone_ms`, are
//! wall times: [`Members::set_wall`].
//!
//! Each entry is owned by the server it names: only that server changes
//! it, except an operator removal of a stopped server. The map spreads by
//! one call, `POST /peer/v1/members`, which carries the sender's map both
//! ways (`peer.rs`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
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
    /// Silence, as a majority of the members report it, before a member is
    /// removed with no operator.
    pub fail_ms: i64,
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
            fail_ms: 40_000,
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
            fail_ms: 3_000,
            drain_ms: 500,
            tombstone_ms: 60_000,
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
        self.accepted && (0..self.asked.len()).all(|i| self.fresh_one(i, now_ms))
    }

    /// TEST SEAM: an accepted view that asks each of `asked`, `(name,
    /// addr)`, as members running `build` that always answered.
    #[doc(hidden)]
    pub fn fixed(build: &str, asked: &[(&str, &str)]) -> View {
        View {
            asked: asked
                .iter()
                .map(|(name, addr)| Asked {
                    name: name.to_string(),
                    addr: addr.to_string(),
                    build: build.to_string(),
                    last_ok_ms: Arc::new(AtomicI64::new(i64::MAX)),
                })
                .collect(),
            floor_ms: i64::MIN,
            accepted: true,
            version: 0,
            build: build.to_string(),
            ready_age_ms: 5_000,
        }
    }

    /// The asked member `i` answered within the last `ready_age_ms` and
    /// runs this build.
    pub fn fresh_one(&self, i: usize, now_ms: i64) -> bool {
        self.asked.get(i).is_some_and(|asked| {
            asked.build == self.build
                && now_ms.saturating_sub(asked.last_ok_ms.load(Ordering::Relaxed))
                    <= self.ready_age_ms
        })
    }
}

/// Issue #946: the member this server copies its label cache from: the
/// first asked member, by name, whose name sorts before `me` and that is
/// fresh. `None`: this server reads ClickHouse itself.
pub fn label_source(view: &View, me: &str, now_ms: i64) -> Option<usize> {
    view.asked
        .iter()
        .enumerate()
        .take_while(|(_, a)| a.name.as_str() < me)
        .find(|&(i, _)| view.fresh_one(i, now_ms))
        .map(|(i, _)| i)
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
    /// The members the receiver has not heard for `fail_ms`.
    pub unheard: Vec<String>,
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

/// This server has left: it cannot begin leaving.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlreadyLeft;

/// The last good reply from one member.
#[derive(Debug, Clone)]
struct Summary {
    at_ms: i64,
    unheard: Vec<String>,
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
    /// When the entry held for each member was taken in: a member is given
    /// `fail_ms` from here to answer for the first time.
    held_since: HashMap<String, i64>,
    /// When each member last called this server.
    called_ms: HashMap<String, i64>,
    accepted: bool,
    /// This process was accepted once: it is no longer a first start, and
    /// needs no majority of its configured names to be accepted again.
    admitted: bool,
    leaving_since: Option<i64>,
    /// The wall clock less the steady one.
    wall_ahead_ms: i64,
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
            held_since: HashMap::new(),
            called_ms: HashMap::new(),
            accepted: false,
            admitted: false,
            leaving_since: None,
            wall_ahead_ms: 0,
        }
    }

    /// The wall clock reads `wall_ms` at `now_ms`.
    pub fn set_wall(&mut self, wall_ms: i64, now_ms: i64) {
        self.wall_ahead_ms = wall_ms.saturating_sub(now_ms);
    }

    /// The wall time at `now_ms`.
    pub fn wall(&self, now_ms: i64) -> i64 {
        now_ms.saturating_add(self.wall_ahead_ms)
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
        let entries: Vec<&Entry> = self.entries.values().collect();
        let json = serde_json::to_vec(&entries).expect("entries serialise");
        xxhash_rust::xxh3::xxh3_64(&json)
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
        let before = self.version();
        for entry in incoming {
            self.merge_one(entry, now_ms);
        }
        self.version() != before
    }

    /// One incoming entry, by the merge rules.
    fn merge_one(&mut self, incoming: &Entry, now_ms: i64) {
        // No server counts this far: a bad entry, which no step could pass.
        if incoming.epoch > u64::MAX / 2 {
            return;
        }
        if incoming.name == self.me {
            let own = self.entries[&self.me].clone();
            let same = incoming.incarnation == own.incarnation
                && incoming.addr == own.addr
                && incoming.build == own.build;
            if same {
                // Set on this server's behalf: an operator removal.
                let won = winner(&own, incoming);
                if own.state == State::Active && won.state == State::Left {
                    // Removed by the others while it runs: back above it.
                    self.republish(won.epoch);
                } else if won != own {
                    if won.state == State::Leaving && self.leaving_since.is_none() {
                        self.leaving_since = Some(now_ms);
                    }
                    self.entries.insert(self.me.clone(), won);
                }
            } else if incoming.epoch >= own.epoch {
                // Another process's entry for this name: republished above it.
                self.republish(incoming.epoch);
            }
            return;
        }
        match self.entries.get(&incoming.name) {
            None => {
                let expired = incoming.state == State::Left
                    && incoming.removed_ms.is_some_and(|r| {
                        r.saturating_add(self.timings.tombstone_ms) <= self.wall(now_ms)
                    });
                if !expired {
                    self.hold(incoming.clone(), now_ms);
                }
            }
            Some(held) => {
                let won = winner(held, incoming);
                if &won != held {
                    self.hold(won, now_ms);
                }
            }
        }
    }

    /// Takes in another server's entry. What an earlier process of that
    /// name said is not the new one's word.
    fn hold(&mut self, entry: Entry, now_ms: i64) {
        let held = self.entries.get(&entry.name);
        if held.is_some_and(|old| old.incarnation != entry.incarnation) {
            self.summaries.remove(&entry.name);
        }
        self.held_since.insert(entry.name.clone(), now_ms);
        self.entries.insert(entry.name.clone(), entry);
    }

    /// This server's entry, `Active` above `epoch`: accepted again once
    /// the others list it.
    fn republish(&mut self, epoch: u64) {
        let own = self.entries.get_mut(&self.me).expect("own entry");
        *own = Entry {
            name: self.me.clone(),
            addr: self.addr.clone(),
            build: self.build.clone(),
            incarnation: self.incarnation,
            state: State::Active,
            epoch: epoch + 1,
            removed_ms: None,
            gone_ms: None,
        };
        self.leaving_since = None;
        self.accepted = false;
        self.summaries.clear();
    }

    /// How many of `count` members are a majority.
    fn majority(count: usize) -> usize {
        count / 2 + 1
    }

    /// `name`'s last answer, when it is at most `age_ms` old.
    fn answer(&self, name: &str, age_ms: i64, now_ms: i64) -> Option<&Summary> {
        self.summaries
            .get(name)
            .filter(|said| now_ms.saturating_sub(said.at_ms) <= age_ms)
    }

    /// The other members with no answer for `age_ms`, by name.
    fn silent_for(&self, age_ms: i64, now_ms: i64) -> Vec<String> {
        self.entries
            .values()
            .filter(|e| e.name != self.me && e.state.is_member())
            .filter(|entry| {
                let held = self
                    .held_since
                    .get(&entry.name)
                    .copied()
                    .unwrap_or(i64::MIN);
                now_ms.saturating_sub(self.last_ok_ms(&entry.name).max(held)) >= age_ms
            })
            .map(|e| e.name.clone())
            .collect()
    }

    /// The members this server has had neither an answer nor a call from
    /// for `fail_ms`. A call counts, so that no member is unheard while it
    /// still gets answers: it is cut off by its own count long before.
    pub fn unheard(&self, now_ms: i64) -> Vec<String> {
        let mut silent = self.silent_for(self.timings.fail_ms, now_ms);
        silent.retain(|name| {
            let called = self.called_ms.get(name).copied().unwrap_or(i64::MIN);
            now_ms.saturating_sub(called) >= self.timings.fail_ms
        });
        silent
    }

    /// Whether `name`'s last answer listed `other` as a member, at most one
    /// epoch below the one held now. A restart, or the start of a leave, is
    /// one epoch; a removal and a return are two. Two restarts are two as
    /// well: then `other` waits for `name`, or for an operator.
    fn knows(&self, name: &str, other: &str) -> bool {
        let now = self.entries.get(other).map_or(0, |held| held.epoch);
        self.summaries.get(name).is_some_and(|said| {
            let mut listed = said.members.iter();
            listed.any(|entry| {
                entry.name == other
                    && entry.state.is_member()
                    && now <= entry.epoch.saturating_add(1)
            })
        })
    }

    /// The names of the members, this server's too.
    fn member_names(&self) -> Vec<String> {
        let members = self.entries.values();
        let members = members.filter(|entry| entry.state.is_member());
        members.map(|entry| entry.name.clone()).collect()
    }

    /// How many servers the last answers of `silent` listed as members that
    /// are none here: removed since, so the silent ones may still count them.
    fn removed_since(&self, silent: &[String]) -> usize {
        let answers = silent.iter().filter_map(|name| self.summaries.get(name));
        let listed: BTreeSet<&str> = answers
            .flat_map(|said| &said.members)
            .filter(|entry| entry.state.is_member())
            .map(|entry| entry.name.as_str())
            .collect();
        let is_member = |name: &str| self.entry(name).is_some_and(|held| held.state.is_member());
        listed.into_iter().filter(|name| !is_member(name)).count()
    }

    /// Removes each member that a majority have not heard for `fail_ms`: of
    /// the members, and of those removed since the silent one last
    /// answered. Only a server the silent one knew has a vote: it counts
    /// the others when it finds itself cut off.
    fn remove_unheard(&mut self, now_ms: i64) {
        for name in self.unheard(now_ms) {
            let members = self.member_names();
            let has_not_heard = |voter: &str| {
                voter == self.me
                    || self
                        .answer(voter, self.timings.ready_age_ms, now_ms)
                        .is_some_and(|said| said.unheard.contains(&name))
            };
            let votes = members
                .iter()
                .filter(|voter| self.knows(&name, voter) && has_not_heard(voter))
                .count();
            let removed = self.removed_since(std::slice::from_ref(&name));
            if votes >= Self::majority(members.len() + removed) {
                self.mark_left(&name, now_ms);
            }
        }
    }

    /// The silent members when they, and those removed since they last
    /// answered, outnumber this server and those it hears: they may remove
    /// it. One it hears counts only when each
    /// silent member knew it, so that they count it too.
    fn cut_off(&self, now_ms: i64) -> Option<Vec<String>> {
        let silent = self.silent_for(self.timings.suspect_ms, now_ms);
        let known = |other: &str| {
            let mut answered = silent
                .iter()
                .filter(|name| self.summaries.contains_key(*name));
            answered.all(|name| self.knows(name, other))
        };
        let hears = self
            .member_names()
            .into_iter()
            .filter(|name| *name == self.me || (!silent.contains(name) && known(name)))
            .count();
        (silent.len() + self.removed_since(&silent) > hears).then_some(silent)
    }

    /// A call from `from` carrying `incoming`: merged, and the members the
    /// reply carries. When `incoming` holds `from`'s entry with another
    /// incarnation, address or build than the one held for it, the reply
    /// carries the one held before the merge. Returns those members and
    /// whether the version changed.
    pub fn on_call(&mut self, from: &str, incoming: &[Entry], now_ms: i64) -> (Vec<Entry>, bool) {
        self.called_ms.insert(from.to_string(), now_ms);
        let held = self.entries.get(from).cloned();
        let sent = incoming.iter().find(|e| e.name == from);
        let changed = self.merge(incoming, now_ms);
        let mut reply = self.entries();
        if let (Some(held), Some(sent)) = (held, sent)
            && (held.incarnation, &held.addr, &held.build)
                != (sent.incarnation, &sent.addr, &sent.build)
            && let Some(slot) = reply.iter_mut().find(|e| e.name == from)
        {
            *slot = held;
        }
        (reply, changed)
    }

    /// A `200` reply: its map merged, and kept as its sender's summary.
    /// Returns whether the version changed.
    pub fn observe_reply(&mut self, reply: &Reply, now_ms: i64) -> bool {
        let changed = self.merge(&reply.members, now_ms);
        self.record_reply(reply, now_ms);
        changed
    }

    /// Keeps `reply` as its sender's summary, with no merge; a late one of
    /// an earlier process of that name is dropped.
    pub fn record_reply(&mut self, reply: &Reply, now_ms: i64) {
        let held = self.entries.get(&reply.name);
        if held.is_some_and(|entry| entry.incarnation != reply.incarnation) {
            return;
        }
        self.summaries.insert(
            reply.name.clone(),
            Summary {
                at_ms: now_ms,
                unheard: reply.unheard.clone(),
                members: reply.members.clone(),
            },
        );
        self.last_ok_cell(&reply.name)
            .store(now_ms, Ordering::Relaxed);
    }

    /// `name`'s shared `last_ok_ms`.
    fn last_ok_cell(&mut self, name: &str) -> Arc<AtomicI64> {
        Arc::clone(
            self.last_ok
                .entry(name.to_string())
                .or_insert_with(|| Arc::new(AtomicI64::new(i64::MIN))),
        )
    }

    /// The periodic step: drops expired tombstones and what was kept of
    /// names that have no entry, ends a leave when its
    /// rule holds, and latches acceptance. `drained` is read before
    /// `newest_ms`. Returns whether the version changed.
    pub fn tick(&mut self, now_ms: i64, newest_ms: Option<i64>, drained: bool) -> bool {
        let before = self.version();
        let wall_ms = self.wall(now_ms);
        let me = self.me.clone();
        let tombstone = self.timings.tombstone_ms;
        self.entries.retain(|name, entry| {
            *name == me
                || entry.state != State::Left
                || entry
                    .removed_ms
                    .is_none_or(|r| r.saturating_add(tombstone) > wall_ms)
        });
        let entries = &self.entries;
        self.summaries.retain(|name, _| entries.contains_key(name));
        self.last_ok.retain(|name, _| entries.contains_key(name));
        self.held_since.retain(|name, _| entries.contains_key(name));
        self.called_ms.retain(|name, _| entries.contains_key(name));
        let own = &self.entries[&self.me];
        if own.state == State::Leaving
            && self
                .leaving_since
                .is_some_and(|since| now_ms.saturating_sub(since) >= self.timings.drain_ms)
            && drained
            && newest_ms.is_none_or(|n| n < wall_ms.saturating_sub(self.timings.window_ms))
        {
            let gone = newest_ms.map_or(wall_ms.saturating_sub(self.timings.window_ms), |n| n + 1);
            let entry = self.entries.get_mut(&self.me).expect("own entry");
            entry.state = State::Left;
            entry.epoch += 1;
            entry.removed_ms = Some(wall_ms);
            entry.gone_ms = Some(gone);
        }
        if self.own().state == State::Left {
            self.accepted = false;
        } else if !self.accepted && self.unmet(now_ms).is_none() {
            self.accepted = true;
            self.admitted = true;
        }
        self.remove_unheard(now_ms);
        self.version() != before
    }

    /// The first acceptance condition not met (§4.2), as `/ready`'s body.
    fn unmet(&self, now_ms: i64) -> Option<String> {
        let configured = self.config.len();
        let joined = self
            .config
            .iter()
            .filter(|n| self.entries.get(*n).is_some_and(|e| e.state.is_member()))
            .count();
        if !self.admitted && joined < Self::majority(configured) {
            return Some(format!(
                "cluster: joining, {joined} of {configured} configured names are members"
            ));
        }
        let own = self.own();
        let waiting: Vec<&str> = self
            .entries
            .values()
            .filter(|e| e.name != self.me && e.state.is_member())
            .filter(|entry| {
                !self.summaries.get(&entry.name).is_some_and(|said| {
                    now_ms.saturating_sub(said.at_ms) <= self.timings.ready_age_ms
                        && said.members.iter().any(|listed| {
                            listed.name == self.me
                                && listed.state.is_member()
                                && listed.addr == own.addr
                                && listed.build == own.build
                                && listed.incarnation == own.incarnation
                        })
                })
            })
            .map(|e| e.name.as_str())
            .collect();
        if !waiting.is_empty() {
            return Some(format!(
                "cluster: waiting for {} to list this server",
                waiting.join(", ")
            ));
        }
        if own.state != State::Active {
            return Some("cluster: joining".to_string());
        }
        None
    }

    /// This server begins leaving: `Ok(true)` when it began now,
    /// `Ok(false)` when it was already leaving, `Err` once it has left.
    pub fn begin_leave(&mut self, now_ms: i64) -> Result<bool, AlreadyLeft> {
        let own = self.entries.get_mut(&self.me).expect("own entry");
        match own.state {
            State::Left => Err(AlreadyLeft),
            State::Leaving => Ok(false),
            State::Active => {
                own.state = State::Leaving;
                own.epoch += 1;
                self.leaving_since = Some(now_ms);
                Ok(true)
            }
        }
    }

    /// An operator removal of `name`, a stopped server.
    pub fn remove_stopped(&mut self, name: &str, now_ms: i64) -> Result<(), Removal> {
        if name == self.me || !self.entries.get(name).is_some_and(|e| e.state.is_member()) {
            return Err(Removal::Unknown);
        }
        let last_ok = self.last_ok_ms(name);
        if last_ok != i64::MIN && now_ms.saturating_sub(last_ok) < self.timings.suspect_ms {
            return Err(Removal::Answering {
                retry_at_ms: self.wall(last_ok + self.timings.suspect_ms),
            });
        }
        self.mark_left(name, now_ms);
        Ok(())
    }

    /// `name` becomes `Left` at `now_ms`, its rows gone from `now_ms` plus
    /// `future_ms`, both on the wall clock.
    fn mark_left(&mut self, name: &str, now_ms: i64) {
        let removed = self.wall(now_ms);
        let gone = removed.saturating_add(self.timings.future_ms);
        if let Some(entry) = self.entries.get_mut(name) {
            entry.state = State::Left;
            entry.epoch += 1;
            entry.removed_ms = Some(removed);
            entry.gone_ms = Some(gone);
        }
    }

    /// TEST SEAM: marks `name` `Left` at once, as a removal does, with no
    /// silence check.
    #[doc(hidden)]
    pub fn force_left(&mut self, name: &str, now_ms: i64) -> bool {
        if name == self.me || !self.entries.get(name).is_some_and(|e| e.state.is_member()) {
            return false;
        }
        self.mark_left(name, now_ms);
        true
    }

    /// The names to call: every member and every `PULSUS_PEERS` entry, not
    /// this server; each with the member's address, else the configured one.
    pub fn targets(&self, configured: &[(String, String)]) -> Vec<(String, String)> {
        let mut out: BTreeMap<String, String> = configured
            .iter()
            .filter(|(n, _)| *n != self.me)
            .cloned()
            .collect();
        for entry in self.entries.values() {
            if entry.name != self.me && entry.state.is_member() {
                out.insert(entry.name.clone(), entry.addr.clone());
            }
        }
        out.into_iter().collect()
    }

    /// The other members a fan-out reaches, `except` left out.
    pub fn fan_out_targets(&self, except: &str) -> Vec<(String, String)> {
        self.entries
            .values()
            .filter(|e| e.name != self.me && e.name != except && e.state.is_member())
            .map(|e| (e.name.clone(), e.addr.clone()))
            .collect()
    }

    /// The view of the map now.
    pub fn view(&mut self) -> View {
        let others: Vec<Entry> = self
            .entries
            .values()
            .filter(|e| e.name != self.me && e.state.is_member())
            .cloned()
            .collect();
        let asked = others
            .into_iter()
            .map(|entry| Asked {
                last_ok_ms: self.last_ok_cell(&entry.name),
                name: entry.name,
                addr: entry.addr,
                build: entry.build,
            })
            .collect();
        let floor_ms = self
            .entries
            .values()
            .filter(|e| e.state == State::Left)
            .filter_map(|e| e.gone_ms)
            .max()
            .unwrap_or(i64::MIN);
        View {
            asked,
            floor_ms,
            accepted: self.accepted,
            version: self.version(),
            build: self.build.clone(),
            ready_age_ms: self.timings.ready_age_ms,
        }
    }

    /// `/ready`'s membership rows (§5): `None` when accepted, else the
    /// first failing row's body.
    pub fn ready_reason(&self, now_ms: i64) -> Option<String> {
        match self.own().state {
            State::Left => return Some("cluster: left".to_string()),
            State::Leaving => return Some("cluster: leaving".to_string()),
            State::Active => {}
        }
        if self.accepted {
            return self
                .cut_off(now_ms)
                .map(|silent| format!("cluster: cut off, no answer from {}", silent.join(", ")));
        }
        Some(
            self.unmet(now_ms)
                .unwrap_or_else(|| "cluster: joining".to_string()),
        )
    }

    /// Every name this map or the configuration knows, itself left out.
    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .config
            .iter()
            .chain(self.entries.keys())
            .filter(|n| **n != self.me)
            .cloned()
            .collect();
        names.sort();
        names.dedup();
        names
    }
}

/// The entry that wins between `held` and `incoming` for one name: the higher epoch;
/// at one epoch the later state (`Left` > `Leaving` > `Active`); two `Left`
/// entries combine, the larger `gone_ms` and the smaller `removed_ms`; at
/// one state, the greater `(addr, build, incarnation)`.
fn winner(held: &Entry, incoming: &Entry) -> Entry {
    if held.epoch != incoming.epoch {
        return if incoming.epoch > held.epoch {
            incoming.clone()
        } else {
            held.clone()
        };
    }
    if held.state != incoming.state {
        return if incoming.state > held.state {
            incoming.clone()
        } else {
            held.clone()
        };
    }
    let key = |entry: &Entry| (entry.addr.clone(), entry.build.clone(), entry.incarnation);
    let mut won = if key(incoming) > key(held) {
        incoming.clone()
    } else {
        held.clone()
    };
    if held.state == State::Left {
        won.gone_ms = held.gone_ms.max(incoming.gone_ms);
        won.removed_ms = match (held.removed_ms, incoming.removed_ms) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    won
}

#[cfg(test)]
mod tests {
    use super::*;

    const START_MS: i64 = 1_000_000_000_000;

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

    fn reply_from(asking: &Members, name: &str, version: u64, list: Vec<Entry>) -> Reply {
        let _ = asking;
        let own = list.iter().find(|listed| listed.name == name);
        Reply {
            name: name.to_string(),
            build: "b1".to_string(),
            incarnation: own.map_or(1, |listed| listed.incarnation),
            version,
            accepted: true,
            store_from_ms: 0,
            unheard: Vec::new(),
            members: list,
        }
    }

    /// **M1**: every merge order gives one map and one version; two `left`
    /// entries at one epoch keep the larger `gone_ms`.
    #[test]
    fn m1_every_merge_order_gives_one_map() {
        let maps = [
            vec![left("c", 3, START_MS, 100), entry("e", State::Active, 1, 4)],
            vec![
                left("c", 3, START_MS + 5, 200),
                entry("d", State::Leaving, 2, 5),
            ],
            vec![
                entry("d", State::Active, 1, 5),
                entry("e", State::Active, 1, 4),
            ],
        ];
        let orders = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        let mut seen: Vec<(Vec<Entry>, u64)> = Vec::new();
        for order in orders {
            let mut held = members("a", 1, &["a"], Timings::production());
            for i in order {
                held.merge(&maps[i], START_MS);
            }
            seen.push((held.entries(), held.version()));
        }
        for other in &seen[1..] {
            assert_eq!(other, &seen[0], "orders differ");
        }
        let held_c = seen[0].0.iter().find(|e| e.name == "c").expect("c held");
        assert_eq!(held_c.gone_ms, Some(200), "c's gone_ms");
        assert_eq!(held_c.removed_ms, Some(START_MS), "c's removed_ms");
        let held_d = seen[0].0.iter().find(|e| e.name == "d").expect("d held");
        assert_eq!((held_d.state, held_d.epoch), (State::Leaving, 2), "d");
        assert_ne!(seen[0].1, 0, "a version");
    }

    /// **M2**: a server republishes itself above a higher or equal epoch
    /// held for its name with another incarnation; a call's reply carries
    /// the entry held before the merge for its sender.
    #[test]
    fn m2_the_own_entry() {
        let own = |map: &Members| (map.own().state, map.own().epoch, map.own().incarnation);
        let own_incarnation = 10;
        // (i)
        let mut map_d = members("d", own_incarnation, &["d"], Timings::production());
        map_d.merge(&[entry("d", State::Active, 5, 20)], START_MS);
        assert_eq!(own(&map_d), (State::Active, 6, own_incarnation), "(i)");
        // (ii)
        let mut map_d = members("d", own_incarnation, &["d"], Timings::production());
        map_d.merge(&[entry("d", State::Left, 7, 20)], START_MS);
        assert_eq!(own(&map_d), (State::Active, 8, own_incarnation), "(ii)");
        // (iii)
        let mut removal = left("d", 9, START_MS, START_MS);
        removal.incarnation = own_incarnation;
        let mut map_d = members("d", own_incarnation, &["d"], Timings::production());
        map_d.merge(&[removal], START_MS);
        assert_eq!(own(&map_d), (State::Active, 10, own_incarnation), "(iii)");
        // (iv), the other incarnation above and below its own.
        for other_incarnation in [own_incarnation + 1, own_incarnation - 1] {
            let mut map_d = members("d", own_incarnation, &["d"], Timings::production());
            map_d.merge(&[entry("d", State::Active, 1, other_incarnation)], START_MS);
            assert_eq!(
                own(&map_d),
                (State::Active, 2, own_incarnation),
                "(iv) j={other_incarnation}"
            );
        }
        // The receiver: A holds d at the other incarnation, epoch 1; a call
        // from d holds d at its own.
        for (own_incarnation, other_incarnation) in [(10, 11), (11, 10)] {
            let mut map_a = members("a", 1, &["a"], Timings::production());
            map_a.merge(&[entry("d", State::Active, 1, other_incarnation)], START_MS);
            let (reply, _) = map_a.on_call(
                "d",
                &[entry("d", State::Active, 1, own_incarnation)],
                START_MS,
            );
            let rd = reply
                .iter()
                .find(|e| e.name == "d")
                .expect("d in the reply");
            assert_eq!(
                (rd.incarnation, rd.epoch),
                (other_incarnation, 1),
                "i={own_incarnation} j={other_incarnation}: the reply's d"
            );
            let installed = map_a.entry("d").expect("d held").incarnation;
            assert_eq!(
                installed,
                own_incarnation.max(other_incarnation),
                "the tie's winner is installed"
            );
            // The version describes the installed map, not the reply.
            let mut mirror = members("a", 1, &["a"], Timings::production());
            mirror.merge(&[entry("d", State::Active, 1, installed)], START_MS);
            assert_eq!(
                map_a.version(),
                mirror.version(),
                "i={own_incarnation} j={other_incarnation}: version"
            );
            if own_incarnation > other_incarnation {
                let mut other = members("a", 1, &["a"], Timings::production());
                other.merge(&reply, START_MS);
                assert_ne!(
                    map_a.version(),
                    other.version(),
                    "the reply's entries differ"
                );
            }
            // D, holding its own at epoch 1, sees the other at epoch 1 and
            // moves to 2.
            let mut map_d = members("d", own_incarnation, &["d"], Timings::production());
            map_d.merge(&reply, START_MS);
            assert_eq!(
                own(&map_d),
                (State::Active, 2, own_incarnation),
                "i={own_incarnation} j={other_incarnation}: D after the reply"
            );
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
                .map(|name| {
                    if *name == "a" {
                        entry("a", State::Active, 1, 1)
                    } else {
                        entry(name, State::Active, 1, 2)
                    }
                })
                .collect()
        };
        // (i) members {a,b}, b lists a.
        let mut map_a = members("a", 1, &["a", "b", "c"], tm);
        let reply = reply_from(&map_a, "b", 1, listing(&["a", "b"]));
        map_a.observe_reply(&reply, START_MS);
        map_a.tick(START_MS, None, true);
        assert!(map_a.accepted(), "(i) accepted");
        assert_eq!(map_a.ready_reason(START_MS), None, "(i)");
        // (ii) members {a}.
        let mut map_a = members("a", 1, &["a", "b", "c"], tm);
        map_a.tick(START_MS, None, true);
        assert!(!map_a.accepted(), "(ii) not accepted");
        assert_eq!(
            map_a.ready_reason(START_MS).as_deref(),
            Some("cluster: joining, 1 of 3 configured names are members"),
            "(ii)"
        );
        // (iii) members {a,b,c}, c's summary lacks a.
        let mut map_a = members("a", 1, &["a", "b", "c"], tm);
        map_a.observe_reply(
            &reply_from(&map_a, "b", 1, listing(&["a", "b", "c"])),
            START_MS,
        );
        map_a.observe_reply(&reply_from(&map_a, "c", 1, listing(&["b", "c"])), START_MS);
        map_a.tick(START_MS, None, true);
        assert!(!map_a.accepted(), "(iii) not accepted");
        assert_eq!(
            map_a.ready_reason(START_MS).as_deref(),
            Some("cluster: waiting for c to list this server"),
            "(iii)"
        );
        // (iv) (i), then b silent for 60 s.
        let mut map_a = members("a", 1, &["a", "b", "c"], tm);
        map_a.observe_reply(&reply_from(&map_a, "b", 1, listing(&["a", "b"])), START_MS);
        map_a.tick(START_MS, None, true);
        assert!(map_a.accepted(), "(iv) accepted");
        map_a.tick(START_MS + 60_000, None, true);
        assert!(map_a.accepted(), "(iv) still accepted");
        assert_eq!(map_a.ready_reason(START_MS + 60_000), None, "(iv)");
        assert!(map_a.view().accepted, "(iv) the view");
    }

    /// **M4**: a leave ends only after the drain, with the writer drained,
    /// and with the newest stamp older than the window.
    #[test]
    fn m4_leave() {
        let tm = Timings::production();
        let window_ms = tm.window_ms;
        let start_ms = START_MS;
        let newest = start_ms - window_ms - 1;
        let mut map_d = members("d", 1, &["d"], tm);
        map_d.tick(start_ms - 1, None, true);
        assert_eq!(map_d.begin_leave(start_ms), Ok(true), "began");
        assert_eq!(map_d.own().state, State::Leaving);
        map_d.tick(start_ms + 19_000, Some(newest), true);
        assert_eq!(
            map_d.own().state,
            State::Leaving,
            "t + 19 s: drain not over"
        );
        map_d.tick(start_ms + 21_000, Some(newest), false);
        assert_eq!(map_d.own().state, State::Leaving, "t + 21 s: not drained");
        map_d.tick(start_ms + 22_000, Some(newest), true);
        assert_eq!(map_d.own().state, State::Left, "t + 22 s: left");
        assert_eq!(map_d.own().gone_ms, Some(newest + 1), "gone_ms");
        assert_eq!(
            map_d.own().removed_ms,
            Some(start_ms + 22_000),
            "removed_ms"
        );
        assert_eq!(
            map_d.ready_reason(start_ms + 22_000).as_deref(),
            Some("cluster: left")
        );
        // A stamp inside the window holds it.
        let mut map_d = members("d", 1, &["d"], tm);
        map_d.begin_leave(start_ms).expect("began");
        assert_eq!(
            map_d.ready_reason(start_ms).as_deref(),
            Some("cluster: leaving")
        );
        map_d.tick(
            start_ms + 22_000,
            Some(start_ms + 22_000 - window_ms + 1_000),
            true,
        );
        assert_eq!(map_d.own().state, State::Leaving, "a stamp in the window");
    }

    /// **M5**: an operator removal needs `SUSPECT_MS` of silence, and sets
    /// the floor at its time plus `FUTURE_MS`.
    #[test]
    fn m5_removal_floor() {
        let tm = Timings::production();
        let now_ms = START_MS;
        let mut c_list = vec![
            entry("a", State::Active, 1, 1),
            entry("c", State::Active, 1, 3),
        ];
        c_list.sort_by(|x, y| x.name.cmp(&y.name));
        // Last answer at `now_ms` − 9.999 s: refused, retry 1 ms later.
        let mut map_a = members("a", 1, &["a", "c"], tm);
        map_a.observe_reply(&reply_from(&map_a, "c", 1, c_list.clone()), now_ms - 9_999);
        assert_eq!(
            map_a.remove_stopped("c", now_ms),
            Err(Removal::Answering {
                retry_at_ms: now_ms + 1
            }),
            "9.999 s of silence"
        );
        assert_eq!(map_a.entry("c").map(|e| e.state), Some(State::Active));
        // Last answer at exactly `now_ms` − 10 s: removed.
        let mut map_a = members("a", 1, &["a", "c"], tm);
        map_a.observe_reply(&reply_from(&map_a, "c", 1, c_list), now_ms - 10_000);
        assert_eq!(map_a.remove_stopped("c", now_ms), Ok(()), "10 s of silence");
        let removed = map_a.entry("c").expect("c held").clone();
        assert_eq!(removed.state, State::Left);
        assert_eq!(removed.epoch, 2, "epoch + 1");
        assert_eq!(removed.gone_ms, Some(now_ms + 60_000), "gone_ms");
        assert_eq!(removed.removed_ms, Some(now_ms), "removed_ms");
        let view = map_a.view();
        assert_eq!(view.floor_ms, now_ms + 60_000, "floor_ms");
        assert!(view.asked.iter().all(|x| x.name != "c"), "c not asked");
        assert_eq!(
            map_a.remove_stopped("x", now_ms),
            Err(Removal::Unknown),
            "unknown"
        );
        // Dropped at `now_ms` + 960 s, not before.
        map_a.tick(now_ms + 959_999, None, true);
        assert!(map_a.entry("c").is_some(), "kept at t + 959.999 s");
        map_a.tick(now_ms + 960_000, None, true);
        assert!(map_a.entry("c").is_none(), "dropped at t + 960 s");
        assert_eq!(map_a.view().floor_ms, i64::MIN, "no floor once dropped");
    }

    /// `me`'s map over `names`, each other one taken in and last heard at
    /// `START_MS`, accepted.
    fn heard_at_t(me: &str, names: &[&str]) -> Members {
        let mut held = members(me, 1, names, Timings::production());
        let list: Vec<Entry> = names
            .iter()
            .map(|name| entry(name, State::Active, 1, 1))
            .collect();
        for name in names.iter().filter(|name| **name != me) {
            let reply = reply_from(&held, name, 1, list.clone());
            held.observe_reply(&reply, START_MS);
        }
        held.tick(START_MS, None, true);
        assert!(held.accepted(), "{me} of {names:?}");
        held
    }

    /// `name` answers `held` at `at_ms`, saying it has not heard `unheard`.
    fn says(held: &mut Members, name: &str, unheard: &[&str], at_ms: i64) {
        let mut reply = reply_from(held, name, 1, held.entries());
        reply.unheard = unheard.iter().map(|other| other.to_string()).collect();
        held.observe_reply(&reply, at_ms);
    }

    fn state_of(held: &Members, name: &str) -> State {
        held.entry(name).expect("an entry").state
    }

    #[test]
    fn m6_a_majority_that_has_not_heard_a_member_removes_it() {
        // The members, the silent one, those whose answer says so, and
        // whether A removes it at 40 s.
        let rows: [(&[&str], &[&str], bool); 7] = [
            (&["a", "b"], &[], false),
            (&["a", "b", "z"], &[], false),
            (&["a", "b", "z"], &["b"], true),
            (&["a", "b", "c", "z"], &["b"], false),
            (&["a", "b", "c", "z"], &["b", "c"], true),
            (&["a", "b", "c", "d", "z"], &["b"], false),
            (&["a", "b", "c", "d", "z"], &["b", "c"], true),
        ];
        for (names, sayers, removed) in rows {
            let silent = *names.last().expect("a name");
            let mut held = heard_at_t("a", names);
            for (at, expected) in [(START_MS + 39_999, false), (START_MS + 40_000, removed)] {
                for name in &names[1..names.len() - 1] {
                    let said: &[&str] = if sayers.contains(name) {
                        &[silent]
                    } else {
                        &[]
                    };
                    says(&mut held, name, said, at);
                }
                held.tick(at, None, true);
                let state = state_of(&held, silent);
                let left = state == State::Left;
                assert_eq!(left, expected, "{names:?} {sayers:?} at {}", at - START_MS);
            }
            if removed {
                let gone = held.entry(silent).expect("an entry");
                assert_eq!((gone.epoch, gone.removed_ms), (2, Some(START_MS + 40_000)));
                let view = held.view();
                assert_eq!(view.floor_ms, START_MS + 100_000, "{names:?}");
                assert!(view.asked.iter().all(|asked| asked.name != silent));
                assert!(view.fresh(START_MS + 40_000), "{names:?}: fresh without it");
                assert_eq!(held.ready_reason(START_MS + 40_000), None, "{names:?}");
            }
        }
        // A member that calls is not removed, though it answers nobody.
        let mut held = heard_at_t("a", &["a", "b", "z"]);
        let own = held.entries();
        held.on_call("z", &own, START_MS + 39_000);
        for (at, expected) in [
            (START_MS + 78_999, State::Active),
            (START_MS + 79_000, State::Left),
        ] {
            says(&mut held, "b", &["z"], at);
            held.tick(at, None, true);
            assert_eq!(
                state_of(&held, "z"),
                expected,
                "calls, at {}",
                at - START_MS
            );
        }
        // D joined where Z did not see it: it has no vote, and is counted.
        for (names, sayers, state) in [
            (&["a", "z"][..], &["d"][..], State::Active),
            (&["a", "b", "z"][..], &["b", "d"][..], State::Active),
            (&["a", "b", "c", "z"][..], &["b"][..], State::Active),
            (&["a", "b", "c", "z"][..], &["b", "c"][..], State::Left),
        ] {
            let mut held = heard_at_t("a", names);
            held.merge(&[entry("d", State::Active, 1, 1)], START_MS);
            for name in names[1..names.len() - 1].iter().chain(&["d"]) {
                let said: &[&str] = if sayers.contains(name) { &["z"] } else { &[] };
                says(&mut held, name, said, START_MS + 40_000);
            }
            held.tick(START_MS + 40_000, None, true);
            assert_eq!(state_of(&held, "z"), state, "{names:?} and D, {sayers:?}");
        }
        // Once Z has listed D, D votes.
        let mut held = heard_at_t("a", &["a", "z"]);
        held.merge(&[entry("d", State::Active, 1, 1)], START_MS);
        says(&mut held, "z", &[], START_MS + 1_000);
        says(&mut held, "d", &["z"], START_MS + 41_000);
        held.tick(START_MS + 41_000, None, true);
        assert_eq!(state_of(&held, "z"), State::Left, "D votes");
        // An answer exactly 5 s old counts.
        let mut held = heard_at_t("a", &["a", "b", "z"]);
        says(&mut held, "b", &["z"], START_MS + 40_000);
        held.tick(START_MS + 45_000, None, true);
        assert_eq!(state_of(&held, "z"), State::Left, "b's answer, 5 s old");
        // An answer older than 5 s does not count.
        let mut held = heard_at_t("a", &["a", "b", "z"]);
        says(&mut held, "b", &["z"], START_MS + 40_000);
        says(&mut held, "z", &[], START_MS + 1_000);
        held.tick(START_MS + 45_001, None, true);
        assert_eq!(state_of(&held, "z"), State::Active, "b's old answer");
        // The vote of the one that removes is not needed: Z did not know A.
        let mut held = heard_at_t("a", &["a", "b", "c", "d", "z"]);
        let others: Vec<Entry> = held.entries().into_iter().skip(1).collect();
        held.observe_reply(&reply_from(&held, "z", 1, others), START_MS);
        for name in ["b", "c", "d"] {
            says(&mut held, name, &["z"], START_MS + 40_000);
        }
        held.tick(START_MS + 40_000, None, true);
        assert_eq!(state_of(&held, "z"), State::Left, "three of five, not A");
        // D joined and died before it answered anybody: nobody has its word
        // on whom it knew, so it stays until an operator removes it.
        let mut held = heard_at_t("a", &["a", "b", "c"]);
        held.merge(&[entry("d", State::Active, 1, 1)], START_MS);
        for at in [START_MS + 40_000, START_MS + 600_000] {
            says(&mut held, "b", &["d"], at);
            says(&mut held, "c", &["d"], at);
            held.tick(at, None, true);
            assert_eq!(state_of(&held, "d"), State::Active, "at {}", at - START_MS);
            assert!(!held.view().fresh(at), "ClickHouse answers");
            assert_eq!(held.ready_reason(at), None, "A stays ready");
        }
        assert_eq!(held.remove_stopped("d", START_MS + 600_000), Ok(()));
        assert!(
            held.view().fresh(START_MS + 600_000),
            "memory answers again"
        );
        // A server that has left removes nobody.
        let mut held = heard_at_t("a", &["a", "b"]);
        held.begin_leave(START_MS).expect("begins");
        held.tick(START_MS + 20_000, None, true);
        assert_eq!(held.own().state, State::Left);
        held.tick(START_MS + 60_000, None, true);
        assert_eq!(
            state_of(&held, "b"),
            State::Active,
            "removed by one that left"
        );
    }

    #[test]
    fn m7_a_server_cut_off_from_a_majority_is_not_ready() {
        // The members, how many of them are silent, and the body at 10 s.
        let rows: [(&[&str], usize, Option<&str>); 8] = [
            (&["a"], 0, None),
            (&["a", "b"], 1, None),
            (&["a", "b", "c"], 1, None),
            (
                &["a", "b", "c"],
                2,
                Some("cluster: cut off, no answer from b, c"),
            ),
            (&["a", "b", "c", "d"], 2, None),
            (
                &["a", "b", "c", "d"],
                3,
                Some("cluster: cut off, no answer from b, c, d"),
            ),
            (&["a", "b", "c", "d", "e"], 2, None),
            (
                &["a", "b", "c", "d", "e"],
                3,
                Some("cluster: cut off, no answer from b, c, d"),
            ),
        ];
        for (names, silent, body) in rows {
            let mut held = heard_at_t("a", names);
            for name in &names[1 + silent..] {
                says(&mut held, name, &[], START_MS + 10_000);
            }
            assert_eq!(
                held.ready_reason(START_MS + 9_999),
                None,
                "{names:?} {silent}"
            );
            let at_ten = held.ready_reason(START_MS + 10_000);
            assert_eq!(at_ten.as_deref(), body, "{names:?} {silent}");
            if names.len() == 3 && silent == 2 {
                // An operator removes one of the two that died, then the
                // other: B may still count on C until it is removed too.
                let mut helped = heard_at_t("a", names);
                let at = START_MS + 10_000;
                for (name, body) in [
                    ("c", Some("cluster: cut off, no answer from b")),
                    ("b", None),
                ] {
                    assert_eq!(helped.remove_stopped(name, at), Ok(()));
                    assert_eq!(helped.ready_reason(at).as_deref(), body, "{name} removed");
                }
            }
            if silent > 0 {
                says(&mut held, "b", &[], START_MS + 11_000);
                let healed = held.ready_reason(START_MS + 11_000);
                assert_eq!(healed, None, "{names:?} {silent}: b is back");
            }
        }
    }

    /// A server that A hears counts for A only when the silent ones knew
    /// it, and while it is a member.
    #[test]
    fn m7b_a_server_the_silent_ones_did_not_know_does_not_count() {
        let cut = Some("cluster: cut off, no answer from b, c");
        for (known, removed, body) in [(true, false, None), (false, false, cut), (true, true, cut)]
        {
            let mut held = heard_at_t("a", &["a", "b", "c"]);
            held.merge(&[entry("d", State::Active, 1, 1)], START_MS);
            if known {
                says(&mut held, "b", &[], START_MS);
                says(&mut held, "c", &[], START_MS);
            }
            says(&mut held, "d", &[], START_MS + 10_000);
            if removed {
                held.merge(&[left("d", 2, START_MS, START_MS)], START_MS + 10_000);
            }
            let reason = held.ready_reason(START_MS + 10_000);
            assert_eq!(reason.as_deref(), body, "known {known}, removed {removed}");
        }
        // B knew D and C did not: C would not count it.
        let mut held = heard_at_t("a", &["a", "b", "c"]);
        held.merge(&[entry("d", State::Active, 1, 1)], START_MS);
        says(&mut held, "b", &[], START_MS);
        says(&mut held, "d", &[], START_MS + 10_000);
        assert_eq!(
            held.ready_reason(START_MS + 10_000).as_deref(),
            cut,
            "b alone"
        );
        // One it has never had an answer from says nothing about the rest.
        let mut held = heard_at_t("a", &["a", "b", "c"]);
        held.merge(&[entry("d", State::Active, 1, 1)], START_MS);
        says(&mut held, "b", &[], START_MS + 10_000);
        assert_eq!(
            held.ready_reason(START_MS + 10_000),
            None,
            "c and d silent, b heard"
        );
    }

    #[test]
    fn m8_a_removed_server_that_runs_comes_back_by_itself() {
        let mut cut = heard_at_t("c", &["a", "b", "c"]);
        let mut held = heard_at_t("a", &["a", "b", "c"]);
        says(&mut held, "b", &["c"], START_MS + 40_000);
        held.tick(START_MS + 40_000, None, true);
        assert_eq!(state_of(&held, "c"), State::Left);
        // Its own old entry, sent on by a member that missed the removal,
        // changes nothing.
        let removed = held.version();
        held.merge(&[entry("c", State::Active, 1, 1)], START_MS + 41_000);
        assert_eq!(held.version(), removed, "an old entry brought c back");
        // C reads the removal, and puts itself back above it. What the
        // others listed before the removal does not make it ready.
        says(&mut cut, "a", &[], START_MS + 41_000);
        says(&mut cut, "b", &[], START_MS + 41_000);
        cut.merge(&held.entries(), START_MS + 42_000);
        cut.tick(START_MS + 42_000, None, true);
        assert_eq!((cut.own().state, cut.own().epoch), (State::Active, 3));
        assert!(!cut.accepted(), "accepted before the others list it");
        held.merge(&cut.entries(), START_MS + 42_000);
        let view = held.view();
        assert!(
            view.asked.iter().any(|asked| asked.name == "c"),
            "c is asked"
        );
        assert_eq!(view.floor_ms, i64::MIN, "c answers for its own rows");
        // It has 40 s from its return to answer.
        for (at, expected) in [
            (START_MS + 81_999, State::Active),
            (START_MS + 82_000, State::Left),
        ] {
            says(&mut held, "b", &["c"], at);
            held.tick(at, None, true);
            assert_eq!(state_of(&held, "c"), expected, "at {}", at - START_MS);
        }
        // Ready again once both list it, though it was configured with a
        // server that is gone; a process that was never accepted is not.
        for (was_in, reason) in [
            (true, None),
            (
                false,
                Some("cluster: joining, 1 of 2 configured names are members"),
            ),
        ] {
            let mut back = members("c", 1, &["a", "c"], Timings::production());
            back.merge(&heard_at_t("a", &["a", "b", "c"]).entries(), START_MS);
            if was_in {
                says(&mut back, "a", &[], START_MS);
                says(&mut back, "b", &[], START_MS);
                back.tick(START_MS, None, true);
                assert!(back.accepted(), "accepted first");
            }
            let gone = [
                left("a", 2, START_MS, START_MS),
                left("c", 2, START_MS, START_MS),
            ]
            .map(|held| Entry {
                incarnation: 1,
                ..held
            });
            back.merge(&gone, START_MS + 50_000);
            says(&mut back, "b", &[], START_MS + 51_000);
            back.tick(START_MS + 51_000, None, true);
            let now = back.ready_reason(START_MS + 51_000);
            assert_eq!(now.as_deref(), reason, "accepted once: {was_in}");
        }
        // It returns when A has died: it waits for A until an operator has
        // removed A on B.
        let mut back = heard_at_t("c", &["a", "b", "c"]);
        let gone = Entry {
            incarnation: 1,
            ..left("c", 2, START_MS, START_MS)
        };
        back.merge(&[gone], START_MS + 50_000);
        for at in [START_MS + 51_000, START_MS + 200_000] {
            says(&mut back, "b", &["a"], at);
            back.tick(at, None, true);
            let waits = back.ready_reason(at);
            let body = "cluster: waiting for a to list this server";
            assert_eq!(waits.as_deref(), Some(body), "A is dead");
        }
        back.merge(&[left("a", 2, START_MS, START_MS)], START_MS + 201_000);
        back.tick(START_MS + 201_000, None, true);
        assert_eq!(back.ready_reason(START_MS + 201_000), None, "A is removed");
        // A server that asked to leave stays away.
        let mut leaver = heard_at_t("c", &["a", "b", "c"]);
        leaver.begin_leave(START_MS).expect("begins");
        leaver.merge(
            &[left("c", 3, START_MS, START_MS)].map(|removal| Entry {
                incarnation: 1,
                ..removal
            }),
            START_MS,
        );
        assert_eq!(leaver.own().state, State::Left, "a leaver came back");
    }

    /// One server of a run on a set clock.
    struct Sim {
        name: String,
        list: Vec<(String, String)>,
        held: Members,
        alive: bool,
        /// When it last was ready, and when it took pushes.
        ready_ms: i64,
        pushes: Vec<i64>,
        /// Its first period: its memory is whole from 60 s later.
        since_ms: Option<i64>,
    }

    impl Sim {
        fn start(name: &str, list: &[&str]) -> Self {
            Sim {
                name: name.to_string(),
                list: list
                    .iter()
                    .map(|other| (other.to_string(), format!("{other}:1")))
                    .collect(),
                held: members(name, 1, list, Timings::production()),
                alive: true,
                ready_ms: i64::MIN / 2,
                pushes: Vec::new(),
                since_ms: None,
            }
        }
    }

    /// One period of 2 s: every server calls those it reaches, then ticks;
    /// each one ready in the last 20 s takes a push. Returns who leaves out
    /// whose sample in an answer from memory to a query whose window starts
    /// at the removal floor. `linked`: a call arrives; `answered`: and its
    /// answer comes back.
    fn period(
        sims: &mut [Sim],
        linked: &dyn Fn(&str, &str) -> bool,
        answered: &dyn Fn(&str, &str) -> bool,
        at: i64,
    ) -> Vec<(String, String)> {
        for caller in 0..sims.len() {
            if !sims[caller].alive || sims[caller].held.own().state == State::Left {
                continue;
            }
            for (other, _) in sims[caller].held.targets(&sims[caller].list.clone()) {
                let Some(called) = sims.iter().position(|sim| sim.name == other) else {
                    continue;
                };
                if !sims[called].alive || !linked(&sims[caller].name, &other) {
                    continue;
                }
                let (from, sent) = (sims[caller].name.clone(), sims[caller].held.entries());
                let (listed, _) = sims[called].held.on_call(&from, &sent, at);
                let answering = &sims[called].held;
                let mut reply = reply_from(answering, &other, 1, listed);
                reply.unheard = answering.unheard(at);
                if answered(&sims[caller].name, &other) {
                    sims[caller].held.observe_reply(&reply, at);
                }
            }
            sims[caller].held.tick(at, None, true);
        }
        for sim in sims.iter_mut().filter(|sim| sim.alive) {
            sim.since_ms.get_or_insert(at);
            if sim.held.ready_reason(at).is_none() {
                sim.ready_ms = at;
            }
            if at - sim.ready_ms <= 20_000 {
                sim.pushes.push(at);
            }
        }
        let mut missed = Vec::new();
        let views: Vec<View> = sims.iter_mut().map(|sim| sim.held.view()).collect();
        for (asking, view) in sims.iter().zip(&views) {
            if !asking.alive || at - asking.ready_ms > 20_000 {
                continue;
            }
            if !view.fresh(at) {
                continue;
            }
            let whole = sims
                .iter()
                .filter(|sim| {
                    sim.name == asking.name || view.asked.iter().any(|asked| asked.name == sim.name)
                })
                .filter_map(|sim| sim.since_ms)
                .max()
                .map_or(i64::MIN, |since| since + 60_000);
            for holder in sims.iter().filter(|sim| sim.name != asking.name) {
                let asked = view.asked.iter().any(|asked| asked.name == holder.name);
                let newest = holder.pushes.last().copied().unwrap_or(i64::MIN);
                if !asked && newest > view.floor_ms.max(whole) && at - newest < 300_000 {
                    missed.push((asking.name.clone(), holder.name.clone()));
                }
            }
        }
        missed
    }

    /// A joiner that names one other server, or all of them, whatever is cut
    /// when it starts: no answer from memory misses a sample, and it is
    /// ready where the plan's table says so. `--nocapture` prints the table.
    #[test]
    fn m9_a_server_joins_during_a_cut() {
        const CUT: i64 = 31;
        const MENDED: i64 = CUT + 65;
        let names = ["a", "b", "c", "d", "e"];
        let mut runs = 0;
        for (count, far, joins_far) in (2..=names.len())
            .flat_map(|count| (0..count).map(move |far| (count, far)))
            .filter(|(count, far)| *count < 5 || *far == 2)
            .flat_map(|(count, far)| [(count, far, false), (count, far, true)])
            .filter(|(_, far, joins_far)| *far > 0 || !joins_far)
        {
            let old = &names[..count];
            let is_far = |name: &str| match name {
                "x" => joins_far,
                _ => old[count - far..].contains(&name),
            };
            let beside = old.iter().filter(|name| is_far(name) == joins_far).count();
            let away = count - beside;
            // The old ones beside the joiner say so when the far ones
            // outnumber them.
            let across = old.iter().filter(|name| is_far(name) != joins_far);
            let across: Vec<&str> = across.copied().collect();
            let reason = (beside < away)
                .then(|| format!("cluster: cut off, no answer from {}", across.join(", ")));
            let first = old.iter().find(|name| is_far(name) == joins_far);
            let one = vec![*first.expect("one on its side"), "x"];
            let full = [old, &["x"]].concat();
            // It joins 4 s into the cut, before a removal, or 60 s into it.
            for (list, join) in [(&one, 2), (&one, 30), (&full, 2), (&full, 30)] {
                let shape = format!("{beside}|{away}, {} s, {list:?}", 2 * join);
                let mut sims: Vec<Sim> = old.iter().map(|name| Sim::start(name, old)).collect();
                // The far ones are removed when those beside the joiner are
                // more than half: of the old ones, or with it counted.
                let counted = if join == 2 { count + 1 } else { count };
                let expected = away == 0 || beside > counted / 2;
                let (mut ready_from, mut answered) = (None, false);
                for step in 0..MENDED + 10 {
                    if step == CUT + join {
                        sims.push(Sim::start("x", list));
                    }
                    let whole = !(CUT..MENDED).contains(&step);
                    let linked = |one: &str, other: &str| whole || is_far(one) == is_far(other);
                    let at = START_MS + 2_000 * step;
                    let missed = period(&mut sims, &linked, &|_, _| true, at);
                    assert_eq!(missed, [], "{shape}, step {step}");
                    if !(CUT..MENDED).contains(&step) {
                        continue;
                    }
                    let last = step == MENDED - 1;
                    // The old ones on its side, 12 s into the cut or later,
                    // whether it has joined or not.
                    let near = sims[..count]
                        .iter_mut()
                        .filter(|sim| is_far(&sim.name) == joins_far && step >= CUT + 6);
                    for sim in near {
                        let context = format!("{shape}, step {step}, {}", sim.name);
                        assert_eq!(sim.held.ready_reason(at), reason, "{context}");
                        answered = sim.held.view().fresh(at);
                        if last || !expected {
                            assert_eq!(answered, expected, "{context}: every server asked answers");
                        }
                    }
                    if step < CUT + join {
                        continue;
                    }
                    let joined = &mut sims[count].held;
                    match joined.ready_reason(at) {
                        None => ready_from = ready_from.or(Some(2 * (step - CUT))),
                        Some(reason) => {
                            assert!(
                                reason.starts_with("cluster: waiting for "),
                                "{shape}, step {step}: the joiner says {reason}"
                            );
                            ready_from = None;
                        }
                    }
                    assert!(
                        expected || ready_from.is_none(),
                        "{shape}, step {step}: the joiner is ready"
                    );
                    if last {
                        assert_eq!(ready_from.is_some(), expected, "{shape}: the joiner ready");
                        assert_eq!(
                            joined.view().fresh(at),
                            expected,
                            "{shape}: every server the joiner asks answers"
                        );
                    }
                }
                println!(
                    "M9 {beside}|{away} {} {} {ready_from:?} {answered}",
                    2 * join,
                    list.len() > 2
                );
                for sim in &mut sims {
                    let at = START_MS + 2_000 * (MENDED + 9);
                    assert_eq!(
                        sim.held.ready_reason(at),
                        None,
                        "{shape}: {} mended",
                        sim.name
                    );
                    assert!(sim.held.view().fresh(at), "{shape}: {} mended", sim.name);
                }
                runs += 1;
            }
        }
        assert_eq!(runs, 68);
    }

    /// **M10**: after cuts in several steps, no server answers from memory
    /// without one that took a push. A row: the steps, each who reaches whom
    /// (`0100` is the line of A, who reaches B; `2`, the call arrives and its
    /// answer is lost) and for how many seconds. All reach each other for
    /// 60 s before.
    #[test]
    fn m10_cuts_in_steps_leave_one_side() {
        let rows: [&[(&str, i64)]; 4] = [
            // C is removed by A and B, then A by B; D learns of that, and its
            // answer to B is lost. A and C return, each to one of the two
            // that had removed them.
            &[
                ("0101 1001 0000 0000", 60),
                ("0000 0001 0000 0000", 40),
                ("0000 0002 0000 0000", 6),
                ("0100 1000 0001 0010", 200),
            ],
            // A calls C alone, so B is removed and returns to C alone.
            &[("001 000 000", 60), ("000 000 010", 124)],
            // Nobody, then A and B, then A and D, and B and C: each new pair
            // has the other's word, 5 s old at most, for its first removal.
            &[
                ("0000 0000 0000 0000", 48),
                ("0100 1000 0000 0000", 12),
                ("0001 0010 0100 1000", 124),
            ],
            // The same with five, where D's word goes to both sides.
            &[
                ("00001 00010 00000 01000 10000", 48),
                ("00011 00100 01000 10001 10010", 124),
            ],
        ];
        let names = ["a", "b", "c", "d", "e"];
        for steps in rows {
            let count = steps[0].0.split(' ').count();
            let old = &names[..count];
            let mut sims: Vec<Sim> = old.iter().map(|name| Sim::start(name, old)).collect();
            let together = vec!["1".repeat(count); count].join(" ");
            let mut at = START_MS;
            for (reach, seconds) in
                std::iter::once((together.as_str(), 60)).chain(steps.iter().copied())
            {
                let lines: Vec<&[u8]> = reach.split(' ').map(str::as_bytes).collect();
                let place = |name: &str| old.iter().position(|other| *other == name);
                let mark = |from: &str, to: &str| {
                    lines[place(from).expect("a name")][place(to).expect("a name")]
                };
                let linked = |from: &str, to: &str| mark(from, to) != b'0';
                let answered = |from: &str, to: &str| mark(from, to) == b'1';
                for _ in 0..seconds / 2 {
                    let missed = period(&mut sims, &linked, &answered, at);
                    assert_eq!(
                        missed,
                        [],
                        "{steps:?}, {reach}, {} s",
                        (at - START_MS) / 1_000
                    );
                    at += 2_000;
                }
                if reach.contains('2') {
                    assert_eq!(state_of(&sims[3].held, "a"), State::Left, "D was told");
                    let said = &sims[1].held.summaries["d"];
                    let listed = said.members.iter().find(|entry| entry.name == "a");
                    let listed = listed.expect("an entry").state;
                    assert_eq!(listed, State::Active, "B has no later word of D");
                }
            }
        }
    }

    /// **M11**: servers die one after another, or restart in turn: those
    /// left are ready and answer from memory, and nobody has to act. A row:
    /// how many servers, when which die, which restart, and the times at
    /// which those left are ready and fresh.
    #[test]
    fn m11_the_ordinary_cases_need_nobody() {
        let none: &[(&str, i64)] = &[];
        let rows = [
            (3, &[("c", 60)][..], none, &[102][..]),
            (3, &[("c", 60)], &[("b", 200)], &[204]),
            (3, &[("c", 60)], &[("b", 80)], &[122]),
            (
                3,
                none,
                &[("a", 60), ("b", 120), ("c", 180)],
                &[64, 124, 184],
            ),
            (5, &[("e", 60), ("d", 62)], none, &[104]),
            (5, &[("e", 60), ("d", 80)], none, &[122]),
            (5, &[("e", 60), ("d", 160)], none, &[202]),
            (5, &[("e", 60), ("d", 160), ("c", 260)], none, &[302]),
        ];
        let names = ["a", "b", "c", "d", "e"];
        for (count, die, restart, by) in rows {
            let old = &names[..count];
            let mut sims: Vec<Sim> = old.iter().map(|name| Sim::start(name, old)).collect();
            let last = *by.last().expect("a time");
            for second in (0..=last).step_by(2) {
                let at = START_MS + 1_000 * second;
                for sim in &mut sims {
                    let name = sim.name.clone();
                    let now = (name.as_str(), second);
                    sim.alive &= !die.contains(&now);
                    if restart.contains(&now) {
                        // Its memory is empty; what it took stays taken.
                        let pushes = std::mem::take(&mut sim.pushes);
                        *sim = Sim::start(&name, old);
                        sim.held = members(&name, 2, old, Timings::production());
                        sim.pushes = pushes;
                    }
                }
                let missed = period(&mut sims, &|_, _| true, &|_, _| true, at);
                let context = format!("{count}, {die:?}, {restart:?}, {second} s");
                assert_eq!(missed, [], "{context}");
                if !by.contains(&second) {
                    continue;
                }
                for sim in sims.iter_mut().filter(|sim| sim.alive) {
                    assert_eq!(sim.held.ready_reason(at), None, "{context}: {}", sim.name);
                    assert!(sim.held.view().fresh(at), "{context}: {} fresh", sim.name);
                }
            }
        }
    }

    /// **M12**: a server that started again and never answered is not
    /// removed by the others on what the process before it said.
    #[test]
    fn m12_a_new_process_is_not_judged_by_the_old_ones_answer() {
        let mut held = heard_at_t("a", &["a", "b", "c"]);
        let started = START_MS + 20_000;
        let late = reply_from(&held, "c", 1, held.entries());
        held.on_call("c", &[entry("c", State::Active, 2, 2)], started);
        // An answer that the old process sent just before it stopped.
        held.observe_reply(&late, started + 1_000);
        assert_eq!(held.last_ok_ms("c"), START_MS, "the old one's answer");
        for at in [started + 40_000, started + 120_000] {
            says(&mut held, "b", &["c"], at);
            held.tick(at, None, true);
            assert_eq!(state_of(&held, "c"), State::Active, "an operator decides");
        }
        // The same process, one epoch up, is still judged by its answer.
        let mut held = heard_at_t("a", &["a", "b", "c"]);
        held.on_call("c", &[entry("c", State::Leaving, 2, 1)], started);
        says(&mut held, "b", &["c"], started + 40_000);
        held.tick(started + 40_000, None, true);
        assert_eq!(state_of(&held, "c"), State::Left);
    }

    /// **M13**: once a removed server's entry has expired, nothing is kept
    /// under its name; and an epoch no server can have reached is not taken
    /// in.
    #[test]
    fn m13_nothing_is_kept_of_a_name_without_an_entry() {
        let mut held = heard_at_t("a", &["a", "b"]);
        for number in 0..50 {
            let name = format!("c{number}");
            let at = START_MS + 1_000 * number;
            held.on_call(&name, &[entry(&name, State::Active, 1, 1)], at);
            says(&mut held, &name, &[], at);
            assert!(held.force_left(&name, at));
        }
        held.on_call("stranger", &[], START_MS);
        let after = START_MS + 50_000 + Timings::production().tombstone_ms;
        held.tick(after, None, true);
        let kept = [
            held.entries.len() - 1,
            held.summaries.len(),
            held.last_ok.len(),
            held.held_since.len(),
            held.called_ms.len(),
        ];
        assert!(kept.iter().all(|names| *names <= 1), "b alone: {kept:?}");
        for name in ["a", "b", "c"] {
            held.merge(&[entry(name, State::Active, u64::MAX, 9)], after);
        }
        assert_eq!(
            (held.own().epoch, held.entries.len()),
            (1, 2),
            "a bad epoch"
        );
        assert_eq!(held.entry("b").map(|other| other.epoch), Some(1));
    }

    /// **M14**: the ages are on the steady clock; the times that other
    /// servers compare with stamps are on the wall clock.
    #[test]
    fn m14_a_clock_correction_moves_no_age() {
        for step in [-600_000, 600_000] {
            let mut held = heard_at_t("a", &["a", "b", "c"]);
            held.set_wall(START_MS + step, START_MS);
            let at = START_MS + 4_000;
            held.tick(at, None, true);
            assert_eq!(held.ready_reason(at), None, "{step}");
            assert!(held.view().fresh(at), "{step}");
            assert_eq!(
                held.remove_stopped("c", at),
                Err(Removal::Answering {
                    retry_at_ms: START_MS + step + 10_000
                })
            );
            let at = START_MS + 12_000;
            held.remove_stopped("c", at).expect("silent for 12 s");
            let gone = held.entry("c").expect("c");
            assert_eq!(gone.removed_ms, Some(at + step));
            assert_eq!(held.view().floor_ms, at + step + 60_000);
            // It expires 16 min later, whatever the wall clock said before.
            let life = Timings::production().tombstone_ms;
            held.tick(at + life - 1, None, true);
            assert!(held.entry("c").is_some(), "{step}");
            held.tick(at + life, None, true);
            assert!(held.entry("c").is_none(), "{step}");
        }
    }

    /// A view from `me`'s side over `members` (`(name, build)`), each
    /// fresh when in `fresh`, as `View::fixed` builds one, by name.
    fn view_of(members: &[(&str, &str)], fresh: &[&str]) -> View {
        let mut asked: Vec<Asked> = members
            .iter()
            .map(|(name, build)| Asked {
                name: name.to_string(),
                addr: format!("{name}:1"),
                build: build.to_string(),
                last_ok_ms: Arc::new(AtomicI64::new(if fresh.contains(name) {
                    i64::MAX
                } else {
                    i64::MIN
                })),
            })
            .collect();
        asked.sort_by(|x, y| x.name.cmp(&y.name));
        let mut view = View::fixed("test", &[]);
        view.asked = asked;
        view
    }

    /// One row of P1: this server, the others with their builds, the fresh
    /// ones, and the source.
    type SourceRow<'a> = (
        &'a str,
        &'a [(&'a str, &'a str)],
        &'a [&'a str],
        Option<&'a str>,
    );

    /// **P1 (issue #946, addendum 3).** The label cache's source is the
    /// first fresh member, by name, whose name sorts before this server's;
    /// with none, this server is its own.
    #[test]
    fn label_source_is_the_first_fresh_name_before_this_one() {
        let now = 1_000_000;
        let same_build = "test";
        let rows: [SourceRow<'_>; 7] = [
            (
                "a",
                &[("b", same_build), ("c", same_build)],
                &["b", "c"],
                None,
            ),
            (
                "b",
                &[("a", same_build), ("c", same_build)],
                &["a"],
                Some("a"),
            ),
            (
                "c",
                &[("a", same_build), ("b", same_build)],
                &["b"],
                Some("b"),
            ),
            ("c", &[("a", same_build), ("b", same_build)], &[], None),
            ("b", &[("a", same_build), ("c", same_build)], &["c"], None),
            (
                "c",
                &[("a", same_build), ("b", same_build)],
                &["a", "b"],
                Some("a"),
            ),
            (
                "c",
                &[("a", "another"), ("b", same_build)],
                &["a", "b"],
                Some("b"),
            ),
        ];
        for (me, members, fresh, want) in rows {
            let view = view_of(members, fresh);
            let got = label_source(&view, me, now).map(|i| view.asked[i].name.as_str());
            assert_eq!(got, want, "me {me}, fresh {fresh:?}, members {members:?}");
        }
    }

    /// **P4 (issue #946, addendum 3).** Whichever members each server finds
    /// fresh, following each server's source reaches a server that is its
    /// own source within four steps: no choice forms a cycle.
    #[test]
    fn no_choice_of_fresh_members_forms_a_cycle() {
        let names = ["a", "b", "c", "d", "e"];
        let now = 1_000_000;
        // Every server's own subset of fresh others: 2^4 per server, drawn
        // independently, by a counter over 4 bits per server.
        let subsets = |me: usize, code: u32| -> Vec<&str> {
            let others: Vec<&str> = names
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != me)
                .map(|(_, n)| *n)
                .collect();
            (0..4)
                .filter(|b| code >> (4 * me as u32 + b) & 1 == 1)
                .map(|b| others[b as usize])
                .collect()
        };
        // 2^20 joint choices is too many; every server's 16 subsets against
        // every other server's, in 4,096 draws by a fixed generator, and
        // every subset for each server alone.
        let mut x: u64 = 0x946;
        let mut codes: Vec<u32> = (0..16u32)
            .flat_map(|c| (0..5).map(move |me| c << (4 * me)))
            .collect();
        for _ in 0..4_096 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            codes.push((x & 0xF_FFFF) as u32);
        }
        for code in codes {
            let source_of = |me: usize| -> Option<usize> {
                let members: Vec<(&str, &str)> = names
                    .iter()
                    .enumerate()
                    .filter(|(j, _)| *j != me)
                    .map(|(_, n)| (*n, "test"))
                    .collect();
                let view = view_of(&members, &subsets(me, code));
                label_source(&view, names[me], now).map(|i| {
                    names
                        .iter()
                        .position(|n| *n == view.asked[i].name)
                        .expect("a name")
                })
            };
            for (start, first) in names.iter().enumerate() {
                let mut at = start;
                let mut steps = 0;
                while let Some(next) = source_of(at) {
                    at = next;
                    steps += 1;
                    assert!(steps <= 4, "from {first}: a cycle under choice {code:#x}");
                }
            }
        }
    }
}

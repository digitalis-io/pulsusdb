//! Issue #917: the memory route for instant PromQL queries.
//!
//! An instant query whose every selector names one metric the label cache
//! lists, with no subquery and no `info()`, that no rollup level serves,
//! and whose whole window lies in what this server's recent store vouches
//! for, is answered from that store: its series resolve in the label cache,
//! their samples come from the store instead of a statement, they merge by
//! the read path's per-millisecond rule, and the evaluation runs in process.
//! No statement is sent. Anything else declines, and today's path answers.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use pulsus_recent::promql::PromqlStore;

/// What one instant request on a server with a route came to: the
/// `outcome` label of `pulsus_recent_requests_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Answered from memory.
    Served,
    /// The request asked for explain or `stats`.
    Request,
    /// `PULSUS_PEERS` names another server.
    Peers,
    /// A subquery or `info()`.
    Shape,
    /// A rollup level serves the query.
    Rollup,
    /// A selector the label cache does not list as series.
    Resolution,
    /// A read reaches below what the store vouches for.
    Incomplete,
    /// Every memory-route slot is taken.
    Busy,
    /// The gathered samples passed the request limit.
    OverLimitGather,
    /// The merged series passed it.
    OverLimitMerge,
    /// The merged series and the result passed it.
    OverLimitEval,
    /// Planning or evaluation failed.
    Error,
}

impl Outcome {
    /// Every outcome, in the order of [`Outcome::label`].
    pub const ALL: [Outcome; 12] = [
        Outcome::Served,
        Outcome::Request,
        Outcome::Peers,
        Outcome::Shape,
        Outcome::Rollup,
        Outcome::Resolution,
        Outcome::Incomplete,
        Outcome::Busy,
        Outcome::OverLimitGather,
        Outcome::OverLimitMerge,
        Outcome::OverLimitEval,
        Outcome::Error,
    ];

    /// The number of outcomes.
    pub const COUNT: usize = 12;

    /// The `outcome` label.
    pub fn label(self) -> &'static str {
        match self {
            Outcome::Served => "served",
            Outcome::Request => "request",
            Outcome::Peers => "peers",
            Outcome::Shape => "shape",
            Outcome::Rollup => "rollup",
            Outcome::Resolution => "resolution",
            Outcome::Incomplete => "incomplete",
            Outcome::Busy => "busy",
            Outcome::OverLimitGather => "over_limit_gather",
            Outcome::OverLimitMerge => "over_limit_merge",
            Outcome::OverLimitEval => "over_limit_eval",
            Outcome::Error => "error",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// The memory route: the store, its slots and its limit, and the outcome
/// counts. One per process.
pub struct RecentRoute {
    pub store: Arc<PromqlStore>,
    /// `PULSUS_RECENT_MAX_CONCURRENT`.
    slots: Arc<tokio::sync::Semaphore>,
    /// `PULSUS_RECENT_MAX_REQUEST_BYTES`.
    max_request_bytes: u64,
    /// `PULSUS_PEERS` names a server besides `PULSUS_PEER_SELF`.
    others_listed: bool,
    outcomes: [AtomicU64; Outcome::COUNT],
}

impl RecentRoute {
    pub fn new(
        store: Arc<PromqlStore>,
        max_concurrent: usize,
        max_request_bytes: u64,
        others_listed: bool,
    ) -> Self {
        RecentRoute {
            store,
            slots: Arc::new(tokio::sync::Semaphore::new(max_concurrent)),
            max_request_bytes,
            others_listed,
            outcomes: Default::default(),
        }
    }

    /// The slots free now.
    pub fn free_slots(&self) -> usize {
        self.slots.available_permits()
    }

    /// Counts one request with `outcome`.
    pub fn count(&self, outcome: Outcome) {
        self.outcomes[outcome.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// The requests counted with `outcome`.
    pub fn outcome_total(&self, outcome: Outcome) -> u64 {
        self.outcomes[outcome.index()].load(Ordering::Relaxed)
    }

    pub(crate) fn max_request_bytes(&self) -> u64 {
        self.max_request_bytes
    }

    pub(crate) fn others_listed(&self) -> bool {
        self.others_listed
    }

    pub(crate) fn slots(&self) -> &Arc<tokio::sync::Semaphore> {
        &self.slots
    }
}

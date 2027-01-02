//! Issue #18 part B: reading the rollup levels.
//!
//! A range query is evaluated at the request's own times; its time range
//! chooses a resolution, the widest level a selector may read (issue #18).
//! A selector whose range and time fit a level at or below the resolution
//! reads that level's rows as pseudo-samples, then the finer levels and
//! raw over what the level does not cover, and the engine evaluates them
//! unchanged (design r13 sections 2 and 5).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use pulsus_clickhouse::{ChClient, QuerySettings, Row, replica_connect_timeout_clause};
use pulsus_model::{Fingerprint, STALE_NAN_BITS};
use pulsus_promql::{PlanParams, QueryPlan, RawOverlay, RollupUse, Sample, SelectorSpec};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use super::exec::MetricQueryParams;
use crate::logql::escape::ch_string;

/// One rollup level: its bucket width, the table a read names, and the
/// query range from which it is the resolution; a range below the first
/// level's reads raw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Level {
    pub res_ms: i64,
    pub table: String,
    pub from_ms: u64,
}

/// The levels the database holds, smallest first, the shard count a
/// level's coverage is intersected over, and the buckets of a level under
/// 720 s a `rate` or `increase` range covers at least.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Levels {
    pub levels: Vec<Level>,
    pub shards: u32,
    pub counter_buckets: u32,
}

/// Issue #836: how long after a bucket's end the level of width `res_ms`
/// normally has built it, at worst (`building.md` §3.3): `2p + 150 s` at the
/// first level, `p = max(R_1, 60 s)`, and `R_i + d_i` above it, with
/// `d_1 = ⌈150 s ÷ p⌉ × p` and `d_i = d_{i−1} + 60 s`.
pub fn build_age_ms(levels: &Levels, res_ms: i64) -> i64 {
    let Some(first) = levels.levels.first() else {
        return 0;
    };
    let period = first.res_ms.max(60_000);
    if res_ms <= first.res_ms {
        return 2 * period + 150_000;
    }
    let mut delay = 150_000_i64.div_euclid(period) * period;
    if delay < 150_000 {
        delay += period;
    }
    for level in levels.levels.iter().skip(1) {
        delay += 60_000;
        if level.res_ms >= res_ms {
            return level.res_ms + delay;
        }
    }
    res_ms + delay
}

/// Issue #836: a read's built point from its run rows, `(shard, newest
/// run-row end)`: the minimum over the `shards` shards of each one's newest
/// end; `lo` when a shard has none. Not capped at the window's end: a step
/// whose bucket a level has built is answered whatever its read's end.
pub fn built_point(runs: &[(u32, i64)], shards: u32, lo: i64) -> i64 {
    let mut newest: std::collections::BTreeMap<u32, i64> = std::collections::BTreeMap::new();
    for &(shard, t_end) in runs {
        let newest_end = newest.entry(shard).or_insert(t_end);
        *newest_end = (*newest_end).max(t_end);
    }
    if (newest.len() as u32) < shards.max(1) {
        return lo;
    }
    newest.values().copied().min().unwrap_or(lo)
}

/// The process-wide level list, refreshed every 60 s. Empty until the
/// first successful discovery; nothing routes before it.
#[derive(Debug, Default)]
pub struct LevelSlot {
    current: RwLock<Option<Arc<Levels>>>,
    failures: AtomicU64,
    /// Issue #18 part 2c: the latest replica-lag read, `None` before the
    /// first.
    replicas: RwLock<Option<Vec<ReplicaDelay>>>,
    /// Issue #18 part 2c: every `(host, table)` any read has returned, its
    /// last delay, and whether the latest read returned it.
    replica_history: RwLock<std::collections::BTreeMap<(String, String), (u64, bool)>>,
    /// Who can ask the languages that are asked through PromQL, which a loop
    /// beside the one of the levels reads as often.
    pub language_tenants: Arc<crate::languages::Tenants>,
}

/// Issue #18 part 2c: one replica's lag for one PulsusDB table, from
/// `system.replicas` on every replica of the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct ReplicaDelay {
    pub host: String,
    pub table: String,
    pub absolute_delay: u64,
}

/// Issue #18 part 2c: the replica-lag statement, every replica of
/// `cluster`, a replica it cannot reach left out.
pub fn replica_delay_sql(cluster: &str, db: &str) -> String {
    format!(
        "SELECT hostName() AS host, table, absolute_delay FROM clusterAllReplicas({}, system.replicas) WHERE database = {} ORDER BY host, table SETTINGS skip_unavailable_shards = 1, {}",
        ch_string(cluster),
        ch_string(db),
        replica_connect_timeout_clause()
    )
}

impl LevelSlot {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self) -> Option<Arc<Levels>> {
        #[cfg(test)]
        slot_probe::GETS.with(|c| c.set(c.get() + 1));
        match self.current.read() {
            Ok(g) => g.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    pub fn set(&self, levels: Levels) {
        let levels = Some(Arc::new(levels));
        match self.current.write() {
            Ok(mut g) => *g = levels,
            Err(poisoned) => *poisoned.into_inner() = levels,
        }
    }

    /// Discoveries that failed since the process started.
    pub fn failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    /// Issue #18 part 2c: records the latest replica-lag read.
    pub fn set_replicas(&self, rows: Vec<ReplicaDelay>) {
        {
            let mut history = match self.replica_history.write() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            for seen in history.values_mut() {
                seen.1 = false;
            }
            for replica in &rows {
                history.insert(
                    (replica.host.clone(), replica.table.clone()),
                    (replica.absolute_delay, true),
                );
            }
        }
        match self.replicas.write() {
            Ok(mut g) => *g = Some(rows),
            Err(poisoned) => *poisoned.into_inner() = Some(rows),
        }
    }

    /// Issue #18 part 2c: the latest replica-lag read, `None` before the
    /// first.
    pub fn replicas(&self) -> Option<Vec<ReplicaDelay>> {
        match self.replicas.read() {
            Ok(g) => g.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    /// Issue #18 part 2c: every `(host, table)` any read has returned, with
    /// its last delay and whether the latest read returned it.
    pub fn replica_gauges(&self) -> Vec<(String, String, u64, bool)> {
        let history = match self.replica_history.read() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        history
            .iter()
            .map(|((host, table), (delay, seen))| (host.clone(), table.clone(), *delay, *seen))
            .collect()
    }
}

/// The level-discovery statement: each level's width, switch point and
/// counter bucket count, from the comment the schema build wrote.
pub fn discovery_sql(db: &str) -> String {
    format!(
        "SELECT name, toUInt32(extract(comment, 'rollup_res_ms=(\\\\d+)')) AS res_ms,\n       \
         toUInt64(extract(comment, 'rollup_from_ms=(\\\\d+)')) AS from_ms,\n       \
         toUInt32(extract(comment, 'counter_buckets=(\\\\d+)')) AS counter_buckets\n\
         FROM system.tables\n\
         WHERE database = {} AND startsWith(comment, 'rollup_res_ms=') AND engine != 'Distributed'\n\
         ORDER BY res_ms",
        ch_string(db)
    )
}

/// The shard count of a cluster.
pub fn shards_sql(cluster: &str) -> String {
    format!(
        "SELECT toUInt32(uniqExact(shard_num)) AS shards FROM system.clusters WHERE cluster = {}",
        ch_string(cluster)
    )
}

#[derive(Debug, Clone, Row, Serialize, Deserialize)]
struct LevelNameRow {
    name: String,
    res_ms: u32,
    from_ms: u64,
    counter_buckets: u32,
}

#[derive(Debug, Clone, Row, Serialize, Deserialize)]
struct ShardsRow {
    shards: u32,
}

async fn fetch<R: pulsus_clickhouse::ChRow>(
    client: &ChClient,
    sql: &str,
) -> Result<Vec<R>, pulsus_clickhouse::ChError> {
    use futures::StreamExt;
    let mut stream = client.query_stream::<R>(sql, &level_settings()).await?;
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row?);
    }
    Ok(out)
}

/// What one level pass read (issue #803): the levels (with the shard
/// count), and, clustered, the replica-lag rows (`None` single-node, where
/// that statement is not sent). Saved by [`commit_levels`].
pub type LevelsOutcome = (
    Result<Levels, pulsus_clickhouse::ChError>,
    Option<Result<Vec<ReplicaDelay>, pulsus_clickhouse::ChError>>,
);

/// One attempt of the level pass (issue #803): discovery, then the shard
/// count only if discovery succeeded, then — clustered — the replica
/// statement whatever discovery did. Touches no slot.
pub async fn levels_attempt(
    client: &ChClient,
    db: &str,
    dist_suffix: &str,
    cluster: Option<&str>,
) -> LevelsOutcome {
    let levels = async {
        let names: Vec<LevelNameRow> = fetch(client, &discovery_sql(db)).await?;
        let shards = match cluster {
            Some(c) => fetch::<ShardsRow>(client, &shards_sql(c))
                .await?
                .first()
                .map_or(0, |r| r.shards),
            None => 1,
        };
        let suffix = if cluster.is_some() { dist_suffix } else { "" };
        let counter_buckets = names.first().map_or(0, |r| r.counter_buckets);
        Ok(Levels {
            levels: names
                .into_iter()
                .map(|range| Level {
                    res_ms: i64::from(range.res_ms),
                    table: format!("{}{suffix}", range.name),
                    from_ms: range.from_ms,
                })
                .collect(),
            shards,
            counter_buckets,
        })
    }
    .await;
    // Issue #18 part 2c: clustered, each replica's lag, read with the
    // levels.
    let replicas = match cluster {
        Some(c) => Some(fetch::<ReplicaDelay>(client, &replica_delay_sql(c, db)).await),
        None => None,
    };
    (levels, replicas)
}

/// Saves an accepted level pass into `slot` (issue #803): the replica rows
/// when they were read (a failed read keeps the last one), then the levels,
/// or one more failure and the last good list.
pub fn commit_levels(
    slot: &LevelSlot,
    (levels, replicas): LevelsOutcome,
) -> Result<(), pulsus_clickhouse::ChError> {
    match replicas {
        Some(Ok(rows)) => slot.set_replicas(rows),
        Some(Err(err)) => {
            tracing::warn!(error = %err, "replica delay read failed; keeping the last read")
        }
        None => {}
    }
    match levels {
        Ok(levels) => {
            slot.set(levels);
            Ok(())
        }
        Err(e) => {
            slot.failures.fetch_add(1, Ordering::Relaxed);
            Err(e)
        }
    }
}

/// One discovery: reads the levels and, clustered, the shard count and the
/// replica lag, and sets `slot`. On failure the slot keeps its last good
/// list.
pub async fn refresh_levels(
    slot: &LevelSlot,
    client: &ChClient,
    db: &str,
    dist_suffix: &str,
    cluster: Option<&str>,
) -> Result<(), pulsus_clickhouse::ChError> {
    // Issue #803: one read request, every statement on one server, run
    // once more on another when that server fails. Only the accepted
    // attempt is saved.
    let outcome = client
        .run_read_request(
            move |avoid| async move {
                client.rebind_avoiding(avoid);
                let read = levels_attempt(client, db, dist_suffix, cluster).await;
                pulsus_clickhouse::Attempt {
                    result: Ok::<_, pulsus_clickhouse::ChError>(read),
                    failure: client.server_failure(),
                }
            },
            pulsus_clickhouse::ChError::from,
        )
        .await;
    match outcome {
        Ok(read) => commit_levels(slot, read),
        Err(e) => {
            slot.failures.fetch_add(1, Ordering::Relaxed);
            Err(e)
        }
    }
}

/// How often the levels are read.
pub const LEVEL_REFRESH: std::time::Duration = std::time::Duration::from_secs(60);

/// The discovery loop: every 60 s, the first at once.
pub fn spawn_level_loop(
    slot: Arc<LevelSlot>,
    client: ChClient,
    db: String,
    dist_suffix: String,
    cluster: Option<String>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(LEVEL_REFRESH);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if let Err(err) =
                refresh_levels(&slot, &client, &db, &dist_suffix, cluster.as_deref()).await
            {
                tracing::warn!(
                    error = %err,
                    "rollup level discovery failed; keeping the last good level list"
                );
            }
        }
    })
}

/// The level a routed selector reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route {
    /// The chosen level's index in [`Levels::levels`].
    pub level: usize,
    pub res_ms: i64,
    pub table: String,
    pub use_: RollupUse,
}

/// Issue #18: a range query's resolution, the largest level whose switch
/// point is at most `end − start`: the widest level any selector may
/// read. `None` for an instant query, no levels, or a range below the
/// first switch point.
pub fn resolution(params: &MetricQueryParams, levels: &Levels) -> Option<i64> {
    if params.end_ms < params.start_ms {
        return None;
    }
    resolution_for_span(params.end_ms - params.start_ms, params.step_ms, levels)
}

/// Issue #778: [`resolution`] for a range of `span_ms`, whatever the grid
/// it is evaluated on: a read cache tail is routed as its whole request is.
pub fn resolution_for_span(span_ms: i64, step_ms: i64, levels: &Levels) -> Option<i64> {
    if step_ms <= 0 || span_ms < 0 {
        return None;
    }
    let span = i128::from(span_ms);
    levels
        .levels
        .iter()
        .rev()
        .find(|l| l.res_ms > 0 && i128::from(l.from_ms) <= span)
        .map(|l| l.res_ms)
}

/// Issue #810 (D5): an instant query's resolution, the largest level whose
/// switch point is at most its smallest selector range (a selector with no
/// range counts 0); `None` when no level's is.
pub fn instant_resolution(plan: &QueryPlan, levels: &Levels) -> Option<i64> {
    let span = plan
        .selectors
        .iter()
        .map(|s| s.range_ms.unwrap_or(0))
        .min()?;
    let span = i128::from(span);
    levels
        .levels
        .iter()
        .rev()
        .find(|l| l.res_ms > 0 && i128::from(l.from_ms) <= span)
        .map(|l| l.res_ms)
}

/// D6: for a range query's selector of use `Counter` that is `eligible`
/// and has no level under `route`, the range it is read with, `r'`, and
/// the level it then routes to. `None` when the query is instant, the
/// selector has a level already, or no level of width at most `res` fits
/// its time.
///
/// Of the levels of width at most `res` whose time fits: the largest that
/// `⌈r / w⌉ × w` covers at least `min_buckets(w)` times (`counter_buckets`
/// under 720 s, one from 720 s), read over that range; else `min_buckets`
/// buckets of the smallest.
pub fn round_counter_range(
    sel: &SelectorSpec,
    params: &PlanParams,
    levels: &Levels,
    res: i64,
) -> Option<i64> {
    super::route::counter_rounding(
        &mut super::route::Routes::new(levels),
        sel,
        params,
        super::promql_recent::Kind::of(params.step_ms),
        res,
    )
}

/// Issue #989 step 2.1: D6's range for a selector
/// [`super::route::counter_rounding`] has found to be an eligible counter
/// of a range request with no level at its range.
pub(crate) fn rounded_counter_range(
    sel: &SelectorSpec,
    params: &PlanParams,
    levels: &Levels,
    res: i64,
) -> Option<i64> {
    let range = i128::from(sel.range_ms?);
    let fit: Vec<i128> = levels
        .levels
        .iter()
        .filter(|l| l.res_ms > 0 && l.res_ms <= res && fits_time(sel, params, l.res_ms))
        .map(|l| i128::from(l.res_ms))
        .collect();
    let rounded = fit
        .iter()
        .rev()
        .map(|&w| (w, (range + w - 1).div_euclid(w)))
        .find(|&(w, n)| n >= i128::from(min_buckets(levels, RollupUse::Counter, w as i64)))
        .map(|(w, n)| n * w)
        .or_else(|| {
            fit.iter()
                .min()
                .map(|&w| i128::from(min_buckets(levels, RollupUse::Counter, w as i64)) * w)
        })?;
    i64::try_from(rounded).ok()
}

/// D4: the buckets of a level of width `width` a range of `use_` covers at least.
pub fn min_buckets(levels: &Levels, use_: RollupUse, width: i64) -> i64 {
    if use_ == RollupUse::Counter && width < START_POINT_FROM_MS {
        i64::from(levels.counter_buckets)
    } else {
        1
    }
}

/// D5: a lattice-path range query. Issue #810 (D3): every step is read at
/// a bucket end, up to `⌈t_last / L⌉ × L`; there is no tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lattice {
    /// `L`, the request's resolution.
    pub width: i64,
    /// `gu = ⌈t_last / L⌉ × L`; `None` when the request's own times are
    /// bucket ends.
    pub until_ms: Option<i64>,
}

/// D3: the range a selector is read with at the bucket ends; `None` without a range or a use.
pub fn lattice_range(sel: &SelectorSpec, levels: &Levels, width: i64) -> Option<i64> {
    let (range, use_) = (i128::from(sel.range_ms?), sel.rollup_use?);
    let bucket = i128::from(width);
    let buckets = ((range + bucket - 1) / bucket).max(i128::from(min_buckets(levels, use_, width)));
    i64::try_from(buckets * bucket).ok()
}

/// D2 and D5: the lattice of a range query, or `None` for `main`'s path.
pub fn lattice(plan: &QueryPlan, params: &MetricQueryParams, levels: &Levels) -> Option<Lattice> {
    lattice_with(plan, params, levels, resolution(params, levels)?)
}

/// Issue #778: [`lattice`] at a given resolution `width`.
pub fn lattice_with(
    plan: &QueryPlan,
    params: &MetricQueryParams,
    levels: &Levels,
    width: i64,
) -> Option<Lattice> {
    if super::promql_recent::Kind::of(params.step_ms) != super::promql_recent::Kind::Range {
        return None;
    }
    lattice_grid(
        plan,
        params,
        levels,
        width,
        &mut super::route::Routes::new(levels),
    )
    .map(|(l, _)| l)
}

/// Issue #989 step 2.1: what a lattice attempt computed, kept for the read:
/// the first bucket `g0`, the evaluated grid's last step, and each
/// selector's range at the bucket ends and its route, by position.
#[derive(Debug, Clone)]
pub(crate) struct LatticeGrid {
    pub start_ms: i64,
    pub t_last_ms: i64,
    pub ranges: Vec<Option<i64>>,
    pub routes: Vec<Route>,
}

/// Issue #989 step 2.1: [`lattice_with`] for a range request, each
/// selector's route asked through `routes`, and its grid kept.
pub(crate) fn lattice_grid(
    plan: &QueryPlan,
    params: &MetricQueryParams,
    levels: &Levels,
    width: i64,
    routes: &mut super::route::Routes<'_>,
) -> Option<(Lattice, LatticeGrid)> {
    // The points of a chart stand at the query's own steps (issue #1171).
    if plan.selectors.is_empty()
        || !plan.charts.is_empty()
        || plan.selectors.iter().any(|s| s.at_ms.is_some())
        || pulsus_promql::reads_eval_time(&plan.root)
    {
        return None;
    }
    let (start, end, step, bucket) = (
        i128::from(params.start_ms),
        i128::from(params.end_ms),
        i128::from(params.step_ms),
        i128::from(width),
    );
    let t_last = start + (end - start).div_euclid(step) * step;
    let g0 = -(-start).div_euclid(bucket) * bucket;
    let gu = -(-t_last).div_euclid(bucket) * bucket;
    if g0 > gu {
        return None;
    }
    let on_grid = start.rem_euclid(bucket) == 0 && step.rem_euclid(bucket) == 0;
    let until_ms = if on_grid {
        None
    } else {
        Some(i64::try_from(gu).ok()?)
    };
    let epp = match until_ms {
        None => plan.params,
        Some(gu) => PlanParams {
            start_ms: i64::try_from(g0).ok()?,
            end_ms: gu,
            step_ms: width,
            ..plan.params
        },
    };
    let mut ranges = Vec::with_capacity(plan.selectors.len());
    let mut fitted = Vec::with_capacity(plan.selectors.len());
    for sel in &plan.selectors {
        let mut read_as = sel.clone();
        let range = lattice_range(sel, levels, width);
        if let Some(range_ms) = range {
            read_as.range_ms = Some(range_ms);
        }
        if !eligible(&read_as) {
            return None;
        }
        fitted.push(routes.route_once(&read_as, &epp, width)?);
        ranges.push(range);
    }
    let grid = LatticeGrid {
        start_ms: i64::try_from(g0).ok()?,
        t_last_ms: i64::try_from(t_last).ok()?,
        ranges,
        routes: fitted,
    };
    Some((Lattice { width, until_ms }, grid))
}

/// Plan section 3 and issue #18 follow-up R3: the largest level of width
/// at most `res` that the selector's time and range fit, or `None`.
pub fn route(sel: &SelectorSpec, params: &PlanParams, levels: &Levels, res: i64) -> Option<Route> {
    #[cfg(test)]
    route_probe::CALLS.with(|c| c.set(c.get() + 1));
    let use_ = sel.rollup_use?;
    if excluded(sel) {
        return None;
    }
    let (index, level) = levels
        .levels
        .iter()
        .enumerate()
        .rev()
        .find(|(_, candidate)| {
            candidate.res_ms > 0
                && candidate.res_ms <= res
                && fits(
                    sel,
                    params,
                    use_,
                    candidate.res_ms,
                    min_buckets(levels, use_, candidate.res_ms),
                )
        })?;
    Some(Route {
        level: index,
        res_ms: level.res_ms,
        table: level.table.clone(),
        use_,
    })
}

/// Plan section 3's two conditions for one level (G2 and G1): the window
/// ends on the level's bucket ends, and the range is a whole number of
/// buckets, at least one, or `min_buckets` for a counter (`counter_buckets`
/// under 720 s).
fn fits(sel: &SelectorSpec, params: &PlanParams, use_: RollupUse, res: i64, buckets: i64) -> bool {
    let range = match (sel.range_ms, use_) {
        (None, _) => true,
        (Some(r), RollupUse::Counter) => r.rem_euclid(res) == 0 && r >= buckets * res,
        (Some(r), _) => r.rem_euclid(res) == 0 && r >= res,
    };
    fits_time(sel, params, res) && range
}

/// G2: every window of the selector ends on a bucket end of the level of
/// width `res`: the time it is read at for the first step, and how far a
/// step moves that time, are whole numbers of buckets.
fn fits_time(sel: &SelectorSpec, params: &PlanParams, res: i64) -> bool {
    sel.data_time(params.start_ms).rem_euclid(i128::from(res)) == 0
        && sel.data_step(params.step_ms).rem_euclid(res) == 0
}

/// Plan Q5: what keeps a selector on raw whatever its step and range.
fn excluded(sel: &SelectorSpec) -> bool {
    sel.rollup_use.is_none()
        || sel.in_subquery
        || sel.info_family
        || sel.histogram_stats
        || sel.anchored
        || sel.smoothed
}

/// Plan Q1 and Q5: whether a selector may read a level at all, however
/// its series were found (issue #18 follow-up, R4).
pub fn eligible(sel: &SelectorSpec) -> bool {
    sel.metric_name.is_some() && sel.name_matchers.is_empty() && !excluded(sel)
}

/// One histogram sample of a routed statement's arm 1, in
/// `metric_hist_samples`' column order: [`HIST_TUPLE`], read as a tuple.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HistTuple {
    pub schema: i8,
    pub zero_threshold: f64,
    pub zero_count: u64,
    pub count: u64,
    pub sum: f64,
    pub pos_span_offsets: Vec<i32>,
    pub pos_span_lengths: Vec<u32>,
    pub pos_bucket_deltas: Vec<i64>,
    pub neg_span_offsets: Vec<i32>,
    pub neg_span_lengths: Vec<u32>,
    pub neg_bucket_deltas: Vec<i64>,
    pub custom_values: Vec<f64>,
    pub counter_reset_hint: u8,
}

impl<'de> Deserialize<'de> for HistTuple {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct HistTupleVisitor;
        impl<'de> serde::de::Visitor<'de> for HistTupleVisitor {
            type Value = HistTuple;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a histogram sample tuple of 13 elements")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut elements: A,
            ) -> Result<HistTuple, A::Error> {
                let missing = |i| serde::de::Error::invalid_length(i, &self);
                Ok(HistTuple {
                    schema: elements.next_element()?.ok_or_else(|| missing(0))?,
                    zero_threshold: elements.next_element()?.ok_or_else(|| missing(1))?,
                    zero_count: elements.next_element()?.ok_or_else(|| missing(2))?,
                    count: elements.next_element()?.ok_or_else(|| missing(3))?,
                    sum: elements.next_element()?.ok_or_else(|| missing(4))?,
                    pos_span_offsets: elements.next_element()?.ok_or_else(|| missing(5))?,
                    pos_span_lengths: elements.next_element()?.ok_or_else(|| missing(6))?,
                    pos_bucket_deltas: elements.next_element()?.ok_or_else(|| missing(7))?,
                    neg_span_offsets: elements.next_element()?.ok_or_else(|| missing(8))?,
                    neg_span_lengths: elements.next_element()?.ok_or_else(|| missing(9))?,
                    neg_bucket_deltas: elements.next_element()?.ok_or_else(|| missing(10))?,
                    custom_values: elements.next_element()?.ok_or_else(|| missing(11))?,
                    counter_reset_hint: elements.next_element()?.ok_or_else(|| missing(12))?,
                })
            }
        }
        deserializer.deserialize_tuple(13, HistTupleVisitor)
    }
}

/// Issue #904 part 5: one element of a raw read's `h` read as
/// [`HIST_TUPLE_L`]: a histogram sample and the label text the labels
/// branch carries in its last element (`''` on a sample row).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LabelledHistTuple {
    pub hist: HistTuple,
    pub labels: String,
}

impl<'de> Deserialize<'de> for LabelledHistTuple {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct LabelledHistVisitor;
        impl<'de> serde::de::Visitor<'de> for LabelledHistVisitor {
            type Value = LabelledHistTuple;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a histogram sample tuple of 14 elements")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut elements: A,
            ) -> Result<LabelledHistTuple, A::Error> {
                let missing = |i| serde::de::Error::invalid_length(i, &self);
                let hist = HistTuple {
                    schema: elements.next_element()?.ok_or_else(|| missing(0))?,
                    zero_threshold: elements.next_element()?.ok_or_else(|| missing(1))?,
                    zero_count: elements.next_element()?.ok_or_else(|| missing(2))?,
                    count: elements.next_element()?.ok_or_else(|| missing(3))?,
                    sum: elements.next_element()?.ok_or_else(|| missing(4))?,
                    pos_span_offsets: elements.next_element()?.ok_or_else(|| missing(5))?,
                    pos_span_lengths: elements.next_element()?.ok_or_else(|| missing(6))?,
                    pos_bucket_deltas: elements.next_element()?.ok_or_else(|| missing(7))?,
                    neg_span_offsets: elements.next_element()?.ok_or_else(|| missing(8))?,
                    neg_span_lengths: elements.next_element()?.ok_or_else(|| missing(9))?,
                    neg_bucket_deltas: elements.next_element()?.ok_or_else(|| missing(10))?,
                    custom_values: elements.next_element()?.ok_or_else(|| missing(11))?,
                    counter_reset_hint: elements.next_element()?.ok_or_else(|| missing(12))?,
                };
                let labels = elements.next_element()?.ok_or_else(|| missing(13))?;
                Ok(LabelledHistTuple { hist, labels })
            }
        }
        deserializer.deserialize_tuple(14, LabelledHistVisitor)
    }
}

/// Issue #810 (D11): one row of a routed statement.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct RoutedRow {
    pub arm: u8,
    pub fingerprint: Fingerprint,
    #[serde(rename = "t")]
    pub time_or_count: i64,
    pub t_last: i64,
    pub last: f64,
    pub min: f64,
    pub max: f64,
    pub sum: f64,
    pub count: u32,
    pub inc: f64,
    pub flags: u8,
    #[serde(rename = "h")]
    pub hists: Vec<HistTuple>,
    pub labels: String,
    /// Issue #836: on a run row (`arm` 0, ID `0`), the shard it was read
    /// from.
    pub shard: u32,
}

/// Issue #989 step 5.1: the routed statement's arms, one predicate each.
/// Arm 0, a level point: not a run row.
pub fn routed_is_level(row: &RoutedRow) -> bool {
    row.arm == 0 && row.fingerprint != super::exec::RUN_ROW_ID
}

/// Arm 0, a run row (issue #836): the newest built bucket of a shard.
pub fn routed_is_run(row: &RoutedRow) -> bool {
    row.arm == 0 && row.fingerprint == super::exec::RUN_ROW_ID
}

/// Arm 1, a raw native histogram sample.
pub fn routed_is_raw_hist(row: &RoutedRow) -> bool {
    row.arm == 1
}

/// Arm 2, a series' labels.
pub fn routed_is_labels(row: &RoutedRow) -> bool {
    row.arm == 2
}

/// Arm 3, a raw float sample.
pub fn routed_is_raw_float(row: &RoutedRow) -> bool {
    row.arm == 3
}

/// Arm 4, the window's histogram count (`hist_n`, D9).
pub fn routed_is_hist_n(row: &RoutedRow) -> bool {
    row.arm == 4
}

/// One data row of a level, as a routed statement's level arm returns it.
#[derive(Debug, Clone, Copy, PartialEq, Row, Serialize, Deserialize)]
pub struct LevelRow {
    pub fingerprint: Fingerprint,
    pub t_end: i64,
    pub t_last: i64,
    pub last: f64,
    pub min: f64,
    pub max: f64,
    pub sum: f64,
    pub count: u32,
    pub inc: f64,
    /// Bit 1: the bucket's last sample is a stale marker; bit 2: the
    /// bucket holds a NaN that is not a stale marker.
    pub flags: u8,
}

/// Sorted, disjoint, left-open right-closed intervals `(a, b]`.
pub type Intervals = Vec<(i64, i64)>;

/// `left` and `right` both.
pub fn intersect(left: &[(i64, i64)], right: &[(i64, i64)]) -> Intervals {
    let merged = |intervals: &[(i64, i64)]| {
        let mut all: Vec<(i64, i64)> = intervals
            .iter()
            .copied()
            .filter(|(lo, hi)| lo < hi)
            .collect();
        all.sort_unstable();
        let mut out: Intervals = Vec::new();
        for (lo, hi) in all {
            match out.last_mut() {
                Some(last) if lo <= last.1 => last.1 = last.1.max(hi),
                _ => out.push((lo, hi)),
            }
        }
        out
    };
    let right = merged(right);
    let mut out = Vec::new();
    for &(lo, hi) in &merged(left) {
        for &(other_lo, other_hi) in &right {
            let (from, to) = (lo.max(other_lo), hi.min(other_hi));
            if from < to {
                out.push((from, to));
            }
        }
    }
    merged(&out)
}

/// One element of a series' merged sequence (plan section 4 step 4): a
/// kept level row, tagged with its level's width, or a kept raw sample.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Piece {
    Level { res_ms: i64, row: LevelRow },
    Raw { t_ms: i64, value: f64 },
}

impl Piece {
    /// Where the piece sits in time: a level row at its `t_end`.
    pub fn at(&self) -> i64 {
        match self {
            Piece::Level { row, .. } => row.t_end,
            Piece::Raw { t_ms, .. } => *t_ms,
        }
    }
}

/// One element of a series' merged sequence (plan section 4 step 4): a
/// kept level row, tagged with its level's width, or a kept raw sample.
#[derive(Debug, Clone, PartialEq)]
pub enum Tagged {
    Level { res_ms: i64, row: LevelRow },
    Raw(Sample),
}

impl Tagged {
    /// Where the element sits in time: a level row at its `t_end`.
    pub fn at(&self) -> i64 {
        match self {
            Tagged::Level { row, .. } => row.t_end,
            Tagged::Raw(s) => s.t_ms,
        }
    }
}

/// The levels from which a counter row also gives a start point (plan
/// Q9), and under which a counter's raw samples go to the overlay (Q12).
pub(crate) const START_POINT_FROM_MS: i64 = 720_000;

/// Whether a route of `use_` at `res_ms` reads its raw samples through
/// the overlay (plan Q12).
pub fn overlaid(use_: RollupUse, res_ms: i64) -> bool {
    use_ == RollupUse::Counter && res_ms < START_POINT_FROM_MS
}

/// Plan sections 5 and Q12: a series' points from its time-ordered merged
/// sequence, and, for a counter routed to a level under 720 s, the raw
/// overlay: the uncovered intervals `pieces` and the `Raw` entries as
/// read (the caller merges the series' histogram samples into it).
pub fn assemble(
    use_: RollupUse,
    res_ms: i64,
    seq: &[Tagged],
    pieces: &Intervals,
) -> (Vec<Sample>, Option<RawOverlay>) {
    let mut out = Vec::with_capacity(seq.len() * 2);
    if overlaid(use_, res_ms) {
        let levels: Vec<Tagged> = seq
            .iter()
            .filter(|t| matches!(t, Tagged::Level { .. }))
            .cloned()
            .collect();
        counter(&levels, &mut out);
        let samples = seq
            .iter()
            .filter_map(|t| match t {
                Tagged::Raw(s) => Some(s.clone()),
                Tagged::Level { .. } => None,
            })
            .collect();
        return (
            out,
            Some(RawOverlay {
                pieces: pieces.clone(),
                samples,
            }),
        );
    }
    if use_ == RollupUse::Counter {
        counter(seq, &mut out);
        return (out, None);
    }
    for element in seq {
        match element {
            Tagged::Raw(s) => out.push(s.clone()),
            Tagged::Level { row, .. } => level_points(use_, row, &mut out),
        }
    }
    (out, None)
}

/// The bucket ended on a stale marker (plan r9 section 2).
pub const FLAG_STALE_END: u8 = 1;
/// The bucket holds a NaN that is not a stale marker.
pub const FLAG_NAN: u8 = 2;

/// P4b: one event a level row gives its series under `Last`, in order: the
/// one definition both the routed read's decoder (`level_points`) and the
/// pushed level statement (`render::routed::last_events`) consume. Each
/// event's presence condition ([`LastEvent::when`]), time column
/// ([`LastEvent::time`]) and value ([`LastEvent::value`]) are defined here once, as data both paths read.
#[derive(Debug, Clone, Copy)]
pub enum LastEvent {
    /// The bucket's last reading, at `t_last`, when the bucket has one.
    Reading,
    /// A stale marker at the bucket's end, when the bucket ended on one.
    StaleEnd,
}

/// P4b: `Last`'s events, in the order a series meets them.
pub const LAST_EVENTS: [LastEvent; 2] = [LastEvent::Reading, LastEvent::StaleEnd];

/// P4b: a level row's time column an event reads (its text:
/// `render::routed::level_time`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LevelTime {
    /// `t_last`: the bucket's last reading.
    Last,
    /// `t_end`: the bucket's end.
    End,
}

impl LevelTime {
    fn of(self, row: &LevelRow) -> i64 {
        match self {
            LevelTime::Last => row.t_last,
            LevelTime::End => row.t_end,
        }
    }
}

/// P4b: when a level row holds an event: a time column is set, a flag bit
/// is, or the bucket counts a number (its text:
/// `render::routed::level_when`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LevelWhen {
    /// The column is above 0.
    Set(LevelTime),
    /// `flags` has this bit.
    Flag(u8),
    /// `count` is above 0: the bucket has a sample that is a number.
    Counted,
}

impl LevelWhen {
    fn holds(self, row: &LevelRow) -> bool {
        match self {
            LevelWhen::Set(t) => t.of(row) > 0,
            LevelWhen::Flag(bit) => row.flags & bit != 0,
            LevelWhen::Counted => row.count > 0,
        }
    }
}

impl LastEvent {
    /// When a row holds this event.
    pub const fn when(self) -> LevelWhen {
        match self {
            LastEvent::Reading => LevelWhen::Set(LevelTime::Last),
            LastEvent::StaleEnd => LevelWhen::Flag(FLAG_STALE_END),
        }
    }

    /// The column this event's time is.
    pub const fn time(self) -> LevelTime {
        match self {
            LastEvent::Reading => LevelTime::Last,
            LastEvent::StaleEnd => LevelTime::End,
        }
    }

    /// What the event is worth: `None` for the stale marker, which no column
    /// holds.
    pub const fn value(self) -> Option<LevelValue> {
        match self {
            LastEvent::Reading => Some(LevelValue::Last),
            LastEvent::StaleEnd => None,
        }
    }
}

/// Issue #989 step P7a: what a level row's point is worth (its text:
/// `render::routed::level_value`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LevelValue {
    Last,
    Max,
    Min,
    Sum,
    /// `sum` over `count`.
    Mean,
    Nan,
}

impl LevelValue {
    fn of(self, row: &LevelRow) -> f64 {
        match self {
            LevelValue::Last => row.last,
            LevelValue::Max => row.max,
            LevelValue::Min => row.min,
            LevelValue::Sum => row.sum,
            LevelValue::Mean => row.sum / f64::from(row.count),
            LevelValue::Nan => f64::NAN,
        }
    }
}

/// Issue #989 step P7a: the one sample a level row gives a range function,
/// at `time`: the first of `values` whose condition holds, or none. The one
/// definition the routed read's decoder (`level_points`) and the pushed
/// statement (`render::grouped`) consume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LevelSample {
    pub time: LevelTime,
    pub values: &'static [(LevelWhen, LevelValue)],
}

impl LevelSample {
    /// `use_`'s. `None` for the counter, whose points are made of the rows
    /// before it too. `Last` gives a range function its reading and not the
    /// stale marker after it, which is in no window.
    pub fn of(use_: RollupUse) -> Option<Self> {
        const NAN: LevelWhen = LevelWhen::Flag(FLAG_NAN);
        const LAST: LevelValue = LastEvent::Reading.value().expect("a reading's");
        const READING: LevelWhen = LastEvent::Reading.when();
        // Every sample that is not a stale marker is NaN: `last` is the last
        // of them, its payload kept.
        let (time, values): (_, &'static [_]) = match use_ {
            RollupUse::Last => (LastEvent::Reading.time(), &[(READING, LAST)]),
            RollupUse::Max => (
                LevelTime::End,
                &[(LevelWhen::Counted, LevelValue::Max), (NAN, LAST)],
            ),
            RollupUse::Min => (
                LevelTime::End,
                &[(LevelWhen::Counted, LevelValue::Min), (NAN, LAST)],
            ),
            RollupUse::Sum => (
                LevelTime::End,
                &[
                    (NAN, LevelValue::Nan),
                    (LevelWhen::Counted, LevelValue::Sum),
                ],
            ),
            RollupUse::Avg => (
                LevelTime::End,
                &[
                    (NAN, LevelValue::Nan),
                    (LevelWhen::Counted, LevelValue::Mean),
                ],
            ),
            RollupUse::Counter => return None,
        };
        Some(LevelSample { time, values })
    }

    fn read(self, row: &LevelRow) -> Option<Sample> {
        let (_, value) = self.values.iter().find(|(when, _)| when.holds(row))?;
        Some(Sample::float(self.time.of(row), value.of(row)))
    }
}

/// Plan r9 section 3 and r10 section 1: the points one level row gives
/// for a use other than the counter, so a stale marker and a NaN read as
/// they do raw.
fn level_points(use_: RollupUse, row: &LevelRow, out: &mut Vec<Sample>) {
    match use_ {
        RollupUse::Last => {
            for event in LAST_EVENTS {
                if event.when().holds(row) {
                    let stale = f64::from_bits(STALE_NAN_BITS);
                    let value = event.value().map_or(stale, |value| value.of(row));
                    out.push(Sample::float(event.time().of(row), value));
                }
            }
        }
        _ => out.extend(LevelSample::of(use_).and_then(|sample| sample.read(row))),
    }
}

/// Plan section 5's counter: one value `total` that never resets, folded
/// over the merged sequence in time order. A level row adds its `inc`,
/// which counts the step from the last sample before its bucket; a raw
/// sample adds `value − previous`, or `value` on a drop, `previous` the
/// previous raw value or the last level row's `last`. The first element
/// starts `total` at its own value. A NaN value, stale marker or not,
/// passes through as itself and moves neither `total` nor `previous`.
fn counter(seq: &[Tagged], out: &mut Vec<Sample>) {
    let mut total: Option<f64> = None;
    let mut previous: Option<f64> = None;
    for element in seq {
        match element {
            Tagged::Level { row, .. } if row.t_last == 0 => {
                // No sample that is not a stale marker: no point; its
                // increase, 0, still counts (plan r9 section 3).
                if let Some(so_far) = total {
                    total = Some(so_far + row.inc);
                }
            }
            Tagged::Level { res_ms, row } => {
                // Issue #863: the start point is `total` before this row, not
                // `now − inc`, which can round below the previous point.
                let before = total;
                let now = match total {
                    Some(c) => c + row.inc,
                    None if row.last.is_nan() => {
                        out.push(Sample::float(row.t_last, row.last));
                        continue;
                    }
                    None => row.last,
                };
                total = Some(now);
                if row.last.is_nan() {
                    out.push(Sample::float(row.t_last, row.last));
                    continue;
                }
                if *res_ms >= START_POINT_FROM_MS {
                    let start = before.unwrap_or(row.last - row.inc);
                    out.push(Sample::float(row.t_end - res_ms + 1, start));
                }
                out.push(Sample::float(row.t_last, now));
                previous = Some(row.last);
            }
            Tagged::Raw(sample) => {
                let value = sample.v;
                if sample.h.is_some() || value.is_nan() {
                    out.push(sample.clone());
                    continue;
                }
                let now = match (total, previous) {
                    (Some(c), Some(p)) if value >= p => c + (value - p),
                    (Some(c), Some(_)) => c + value,
                    (Some(c), None) => c,
                    (None, _) => value,
                };
                total = Some(now);
                previous = Some(value);
                out.push(Sample::float(sample.t_ms, now));
            }
        }
    }
}

/// `86400000` → `1d`, `7200000` → `2h`, `720000` → `12m`, `60000` → `1m`,
/// `5000` → `5s`: the largest whole unit.
pub fn duration_text(ms: i64) -> String {
    for (unit, size) in [
        ("d", 86_400_000),
        ("h", 3_600_000),
        ("m", 60_000),
        ("s", 1_000),
    ] {
        if ms != 0 && ms % size == 0 {
            return format!("{}{unit}", ms / size);
        }
    }
    format!("{ms}ms")
}

/// A range as PromQL writes it, the largest units first and zero units
/// left out: `135000` → `2m15s`, `3615000` → `1h15s`, `1500` → `1s500ms`.
/// For the range asked in explain's `rollup_route` note.
pub fn promql_duration_text(ms: i64) -> String {
    if ms <= 0 {
        return format!("{ms}ms");
    }
    let mut left = ms;
    let mut out = String::new();
    for (unit, size) in [
        ("y", 31_536_000_000),
        ("w", 604_800_000),
        ("d", 86_400_000),
        ("h", 3_600_000),
        ("m", 60_000),
        ("s", 1_000),
        ("ms", 1),
    ] {
        if left >= size {
            out.push_str(&format!("{}{unit}", left / size));
            left %= size;
        }
    }
    out
}

/// The column a use reads, as explain names it: the counter's two, or the
/// one a bucket that counts a number gives.
pub fn column_of(use_: RollupUse) -> &'static str {
    let reading = |sample: LevelSample| {
        let of = sample
            .values
            .iter()
            .find(|(when, _)| *when != LevelWhen::Flag(FLAG_NAN));
        super::render::routed::level_value(of.expect("a reading").1)
    };
    LevelSample::of(use_).map_or("last, inc", reading)
}

/// The settings of every statement the level discovery sends, its replica
/// delay read included: a `log_comment` naming the task.
pub(crate) fn level_settings() -> QuerySettings {
    QuerySettings::new().set("log_comment", "background:rollup-levels")
}

/// Tests only (issue #989 step 2.2): the [`LevelSlot::get`] calls on this
/// thread.
#[cfg(test)]
pub(crate) mod slot_probe {
    thread_local! {
        pub(crate) static GETS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
}

/// Issue #989 step 2.1, tests only: the [`route`] evaluations on this
/// thread.
#[cfg(test)]
pub(crate) mod route_probe {
    thread_local! {
        pub(crate) static CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
}

#[cfg(test)]
mod tests {
    use crate::metrics::render::names::Named;
    use crate::metrics::render::routed::{
        HIST_TUPLE, HIST_TUPLE_L, RoutedTables, RoutedWindow, routed_again, routed_fetch,
    };
    use pulsus_model::Tenant;

    /// U43 (issue #778, addendum 6): the level discovery's statements name
    /// their task, so none is taken for a request's.
    #[test]
    fn u43_level_discovery_statements_name_their_task() {
        assert_eq!(
            super::level_settings().get("log_comment"),
            Some("background:rollup-levels")
        );
    }

    use pulsus_promql::{DEFAULT_LOOKBACK_MS, parse, plan};

    use super::*;

    /// Issue #803: `commit_levels` does what `refresh_levels` did after its
    /// reads — the replica rows whenever they were read, the levels or one
    /// more failure.
    #[test]
    fn commit_levels_applies_what_the_pass_read() {
        let slot = LevelSlot::new();
        let lv = levels(&[5, 60]);
        let row = |host: &str, delay| ReplicaDelay {
            host: host.to_string(),
            table: "metric_samples".to_string(),
            absolute_delay: delay,
        };
        let rows = vec![row("h1", 1)];
        commit_levels(&slot, (Ok(lv.clone()), Some(Ok(rows.clone())))).expect("ok");
        assert_eq!(slot.get().as_deref(), Some(&lv));
        assert_eq!(slot.replicas(), Some(rows));

        let rows2 = vec![row("h2", 2)];
        let err = pulsus_clickhouse::ChError::Io("reset".to_string());
        assert!(commit_levels(&slot, (Err(err), Some(Ok(rows2.clone())))).is_err());
        assert_eq!(slot.get().as_deref(), Some(&lv), "the levels are kept");
        assert_eq!(slot.replicas(), Some(rows2), "the replica rows still move");
        assert_eq!(slot.failures(), 1);
    }

    /// T-P4b-3's level rows `(t_end, t_last, last bits, flags)`: `flags` 0,
    /// 1, 2 and 3, `t_last` 0, and a reading that is a stale marker; the
    /// cluster suite sends the same rows through `last_events()`.
    pub(crate) const P4B_3_ROWS: [(i64, i64, u64, u8); 7] = [
        (60_000, 45_000, 0x3ff8_0000_0000_0000, 0),
        (120_000, 105_000, 0x4004_0000_0000_0000, 1),
        (180_000, 165_000, 0x7ff8_0000_0000_0001, 2),
        (240_000, 225_000, 0x7ff8_0000_0000_0001, 3),
        (300_000, 0, 0, 1),
        (360_000, 0, 0, 0),
        (420_000, 405_000, STALE_NAN_BITS, 0),
    ];

    /// T-P4b-3: each row's `Last` events `(time, value bits, stale)`, in
    /// order: the reading at `t_last` when `t_last > 0` (stale iff its bits
    /// are the stale marker), then a stale event at `t_end` when `flags & 1`.
    pub(crate) const P4B_3_EVENTS: [&[(i64, u64, bool)]; 7] = [
        &[(45_000, 0x3ff8_0000_0000_0000, false)],
        &[
            (105_000, 0x4004_0000_0000_0000, false),
            (120_000, STALE_NAN_BITS, true),
        ],
        &[(165_000, 0x7ff8_0000_0000_0001, false)],
        &[
            (225_000, 0x7ff8_0000_0000_0001, false),
            (240_000, STALE_NAN_BITS, true),
        ],
        &[(300_000, STALE_NAN_BITS, true)],
        &[],
        &[(405_000, STALE_NAN_BITS, true)],
    ];

    /// **T-P4b-3**: `level_points(Last)` gives each row's events as
    /// [`P4B_3_EVENTS`] holds them: the same times, the value bits on value
    /// rows, the stale events.
    #[test]
    fn t_p4b_3_last_gives_each_rows_events() {
        let mut failures = Vec::new();
        for (row, want) in P4B_3_ROWS.iter().zip(P4B_3_EVENTS) {
            let (t_end, t_last, bits, flags) = *row;
            let level = LevelRow {
                fingerprint: Fingerprint::from_raw(7),
                t_end,
                t_last,
                last: f64::from_bits(bits),
                min: 0.0,
                max: 0.0,
                sum: 0.0,
                count: 1,
                inc: 0.0,
                flags,
            };
            let mut out = Vec::new();
            level_points(RollupUse::Last, &level, &mut out);
            let got: Vec<(i64, u64, bool)> = out
                .iter()
                .map(|s| (s.t_ms, s.v.to_bits(), s.v.to_bits() == STALE_NAN_BITS))
                .collect();
            if got != want {
                failures.push(format!("{row:?}: {got:x?}, want {want:x?}"));
            }
        }
        assert!(failures.is_empty(), "T-P4b-3:\n{}", failures.join("\n"));
    }

    /// **T-P7a-4** (issue #989 step P7a): the one sample a level row gives a
    /// range function, for each use and each kind of bucket: the decoder's
    /// points, and the text the pushed statement reads the row by.
    #[test]
    fn t_p7a_4_a_level_row_gives_each_range_function_one_sample() {
        let payload = f64::from_bits(0x7ff8_0000_0000_0007);
        let row = |t_last, last, count, flags| LevelRow {
            fingerprint: Fingerprint::from_raw(7),
            t_end: 60_000,
            t_last,
            last,
            min: 1.5,
            max: 9.5,
            sum: 21.0,
            count,
            inc: 0.0,
            flags,
        };
        // Numbers alone; numbers and a NaN; NaN alone; numbers, then a stale
        // marker; stale markers alone.
        let rows = [
            row(45_000, 4.5, 4, 0),
            row(45_000, 4.5, 4, FLAG_NAN),
            row(45_000, payload, 0, FLAG_NAN),
            row(45_000, 4.5, 4, FLAG_STALE_END),
            row(0, 0.0, 0, FLAG_STALE_END),
        ];
        let nan = f64::NAN;
        for (use_, time, wants, text) in [
            (
                RollupUse::Last,
                45_000,
                [Some(4.5), Some(4.5), Some(payload), Some(4.5), None],
                "t_last: t_last > 0, last",
            ),
            (
                RollupUse::Max,
                60_000,
                [Some(9.5), Some(9.5), Some(payload), Some(9.5), None],
                "t_end: count > 0, max; bitAnd(flags, 2) != 0, last",
            ),
            (
                RollupUse::Min,
                60_000,
                [Some(1.5), Some(1.5), Some(payload), Some(1.5), None],
                "t_end: count > 0, min; bitAnd(flags, 2) != 0, last",
            ),
            (
                RollupUse::Sum,
                60_000,
                [Some(21.0), Some(nan), Some(nan), Some(21.0), None],
                "t_end: bitAnd(flags, 2) != 0, nan; count > 0, sum",
            ),
            (
                RollupUse::Avg,
                60_000,
                [Some(5.25), Some(nan), Some(nan), Some(5.25), None],
                "t_end: bitAnd(flags, 2) != 0, nan; count > 0, sum / count",
            ),
        ] {
            let sample = LevelSample::of(use_).expect("a sample");
            for (row, want) in rows.iter().zip(wants) {
                let bits = |of: Option<(i64, f64)>| of.map(|(at, value)| (at, value.to_bits()));
                let read = sample.read(row).map(|one| (one.t_ms, one.v));
                let want = bits(want.map(|value| (time, value)));
                assert_eq!(bits(read), want, "{use_:?}: {row:?}");
                // The routed read's decoder gives the same, a stale marker
                // apart, which no window holds.
                let mut points = Vec::new();
                level_points(use_, row, &mut points);
                points.retain(|one| one.v.to_bits() != STALE_NAN_BITS);
                let decoded = points.first().map(|one| (one.t_ms, one.v));
                assert_eq!(
                    (points.len(), bits(decoded)),
                    (usize::from(want.is_some()), want)
                );
            }
            use crate::metrics::render::routed::{level_time, level_value, level_when};
            let values: Vec<String> = sample
                .values
                .iter()
                .map(|(when, value)| format!("{}, {}", level_when(*when), level_value(*value)))
                .collect();
            assert_eq!(
                format!("{}: {}", level_time(sample.time), values.join("; ")),
                text
            );
        }
        assert_eq!(LevelSample::of(RollupUse::Counter), None);
    }

    /// **T-P4b-3**: the statement's text of `Last`'s events, one element an
    /// event of `LAST_EVENTS`, as plan-P4b §2 writes it.
    #[test]
    fn t_p4b_3_last_events_text() {
        assert_eq!(
            crate::metrics::render::routed::last_events(),
            "arrayConcat(if(t_last > 0, [(t_last, last, toUInt8(reinterpretAsUInt64(last) = \
             9218868437227405314), toUInt32(0))], []), if(bitAnd(flags, 1) != 0, \
             [(t_end, last, toUInt8(1), toUInt32(0))], []))"
        );
    }

    /// **T-P4b-3 (one definition)**: each `Last` event's condition and time
    /// column are read from its definition on both paths. The decoder gives
    /// a row's events exactly where `when()` holds, at `time()`'s column,
    /// and the statement writes each event's element from the same two; a
    /// path that picks either on its own fails here.
    #[test]
    fn t_p4b_3_both_paths_read_each_events_definition() {
        let mut failures = Vec::new();
        for (row, want) in P4B_3_ROWS.iter().zip(P4B_3_EVENTS) {
            let (t_end, t_last, bits, flags) = *row;
            let level = LevelRow {
                fingerprint: Fingerprint::from_raw(7),
                t_end,
                t_last,
                last: f64::from_bits(bits),
                min: 0.0,
                max: 0.0,
                sum: 0.0,
                count: 1,
                inc: 0.0,
                flags,
            };
            let defined: Vec<i64> = LAST_EVENTS
                .iter()
                .filter(|e| e.when().holds(&level))
                .map(|e| e.time().of(&level))
                .collect();
            let mut out = Vec::new();
            level_points(RollupUse::Last, &level, &mut out);
            let decoded: Vec<i64> = out.iter().map(|s| s.t_ms).collect();
            let pinned: Vec<i64> = want.iter().map(|w| w.0).collect();
            if decoded != defined || defined != pinned {
                failures.push(format!(
                    "{row:?}: decoded {decoded:?}, defined {defined:?}, pinned {pinned:?}"
                ));
            }
        }
        let text = crate::metrics::render::routed::last_events();
        let body = text
            .strip_prefix("arrayConcat(")
            .and_then(|t| t.strip_suffix(')'))
            .unwrap_or("");
        let parts: Vec<&str> = body.split("], []), ").collect();
        if parts.len() != LAST_EVENTS.len() {
            failures.push(format!("{} elements in {text}", parts.len()));
        }
        for (event, part) in LAST_EVENTS.iter().zip(&parts) {
            let head = format!(
                "if({}, [({}, last, ",
                crate::metrics::render::routed::level_when(event.when()),
                crate::metrics::render::routed::level_time(event.time())
            );
            if !part.starts_with(&head) {
                failures.push(format!("{event:?}: {part:?} does not open with {head:?}"));
            }
        }
        assert!(failures.is_empty(), "T-P4b-3:\n{}", failures.join("\n"));
    }

    /// A UTC midnight: on every level's grid.
    const BASE: i64 = 1_788_825_600_000;
    const MIN: i64 = 60_000;
    const HOUR: i64 = 3_600_000;

    fn levels(secs: &[i64]) -> Levels {
        Levels {
            levels: secs
                .iter()
                .map(|seconds| Level {
                    res_ms: seconds * 1000,
                    table: format!("metric_samples_{seconds}s"),
                    from_ms: 0,
                })
                .collect(),
            shards: 1,
            counter_buckets: 5,
        }
    }

    const DAY: i64 = 86_400_000;

    fn query(start: i64, end: i64, step: i64) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: start,
            end_ms: end,
            step_ms: step,
            peer_view: None,
        }
    }

    /// The default levels, 60 s first, each the resolution from its own
    /// switch point, and `buckets` the counter bucket count.
    fn defaults(buckets: u32) -> Levels {
        Levels {
            levels: pulsus_schema::DEFAULT_ROLLUP_LEVELS
                .iter()
                .zip(pulsus_schema::DEFAULT_ROLLUP_RANGES)
                .map(|(&seconds, &from)| Level {
                    res_ms: i64::from(seconds) * 1000,
                    table: format!("metric_samples_{seconds}s"),
                    from_ms: u64::from(from) * 1000,
                })
                .collect(),
            shards: 1,
            counter_buckets: buckets,
        }
    }

    /// **U4 (issue #18): a range query's resolution by its range.** The
    /// default levels, `start` one millisecond after a midnight, at 1 s:
    /// under 3 h none, then each level from its own switch point (3 h,
    /// 16 h, 7 days, 90 days).
    #[test]
    fn resolution_by_range() {
        let lv = defaults(5);
        assert_eq!(lv.levels.len(), 4, "{lv:?}");
        let start = BASE + 1;
        for (range, res) in [
            (0, None),
            (5 * MIN, None),
            (HOUR, None),
            (3 * HOUR - 1, None),
            (3 * HOUR, Some(60_000)),
            (16 * HOUR - 1, Some(60_000)),
            (16 * HOUR, Some(720_000)),
            (DAY, Some(720_000)),
            (7 * DAY, Some(7_200_000)),
            (90 * DAY, Some(86_400_000)),
        ] {
            assert_eq!(
                resolution(&query(start, start + range, 1_000), &lv),
                res,
                "range {range} ms"
            );
        }
        assert_eq!(
            resolution(&query(start, start + DAY, 0), &lv),
            None,
            "step 0"
        );
        assert_eq!(
            resolution(&query(start, start + DAY, 1_000), &levels(&[])),
            None,
            "no levels"
        );
    }

    /// The plan parameters of a range query over `range` from `start` at
    /// `step`, `end = start + range`.
    fn over(start: i64, range: i64, step: i64) -> (MetricQueryParams, PlanParams) {
        let request = query(start, start + range, step);
        (
            request.clone(),
            request.plan_params(true, DEFAULT_LOOKBACK_MS),
        )
    }

    /// The level the query's one selector routes to on the request's own
    /// grid, at the resolution its range selects.
    fn routed(promql: &str, start: i64, range: i64, step: i64, lv: &Levels) -> Option<i64> {
        let (request, pp) = over(start, range, step);
        let res = resolution(&request, lv).expect("a resolution");
        let sels = selectors(promql, &pp);
        assert_eq!(sels.len(), 1, "{promql}: one selector");
        route(&sels[0], &pp, lv, res).map(|r| r.res_ms)
    }

    /// **U5 (issue #18): the guards on the request's grid.** Each selector
    /// reads the largest level, at most the resolution, whose buckets end
    /// at its window edges.
    #[test]
    fn the_guards() {
        let lv = defaults(5);
        let day = |q: &str| routed(q, BASE + 6 * MIN, DAY, 2 * MIN, &lv);
        assert_eq!(day("x"), Some(60_000));
        assert_eq!(day("max_over_time(x[1h])"), Some(60_000));
        assert_eq!(day("rate(x[2m15s])"), None);
        assert_eq!(day("rate(x[5m])"), Some(60_000));
        assert_eq!(day("x offset 90s"), None);
        assert_eq!(routed("x", BASE, 7 * DAY, 10 * MIN, &lv), Some(60_000));
        assert_eq!(
            routed("max_over_time(x[2h])", BASE, 7 * DAY, 2 * HOUR, &lv),
            Some(7_200_000)
        );
        assert_eq!(routed("x", BASE, 30 * DAY, HOUR, &lv), Some(720_000));
        assert_eq!(
            routed("rate(x[1h])", BASE, 30 * DAY, HOUR, &lv),
            Some(720_000)
        );
        assert_eq!(
            routed("rate(x[12m])", BASE, DAY, 12 * MIN, &lv),
            Some(720_000),
            "one 720 s bucket answers a rate"
        );
        assert_eq!(
            routed("rate(x[4m])", BASE + 6 * MIN, 6 * HOUR, 2 * MIN, &lv),
            None,
            "under 720 s a rate needs `counter_buckets` buckets"
        );
    }

    /// **T-P7b-13** (issue #989 step P7b): the level is chosen for the time
    /// the selector is read at: its first step's, or its `@`, less its
    /// offset; a step off the buckets is no matter under an `@`.
    #[test]
    fn t_p7b_13_a_shifted_selectors_level_is_its_windows() {
        let lv = defaults(5);
        let pin = |ms: i64| format!("@ {}", ms / 1_000);
        for (shift, step, want) in [
            (String::new(), 12 * MIN, Some(720_000)),
            ("offset 24m".into(), 12 * MIN, Some(720_000)),
            ("offset -12m".into(), 12 * MIN, Some(720_000)),
            ("offset 1m".into(), 12 * MIN, Some(60_000)),
            ("offset 90s".into(), 12 * MIN, None),
            ("offset 24m".into(), 90_000, None),
            (pin(BASE), 90_000, Some(720_000)),
            (pin(BASE + MIN), 90_000, Some(60_000)),
            (
                format!("{} offset 1m", pin(BASE + MIN)),
                90_000,
                Some(720_000),
            ),
            (format!("{} offset 90s", pin(BASE)), 90_000, None),
        ] {
            let query = format!("rate(x[12m] {shift})");
            assert_eq!(
                routed(&query, BASE, DAY, step, &lv),
                want,
                "{query}, {step}"
            );
        }
    }

    /// The range `round_counter_range` reads the query's one selector
    /// with, on the request's grid at the resolution its range selects.
    fn rounded(promql: &str, start: i64, range: i64, step: i64, lv: &Levels) -> Option<i64> {
        let (request, pp) = over(start, range, step);
        let res = resolution(&request, lv).unwrap_or(lv.levels[0].res_ms);
        let sels = selectors(promql, &pp);
        assert_eq!(sels.len(), 1, "{promql}: one selector");
        round_counter_range(&sels[0], &pp, lv, res)
    }

    /// **U6 (issue #18): `round_counter_range` pins the range.** D6's three
    /// cases: the largest fitting level the rounded range covers at least
    /// `counter_buckets` times; else that many buckets of the finest
    /// fitting level; else none.
    #[test]
    fn round_counter_range_pins_the_range() {
        let lv = defaults(5);
        let day = |q: &str| rounded(q, BASE + 6 * MIN, DAY, 2 * MIN, &lv);
        assert_eq!(day("rate(x[2m15s])"), Some(300_000));
        assert_eq!(day("increase(x[4m])"), Some(300_000), "case 2");
        assert_eq!(day("rate(x[4m30s])"), Some(300_000), "case 1: five buckets");
        assert_eq!(day("rate(x[5m])"), None, "an exact level");
        assert_eq!(day("rate(x[2m15s] offset 90s)"), None);
        assert_eq!(day("irate(x[2m15s])"), None);
        assert_eq!(day("max_over_time(x[2m15s])"), None);
        assert_eq!(
            rounded("rate(x[1m15s])", BASE + 6 * MIN, DAY, MIN, &lv),
            Some(300_000)
        );
        assert_eq!(
            rounded("rate(x[1m])", BASE, HOUR, 15_000, &lv),
            None,
            "no level fits the time"
        );
        let month = |q: &str| rounded(q, BASE, 30 * DAY, HOUR, &lv);
        assert_eq!(month("rate(x[1h0m15s])"), Some(4_320_000));
        assert_eq!(
            month("rate(x[2880001ms])"),
            Some(3_600_000),
            "720 s, five buckets"
        );
        assert_eq!(month("rate(x[61m])"), None, "exact at 60 s");
        assert_eq!(
            rounded("rate(x[2h0m15s])", BASE, 7 * DAY, 2 * HOUR, &lv),
            Some(14_400_000),
            "7200 s: one bucket is enough from 720 s, so ⌈2h0m15s / 2h⌉ = 2"
        );
        let instant = query(BASE, BASE, 0).plan_params(true, DEFAULT_LOOKBACK_MS);
        let sel = &selectors("rate(x[2m15s])", &instant)[0];
        assert_eq!(
            round_counter_range(sel, &instant, &lv, lv.levels[0].res_ms),
            None,
            "an instant query"
        );
        let at = |q: &str| rounded(q, BASE + 6 * MIN + 30_000, DAY, 2 * MIN, &lv);
        assert_eq!(
            at("rate(x[2m15s] @ 1788825960)"),
            Some(300_000),
            "the @ time is on a minute"
        );
        assert_eq!(at("rate(x[2m15s] @ 1788825990)"), None);
        let three = defaults(3);
        assert_eq!(
            rounded("rate(x[2m15s])", BASE + 6 * MIN, DAY, 2 * MIN, &three),
            Some(180_000),
            "three buckets, case 1"
        );
        assert_eq!(
            rounded("rate(x[1m15s])", BASE + 6 * MIN, DAY, MIN, &three),
            Some(180_000),
            "three buckets, case 2"
        );
    }

    /// **U9 (issue #18): the range at the bucket ends rounds up to whole
    /// buckets.** At least one, and `counter_buckets` for a `rate` under
    /// 720 s; an instant selector has none.
    #[test]
    fn lattice_range_rounds_up_to_whole_buckets() {
        let lv = defaults(5);
        let pp = query(BASE, BASE + DAY, 2 * MIN).plan_params(true, DEFAULT_LOOKBACK_MS);
        let at = |promql: &str, width: i64| {
            let sels = selectors(promql, &pp);
            assert_eq!(sels.len(), 1, "{promql}: one selector");
            lattice_range(&sels[0], &lv, width)
        };
        for (promql, width, want) in [
            ("rate(x[2m15s])", 720_000, Some(720_000)),
            ("rate(x[1h0m15s])", 720_000, Some(4_320_000)),
            ("rate(x[18m])", 720_000, Some(1_440_000)),
            ("max_over_time(x[12m])", 720_000, Some(720_000)),
            ("max_over_time(x[13m])", 720_000, Some(1_440_000)),
            ("x", 720_000, None),
            ("rate(x[1m15s])", 60_000, Some(300_000)),
            ("rate(x[5m15s])", 60_000, Some(360_000)),
            ("max_over_time(x[30s])", 60_000, Some(60_000)),
            ("rate(x[10m15s])", 7_200_000, Some(7_200_000)),
        ] {
            assert_eq!(at(promql, width), want, "{promql} at {width} ms");
        }
    }

    /// The lattice of `promql` over `(start, start + span)` at `step`.
    fn lattice_of(promql: &str, start: i64, span: i64, step: i64) -> Option<Lattice> {
        let lv = defaults(5);
        let request = query(start, start + span, step);
        let planned = plan(
            &parse(promql).unwrap(),
            request.plan_params(true, DEFAULT_LOOKBACK_MS),
        )
        .unwrap();
        lattice(&planned, &request, &lv)
    }

    /// **U10 (issue #18): the lattice of a request.** The width and the last
    /// bucket end the steps are read at, `⌈t_last / L⌉ × L` (issue #810, no
    /// tail); `None` where D2 keeps the request's own steps.
    #[test]
    fn the_lattice_of_a_request() {
        let start = BASE + 6 * MIN;
        let two_days = |q: &str| lattice_of(q, start, 2 * DAY, 2 * MIN);
        assert_eq!(
            two_days("rate(x[2m15s])"),
            Some(Lattice {
                width: 720_000,
                until_ms: Some(BASE + 2 * DAY + 12 * MIN),
            }),
            "(a)"
        );
        assert_eq!(
            lattice_of("rate(x[2m15s])", BASE, 2 * DAY, 2 * MIN),
            Some(Lattice {
                width: 720_000,
                until_ms: Some(BASE + 2 * DAY),
            }),
            "(b)"
        );
        assert_eq!(
            lattice_of("rate(x[2m15s])", BASE, 7 * DAY, 2 * HOUR),
            Some(Lattice {
                width: 7_200_000,
                until_ms: None,
            }),
            "(c)"
        );
        assert_eq!(
            lattice_of("rate(x[2m15s])", start, HOUR, 2 * MIN),
            None,
            "(d)"
        );
        assert_eq!(two_days("x offset 90s"), None, "(e)");
        assert_eq!(two_days("irate(x[5m])"), None, "(f)");
        assert_eq!(two_days("rate(x[5m] @ 1788825960)"), None, "(g)");
        assert!(two_days("x offset 1m").is_some(), "(h)");
        assert_eq!(two_days("vector(1)"), None, "(i)");
        assert_eq!(
            lattice_of("rate(x[2m15s])", start, 2 * DAY, 3 * DAY),
            Some(Lattice {
                width: 720_000,
                until_ms: Some(BASE + 12 * MIN),
            }),
            "(j): one step, read at the bucket end that holds it"
        );
        assert_eq!(two_days("x * 0 + time()"), None, "(k)");
        assert_eq!(two_days("timestamp(x)"), None, "(l)");
        assert_eq!(two_days("hour()"), None, "(m)");
        assert!(two_days("hour(x)").is_some(), "(n)");
        assert_eq!(two_days("predict_linear(x[5m], 60)"), None, "(o)");
        assert_eq!(two_days("max_over_time(rate(x[5m])[1h:5m])"), None, "(p)");
    }

    /// **T4 (issue #810): the lattice has no tail.** The default levels
    /// (60 s from 3 h), `10:00:00` to `13:00:30` at 15 s: every step is read
    /// at its bucket end, the last at `⌈13:00:30 / 1 m⌉ × 1 m = 13:01:00`.
    #[test]
    fn lattice_has_no_tail() {
        let found = lattice_of("rate(x[5m])", BASE + 10 * HOUR, 3 * HOUR + 30_000, 15_000)
            .expect("a lattice");
        assert_eq!(found.width, 60_000, "the width");
        assert_eq!(found.until_ms, Some(BASE + 13 * HOUR + MIN), "until");
    }
    fn t62b_tables() -> RoutedTables<'static> {
        RoutedTables {
            level: "metric_samples_60s",
            samples: "metric_samples",
            hist: "metric_hist_samples",
            labels: "metric_labels",
            shard: "1",
        }
    }

    fn t62b_window() -> RoutedWindow {
        RoutedWindow {
            level: (1_000, 2_000),
            raw: (900, 2_000),
        }
    }

    /// **T62b-1** (issue #989 step 6.2b): `routed_fetch` records the form it
    /// sent. At 200 bytes a 4-ID list does not fit: the lookup, its labels
    /// from the rows. At the cap: the list, its labels from the list, no
    /// labels arm. At a cap the list alone fits and the list with another
    /// selector's part does not: the list, without that part.
    #[test]
    fn t62b_1_the_routed_read_records_the_form_it_sent() {
        use crate::metrics::render::names::{Form, LabelSource};
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let list = (1..=4)
            .map(|i| format!("'{i}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let ids = "SELECT fingerprint FROM metric_series";
        let fetch = |others: &[&str], cap: u64| {
            routed_fetch(
                &tenant,
                &t62b_tables(),
                "m",
                &t62b_window(),
                others,
                Some(list.clone()),
                ids.to_string(),
                cap,
            )
        };
        let mut failures = Vec::new();
        let small = fetch(&[], 200);
        if (small.named.form(), small.named.as_ref().labels_from())
            != (Form::Lookup, LabelSource::Rows)
            || !small.sql.contains("fingerprint GLOBAL IN (")
            || !small.sql.contains("toUInt8(2) AS arm")
        {
            failures.push(format!("at 200: {:?}\n{}", small.named, small.sql));
        }
        let cap = crate::querytext::MAX_QUERY_TEXT_BYTES;
        let big = fetch(&[], cap);
        if (big.named.form(), big.named.as_ref().labels_from()) != (Form::Inline, LabelSource::List)
            || !big.sql.contains(&list)
            || big.sql.contains("toUInt8(2)")
        {
            failures.push(format!("at the cap: {:?}\n{}", big.named, big.sql));
        }
        let other = "(fingerprint IN ('99') AND unix_milli > 900 AND unix_milli <= 2000)";
        let alone = crate::logql::exec::escape_query_placeholders(&big.sql).len() as u64;
        let middle = fetch(&[other], alone + 1);
        if middle.named.form() != Form::Inline
            || middle.sql.contains("'99'")
            || middle.sql != big.sql
        {
            failures.push(format!(
                "the list alone: {:?}\n{}",
                middle.named, middle.sql
            ));
        }
        assert!(failures.is_empty(), "T62b-1:\n{}", failures.join("\n"));
    }

    /// **T62b-2** (issue #989 step 6.2b): the raw re-read in each recorded
    /// form writes the base's re-read text for the same inputs, tenant `t2`:
    /// by the list with no labels arm, by the lookup with one.
    #[test]
    fn t62b_2_the_raw_re_read_writes_the_recorded_form() {
        use crate::metrics::t6_4::{check, t2};
        let t2 = t2();
        let (list, ids) = ("'1', '2'", "SELECT fingerprint FROM metric_series");
        let again = |named: Named| routed_again(&t2, &t62b_tables(), "m", (900, 2_000), &named);
        let inline = again(Named::Inline {
            list: list.to_string(),
        });
        let lookup = again(Named::Lookup {
            ids: ids.to_string(),
        });
        assert!(!inline.contains("toUInt8(2) AS arm"), "{inline}");
        assert!(lookup.contains("toUInt8(2) AS arm"), "{lookup}");
        check(&[("inline", inline), ("lookup", lookup)], T62B_2);
    }

    /// T62b-2: the re-read texts on the base (6.2a's head, 723d5f6e).
    const T62B_2: &[(&str, &str)] = &[
        (
            "inline",
            "SELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = 't2' AND unix_milli > 900 AND unix_milli <= 2000 AND fingerprint IN ('1', '2')\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = 't2' AND hs.unix_milli > 900 AND hs.unix_milli <= 2000 AND fingerprint IN ('1', '2')\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
        ),
        (
            "lookup",
            "SELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = 't2' AND unix_milli > 900 AND unix_milli <= 2000 AND fingerprint IN (\nSELECT fingerprint FROM metric_series\n)\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = 't2' AND hs.unix_milli > 900 AND hs.unix_milli <= 2000 AND fingerprint IN (\nSELECT fingerprint FROM metric_series\n)\n  UNION ALL\n  SELECT toUInt8(2) AS arm, fingerprint, toInt64(0) AS t, toInt64(0) AS t_last, 0. AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, labels, toUInt32(0) AS shard\n  FROM (\nSELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\nFROM (\n  SELECT fingerprint, metric_name AS name, labels AS label_text\n  FROM metric_labels\n  WHERE org_id = 't2'\n    AND metric_name IN ('m')\n    AND fingerprint IN (\nSELECT fingerprint FROM metric_series\n    )\n)\nGROUP BY fingerprint\nORDER BY metric_name, fingerprint\n  )\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
        ),
    ];

    /// **T6-4** (issue #989 step 6.1), rollup.rs's site S28 for tenant `t2`:
    /// the routed statement, by the cache's list and by its IDs, with one
    /// other selector's count.
    #[test]
    fn t6_4_rollup_rs_site_is_exact() {
        use crate::metrics::t6_4::{check, t2};
        let t2 = t2();
        let ids = "SELECT fingerprint FROM metric_series";
        let cap = crate::querytext::MAX_QUERY_TEXT_BYTES;
        let fetch = |known: Option<&str>| {
            routed_fetch(
                &t2,
                &t62b_tables(),
                "m",
                &t62b_window(),
                &["OTHER"],
                known.map(str::to_string),
                ids.to_string(),
                cap,
            )
            .sql
        };
        let listed = fetch(Some("toUInt128('1')"));
        let by_ids = fetch(None);
        let raw = routed_again(
            &t2,
            &t62b_tables(),
            "m",
            t62b_window().raw,
            &Named::Lookup {
                ids: ids.to_string(),
            },
        );
        check(
            &[
                ("S28 listed", listed),
                ("S28 ids", by_ids),
                ("S28 raw", raw),
            ],
            T6_4_ROLLUP,
        );
    }

    /// T6-4: rollup.rs's texts on the base (ddc06311).
    const T6_4_ROLLUP: &[(&str, &str)] = &[
        (
            "S28 listed",
            "WITH ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND ((fingerprint IN (toUInt128('1')) AND unix_milli > 900 AND unix_milli <= 2000) OR OTHER)), 0) AS hist_n\nSELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags,\n         CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(1) AS shard\n  FROM metric_samples_60s\n  WHERE kind = 0 AND org_id = 't2' AND t_end > 1000 AND t_end <= 2000 AND fingerprint IN (toUInt128('1')) AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1000 AND t_last < 2000 AND hist_n = 0\n  UNION ALL\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = 't2' AND unix_milli > 900 AND unix_milli <= 2000 AND fingerprint IN (toUInt128('1')) AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = 't2' AND hs.unix_milli > 900 AND hs.unix_milli <= 2000 AND fingerprint IN (toUInt128('1')) AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(4) AS arm, toUInt128(0) AS fingerprint, toInt64(hist_n) AS t, toInt64(0) AS t_last, 0. AS last,\n         0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels,\n         toUInt32(0) AS shard\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
        ),
        (
            "S28 ids",
            "WITH ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND ((fingerprint IN (\nSELECT fingerprint FROM metric_series\n) AND unix_milli > 900 AND unix_milli <= 2000) OR OTHER)), 0) AS hist_n\nSELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags,\n         CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(1) AS shard\n  FROM metric_samples_60s\n  WHERE kind = 0 AND org_id = 't2' AND t_end > 1000 AND t_end <= 2000 AND fingerprint GLOBAL IN (\nSELECT fingerprint FROM metric_series\n) AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1000 AND t_last < 2000 AND hist_n = 0\n  UNION ALL\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = 't2' AND unix_milli > 900 AND unix_milli <= 2000 AND fingerprint IN (\nSELECT fingerprint FROM metric_series\n) AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = 't2' AND hs.unix_milli > 900 AND hs.unix_milli <= 2000 AND fingerprint IN (\nSELECT fingerprint FROM metric_series\n) AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(2) AS arm, fingerprint, toInt64(0) AS t, toInt64(0) AS t_last, 0. AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, labels, toUInt32(0) AS shard\n  FROM (\nSELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\nFROM (\n  SELECT fingerprint, metric_name AS name, labels AS label_text\n  FROM metric_labels\n  WHERE org_id = 't2'\n    AND metric_name IN ('m')\n    AND fingerprint IN (\nSELECT fingerprint FROM metric_series\n    )\n)\nGROUP BY fingerprint\nORDER BY metric_name, fingerprint\n  )\n  UNION ALL\n  SELECT toUInt8(4) AS arm, toUInt128(0) AS fingerprint, toInt64(hist_n) AS t, toInt64(0) AS t_last, 0. AS last,\n         0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels,\n         toUInt32(0) AS shard\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
        ),
        (
            "S28 raw",
            "SELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = 't2' AND unix_milli > 900 AND unix_milli <= 2000 AND fingerprint IN (\nSELECT fingerprint FROM metric_series\n)\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = 't2' AND hs.unix_milli > 900 AND hs.unix_milli <= 2000 AND fingerprint IN (\nSELECT fingerprint FROM metric_series\n)\n  UNION ALL\n  SELECT toUInt8(2) AS arm, fingerprint, toInt64(0) AS t, toInt64(0) AS t_last, 0. AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, labels, toUInt32(0) AS shard\n  FROM (\nSELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\nFROM (\n  SELECT fingerprint, metric_name AS name, labels AS label_text\n  FROM metric_labels\n  WHERE org_id = 't2'\n    AND metric_name IN ('m')\n    AND fingerprint IN (\nSELECT fingerprint FROM metric_series\n    )\n)\nGROUP BY fingerprint\nORDER BY metric_name, fingerprint\n  )\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
        ),
    ];

    fn all() -> Levels {
        levels(&[60, 720, 7200, 86400])
    }

    fn params(start: i64, step: i64, experimental: bool) -> PlanParams {
        PlanParams {
            start_ms: start,
            end_ms: start + 86_400_000,
            step_ms: step,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: experimental,
        }
    }

    fn selectors(query: &str, plan_params: &PlanParams) -> Vec<SelectorSpec> {
        plan(&parse(query).unwrap(), *plan_params)
            .unwrap()
            .selectors
    }

    /// The level each selector of `query` reads, in milliseconds.
    fn chosen(query: &str, plan_params: &PlanParams, lv: &Levels) -> Vec<Option<i64>> {
        selectors(query, plan_params)
            .iter()
            .map(|s| route(s, plan_params, lv, i64::MAX).map(|r| r.res_ms))
            .collect()
    }

    /// The level the query's one selector reads.
    fn one(query: &str, start: i64, step: i64, lv: &Levels) -> Option<i64> {
        let got = chosen(query, &params(start, step, true), lv);
        assert_eq!(got.len(), 1, "{query}: one selector");
        got[0]
    }

    /// **B1 (issue #18 part B): the router chooses the largest level the
    /// step, start, offset and range fit, as plan section 3 and Q5 give.**
    #[test]
    fn b1_the_router_chooses_the_largest_level_that_fits() {
        let lv = all();
        let two = levels(&[720, 86400]);
        let none = levels(&[]);

        // The plan's named examples.
        assert_eq!(one("rate(m[1h])", BASE, 12 * MIN, &lv), Some(720_000));
        assert_eq!(one("rate(m[30m])", BASE, 12 * MIN, &lv), Some(60_000));
        assert_eq!(one("rate(m[30m])", BASE, 12 * MIN, &two), None);
        assert_eq!(
            one("max_over_time(m[1d])", BASE, 2 * HOUR, &lv),
            Some(7_200_000)
        );
        assert_eq!(one("max_over_time(m[5m])", BASE, 90_000, &lv), None);
        assert_eq!(one("irate(m[1h])", BASE, 12 * MIN, &lv), None);
        assert_eq!(one("rate(m[1h])", BASE, 12 * MIN, &none), None);

        // The counter functions: range on the level and at least five
        // times it under 720 s, once from 720 s (issue #18, D4); one
        // millisecond off the range or the step reads raw.
        for func in ["rate", "increase"] {
            assert_eq!(
                one(&format!("{func}(m[1h])"), BASE, 12 * MIN, &lv),
                Some(720_000)
            );
            assert_eq!(
                one(&format!("{func}(m[48m])"), BASE, 12 * MIN, &lv),
                Some(720_000),
                "{func}: 4 x res, one bucket being enough from 720 s"
            );
            assert_eq!(
                one(&format!("{func}(m[3600001ms])"), BASE, 12 * MIN, &lv),
                None,
                "{func}: range off"
            );
            assert_eq!(
                one(&format!("{func}(m[1h])"), BASE, 12 * MIN + 1, &lv),
                None,
                "{func}: step off"
            );
            assert_eq!(
                one(&format!("{func}(m[1h])"), BASE + 1, 12 * MIN, &lv),
                None,
                "{func}: start off"
            );
            assert_eq!(
                one(&format!("{func}(m[50h])"), BASE, 2 * HOUR, &lv),
                Some(7_200_000)
            );
            assert_eq!(
                one(&format!("{func}(m[5d])"), BASE, 24 * HOUR, &lv),
                Some(86_400_000)
            );
        }

        // Every other served function: range on the level and at least
        // once it.
        for func in [
            "max_over_time",
            "min_over_time",
            "sum_over_time",
            "avg_over_time",
            "last_over_time",
            "present_over_time",
            "absent_over_time",
        ] {
            assert_eq!(
                one(&format!("{func}(m[12m])"), BASE, 12 * MIN, &lv),
                Some(720_000),
                "{func}"
            );
            assert_eq!(
                one(&format!("{func}(m[719999ms])"), BASE, 12 * MIN, &lv),
                None,
                "{func}: res - 1"
            );
            assert_eq!(
                one(&format!("{func}(m[720001ms])"), BASE, 12 * MIN, &lv),
                None,
                "{func}: range off"
            );
            assert_eq!(
                one(&format!("{func}(m[12m])"), BASE, 12 * MIN + 1, &lv),
                None,
                "{func}: step off"
            );
            assert_eq!(
                one(&format!("{func}(m[1d])"), BASE, 24 * HOUR, &lv),
                Some(86_400_000),
                "{func}"
            );
        }

        // An instant selector and `timestamp`: the step and start only.
        for promql in ["m", "timestamp(m)"] {
            assert_eq!(one(promql, BASE, 12 * MIN, &lv), Some(720_000), "{promql}");
            assert_eq!(
                one(promql, BASE, 2 * HOUR, &lv),
                Some(7_200_000),
                "{promql}"
            );
            assert_eq!(one(promql, BASE, MIN, &lv), Some(60_000), "{promql}");
            assert_eq!(
                one(promql, BASE, 12 * MIN + 1, &lv),
                None,
                "{promql}: step off"
            );
            assert_eq!(
                one(promql, BASE + 1, 12 * MIN, &lv),
                None,
                "{promql}: start off"
            );
        }
        // An instant query needs only the start.
        let instant = PlanParams {
            start_ms: BASE + 12 * MIN,
            end_ms: BASE + 12 * MIN,
            step_ms: 0,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        assert_eq!(
            chosen("max_over_time(m[12m])", &instant, &lv),
            vec![Some(720_000)]
        );

        // Every function kept on raw.
        for promql in [
            "irate(m[1h])",
            "delta(m[1h])",
            "idelta(m[1h])",
            "resets(m[1h])",
            "changes(m[1h])",
            "count_over_time(m[1h])",
            "quantile_over_time(0.5, m[1h])",
            "stddev_over_time(m[1h])",
            "stdvar_over_time(m[1h])",
            "mad_over_time(m[1h])",
            "first_over_time(m[1h])",
            "ts_of_min_over_time(m[1h])",
            "ts_of_max_over_time(m[1h])",
            "ts_of_first_over_time(m[1h])",
            "ts_of_last_over_time(m[1h])",
            "deriv(m[1h])",
            "predict_linear(m[1h], 60)",
            "double_exponential_smoothing(m[1h], 0.5, 0.5)",
        ] {
            assert_eq!(one(promql, BASE, 12 * MIN, &lv), None, "{promql}");
        }

        // `@ t`: only `t - offset` must be on the level's grid, whatever
        // the request's start and step.
        let on = (BASE + 12 * MIN) / 1000;
        let off = format!("{}.001", (BASE + 12 * MIN) / 1000);
        assert_eq!(
            one(
                &format!("max_over_time(m[12m] @ {on})"),
                BASE + 1,
                12 * MIN,
                &lv
            ),
            Some(720_000),
            "@ on the grid, start off it"
        );
        assert_eq!(
            one(&format!("max_over_time(m[12m] @ {on})"), BASE, 90_000, &lv),
            Some(720_000),
            "@ on the grid, step off it"
        );
        assert_eq!(
            one(
                &format!("max_over_time(m[12m] @ {off})"),
                BASE,
                12 * MIN,
                &lv
            ),
            None,
            "@ off the grid, start on it"
        );
        assert_eq!(
            one(
                &format!("max_over_time(m[12m] @ {on} offset 1m)"),
                BASE,
                12 * MIN,
                &lv
            ),
            Some(60_000),
            "@ minus offset off the 720 s grid"
        );

        // `offset` moves the start off the grid.
        assert_eq!(
            one("max_over_time(m[12m] offset 1m)", BASE, 12 * MIN, &lv),
            Some(60_000)
        );
        assert_eq!(
            one("max_over_time(m[12m] offset 12m)", BASE, 12 * MIN, &lv),
            Some(720_000)
        );
        assert_eq!(
            one("max_over_time(m[12m] offset 1ms)", BASE, 12 * MIN, &lv),
            None
        );

        // Q5's exclusions.
        let plan_params = params(BASE, 12 * MIN, true);
        assert_eq!(
            chosen(
                "max_over_time(max_over_time(m[12m])[1h:12m])",
                &plan_params,
                &lv
            ),
            vec![None],
            "a selector in a subquery"
        );
        assert_eq!(
            chosen("rate(m[1h] anchored)", &plan_params, &lv),
            vec![None],
            "anchored"
        );
        assert_eq!(
            chosen("rate(m[1h] smoothed)", &plan_params, &lv),
            vec![None],
            "smoothed"
        );
        let info: Vec<(bool, Option<i64>)> = selectors("info(m)", &plan_params)
            .iter()
            .map(|selector| {
                (
                    selector.info_family,
                    route(selector, &plan_params, &lv, i64::MAX).map(|r| r.res_ms),
                )
            })
            .collect();
        assert!(
            info.contains(&(true, None)) && info.contains(&(false, Some(720_000))),
            "info(): the info-family selector reads raw, its base the level: {info:?}"
        );

        // The route names the level's table and the consumer's column.
        let sel = &selectors("rate(m[1h])", &plan_params)[0];
        assert_eq!(
            route(sel, &plan_params, &lv, i64::MAX),
            Some(Route {
                level: 1,
                res_ms: 720_000,
                table: "metric_samples_720s".to_string(),
                use_: RollupUse::Counter,
            })
        );
    }

    fn row(t_end: i64, t_last: i64, last: f64, inc: f64, count: u32) -> LevelRow {
        LevelRow {
            fingerprint: Fingerprint::from_raw(7),
            t_end,
            t_last,
            last,
            min: last,
            max: last,
            sum: last,
            count,
            inc,
            flags: 0,
        }
    }

    fn points(samples: &[Sample]) -> Vec<(i64, f64)> {
        samples.iter().map(|x| (x.t_ms, x.v)).collect()
    }

    /// **B1c (issue #18 part B): `assemble`, plan sections 5 and Q12.** A
    /// counter that never resets, crossing the reset; at 720 s the start
    /// points and the raw samples continuing the counter, no overlay; at
    /// 60 s the level points alone and the raw samples, as read, in the
    /// overlay with the piece they cover. `count = 0` rows give no
    /// aggregate point.
    #[test]
    fn b1c_assemble() {
        let width = 720_000;
        let (e1, e2) = (BASE + width, BASE + 2 * width);
        let rows = [
            row(e1, e1 - 5_000, 900.0, 900.0, 48),
            row(e2, e2 - 5_000, 100.0, 200.0, 48),
        ];
        let seq = |res: i64| {
            vec![
                Tagged::Level {
                    res_ms: res,
                    row: rows[0],
                },
                Tagged::Level {
                    res_ms: res,
                    row: rows[1],
                },
                Tagged::Raw(Sample::float(e2 + 15_000, 130.0)),
                Tagged::Raw(Sample::float(e2 + 30_000, 20.0)),
            ]
        };
        let piece: Intervals = vec![(e2, e2 + 60_000)];
        let (pts, overlay) = assemble(RollupUse::Counter, width, &seq(width), &piece);
        assert_eq!(
            points(&pts),
            vec![
                (e1 - width + 1, 0.0),
                (e1 - 5_000, 900.0),
                (e2 - width + 1, 900.0),
                (e2 - 5_000, 1100.0),
                (e2 + 15_000, 1130.0),
                (e2 + 30_000, 1150.0),
            ]
        );
        assert_eq!(overlay, None, "no overlay at 720 s");

        let (pts, overlay) = assemble(RollupUse::Counter, 60_000, &seq(60_000), &piece);
        assert_eq!(
            points(&pts),
            vec![(e1 - 5_000, 900.0), (e2 - 5_000, 1100.0)],
            "the level points alone, no start point, below 720 s"
        );
        let overlay = overlay.expect("an overlay below 720 s");
        assert_eq!(overlay.pieces, piece);
        assert_eq!(
            points(&overlay.samples),
            vec![(e2 + 15_000, 130.0), (e2 + 30_000, 20.0)],
            "the raw samples as read"
        );

        // The aggregate columns at `t_end`, raw as read; `last` at `t_last`.
        let gauge = [
            row(e1, e1 - 5_000, 4.0, 0.0, 2),
            row(e2, e2 - 9_000, 6.0, 0.0, 0),
        ];
        let gseq = vec![
            Tagged::Level {
                res_ms: width,
                row: gauge[0],
            },
            Tagged::Level {
                res_ms: width,
                row: gauge[1],
            },
            Tagged::Raw(Sample::float(e2 + 1_000, 7.5)),
        ];
        let at = |use_: RollupUse, res: i64| {
            let (pts, overlay) = assemble(use_, res, &gseq, &piece);
            assert_eq!(overlay, None, "{use_:?}: no overlay");
            points(&pts)
        };
        assert_eq!(
            at(RollupUse::Max, width),
            vec![(e1, 4.0), (e2 + 1_000, 7.5)],
            "a row with count = 0 gives no point"
        );
        assert_eq!(
            at(RollupUse::Max, 60_000),
            vec![(e1, 4.0), (e2 + 1_000, 7.5)]
        );
        assert_eq!(
            at(RollupUse::Avg, width),
            vec![(e1, 2.0), (e2 + 1_000, 7.5)],
            "sum / count"
        );
        assert_eq!(
            at(RollupUse::Last, width),
            vec![(e1 - 5_000, 4.0), (e2 - 9_000, 6.0), (e2 + 1_000, 7.5)]
        );
    }

    /// **Issue #863: a row's start point is the previous point exactly.**
    /// Two 720 s rows from a series whose counter had reset: `c + inc`
    /// rounds, so `c + inc − inc` lands one unit in the last place below
    /// `c`, which a rate reads as a reset. The start point is the counter
    /// as it was before the row, so no point falls below the one before it.
    #[test]
    fn a_start_point_never_falls_below_the_previous_point() {
        let width = 720_000;
        let (e1, e2) = (BASE + width, BASE + 2 * width);
        let rows = [
            row(
                e1,
                e1 - 5_000,
                553_667.740_000_000_1,
                167.010_000_000_002_04,
                48,
            ),
            row(e2, e2 - 5_000, 553_834.55, 166.809_999_999_997_67, 48),
        ];
        let seq: Vec<Tagged> = rows
            .iter()
            .map(|&row| Tagged::Level { res_ms: width, row })
            .collect();
        let (pts, _) = assemble(RollupUse::Counter, width, &seq, &Vec::new());
        assert_eq!(pts.len(), 4, "a start point and an end point per row");
        for pair in pts.windows(2) {
            assert!(
                pair[1].v >= pair[0].v,
                "a point below the one before it: {:?} after {:?}",
                (pair[1].t_ms, pair[1].v),
                (pair[0].t_ms, pair[0].v)
            );
        }
        assert_eq!(
            pts[2].v.to_bits(),
            pts[1].v.to_bits(),
            "the second row's start point is the first row's end point"
        );
    }

    fn bits(samples: &[Sample]) -> Vec<(i64, u64)> {
        samples.iter().map(|x| (x.t_ms, x.v.to_bits())).collect()
    }

    /// **S3 (issue #18 part B, plan r9 section 3 and r10 section 1): each
    /// level row's flags and an empty `t_last` read as raw would.** A
    /// stale ending rebuilds a stale marker at the bucket's end; a bucket
    /// holding a NaN gives NaN for `sum_` and `avg_`, and an all-NaN bucket
    /// its last NaN, payload and all, for `max_` and `min_`; a row with no
    /// sample that is not a stale marker gives no counter point and still
    /// adds its increase.
    #[test]
    fn s3_flags_and_empty_rows() {
        use pulsus_model::STALE_NAN_BITS;
        let width = 720_000;
        let (e1, e2, e3) = (BASE + width, BASE + 2 * width, BASE + 3 * width);
        let payload = f64::from_bits(9_221_120_237_041_090_562);
        let flagged = |t_end: i64, t_last: i64, last: f64, count: u32, flags: u8| LevelRow {
            sum: if count > 0 { 12.0 } else { 0.0 },
            min: 3.0,
            max: 7.0,
            flags,
            ..row(t_end, t_last, last, 0.0, count)
        };
        let one = |use_: RollupUse, row: LevelRow| {
            let (pts, overlay) = assemble(
                use_,
                width,
                &[Tagged::Level { res_ms: width, row }],
                &Vec::new(),
            );
            assert_eq!(overlay, None);
            bits(&pts)
        };
        let stale = STALE_NAN_BITS;
        // `Last`: the last sample that is not a stale marker, then the
        // marker at the bucket's end.
        assert_eq!(
            one(RollupUse::Last, flagged(e1, e1 - 9_000, 5.0, 1, 1)),
            vec![(e1 - 9_000, 5.0f64.to_bits()), (e1, stale)],
            "a bucket ending stale"
        );
        assert_eq!(
            one(RollupUse::Last, flagged(e1, 0, 0.0, 0, 1)),
            vec![(e1, stale)],
            "a bucket of stale markers only"
        );
        assert_eq!(
            one(RollupUse::Last, flagged(e1, e1 - 9_000, 5.0, 1, 0)),
            vec![(e1 - 9_000, 5.0f64.to_bits())]
        );
        // `Max`, `Min`.
        for (use_, value) in [(RollupUse::Max, 7.0f64), (RollupUse::Min, 3.0)] {
            assert_eq!(
                one(use_, flagged(e1, e1 - 9_000, 7.0, 2, 2)),
                vec![(e1, value.to_bits())],
                "{use_:?}: a bucket holding a NaN beside numbers"
            );
            assert_eq!(
                one(use_, flagged(e1, e1 - 9_000, payload, 0, 2)),
                vec![(e1, payload.to_bits())],
                "{use_:?}: an all-NaN bucket gives its last NaN"
            );
            assert_eq!(
                one(use_, flagged(e1, 0, 0.0, 0, 1)),
                vec![],
                "{use_:?}: stale only"
            );
        }
        // `Sum`, `Avg`.
        for (use_, value) in [(RollupUse::Sum, 12.0f64), (RollupUse::Avg, 6.0)] {
            let nan = one(use_, flagged(e1, e1 - 9_000, 7.0, 2, 2));
            assert_eq!(nan.len(), 1, "{use_:?}");
            assert_eq!(nan[0].0, e1);
            assert!(
                f64::from_bits(nan[0].1).is_nan(),
                "{use_:?}: NaN when the bucket holds a NaN"
            );
            assert_eq!(
                one(use_, flagged(e1, e1 - 9_000, 7.0, 2, 0)),
                vec![(e1, value.to_bits())]
            );
            assert_eq!(
                one(use_, flagged(e1, 0, 0.0, 0, 1)),
                vec![],
                "{use_:?}: stale only"
            );
        }
        // `Counter`: the empty row gives no point and adds its increase.
        let seq = [
            Tagged::Level {
                res_ms: width,
                row: row(e1, e1 - 9_000, 100.0, 0.0, 48),
            },
            Tagged::Level {
                res_ms: width,
                row: LevelRow {
                    flags: 1,
                    ..row(e2, 0, 0.0, 0.0, 0)
                },
            },
            Tagged::Level {
                res_ms: width,
                row: row(e3, e3 - 9_000, 130.0, 30.0, 48),
            },
        ];
        let (pts, _) = assemble(RollupUse::Counter, width, &seq, &Vec::new());
        assert_eq!(
            points(&pts),
            vec![
                (e1 - width + 1, 100.0),
                (e1 - 9_000, 100.0),
                (e3 - width + 1, 100.0),
                (e3 - 9_000, 130.0),
            ]
        );
    }

    /// **U5 (issue #18 part 2c): the replica-delay statement skips an
    /// unreachable replica.**
    #[test]
    fn the_replica_delay_statement_skips_an_unreachable_replica() {
        assert_eq!(
            replica_delay_sql("pulsus_test_cluster", "pulsus"),
            "SELECT hostName() AS host, table, absolute_delay FROM clusterAllReplicas('pulsus_test_cluster', system.replicas) WHERE database = 'pulsus' ORDER BY host, table SETTINGS skip_unavailable_shards = 1, connect_timeout_with_failover_ms = 100, connect_timeout_with_failover_secure_ms = 100"
        );
    }

    /// **B1f, unit half (issue #18 part B): `eligible` refuses every class
    /// plan Q1 keeps on raw**, each otherwise eligible; the plain selector
    /// is the control.
    #[test]
    fn b1f_eligible_refuses_the_unrouted_classes() {
        let plan_params = params(BASE, 12 * MIN, false);
        let sel = |q: &str| selectors(q, &plan_params).remove(0);
        assert!(eligible(&sel("rate(m[1h])")), "the control");
        assert!(!eligible(&sel(r#"rate({job="x"}[1h])"#)), "no metric name");
        // The parser refuses a bare name beside a `__name__` matcher, so
        // the name is the first `__name__="m"` and the matcher beside it
        // is the second.
        for promql in [
            r#"rate({__name__="m",__name__=~"m.*"}[1h])"#,
            r#"rate({__name__="m",__name__!~"x"}[1h])"#,
            r#"rate({__name__="m",__name__!="x"}[1h])"#,
            r#"rate({__name__="m",__name__="m"}[1h])"#,
        ] {
            let selector = sel(promql);
            assert_eq!(
                selector.metric_name.as_deref(),
                Some("m"),
                "{promql}: a concrete name"
            );
            assert_eq!(
                selector.name_matchers.len(),
                1,
                "{promql}: one matcher beside it"
            );
            assert!(!eligible(&selector), "{promql}");
        }
        // T3 (issue #18 follow-up): `eligible` reads the selector alone;
        // that a selector the label cache cannot answer is routed is held
        // where routing is decided, `exec::routed_series`
        // (`a_selector_the_label_cache_cannot_answer_is_routed`), and live
        // by `a_week_reads_two_hour_rows`.
        let stats = selectors("histogram_count(rate(h[5m]))", &plan_params).remove(0);
        assert!(
            stats.histogram_stats,
            "the case is a histogram-stats selector"
        );
        assert!(!eligible(&stats), "histogram_stats");
    }

    /// The range asked, as explain's route note names it.
    #[test]
    fn promql_duration_text_is_the_written_form() {
        assert_eq!(promql_duration_text(135_000), "2m15s");
        assert_eq!(promql_duration_text(75_000), "1m15s");
        assert_eq!(promql_duration_text(3_615_000), "1h15s");
        assert_eq!(promql_duration_text(2_880_001), "48m1ms");
        assert_eq!(promql_duration_text(300_000), "5m");
        assert_eq!(promql_duration_text(8 * DAY), "1w1d");
    }

    /// The `runtimeinfo` form of a level.
    #[test]
    fn duration_text_is_the_largest_whole_unit() {
        assert_eq!(duration_text(86_400_000), "1d");
        assert_eq!(duration_text(7_200_000), "2h");
        assert_eq!(duration_text(720_000), "12m");
        assert_eq!(duration_text(60_000), "1m");
        assert_eq!(duration_text(5_000), "5s");
        assert_eq!(duration_text(300_000), "5m");
    }

    /// **U5 (issue #904 part 5): the labelled tuple is the histogram tuple
    /// and a string.**
    #[test]
    fn the_labelled_tuple_is_the_histogram_tuple_and_a_string() {
        assert_eq!(
            HIST_TUPLE_L,
            format!("{}, String)", &HIST_TUPLE[..HIST_TUPLE.len() - 1])
        );
    }
}

//! Issue #989 step 5.1: each planned statement carries its charge rule, and
//! each row distinction has one classifier (design part 1 §4.4: "Each
//! statement in the plan carries a `ChargeRule`, set by its shape; the
//! executor applies it while draining").
//!
//! A statement's caller builds one [`Meter`] from the statement's rule and
//! the request's [`SampleBudget`]; the one charged drain
//! (`dispatch::drain_charged`) borrows it and asks each row's
//! [`Metered::take`] for its class, which charges where the base charged.

use super::exec::{SampleBudget, StatementGuard, StatementProbe};
use super::grouped_rows::{GroupedCountRow, GroupedRunRow, KeyedAggRow, RangeAggRow};
use super::render::check::{Breach, Rule, UNCHECKED};
use super::rollup::RoutedRow;
use super::sample_rows::{LabelledPairedRow, MultiHistSampleRow, MultiSampleRow, PairedSampleRow};
use crate::logql::error::ReadError;

/// Whether a reply of `series_n` series is accepted at `cap`: read where its
/// histogram count is charged and where it is refused.
pub(super) fn within_cap(series_n: u64, cap: u64) -> bool {
    series_n <= cap
}

/// What a statement's rows are charged by, set where it is planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChargeRule {
    /// Every row, once.
    Every,
    /// A labelled read: its sample rows, never its label or ID-count rows.
    SampleArms,
    /// A routed read: level points and raw samples, never a run, label or
    /// `hist_n` row.
    Routed,
    /// A routed statement read again raw: its raw samples.
    RoutedRaw,
    /// A keyed level statement: its data and sentinel rows, never a key row.
    KeyedValues,
    /// Statement R's runs: one unit a run (issue #989 step P4a).
    MemRuns,
    /// Statement R's range rows: the data rows, and the histogram count once
    /// the series count shows `0 < n <= cap`, the meter's cap (issue #989
    /// step 6.3a: read through `Limits`, as the statement renders it).
    RangeSentinels,
    /// The merged listed read: each delivered copy, by its `CopyCharger`.
    PerCopy,
    /// P4b: a level node's runs, one unit a run; never its built point or
    /// `hist_n` row.
    LevelRuns,
    /// An aggregate's statement written from its stages: one unit a run,
    /// none for a fact (issue #989 step P8a).
    Runs,
}

/// One statement's charging: its rule, the budget, and the rule's state.
/// Built and owned by the statement's caller; the drain borrows it
/// mutably; the caller reads it after the drain.
pub(super) struct Meter<'a> {
    rule: ChargeRule,
    /// Issue #989 step 6.3a: `RangeSentinels`' series cap, read through
    /// `Limits`.
    cap: u64,
    budget: &'a SampleBudget,
    /// `RangeSentinels`: the series count, once its row arrived.
    series_n: Option<u64>,
    /// `RangeSentinels`: the histogram count arrived before the series
    /// count, and is not charged yet.
    hist_waiting: bool,
}

impl<'a> Meter<'a> {
    /// Tests only: a meter with no statement (5.1's dispatch and drain
    /// tests).
    #[cfg(test)]
    pub(super) fn new(rule: ChargeRule, budget: &'a SampleBudget) -> Self {
        Self::with_cap(rule, budget, 0)
    }

    /// Tests only: [`Meter::new`] with `RangeSentinels`' cap.
    #[cfg(test)]
    pub(super) fn with_cap(rule: ChargeRule, budget: &'a SampleBudget, cap: u64) -> Self {
        Meter {
            rule,
            cap,
            budget,
            series_n: None,
            hist_waiting: false,
        }
    }

    /// Issue #989 step 6.3a: the meter of `stmt`, its rule the statement's
    /// own; `RangeSentinels`' cap read through `Limits`. A lookup charges
    /// nothing and has no meter.
    pub(super) fn of(
        stmt: super::render::Statement,
        budget: &'a SampleBudget,
        limits: &super::exec::Limits<'_>,
    ) -> Result<(super::render::Statement, Self), ReadError> {
        let rule = stmt.charge().ok_or(ReadError::Contract(Breach {
            rule: Rule::Send,
            at: 0,
            detail: "a lookup statement metered",
        }))?;
        let meter = Meter {
            rule,
            cap: limits.cache_max_series(),
            budget,
            series_n: None,
            hist_waiting: false,
        };
        Ok((stmt, meter))
    }

    /// Issue #989 step 6.3a: `stmt`'s text, to send with this meter: a
    /// contract breach unless `stmt` was checked when built (step 6.4a)
    /// and its rule is the meter's.
    pub(in crate::metrics) fn sendable(
        &self,
        stmt: super::render::Statement,
    ) -> Result<String, ReadError> {
        if !stmt.checked() {
            Err(ReadError::Contract(UNCHECKED))
        } else if stmt.charge() == Some(self.rule) {
            Ok(stmt.into_sql())
        } else {
            Err(ReadError::Contract(Breach {
                rule: Rule::Send,
                at: 0,
                detail: "a statement sent with a meter of another rule",
            }))
        }
    }

    /// `RangeSentinels`' series cap, judged after the drain.
    pub(super) fn cap(&self) -> u64 {
        self.cap
    }

    /// `RangeSentinels`: the series count its sentinel carried, if it came.
    pub(super) fn series_n(&self) -> Option<u64> {
        self.series_n
    }

    /// `PerCopy` only, checked here once, before the drain. The charger
    /// borrows the budget, not the meter, so the caller holds it while the
    /// drain borrows the meter.
    pub(super) fn copy_charger(&self) -> Result<CopyCharger<'a>, ReadError> {
        match self.rule {
            ChargeRule::PerCopy => Ok(CopyCharger {
                budget: self.budget,
            }),
            rule => Err(not_taken(rule, "a merged read's copies")),
        }
    }

    /// The budget, for a test row type's own `take`.
    #[cfg(test)]
    pub(super) fn budget(&self) -> &'a SampleBudget {
        self.budget
    }

    /// The rule: the statement's own.
    pub(super) fn rule(&self) -> ChargeRule {
        self.rule
    }
}

/// A row type a charged collector reads. `take` is one `match` on the
/// meter's rule; each arm runs that rule's classifier and charges where the
/// base charged. A rule the row type does not take is an error.
pub(super) trait Metered: Sized {
    type Class: Copy;
    fn take(&self, meter: &mut Meter<'_>) -> Result<Self::Class, ReadError>;
}

/// The merged read's per-copy charge, called at each copy's delivery.
pub(super) struct CopyCharger<'a> {
    budget: &'a SampleBudget,
}

impl CopyCharger<'_> {
    #[inline]
    pub(super) fn charge(&self) -> Result<(), ReadError> {
        self.budget.charge_one().map_err(ReadError::QueryTooBroad)
    }
}

/// The in-flight statement probe's token (a test seam): neither `Copy` nor
/// `Clone`, made only by `MetricsEngine::in_flight()`, moved by value into
/// one charged dispatch call and held until its drain ends.
pub(super) struct InFlight<'a>(#[allow(dead_code)] Option<StatementGuard<'a>>);

impl<'a> InFlight<'a> {
    /// Tests only: this statement's guard and the probe it entered, by
    /// address, if a probe is installed.
    #[cfg(test)]
    pub(super) fn guard_and_probe(&self) -> Option<(usize, usize)> {
        self.0
            .as_ref()
            .map(|guard| (std::ptr::from_ref(guard) as usize, guard.probe_addr()))
    }

    /// Enters `probe` when one is installed; `None` in production.
    pub(super) async fn enter(probe: Option<&'a StatementProbe>) -> InFlight<'a> {
        InFlight(match probe {
            Some(p) => Some(p.enter().await),
            None => None,
        })
    }
}

/// A rule a row type does not take.
fn not_taken(rule: ChargeRule, row: &str) -> ReadError {
    ReadError::NamelessSelectorUnresolvable {
        reason: format!("issue #989 step 5.1: the charge rule {rule:?} does not read {row}"),
    }
}

/// A labelled read's or statement R's row, by what it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LabelledClass {
    /// Arm 4: the count of series IDs, in `t`.
    IdCount(i64),
    /// Arm 2: a series' label row.
    Label,
    /// A sample row.
    Sample,
    /// Arm 6: statement R's sentinel.
    Sentinel,
    /// Arm 5: a run.
    Run,
    /// Any other row on statement R's route.
    Unexpected,
}

/// A labelled read's row: arm 4 counts the series IDs, arm 2 is a label
/// row, any other arm a sample.
pub(super) fn labelled_read_class(row: &LabelledPairedRow) -> LabelledClass {
    match row.arm {
        4 => LabelledClass::IdCount(row.t),
        2 => LabelledClass::Label,
        _ => LabelledClass::Sample,
    }
}

/// P4b: a level node's row, by what it is.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum LevelClass {
    /// Arm 5: a run.
    Run,
    /// Arm 0: the built point the scan observed.
    Built(i64),
    /// Arm 4: `hist_n`.
    HistN(i64),
    /// Any other row.
    Unexpected,
}

/// P4b: a level node's row: arm 5 a run, arm 0 the built point (in `agg`),
/// arm 4 `hist_n`.
pub(super) fn level_class(row: &super::grouped_rows::LevelRunRow) -> LevelClass {
    match row.arm {
        5 => LevelClass::Run,
        0 => LevelClass::Built(row.agg as i64),
        4 => LevelClass::HistN(row.hist_n),
        _ => LevelClass::Unexpected,
    }
}

/// Statement R's row: arm 6 is the sentinel, arm 5 a run; anything else
/// does not belong on the route.
pub(super) fn mem_runs_class(row: &LabelledPairedRow) -> LabelledClass {
    match row.arm {
        6 => LabelledClass::Sentinel,
        5 => LabelledClass::Run,
        _ => LabelledClass::Unexpected,
    }
}

impl Metered for LabelledPairedRow {
    type Class = LabelledClass;
    fn take(&self, meter: &mut Meter<'_>) -> Result<LabelledClass, ReadError> {
        match meter.rule {
            ChargeRule::SampleArms => {
                let class = labelled_read_class(self);
                if class == LabelledClass::Sample {
                    meter
                        .budget
                        .charge_one()
                        .map_err(ReadError::QueryTooBroad)?;
                }
                Ok(class)
            }
            ChargeRule::MemRuns => {
                let class = mem_runs_class(self);
                if class == LabelledClass::Run {
                    meter
                        .budget
                        .charge_one()
                        .map_err(ReadError::QueryTooBroad)?;
                }
                Ok(class)
            }
            rule => Err(not_taken(rule, "a labelled row")),
        }
    }
}

impl Metered for super::grouped_rows::RunsRow {
    type Class = ();
    fn take(&self, meter: &mut Meter<'_>) -> Result<(), ReadError> {
        match meter.rule {
            ChargeRule::Runs => {
                if self.sn != 0 {
                    for _ in self.runs() {
                        meter
                            .budget
                            .charge_one()
                            .map_err(ReadError::QueryTooBroad)?;
                    }
                }
                Ok(())
            }
            rule => Err(not_taken(rule, "a row of runs")),
        }
    }
}

impl Metered for super::grouped_rows::LevelRunRow {
    type Class = LevelClass;
    fn take(&self, meter: &mut Meter<'_>) -> Result<LevelClass, ReadError> {
        match meter.rule {
            ChargeRule::LevelRuns => {
                let class = level_class(self);
                if class == LevelClass::Run {
                    meter
                        .budget
                        .charge_one()
                        .map_err(ReadError::QueryTooBroad)?;
                }
                Ok(class)
            }
            rule => Err(not_taken(rule, "a level run row")),
        }
    }
}

impl Metered for RoutedRow {
    type Class = ();
    fn take(&self, meter: &mut Meter<'_>) -> Result<(), ReadError> {
        use super::rollup::{routed_is_level, routed_is_raw_float, routed_is_raw_hist};
        let raw = routed_is_raw_hist(self) || routed_is_raw_float(self);
        let charged = match meter.rule {
            // Issue #836: a run row (ID 0) is not charged.
            ChargeRule::Routed => {
                routed_is_level(self) || (raw && self.fingerprint != super::exec::RUN_ROW_ID)
            }
            ChargeRule::RoutedRaw => raw,
            rule => return Err(not_taken(rule, "a routed row")),
        };
        if charged {
            meter
                .budget
                .charge_one()
                .map_err(ReadError::QueryTooBroad)?;
        }
        Ok(())
    }
}

impl Metered for KeyedAggRow {
    type Class = super::grouped::KeyedClass;
    fn take(&self, meter: &mut Meter<'_>) -> Result<super::grouped::KeyedClass, ReadError> {
        match meter.rule {
            // A key row, as a label row, is not charged; nor is the
            // carrier (P3-cut).
            ChargeRule::KeyedValues => {
                use super::grouped::KeyedClass;
                let class = super::grouped::keyed_class(self);
                if !matches!(
                    class,
                    KeyedClass::Key | KeyedClass::Plain(super::grouped::RangeClass::Built(_))
                ) {
                    meter
                        .budget
                        .charge_one()
                        .map_err(ReadError::QueryTooBroad)?;
                }
                Ok(class)
            }
            rule => Err(not_taken(rule, "a keyed row")),
        }
    }
}

impl Metered for RangeAggRow {
    type Class = super::grouped::RangeClass;
    fn take(&self, meter: &mut Meter<'_>) -> Result<super::grouped::RangeClass, ReadError> {
        use super::grouped::{RangeClass, range_class};
        match meter.rule {
            // Every row but the carrier (P3-cut), which no evaluator reads.
            ChargeRule::Every => {
                let class = range_class(self);
                if !matches!(class, RangeClass::Built(_)) {
                    meter
                        .budget
                        .charge_one()
                        .map_err(ReadError::QueryTooBroad)?;
                }
                Ok(class)
            }
            // Statement R's range rows: each data row once; the histogram
            // count once both sentinels are in, and only when
            // `0 < series_n <= cap`; the series count never.
            ChargeRule::RangeSentinels => {
                let class = range_class(self);
                let cap = meter.cap;
                let in_cap = |n: Option<u64>| n.is_some_and(|n| n > 0 && within_cap(n, cap));
                match class {
                    RangeClass::SeriesSentinel(series) => {
                        meter.series_n = Some(series);
                        if std::mem::take(&mut meter.hist_waiting) && in_cap(meter.series_n) {
                            meter
                                .budget
                                .charge_one()
                                .map_err(ReadError::QueryTooBroad)?;
                        }
                    }
                    RangeClass::HistSentinel => {
                        if meter.series_n.is_some() {
                            if in_cap(meter.series_n) {
                                meter
                                    .budget
                                    .charge_one()
                                    .map_err(ReadError::QueryTooBroad)?;
                            }
                        } else {
                            meter.hist_waiting = true;
                        }
                    }
                    RangeClass::Built(_) => {}
                    _ => meter
                        .budget
                        .charge_one()
                        .map_err(ReadError::QueryTooBroad)?,
                }
                Ok(class)
            }
            rule => Err(not_taken(rule, "a range row")),
        }
    }
}

impl Metered for PairedSampleRow {
    type Class = ();
    fn take(&self, meter: &mut Meter<'_>) -> Result<(), ReadError> {
        match meter.rule {
            ChargeRule::Every => meter.budget.charge_one().map_err(ReadError::QueryTooBroad),
            // Each copy is charged at its delivery, by its `CopyCharger`.
            ChargeRule::PerCopy => Ok(()),
            rule => Err(not_taken(rule, "a paired row")),
        }
    }
}

/// Rows with no arm: `Every` charges each once.
macro_rules! every_row {
    ($($row:ty),*) => {$(
        impl Metered for $row {
            type Class = ();
            fn take(&self, meter: &mut Meter<'_>) -> Result<(), ReadError> {
                match meter.rule {
                    ChargeRule::Every => meter.budget.charge_one().map_err(ReadError::QueryTooBroad),
                    rule => Err(not_taken(rule, stringify!($row))),
                }
            }
        }
    )*};
}
every_row!(
    MultiSampleRow,
    MultiHistSampleRow,
    GroupedRunRow,
    GroupedCountRow
);

/// Issue #989 step 5.1, tests only: the rows each charged drain takes,
/// counted for the statement probe its statement entered.
///
/// A drain registers its budget against its statement's probe token
/// ([`InFlight`]); the token's guard releases the registration when it
/// drops, whether the drain returned or was cancelled (review r2, finding
/// 2). A probe's count lives as long as the probe (finding 1). Nothing here
/// adds state to a drain: the guard is already held across its awaits.
#[cfg(test)]
pub(super) mod taken {
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// Budget address → the probe its statements entered, and how many of
    /// them are registered.
    static PROBE_OF: Mutex<Option<HashMap<usize, (usize, usize)>>> = Mutex::new(None);
    /// A statement guard's address → the budget it registered.
    static BUDGET_OF: Mutex<Option<HashMap<usize, usize>>> = Mutex::new(None);
    /// Probe address → rows taken.
    static ROWS: Mutex<Option<HashMap<usize, usize>>> = Mutex::new(None);

    pub(in super::super) fn register(budget: usize, probe: usize) {
        let mut table = PROBE_OF.lock().expect("the probe table");
        let entry = table
            .get_or_insert_with(HashMap::new)
            .entry(budget)
            .or_insert((probe, 0));
        *entry = (probe, entry.1 + 1);
    }

    pub(in super::super) fn unregister(budget: usize) {
        let mut table = PROBE_OF.lock().expect("the probe table");
        if let Some(map) = table.as_mut()
            && let Some(entry) = map.get_mut(&budget)
        {
            entry.1 -= 1;
            if entry.1 == 0 {
                map.remove(&budget);
            }
        }
    }

    /// The drain at `budget` counts for the probe `in_flight` entered, until
    /// `in_flight`'s guard drops. `in_flight` must not move afterwards.
    pub(in super::super) fn register_drain(in_flight: &super::InFlight<'_>, budget: usize) {
        if let Some((guard, probe)) = in_flight.guard_and_probe() {
            register(budget, probe);
            BUDGET_OF
                .lock()
                .expect("the guard table")
                .get_or_insert_with(HashMap::new)
                .insert(guard, budget);
        }
    }

    /// The statement guard at `guard` is dropping: its drain's registration
    /// ends.
    pub(in super::super) fn release(guard: usize) {
        let budget = BUDGET_OF
            .lock()
            .expect("the guard table")
            .as_mut()
            .and_then(|map| map.remove(&guard));
        if let Some(budget) = budget {
            unregister(budget);
        }
    }

    /// Whether a drain at `budget` is registered.
    pub(in super::super) fn is_registered(budget: usize) -> bool {
        PROBE_OF
            .lock()
            .expect("the probe table")
            .as_ref()
            .is_some_and(|map| map.contains_key(&budget))
    }

    pub(in super::super) fn row(budget: usize) {
        let probe = PROBE_OF
            .lock()
            .expect("the probe table")
            .as_ref()
            .and_then(|map| map.get(&budget).map(|(probe, _)| *probe));
        if let Some(probe) = probe {
            *ROWS
                .lock()
                .expect("the row table")
                .get_or_insert_with(HashMap::new)
                .entry(probe)
                .or_default() += 1;
        }
    }

    pub(in super::super) fn of(probe: usize) -> usize {
        ROWS.lock()
            .expect("the row table")
            .as_ref()
            .and_then(|map| map.get(&probe).copied())
            .unwrap_or(0)
    }

    /// The probe at `probe` is made or gone: its count starts again at 0.
    pub(in super::super) fn forget(probe: usize) {
        if let Some(map) = ROWS.lock().expect("the row table").as_mut() {
            map.remove(&probe);
        }
    }
}

#[cfg(test)]
mod tests {
    use pulsus_model::Fingerprint;

    use super::super::exec::SampleBudget;
    use super::super::grouped::{KeyedClass, RangeClass, RangeRows, keyed_class, range_class};
    use super::super::grouped_rows::{KeyedAggRow, RangeAggRow};
    use super::super::rollup::{
        HistTuple, LabelledHistTuple, RoutedRow, routed_is_hist_n, routed_is_labels,
        routed_is_level, routed_is_raw_float, routed_is_raw_hist, routed_is_run,
    };
    use super::super::sample_rows::{LabelledPairedRow, PairedSampleRow};
    use super::*;

    /// **T-P8a-2: a statement written from stages is charged one unit a run,
    /// and none for its facts.** A run ends at a missing step and where the
    /// value's bits change.
    #[test]
    fn t_p8a_2_a_run_is_one_unit_and_a_fact_none() {
        use super::super::grouped_rows::RunsRow;
        let nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let points = vec![
            (0, 0.),
            (1, 0.),
            (2, -0.),
            (3, nan),
            (4, nan),
            (6, nan),
            (7, 5.),
        ];
        let row = RunsRow { sn: 1, points };
        let runs: Vec<(u32, u32, u64)> = row
            .runs()
            .map(|run| (run.start, run.end, run.value.to_bits()))
            .collect();
        let bits = f64::to_bits;
        let want = [
            (0, 1, 0),
            (2, 2, bits(-0.)),
            (3, 4, bits(nan)),
            (6, 6, bits(nan)),
            (7, 7, bits(5.)),
        ];
        assert_eq!(runs, want);
        for (sn, units) in [(1, 5), (0, 0)] {
            let budget = SampleBudget::new(5);
            let points = row.points.clone();
            let mut meter = Meter::new(ChargeRule::Runs, &budget);
            RunsRow { sn, points }
                .take(&mut meter)
                .expect("within the limit");
            assert_eq!(budget.used(), units, "number {sn}");
        }
        let budget = SampleBudget::new(4);
        assert!(
            row.take(&mut Meter::new(ChargeRule::Runs, &budget))
                .is_err()
        );
    }

    fn hist() -> HistTuple {
        HistTuple {
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count: 0,
            sum: 0.0,
            pos_span_offsets: Vec::new(),
            pos_span_lengths: Vec::new(),
            pos_bucket_deltas: Vec::new(),
            neg_span_offsets: Vec::new(),
            neg_span_lengths: Vec::new(),
            neg_bucket_deltas: Vec::new(),
            custom_values: Vec::new(),
            counter_reset_hint: 0,
        }
    }

    fn labelled(arm: u8, at_ms: i64, value: f64, labels: Option<&str>) -> LabelledPairedRow {
        LabelledPairedRow {
            arm,
            fingerprint: Fingerprint::from_raw(5),
            t: at_ms,
            v: value,
            h: labels
                .map(|l| LabelledHistTuple {
                    hist: hist(),
                    labels: l.to_string(),
                })
                .into_iter()
                .collect(),
        }
    }

    fn routed(arm: u8, fp: u128) -> RoutedRow {
        RoutedRow {
            arm,
            fingerprint: Fingerprint::from_raw(fp),
            time_or_count: 0,
            t_last: 0,
            last: 0.0,
            min: 0.0,
            max: 0.0,
            sum: 0.0,
            count: 0,
            inc: 0.0,
            flags: 0,
            hists: Vec::new(),
            labels: String::new(),
            shard: 0,
        }
    }

    fn keyed(arm: u8) -> KeyedAggRow {
        KeyedAggRow {
            arm,
            gx: 0,
            gid: if arm == 1 {
                vec![(String::new(), "hist_n".to_string())]
            } else {
                vec![("job".to_string(), "x".to_string())]
            },
            gi: 0,
            agg: Some(1.0),
        }
    }

    fn range(key: Option<&str>, agg: f64) -> RangeAggRow {
        RangeAggRow {
            gid: match key {
                Some(k) => vec![(String::new(), k.to_string())],
                None => vec![("job".to_string(), "x".to_string())],
            },
            gi: 0,
            agg: Some(agg),
        }
    }

    /// Each row's class under `rule`, and the budget's units after each.
    fn takes<R: Metered>(rule: ChargeRule, rows: &[R]) -> Vec<(R::Class, u64)> {
        let budget = SampleBudget::new(100);
        // `RangeSentinels`' cap is the meter's (issue #989 step 6.3a).
        let mut meter = Meter::with_cap(rule, &budget, 5);
        rows.iter()
            .map(|r| {
                let before = budget.used();
                let class = r.take(&mut meter).expect("the rule reads the row");
                (class, budget.used() - before)
            })
            .collect()
    }

    /// **T5-2**: each distinction is tested in its one classifier, each
    /// charge made in its one place, and each rule set where its statement
    /// is planned.
    #[test]
    fn t5_2_each_decision_has_one_owner() {
        use super::super::series::tests::{block, count, find, metrics_product};
        let files = metrics_product();
        let file =
            |name: &str| -> &Vec<String> { &files.iter().find(|(n, _)| n == name).expect(name).1 };
        // The line ranges of the blocks starting where `starts` holds.
        let blocks = |lines: &Vec<String>, starts: &dyn Fn(&str) -> bool| -> Vec<(usize, usize)> {
            (0..lines.len())
                .filter(|&i| starts(lines[i].trim()))
                .map(|i| (i, i + block(lines, i).len()))
                .collect()
        };
        let fn_named = |names: &'static [&'static str]| {
            move |line: &str| {
                let line = line
                    .trim_start_matches("pub(crate) ")
                    .trim_start_matches("pub(super) ")
                    .trim_start_matches("pub ")
                    .trim_start_matches("async ");
                names.iter().any(|n| {
                    line.starts_with(&format!("fn {n}(")) || line.starts_with(&format!("fn {n}<"))
                })
            }
        };
        let within =
            |spans: &[(usize, usize)], i: usize| spans.iter().any(|&(a, b)| i >= a && i < b);
        let mut failures = Vec::new();
        // (a) the arm and sentinel tests, in the classifiers only.
        const CLASSIFIERS: &[&str] = &[
            "labelled_read_class",
            "mem_runs_class",
            "routed_is_level",
            "routed_is_run",
            "routed_is_raw_hist",
            "routed_is_labels",
            "routed_is_raw_float",
            "routed_is_hist_n",
            "level_class",
            "keyed_class",
            "range_class",
            // P3-cut: the one reading of a key, under both classifiers.
            "class_of_key",
            "paired_is_hist",
        ];
        let tests = [
            ".arm ==",
            "match row.arm",
            "matches!(r.arm",
            "is_series_sentinel(",
            "is_histogram_sentinel(",
            "is_hist_n_sentinel(",
            "is_match_sentinel(",
            // P3-cut: the carrier is classified once, here.
            "is_built_sentinel(",
        ];
        for (name, lines) in &files {
            let owners = blocks(lines, &fn_named(CLASSIFIERS));
            for (i, line) in lines.iter().enumerate() {
                let code = line.trim();
                if code.starts_with("pub fn is_") || code.starts_with("fn is_") {
                    continue;
                }
                if tests.iter().any(|tok| code.contains(tok)) && !within(&owners, i) {
                    failures.push(format!("(a) {name}: `{code}` outside the classifiers"));
                }
            }
        }
        // (b) the budget is charged only by `take`, the copy charger and the
        // budget itself.
        for (name, lines) in &files {
            let owners = blocks(lines, &|line: &str| {
                line.starts_with("impl Metered for")
                    || line.starts_with("macro_rules! every_row")
                    || line.starts_with("impl CopyCharger")
                    || line.starts_with("impl SampleBudget")
            });
            for (i, line) in lines.iter().enumerate() {
                let code = line.trim();
                if code.contains("charge_one(") && !within(&owners, i) {
                    failures.push(format!("(b) {name}: `{code}`"));
                }
            }
        }
        // (c) the charged dispatch entries and the probe, each in its one
        // engine function.
        let exec = file("exec.rs");
        for (call, owner) in [
            ("self.dispatch.fetch_each_charged(", "fetch_each_charged"),
            // Step 9c: a read whose rows are collected goes through it.
            ("Vec::new();self.fetch_each_charged(", "fetch_charged"),
        ] {
            let owners = blocks(exec, &|l: &str| {
                l.starts_with(&format!("fn {owner}<"))
                    || l.starts_with(&format!("async fn {owner}<"))
            });
            // Counted over the text with its whitespace removed, so a call
            // rustfmt breaks across lines is still one call.
            let joined = |lines: &[String]| -> String {
                lines
                    .iter()
                    .flat_map(|l| l.chars().filter(|c| !c.is_whitespace()))
                    .collect()
            };
            let total = joined(exec).matches(call).count();
            let inside: usize = owners
                .iter()
                .map(|&(a, b)| joined(&exec[a..b]).matches(call).count())
                .sum();
            if total != 1 || inside != 1 {
                failures.push(format!(
                    "(c) `{call}` {total} times, {inside} in `fn {owner}`; want once, there"
                ));
            }
        }
        let probe_owners = blocks(
            exec,
            &fn_named(&["fetch_each_charged", "with_statement_probe"]),
        );
        let probes: Vec<usize> = (0..exec.len())
            .filter(|&i| exec[i].contains("self.statement_probe") && !within(&probe_owners, i))
            .collect();
        if !probes.is_empty() {
            failures.push(format!(
                "(c) `self.statement_probe` outside the charged entry at {probes:?}"
            ));
        }
        // Step 9c: it is entered in one place, where the stream is drained.
        let entered: Vec<(&str, usize)> = files
            .iter()
            .map(|(name, lines)| (name.as_str(), count(lines, "InFlight::enter(")))
            .filter(|(_, n)| *n != 0)
            .collect();
        if entered != [("dispatch.rs", 1)] {
            failures.push(format!("(c) `InFlight::enter(` in {entered:?}"));
        }
        // (d) no closure-era state.
        for token in ["mem_cap", "fetch_rows_charging"] {
            for (name, lines) in &files {
                if count(lines, token) != 0 {
                    failures.push(format!("(d) {name}: `{token}` {}", count(lines, token)));
                }
            }
        }
        match find(exec, 0, |l| l.starts_with("async fn run_push<")) {
            Some(at) if count(block(exec, at), "RowFormat::") != 0 => {
                failures.push("(d) `run_push` chooses by `RowFormat::`".to_string());
            }
            Some(_) => {}
            None => failures.push("(d) no `run_push`".to_string()),
        }
        // (e) no units callback; the drain takes each row's class.
        for (name, lines) in &files {
            if count(lines, "charge_units") != 0 {
                failures.push(format!("(e) {name}: `charge_units`"));
            }
        }
        let dispatch = file("dispatch.rs");
        let drain = find(dispatch, 0, |l| {
            l.starts_with("pub(crate) async fn drain_charged<")
        })
        .map(|at| count(block(dispatch, at), ".take("));
        if drain != Some(1) {
            failures.push(format!(
                "(e) `drain_charged` calls `.take(` {drain:?} times, want 1"
            ));
        }
        // (f) issue #989 step 6.3a: a rule is bound only by `render`'s
        // constructors, with the statement's text (T63a-2 asserts each
        // constructor's rule). Everywhere else a line that names a rule
        // names it as a pattern, before its arm's `=>`, with no statement
        // between, so a nested `match`'s later arrow does not count.
        let pattern = |rest: &str| {
            rest.find("=>").is_some_and(|arrow| {
                let head = &rest[..arrow];
                !head.contains(';')
                    && !head.contains("match ")
                    && !head.contains("let ")
                    && !head.replace("==", "").contains('=')
            })
        };
        for (name, lines) in &files {
            if name == "charge.rs" || name == "render/mod.rs" {
                continue;
            }
            for line in lines {
                if line
                    .match_indices("ChargeRule::")
                    .any(|(at, _)| !pattern(&line[at..]))
                {
                    failures.push(format!("(f) {name} builds a rule: `{}`", line.trim()));
                }
            }
        }
        // (g) the paired split's one predicate, called by `split_paired`.
        let split = blocks(exec, &fn_named(&["split_paired"]));
        let calls: Vec<usize> = (0..exec.len())
            .filter(|&i| {
                exec[i].contains("paired_is_hist(") && !exec[i].contains("fn paired_is_hist(")
            })
            .collect();
        if calls.is_empty() || !calls.iter().all(|&i| within(&split, i)) {
            failures.push(format!(
                "(g) `paired_is_hist(` at {calls:?}, want in `split_paired`"
            ));
        }
        // (h) the copy charger, made once in the merged read before its
        // drain.
        let merged = find(exec, 0, |l| l.contains("fn read_listed_together("));
        let ok = merged.is_some_and(|at| {
            let body = block(exec, at);
            let made = body.iter().position(|l| l.contains("copy_charger("));
            let drained = body.iter().position(|l| l.contains("fetch_each_charged"));
            count(body, "copy_charger(") == 1 && made.zip(drained).is_some_and(|(m, d)| m < d)
        });
        if !ok || count(exec, "copy_charger(") != 1 {
            failures.push(
                "(h) `copy_charger(` is not made once, before the merged read's drain".to_string(),
            );
        }
        assert!(failures.is_empty(), "T5-2:\n{}", failures.join("\n"));
    }

    /// Review r2, finding 1: a probe's row count lives exactly as long as
    /// the probe, so a probe made later at the same address starts at 0.
    #[test]
    fn the_drained_count_lives_with_its_probe() {
        use super::super::exec::StatementProbe;
        let probe = StatementProbe::new();
        let addr = std::sync::Arc::as_ptr(&probe) as usize;
        let budget = addr ^ 0x5a5a;
        taken::register(budget, addr);
        taken::row(budget);
        taken::unregister(budget);
        assert_eq!(probe.drained(), 1);
        drop(probe);
        assert_eq!(taken::of(addr), 0, "the count went with its probe");
        let later = StatementProbe::new();
        assert_eq!(later.drained(), 0, "a new probe counts from 0");
    }

    /// Review r2, finding 2: a drain dropped while it waits, as a cancelled
    /// request drops it, releases its registration with its statement's
    /// probe token, so a later row at the same budget counts for no probe.
    #[tokio::test]
    async fn a_cancelled_drain_releases_its_registration() {
        use super::super::exec::StatementProbe;
        use std::future::Future;
        let probe = StatementProbe::new();
        let budget = (std::sync::Arc::as_ptr(&probe) as usize) ^ 0xa5a5;
        let held = std::sync::Arc::clone(&probe);
        let mut drain = Box::pin(async move {
            // Two statements enter, so neither waits for a second.
            let (in_flight, other) =
                tokio::join!(InFlight::enter(Some(&held)), InFlight::enter(Some(&held)));
            drop(other);
            taken::register_drain(&in_flight, budget);
            std::future::pending::<()>().await;
            drop(in_flight);
        });
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        // The first entrant sees the second on its next poll.
        for _ in 0..4 {
            assert!(drain.as_mut().poll(&mut cx).is_pending());
        }
        assert!(taken::is_registered(budget), "registered while it waits");
        drop(drain);
        assert!(!taken::is_registered(budget), "released when dropped");
        taken::row(budget);
        assert_eq!(probe.drained(), 0, "a later row counts for no probe");
    }

    /// Review r3: two drains on one budget. When one exits, the other's next
    /// row still counts; the entry goes when the last exits.
    #[tokio::test]
    async fn two_drains_on_one_budget_count_until_the_last_exits() {
        use super::super::exec::StatementProbe;
        let probe = StatementProbe::new();
        let budget = (std::sync::Arc::as_ptr(&probe) as usize) ^ 0x3c3c;
        let (first, second) =
            tokio::join!(InFlight::enter(Some(&probe)), InFlight::enter(Some(&probe)));
        // Each drain's token is dropped in place, by `= None`, as a drain's
        // token drops with its future.
        let mut first = Some(first);
        let mut second = Some(second);
        taken::register_drain(first.as_ref().expect("the first drain"), budget);
        taken::register_drain(second.as_ref().expect("the second drain"), budget);
        first = None;
        assert!(first.is_none());
        assert!(taken::is_registered(budget), "the survivor's entry stays");
        taken::row(budget);
        assert_eq!(probe.drained(), 1, "the survivor's next row counts");
        second = None;
        assert!(second.is_none());
        assert!(!taken::is_registered(budget), "gone after the last drain");
    }

    /// **T5-1**: each rule's classes and charges, row by row, as the base
    /// charged them.
    #[test]
    fn t5_1_each_rule_charges_where_the_base_charged() {
        use LabelledClass::*;
        // A labelled read: arms 0 to 4.
        let rows: Vec<LabelledPairedRow> = (0..5)
            .map(|arm| labelled(arm, 9, 1.0, (arm == 2).then_some("{}")))
            .collect();
        assert_eq!(
            takes(ChargeRule::SampleArms, &rows),
            vec![
                (Sample, 1),
                (Sample, 1),
                (Label, 0),
                (Sample, 1),
                (IdCount(9), 0)
            ]
        );
        // Statement R's runs (T-P4a-6): one unit a run, whatever its
        // index or marker.
        let rows = vec![
            labelled(6, 3, 2.0, Some("[]")),
            labelled(5, 10 << 32, 7.0, Some("")),
            labelled(5, 1 << 32, 1.0, Some("raw")),
            labelled(5, 1 << 32, 1.0, Some("")),
        ];
        assert_eq!(
            takes(ChargeRule::MemRuns, &rows),
            vec![(Sentinel, 0), (Run, 1), (Run, 1), (Run, 1)]
        );
        // The routed read, and the read again raw by `Again::charge()`.
        let rows = vec![
            routed(0, 5),
            routed(0, 0),
            routed(1, 5),
            routed(2, 5),
            routed(3, 5),
            routed(3, 0),
            routed(4, 5),
        ];
        let units = |rule, rows: &[RoutedRow]| -> Vec<u64> {
            takes(rule, rows).into_iter().map(|(_, n)| n).collect()
        };
        assert_eq!(units(ChargeRule::Routed, &rows), vec![1, 0, 1, 0, 1, 0, 0]);
        // Issue #989 step 6.3a: `render::routed_again` binds the read
        // again's rule (T63a-2).
        let again = ChargeRule::RoutedRaw;
        let raw = vec![routed(1, 5), routed(2, 5), routed(3, 5), routed(3, 0)];
        assert_eq!(units(again, &raw), vec![1, 0, 1, 1]);
        // Each routed predicate over arm 0 (level, run), 1, 2, 3 and 4.
        let six = [
            routed(0, 5),
            routed(0, 0),
            routed(1, 5),
            routed(2, 5),
            routed(3, 5),
            routed(4, 5),
        ];
        let on = |p: fn(&RoutedRow) -> bool| six.iter().map(p).collect::<Vec<_>>();
        let only = |k: usize| (0..6).map(|i| i == k).collect::<Vec<_>>();
        assert_eq!(on(routed_is_level), only(0));
        assert_eq!(on(routed_is_run), only(1));
        assert_eq!(on(routed_is_raw_hist), only(2));
        assert_eq!(on(routed_is_labels), only(3));
        assert_eq!(on(routed_is_raw_float), only(4));
        assert_eq!(on(routed_is_hist_n), only(5));
        // A keyed level statement.
        let rows = vec![keyed(0), keyed(1), keyed(2)];
        assert_eq!(
            rows.iter().map(keyed_class).collect::<Vec<_>>(),
            vec![
                KeyedClass::Cell,
                KeyedClass::Plain(RangeClass::HistNSentinel),
                KeyedClass::Key
            ]
        );
        assert_eq!(
            takes(ChargeRule::KeyedValues, &rows),
            vec![
                (KeyedClass::Cell, 1),
                (KeyedClass::Plain(RangeClass::HistNSentinel), 1),
                (KeyedClass::Key, 0)
            ]
        );
        // Range rows: the four sentinels and a value, each charged under
        // `Every`, then stored by class.
        let rows = vec![
            range(Some(""), 2.0),
            range(Some("hist_n"), 4.0),
            range(Some("series"), 3.0),
            range(Some("match"), 1.0),
            range(None, 5.0),
        ];
        let classes = vec![
            RangeClass::HistSentinel,
            RangeClass::HistNSentinel,
            RangeClass::SeriesSentinel(3),
            RangeClass::MatchSentinel,
            RangeClass::Value,
        ];
        assert_eq!(rows.iter().map(range_class).collect::<Vec<_>>(), classes);
        assert_eq!(
            takes(ChargeRule::Every, &rows),
            classes.iter().map(|c| (*c, 1)).collect::<Vec<_>>()
        );
        let mut stored = RangeRows::default();
        for (row, class) in rows.into_iter().zip(classes) {
            stored.push_plain_as(row, class);
        }
        assert_eq!(
            (stored.histograms(), stored.hist_n(), stored.matched()),
            (2.0, 4.0, true)
        );
        // Statement R's range sentinels, in each order, under a cap of 5.
        let sentinels = ChargeRule::RangeSentinels;
        let units = |rows: Vec<RangeAggRow>| -> Vec<u64> {
            takes(sentinels, &rows)
                .into_iter()
                .map(|(_, n)| n)
                .collect()
        };
        assert_eq!(
            units(vec![range(Some(""), 2.0), range(Some("series"), 3.0)]),
            [0, 1]
        );
        assert_eq!(
            units(vec![range(Some("series"), 3.0), range(Some(""), 2.0)]),
            [0, 1]
        );
        assert_eq!(
            units(vec![range(Some(""), 2.0), range(Some("series"), 6.0)]),
            [0, 0]
        );
        assert_eq!(
            units(vec![range(Some("series"), 0.0), range(Some(""), 2.0)]),
            [0, 0]
        );
        assert_eq!(units(vec![range(None, 5.0)]), [1]);
        // T-Pcut-7: a level statement's carrier row is never charged, under
        // either rule a level statement's rows are read by; its data rows
        // are, as before.
        let carried = vec![
            range(None, 5.0),
            range(Some("built"), 9.0e6),
            range(None, 6.0),
        ];
        assert_eq!(
            takes(ChargeRule::Every, &carried)
                .into_iter()
                .map(|(_, n)| n)
                .collect::<Vec<_>>(),
            [1, 0, 1],
            "T-Pcut-7: the carrier is uncharged under Every"
        );
        let mut keyed_carrier = keyed(1);
        keyed_carrier.gid = vec![(String::new(), "built".to_string())];
        assert_eq!(
            takes(
                ChargeRule::KeyedValues,
                &[keyed(0), keyed_carrier, keyed(0)]
            )
            .into_iter()
            .map(|(_, n)| n)
            .collect::<Vec<_>>(),
            [1, 0, 1],
            "T-Pcut-7: the keyed carrier is uncharged"
        );
        // The merged read: nothing in the drain; each copy by its charger.
        let paired = PairedSampleRow {
            arm: 3,
            fingerprint: Fingerprint::from_raw(5),
            t: 0,
            v: 0.0,
            h: Vec::new(),
        };
        assert_eq!(takes(ChargeRule::PerCopy, &[paired]), vec![((), 0)]);
        let budget = SampleBudget::new(2);
        let charger = Meter::new(ChargeRule::PerCopy, &budget)
            .copy_charger()
            .expect("a per-copy meter makes a charger");
        assert!(charger.charge().is_ok() && charger.charge().is_ok());
        assert!(matches!(
            charger.charge(),
            Err(ReadError::QueryTooBroad(
                crate::logql::error::TooBroadReason::MetricSamples { cap: 2 }
            ))
        ));
        assert!(
            Meter::new(ChargeRule::Every, &budget)
                .copy_charger()
                .is_err()
        );
        // A rule the row type does not read.
        let budget = SampleBudget::new(2);
        assert!(
            keyed(0)
                .take(&mut Meter::new(ChargeRule::Routed, &budget))
                .is_err()
        );
    }
}

//! `compare(<range>, <selection>)` (issue #873): the labels that set the
//! chosen lines apart from the others.
//!
//! One statement reads the lines, gives each its labels, counts every label
//! value on both sides and keeps the values that differ most
//! ([`crate::compare`]). [`ComparePlan::statement`] writes it and
//! [`CompareFold`] turns its rows into the answer. What a line is, which
//! lines are read and what a filter means are decided where every other log
//! query decides them. A parser among the input's stages takes the fields out
//! of the line in the database too ([`super::pipeline::parser_sql`]).

use pulsus_logql::{
    CompareExpr, CompareSelection, LineFilter, MetricExpr, ParserStage, RangeAggOp, Stage,
};
use pulsus_model::Tenant;

use super::error::ReadError;
use super::exec::{MatrixSeries, QueryResult, VectorSample};
use super::params::{PlanCtx, QueryParams};
use super::pipeline::CompiledPipeline;
use super::pipeline::stage_sql::{RowStep, chosen_by, steps_of};
use super::plan::{
    MetricPlan, RouteChoice, RoutingDecision, is_pushable_line_filter, metric_plan, stage_name,
};
use super::predicate::{CheckedFragment, line_filter, sliding_cover};
use super::rows::CompareRow;
use super::sql::{LOGFMT_PAIRS_SETTING, UNWRAP_PARSER_SETTING};
use super::window::ensure_grid_resolution;
use crate::compare::{META_TYPE, SIDES, gap, ranked};
use crate::metrics::TenantSql;
use crate::querytext::ensure_len_fits;

/// One `compare(…)`, planned.
#[derive(Debug, Clone, PartialEq)]
pub struct ComparePlan {
    /// Which lines are read: the window, the streams and the tables.
    pub(in crate::logql) scan: Box<MetricPlan>,
    /// The input's label stages, and the numbers the selection reads.
    steps: Vec<RowStep>,
    /// Whether a line is chosen, over the rows the steps give.
    chosen: String,
    /// The selection, when it is by the line.
    by_text: Option<CheckedFragment>,
    /// The input's line filters.
    line: Vec<CheckedFragment>,
    /// The first and the last step that hold a line. `None` when the window
    /// has no step, and nothing is read.
    cover: Option<(String, String)>,
    /// Whether the stages read the line itself and the labels it began with.
    parses: bool,
    /// What the statement is sent with, `name = value` each.
    settings: Vec<&'static str>,
}

/// Why `compare` cannot take these stages, by the first of them it cannot.
/// The fields of a line are read once, by one parser.
fn refusal_of(stages: &[Stage]) -> Option<String> {
    let parser = stages
        .iter()
        .position(|stage| matches!(stage, Stage::Parser(_)));
    stages
        .iter()
        .enumerate()
        .find_map(|(at, stage)| match stage {
            Stage::LineFilter(_) | Stage::LabelFilter(_) | Stage::Drop(_) | Stage::Keep(_) => None,
            Stage::Parser(fields) if Some(at) == parser => {
                let name = json_name_asked_twice(fields)?;
                Some(format!(
                    "needs one field for each name: \"{name}\" is asked for twice"
                ))
            }
            Stage::Parser(_)
            | Stage::LineFormat(_)
            | Stage::LabelFormat(_)
            | Stage::Unwrap(_)
            | Stage::Unpack
            | Stage::Decolorize => Some(format!(
                "reads a line as it is stored: \"{}\" cannot be used in it",
                stage_name(stage)
            )),
        })
}

/// The first name a `| json` gives to two fields: which of them counts would
/// depend on their order in the line.
fn json_name_asked_twice(parser: &ParserStage) -> Option<&str> {
    let ParserStage::Json { extractions } = parser else {
        return None;
    };
    extractions
        .iter()
        .enumerate()
        .find(|(at, asked)| {
            extractions[..*at]
                .iter()
                .any(|before| before.label == asked.label)
        })
        .map(|(_, asked)| asked.label.as_str())
}

/// The refusal of a field asked for by name that is a list or an object on a
/// line. Only the database sees it: its statement stops with a `throwIf`,
/// and nothing else in it does.
pub(in crate::logql) fn not_a_single_value() -> ReadError {
    ReadError::PipelineInvalid {
        reason: "compare() compares single values, and a field asked for by name holds a list \
                 or an object. Ask for a value inside it, or write \"| json\" without names"
            .to_string(),
    }
}

/// Plans one `compare(…)`, or refuses it before anything is read.
pub(in crate::logql) fn plan_compare(
    compare: &CompareExpr,
    params: &QueryParams,
    ctx: &PlanCtx<'_>,
) -> Result<ComparePlan, ReadError> {
    let stages = &compare.input.selector.pipeline;
    if let Some(reason) = refusal_of(stages) {
        return Err(ReadError::PipelineInvalid {
            reason: format!("compare() {reason}"),
        });
    }
    // `Rate` is a stand-in, as for `variants(…)`: what is taken from this
    // plan does not depend on the function.
    let read = MetricExpr::Range {
        op: RangeAggOp::Rate,
        range: compare.input.clone(),
        param: None,
        grouping: None,
    };
    let mut scan = metric_plan(&read, params, ctx, /*force_client=*/ true)?;
    scan.routing = RoutingDecision {
        chosen: RouteChoice::Raw,
        reason: "raw: compare counts every label in the database (issue #873)".to_string(),
    };
    let stages: &[Stage] = scan
        .client
        .as_ref()
        .map_or(&[], |client| client.pipeline.as_slice());
    let mut steps = steps_of(&CompiledPipeline::compile(stages)?)?;
    let mut line = scan.extra_predicates.clone();
    for filter in stages.iter().filter_map(unpushed_line_filter) {
        line.push(line_filter(filter)?);
    }
    let (chosen, by_text) = match &compare.selection {
        CompareSelection::Line(filter) => (BY_TEXT.to_string(), Some(line_filter(filter)?)),
        CompareSelection::Labels(filter) => {
            let selection = CompiledPipeline::compile(&[Stage::LabelFilter(filter.clone())])?;
            (chosen_by(&selection, &mut steps)?, None)
        }
    };
    ensure_len_fits(bytes_of_the_steps(&steps)).map_err(ReadError::QueryTooBroad)?;
    Ok(ComparePlan {
        cover: cover_of(&scan)?,
        parses: stages.iter().any(|stage| matches!(stage, Stage::Parser(_))),
        settings: settings_for(stages, &steps),
        scan: Box::new(scan),
        steps,
        chosen,
        by_text,
        line,
    })
}

/// How far to the right the shares stand in what ranks them, that in the
/// statement, and the rows in all.
const SHARES_MARGIN: usize = 6;
const RANKED_MARGIN: usize = 2;
const ROWS_MARGIN: usize = RANKED_MARGIN + SHARES_MARGIN + 8;

/// The line before the rows that a step is made around.
fn opening(step: &RowStep) -> String {
    let columns = match step {
        RowStep::Keep(_) => "*".to_string(),
        RowStep::Set(column, value) => format!("* REPLACE ({value} AS {column})"),
        RowStep::Add(name, value) => format!("*, {value} AS {name}"),
    };
    format!("SELECT {columns} FROM (")
}

/// The line after them.
fn closing(step: &RowStep) -> String {
    match step {
        RowStep::Keep(condition) => format!(") WHERE {condition}"),
        RowStep::Set(..) | RowStep::Add(..) => ")".to_string(),
    }
}

/// What the steps' own lines take in the statement, margins and line breaks
/// with them, known before they are written. The rest of the statement is
/// measured with it when it is sent.
fn bytes_of_the_steps(steps: &[RowStep]) -> u64 {
    steps
        .iter()
        .rev()
        .enumerate()
        .map(|(depth, step)| {
            let margin = ROWS_MARGIN + 2 * depth;
            [opening(step), closing(step)]
                .iter()
                .flat_map(|text| text.lines())
                .map(|line| (margin + line.len() + 1) as u64)
                .sum::<u64>()
        })
        .sum()
}

fn settings_for(stages: &[Stage], steps: &[RowStep]) -> Vec<&'static str> {
    let mut settings = Vec::new();
    if steps.iter().any(RowStep::reads_a_number) {
        settings.push(UNWRAP_PARSER_SETTING);
    }
    let logfmt = |stage: &Stage| matches!(stage, Stage::Parser(ParserStage::Logfmt { .. }));
    if stages.iter().any(logfmt) {
        settings.push(LOGFMT_PAIRS_SETTING);
    }
    settings
}

/// The column that says whether the selection by the line holds.
const BY_TEXT: &str = "by_text";

fn unpushed_line_filter(stage: &Stage) -> Option<&LineFilter> {
    match stage {
        Stage::LineFilter(filter) if !is_pushable_line_filter(filter) => Some(filter),
        _ => None,
    }
}

fn cover_of(scan: &MetricPlan) -> Result<Option<(String, String)>, ReadError> {
    if scan.empty_domain {
        return Ok(None);
    }
    let Some(step) = scan.step_ns else {
        return Ok(Some(("0".to_string(), "0".to_string())));
    };
    ensure_grid_resolution(scan.grid_start_ns, scan.end_ns, step.as_u64())?;
    let cover = sliding_cover(
        scan.start_ns,
        scan.grid_start_ns,
        scan.end_ns,
        step.get(),
        scan.range_ns.get(),
    )
    .map_err(|_| ReadError::PipelineInvalid {
        reason: "compare() cannot lay its steps over these times".to_string(),
    })?;
    Ok((cover.kmax >= 0).then(|| (cover.lo.as_sql().to_string(), cover.hi.as_sql().to_string())))
}

/// The labels of a line, as [`super::labels`] merges them: a metadata label
/// with the name of a stream label becomes `<name>_extracted`, of two with
/// one name the last stays, and it replaces the stream label of that name.
const LABELS_OF_A_LINE: &str = "\
arrayMap(pair -> (if(has(stream.1, pair.1), pair.1 || '_extracted', pair.1), pair.2), metadata) AS meta,
  arrayConcat(arrayFilter(pair -> NOT has(meta.1, pair.1), stream), \
arrayFilter((pair, nth) -> nth = 1, meta, arrayReverse(arrayEnumerateUniq(arrayReverse(meta.1))))) AS labels, '' AS err";

impl ComparePlan {
    /// The statement, or `None` when there is nothing to read.
    pub(in crate::logql) fn statement(&self, tenant: &Tenant) -> Option<String> {
        let (lo, hi) = self.cover.as_ref()?;
        let org = tenant.sql_literal();
        let streams = &self.scan.streams_table;
        let rows = indented(
            &self.steps_over(&self.lines(&org, lo, hi)),
            ROWS_MARGIN - RANKED_MARGIN - SHARES_MARGIN,
        );
        let gap = gap(
            "all_ns / sumIf(all_ns, label = '') OVER ()",
            "all_no / sumIf(all_no, label = '') OVER ()",
        );
        let shares = format!(
            "\
SELECT label, value, cells, if(label = '', 2, {gap}) AS gap
FROM (
  SELECT label, value, groupArray((lo, hi, ns, no)) AS cells, sum(ns * (hi + 1 - lo)) AS all_ns, sum(no * (hi + 1 - lo)) AS all_no
  FROM (
    SELECT lo, hi, told.1 AS label, told.2 AS value, countIf(sel) AS ns, countIf(NOT sel) AS no
    FROM (
      SELECT lo, hi, {chosen} AS sel, arrayPushFront(arrayFilter(pair -> pair.1 != '' AND pair.2 != '', labels), ('', '')) AS every
      FROM (
{rows}
      )
    ) ARRAY JOIN every AS told
    WHERE hi >= lo
    GROUP BY lo, hi, label, value
  )
  GROUP BY label, value
)",
            chosen = self.chosen,
        );
        let shares = indented(&shares, SHARES_MARGIN);
        let kept = ranked(&shares, "label", "label, value", None);
        let sql = format!(
            "\
WITH streams AS (
  SELECT fingerprint, any(JSONExtractKeysAndValues(labels, 'String')) AS stream
  FROM {streams}
  WHERE org_id = {org} AND fingerprint GLOBAL IN (
{matching})
  GROUP BY fingerprint)
SELECT place, label, value, gi, sum(cell.3) AS selected, sum(cell.4) AS others
FROM (
{kept}
) ARRAY JOIN cells AS cell
ARRAY JOIN range(cell.1, cell.2 + 1) AS gi
GROUP BY place, label, value, gi
ORDER BY place, gi",
            matching = indented(&self.scan.stage1_sql, 4),
            kept = indented(&kept, RANKED_MARGIN),
        );
        Some(if self.settings.is_empty() {
            sql
        } else {
            format!("{sql}\nSETTINGS {}", self.settings.join(", "))
        })
    }

    /// The lines of the window with their labels. Of the line itself they
    /// say whether it is chosen by its text, and have it whole for a parser.
    fn lines(&self, org: &str, lo: &str, hi: &str) -> String {
        let scan = &self.scan;
        let (told, read) = match &self.by_text {
            Some(filter) => (
                format!(", {BY_TEXT}"),
                format!(", {} AS {BY_TEXT}", filter.as_sql()),
            ),
            None => (String::new(), String::new()),
        };
        let (kept, body) = if self.parses {
            (", body, stream", ", body")
        } else {
            ("", "")
        };
        let filters: String = self
            .line
            .iter()
            .map(|filter| format!("\n    AND {}", filter.as_sql()))
            .collect();
        format!(
            "\
SELECT lo, hi{told}{kept}, {LABELS_OF_A_LINE}
FROM (
  SELECT fingerprint, toUInt32({lo}) AS lo, toUInt32({hi}) AS hi{read}{body}, JSONExtractKeysAndValues(structured_metadata, 'String') AS metadata
  FROM {samples}
  WHERE org_id = {org} AND (service, fingerprint) GLOBAL IN (
      SELECT service, fingerprint FROM {streams} WHERE org_id = {org} AND fingerprint GLOBAL IN (
{matching}))
    AND timestamp_ns {after} {start} AND timestamp_ns <= {end}{filters}
) AS line GLOBAL INNER JOIN streams USING (fingerprint)",
            samples = scan.table,
            streams = scan.streams_table,
            matching = indented(&scan.stage1_sql, 8),
            after = scan.scan_lower.sql_op(),
            start = scan.start_ns,
            end = scan.end_ns,
        )
    }

    /// The steps around `rows`, the last one outermost.
    fn steps_over(&self, rows: &str) -> String {
        let mut text = String::new();
        for (depth, step) in self.steps.iter().rev().enumerate() {
            text.push_str(&indented(&opening(step), 2 * depth));
            text.push('\n');
        }
        text.push_str(&indented(rows, 2 * self.steps.len()));
        for (depth, step) in self.steps.iter().rev().enumerate().rev() {
            text.push('\n');
            text.push_str(&indented(&closing(step), 2 * depth));
        }
        text
    }
}

/// The text with every line moved to the right. No literal has a line break
/// in it: [`super::escape::ch_string`] writes one as `\n`.
fn indented(text: &str, by: usize) -> String {
    let margin = " ".repeat(by);
    text.lines()
        .map(|line| format!("{margin}{line}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The rows of the statement, as they arrive, made into the answer. They
/// come value by value, the totals first, and by step within a value.
pub(in crate::logql) struct CompareFold {
    grid_start_ns: i64,
    /// `None` for an instant query.
    step_ns: Option<i64>,
    /// The steps with lines on both sides, and their two totals.
    totals: Vec<Total>,
    /// The place of the value whose series are the last two.
    place: i64,
    series: Vec<MatrixSeries>,
}

struct Total {
    gi: u64,
    selected: u64,
    others: u64,
}

impl CompareFold {
    pub(in crate::logql) fn new(plan: &ComparePlan) -> CompareFold {
        CompareFold {
            grid_start_ns: plan.scan.grid_start_ns,
            step_ns: plan.scan.step_ns.map(|step| step.get()),
            totals: Vec::new(),
            place: 0,
            series: Vec::new(),
        }
    }

    pub(in crate::logql) fn push(&mut self, row: CompareRow) {
        if row.place == 0 {
            if row.selected > 0 && row.others > 0 {
                self.totals.push(Total {
                    gi: row.gi,
                    selected: row.selected,
                    others: row.others,
                });
            }
            return;
        }
        if row.place != self.place {
            self.place = row.place;
            for side in SIDES {
                let series = self.absent_everywhere(side, &row);
                self.series.push(series);
            }
        }
        let Ok(at) = self.totals.binary_search_by_key(&row.gi, |total| total.gi) else {
            return;
        };
        let total = &self.totals[at];
        let shares = [
            row.selected as f64 / total.selected as f64,
            row.others as f64 / total.others as f64,
        ];
        let first = self.series.len() - SIDES.len();
        for (series, share) in self.series[first..].iter_mut().zip(shares) {
            series.points[at].1 = share;
        }
    }

    /// A series of the row's value, with the share 0 at every step.
    fn absent_everywhere(&self, side: &str, row: &CompareRow) -> MatrixSeries {
        let mut labels = vec![
            (META_TYPE.to_string(), side.to_string()),
            (row.label.clone(), row.value.clone()),
        ];
        labels.sort();
        let step_ns = self.step_ns.unwrap_or(0);
        MatrixSeries {
            labels,
            points: self
                .totals
                .iter()
                .map(|total| (self.grid_start_ns + total.gi as i64 * step_ns, 0.0))
                .collect(),
        }
    }

    pub(in crate::logql) fn finish(self) -> QueryResult {
        let answered = self
            .series
            .into_iter()
            .filter(|series| !series.points.is_empty());
        match self.step_ns {
            Some(_) => QueryResult::Matrix(answered.collect()),
            None => QueryResult::Vector(
                answered
                    .map(|series| VectorSample {
                        value: series.points[0].1,
                        labels: series.labels,
                    })
                    .collect(),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::logql::params::{Direction, PlanCtx, QueryParams, QuerySpec};
    use crate::logql::plan::{MetricNode, Plan, plan};

    const SECOND: i64 = 1_000_000_000;
    /// 2025-12-31T14:30:00Z.
    const NOW: i64 = 1_767_191_400 * SECOND;

    fn planned(query: &str, spec: QuerySpec) -> Result<Plan, String> {
        let expr = pulsus_logql::parse(query).map_err(|error| error.to_string())?;
        let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
        let params = QueryParams {
            spec,
            limit: 100,
            direction: Direction::Backward,
        };
        let ctx = PlanCtx {
            tenant: &tenant,
            db: "pulsus",
            streams_idx: "log_streams_idx",
            streams: "log_streams",
            samples: "log_samples",
            rollup_table: "log_metrics_5s",
            rollup_res_ns: 5_000_000_000,
            scan_budget_bytes: 1024,
            pipeline_scan_factor: 10,
        };
        plan(&expr, &params, &ctx).map_err(|error| error.to_string())
    }

    fn instant() -> QuerySpec {
        QuerySpec::Instant { at_ns: NOW }
    }

    fn refusal(query: &str, spec: QuerySpec) -> String {
        match planned(query, spec) {
            Err(message) => message,
            Ok(_) => panic!("{query}: planned"),
        }
    }

    /// T2: every stage that is no part of `compare` is named, the first one
    /// written before the others; a second parser is one of them.
    #[test]
    fn a_stage_compare_does_not_read_is_named() {
        for (stages, name) in [
            (r#"| line_format "x""#, "line_format"),
            (r#"| label_format a=b"#, "label_format"),
            ("| unpack", "unpack"),
            ("| decolorize", "decolorize"),
            ("| unwrap n", "unwrap"),
            ("| json | unwrap n", "unwrap"),
            (r#"| level="error" | unwrap n | n > 1"#, "unwrap"),
            (r#"| line_format "x" | json"#, "line_format"),
            ("| unpack | json", "unpack"),
            ("| json | logfmt", "logfmt"),
            ("| logfmt | json", "json"),
            (r#"| json | n > 1 | regexp "(?P<a>.)""#, "regexp"),
            (r#"| logfmt | pattern "<a> b""#, "pattern"),
            (r#"| json | line_format "x" | logfmt"#, "line_format"),
        ] {
            let query = format!(r#"compare({{service="checkout"}} {stages} [10m], level="error")"#);
            assert_eq!(
                refusal(&query, instant()),
                format!("compare() reads a line as it is stored: \"{name}\" cannot be used in it"),
                "{query}"
            );
        }
    }

    /// T2: of two fields under one name the order inside the line would
    /// choose. `logfmt` has a rule for it, the last one asked for.
    #[test]
    fn a_json_name_asked_for_twice_is_refused() {
        let ask = |stages: &str| {
            format!(r#"compare({{service="checkout"}} {stages} [10m], level="error")"#)
        };
        assert_eq!(
            refusal(&ask(r#"| json a="x", b="y", a="z""#), instant()),
            "compare() needs one field for each name: \"a\" is asked for twice"
        );
        for stages in [r#"| json a="x", b="x""#, r#"| logfmt a="x", a="y""#] {
            assert!(planned(&ask(stages), instant()).is_ok(), "{stages}");
        }
    }

    /// Line filters stand in the read wherever they are written, so a line
    /// they take out never reaches the parser.
    #[test]
    fn a_line_filter_stands_in_the_read() {
        let [before, after] = [r#"|= "x" | json tags"#, r#"| json tags |= "x""#].map(|stages| {
            let query = format!(r#"compare({{service="checkout"}} {stages} [10m], level="error")"#);
            statement_of(&query).unwrap_or_else(|message| panic!("{query}: {message}"))
        });
        assert_eq!(before, after);
        let (head, read) = before.split_once("FROM log_samples").expect("the read");
        let (read, rest) = read
            .split_once(") AS line GLOBAL INNER JOIN")
            .expect("the read's end");
        let filter = "body LIKE '%x%'";
        assert_eq!(
            [head, read, rest].map(|text| text.matches(filter).count()),
            [0, 1, 0],
            "{before}"
        );
        assert!(
            head.contains("'tags'"),
            "the parser around the read: {head}"
        );
    }

    /// The steps are measured as they are written, those of several lines
    /// with a margin on each.
    #[test]
    fn the_steps_are_as_long_as_they_are_said_to_be() {
        for stages in ["| drop a", "| json", "| logfmt --strict a, b | n > 1"] {
            let query = format!(r#"compare({{service="checkout"}} {stages} [10m], level="error")"#);
            let Ok(Plan::MetricBinary(MetricNode::Compare(ref plan))) = planned(&query, instant())
            else {
                panic!("{query}: another plan");
            };
            let margin = super::ROWS_MARGIN;
            let written = super::indented(&plan.steps_over("x"), margin).len();
            let row = margin + 2 * plan.steps.len() + "x".len();
            assert_eq!(
                super::bytes_of_the_steps(&plan.steps),
                (written - row) as u64,
                "{query}"
            );
        }
    }

    /// T2: inside `variants(…)` it is refused as everything there that is no
    /// range aggregation.
    #[test]
    fn a_variant_cannot_be_a_compare() {
        let query = r#"variants(compare({service="checkout"}[10m], level="error")) of ({service="checkout"}[10m])"#;
        assert_eq!(
            refusal(query, instant()),
            "variant 0 must be a range aggregation, optionally wrapped in one vector \
             aggregation (e.g. variants(count_over_time({app=\"x\"}[5m]), sum by (level) \
             (rate({app=\"x\"}[5m]))) of ({app=\"x\"}[5m]))"
        );
    }

    /// T2: a grid whose arithmetic does not fit 64 bits is refused: at the
    /// ends of the time axis, and at an ordinary time under a step so long
    /// that the point after the last leaves the axis.
    #[test]
    fn a_grid_that_cannot_be_laid_is_refused() {
        let query = r#"compare({service="checkout"}[10m], level="error")"#;
        for (what, start_ns, end_ns, step_ns) in [
            (
                "the end of the axis",
                i64::MAX - 600 * SECOND,
                i64::MAX,
                60 * SECOND,
            ),
            ("a step of 250 years", NOW, NOW, 7_889_400_000 * SECOND),
        ] {
            let spec = QuerySpec::Range {
                start_ns,
                end_ns,
                step_ns: step_ns as u64,
            };
            assert_eq!(
                refusal(query, spec),
                "compare() cannot lay its steps over these times",
                "{what}"
            );
        }
    }

    /// The statement of `query`, asked now.
    fn statement_of(query: &str) -> Result<String, String> {
        match planned(query, instant())? {
            Plan::MetricBinary(MetricNode::Compare(ref plan)) => {
                let tenant =
                    pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
                Ok(plan.statement(&tenant).expect("there is something to read"))
            }
            _ => panic!("{query}: another plan"),
        }
    }

    /// Every stage of the range stands inside the next one, further to the
    /// right, so the text grows with the square of their number. As many as
    /// fit are written; more are refused by the limit on every statement's
    /// text, before they are written.
    #[test]
    fn a_statement_of_too_many_stages_is_refused_by_its_length() {
        let many = |count: usize| {
            let stages = "| drop a ".repeat(count);
            format!(r#"compare({{service="checkout"}} {stages}[10m], level="error")"#)
        };
        let cap = crate::querytext::MAX_QUERY_TEXT_BYTES as usize;
        let written = statement_of(&many(2_000)).expect("2,000 stages fit").len();
        assert!((cap * 97 / 100..cap).contains(&written), "{written} bytes");
        // For the stage at depth `d`, counted from the outermost: a line of
        // 83 bytes and one of 1, each with its line break and a margin of
        // 16 + 2d. Over 2,100 stages 2,100 * (86 + 32) + 4 * 2,203,950.
        let refused = statement_of(&many(2_100)).expect_err("2,100 stages do not fit");
        assert!(
            refused.contains("rendered query text is 9063600 bytes"),
            "{refused}"
        );
    }

    /// The statement of the first case, whole.
    #[test]
    fn the_statement_counts_every_label_of_every_line() {
        let query = r#"compare({service="checkout"}[10m], level="error")"#;
        let sql = statement_of(query).unwrap_or_else(|message| panic!("{query}: {message}"));
        assert_eq!(
            sql,
            r#"
                WITH streams AS (
                  SELECT fingerprint, any(JSONExtractKeysAndValues(labels, 'String')) AS stream
                  FROM log_streams
                  WHERE org_id = '' AND fingerprint GLOBAL IN (
                    SELECT fingerprint
                    FROM log_streams_idx
                    WHERE org_id = '' AND month = '2025-12-01'
                      AND ((key = 'service' AND val = 'checkout'))
                    GROUP BY fingerprint
                    HAVING uniqExact(key, val) = 1)
                  GROUP BY fingerprint)
                SELECT place, label, value, gi, sum(cell.3) AS selected, sum(cell.4) AS others
                FROM (
                  SELECT * FROM (
                    SELECT *, row_number() OVER (ORDER BY gap DESC, label, value) - 1 AS place
                    FROM (
                      SELECT * FROM (
                        SELECT label, value, cells, if(label = '', 2, round(abs(all_ns / sumIf(all_ns, label = '') OVER () - all_no / sumIf(all_no, label = '') OVER ()), 9)) AS gap
                        FROM (
                          SELECT label, value, groupArray((lo, hi, ns, no)) AS cells, sum(ns * (hi + 1 - lo)) AS all_ns, sum(no * (hi + 1 - lo)) AS all_no
                          FROM (
                            SELECT lo, hi, told.1 AS label, told.2 AS value, countIf(sel) AS ns, countIf(NOT sel) AS no
                            FROM (
                              SELECT lo, hi, (labels.2[indexOf(labels.1, 'level')] = 'error') AS sel, arrayPushFront(arrayFilter(pair -> pair.1 != '' AND pair.2 != '', labels), ('', '')) AS every
                              FROM (
                                SELECT lo, hi, arrayMap(pair -> (if(has(stream.1, pair.1), pair.1 || '_extracted', pair.1), pair.2), metadata) AS meta,
                                  arrayConcat(arrayFilter(pair -> NOT has(meta.1, pair.1), stream), arrayFilter((pair, nth) -> nth = 1, meta, arrayReverse(arrayEnumerateUniq(arrayReverse(meta.1))))) AS labels, '' AS err
                                FROM (
                                  SELECT fingerprint, toUInt32(0) AS lo, toUInt32(0) AS hi, JSONExtractKeysAndValues(structured_metadata, 'String') AS metadata
                                  FROM log_samples
                                  WHERE org_id = '' AND (service, fingerprint) GLOBAL IN (
                                      SELECT service, fingerprint FROM log_streams WHERE org_id = '' AND fingerprint GLOBAL IN (
                                        SELECT fingerprint
                                        FROM log_streams_idx
                                        WHERE org_id = '' AND month = '2025-12-01'
                                          AND ((key = 'service' AND val = 'checkout'))
                                        GROUP BY fingerprint
                                        HAVING uniqExact(key, val) = 1))
                                    AND timestamp_ns > 1767190800000000000 AND timestamp_ns <= 1767191400000000000
                                ) AS line GLOBAL INNER JOIN streams USING (fingerprint)
                              )
                            ) ARRAY JOIN every AS told
                            WHERE hi >= lo
                            GROUP BY lo, hi, label, value
                          )
                          GROUP BY label, value
                        )
                      )
                      WHERE gap >= 0.01
                      ORDER BY gap DESC, label, value
                      LIMIT 10 BY label
                    )
                  )
                  WHERE place <= 100
                ) ARRAY JOIN cells AS cell
                ARRAY JOIN range(cell.1, cell.2 + 1) AS gi
                GROUP BY place, label, value, gi
                ORDER BY place, gi"#
                .lines()
                .skip(1)
                .map(|line| &line[16..])
                .collect::<Vec<_>>()
                .join("\n")
        );
    }
}

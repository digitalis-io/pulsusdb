//! The `logqltest` DSL parser + hermetic replayer (issue #220, Batch 0).
//!
//! A `.test` file is a sequence of blocks, promqltest-style:
//!
//! ```text
//! # a comment
//! load
//!   {env="prod", service_name="svc-json"} service=svc-json
//!   0s  {"status":500,"method":"GET"}
//!   5s  {"status":200,"method":"POST"}
//!
//! eval instant at 60s {service_name="svc-json"} | json | status = "500"
//!   {env="prod", method="GET", service_name="svc-json", status="500"} 0s {"status":500,"method":"GET"}
//!
//! eval instant at 60s count_over_time({service_name="svc-json"} | json | status = "500" [30m])
//!   {service_name="svc-json"} 1
//!
//! clear
//! ```
//!
//! Directives (column 0, blank-line separated): `clear`, `load`,
//! `eval instant at <T> <query>`, `eval_ordered instant at <T> <query>`,
//! `eval_fail instant at <T> <query>`, and — issue #227 — `eval range from
//! <T0> to <T1> step <S> <query>` (the Loki sliding-window range evaluator;
//! a matrix result compared point-by-point at EXACT-f64). Instant and range
//! goldens are bit-exact against `grafana/loki:3.7.4` (range values captured
//! from the container, or hand-derived for integer-exact reducers verified
//! against `pkg/logql/range_vector.go` — see `PROVENANCE.md`).
//!
//! Evaluation drives the SAME pure functions the engine executes. EVERY
//! leg — streams, metric and `detected` alike — goes through `plan()`
//! first (issue #278) and then evaluates the PLANNED pipeline:
//! `CompiledPipeline::run` per loaded line for a log query;
//! `run_client_agg_rows_folded`/`apply_vector_aggs`/`combine_binary` for
//! a metric one. Comparison is EXACT-f64 (`f64::to_bits`, no tolerance —
//! the #218 discipline). No ClickHouse.
//!
//! **The runner applies the pushed-down line filters itself.** The
//! planner splits a pipeline's line filters in two: the pushable
//! pre-`line_format` ones become stage-3 SQL fragments
//! (`plan::compile_line_filters`), and `CompiledPipeline::compile` then
//! elides exactly those so the engine does not evaluate them twice. This
//! runner executes no SQL, so it compiles through
//! `compile_for_corpus` -> `CompiledPipeline::compile_client_side`, which
//! keeps them, and asserts the count survived. Before #278 it used plain
//! `compile`, and a case of the form `{x="y"} |= "foo"` answered with
//! every loaded line, silently.
//!
//! **What that models, and what it does not.** The real answer is
//! `stage-3 SQL predicate ∘ client pipeline`; this is `client pipeline
//! with every filter`. Those agree on the rows selected only insofar as
//! ClickHouse's `position`/`match` and the Rust `LineMatcher` agree. **A
//! dialect divergence between the two is invisible to this corpus by
//! construction** — it belongs to `re2_screen_differential.rs`,
//! `logql_regex_accept_matrix.rs` and the regex-dialect doc (#336/#369),
//! and a green corpus must not be read as covering it.
//!
//! Dataset == query scope: within one `load`/`clear` section, an eval sees
//! every loaded stream. The stream SELECTOR is still not re-applied —
//! that part of the contract is unchanged, because the real engine
//! resolves matchers in stage-1 SQL, which this runner does not execute.
//! Author each section so its loaded streams are exactly the scope its
//! evals select; use `clear` to switch scope.

use std::collections::HashMap;

use pulsus_logql::{Expr, Stage, parse};
use pulsus_model::Fingerprint;
use pulsus_read::logql::rows::{MetricScanRow, StreamMetaRow};
use pulsus_read::logql::template::TemplateEnv;
use pulsus_read::logql::{
    ClientWindow, CompiledPipeline, DetectedFieldOut, DetectedFieldsProbe, Direction, MatrixSeries,
    MetricNode, MetricPlan, Plan, PlanCtx, QueryParams, QueryResult, QuerySpec, Warnings,
    apply_label_replace, apply_vector_aggs, bucketed_fallback_client_agg, combine_binary,
    ensure_result_series, final_series_gate_applies, materialize_vector_lit, plan,
    run_client_agg_rows_folded, run_variants_rows,
};

/// A sorted label set.
pub type Labels = Vec<(String, String)>;
/// One resolved streams entry: `(sorted labels, timestamp_ns, line)`.
pub type StreamEntry = (Labels, i64, String);
/// One resolved instant-vector sample: `(sorted labels, value)`.
type VectorEntry = (Labels, f64);

/// The ONE compile seam every evaluator leg goes through (issue #278).
///
/// Compiles CLIENT-SIDE — including the line filters the planner renders
/// into stage-3 SQL — because this runner executes the pipeline and no
/// SQL, then CHECKS that nothing was elided. The check is not
/// decoration: `CompiledPipeline::compile` returns `Ok(None)` for every
/// pushable pre-`line_format` line filter (`pipeline.rs:1017-1022`), so
/// a filter lost here produces no error at all — just extra lines, in a
/// case whose expectation was captured through the same hole.
fn compile_for_corpus(stages: &[Stage]) -> Result<CompiledPipeline, String> {
    let compiled = CompiledPipeline::compile_client_side(stages).map_err(|e| e.to_string())?;
    let want = stages
        .iter()
        .filter(|s| matches!(s, Stage::LineFilter(_)))
        .count();
    let got = compiled.compiled_line_filter_count();
    if got != want {
        return Err(format!(
            "issue #278: the corpus runner compiled {got} of {want} line-filter stages. The SQL \
             pushdown elided the rest and this runner has no SQL leg beneath it, so those \
             filters would not be applied and the case would answer with lines it asked to \
             exclude."
        ));
    }
    // Pin the template ZONE to the capture precondition (stock
    // container: degenerate-UTC `Local`, PROVENANCE §230) so a golden
    // replays on any host/CI timezone.
    //
    // **The CLOCK is not pinned, and this is not a timezone caveat.**
    // `TemplateEnv::default()` leaves `now_ns` at `None` (the derive at
    // `template/timefns.rs:41`, the field at `:51`), so
    // `TemplateEnv::now()` reads `SystemTime::now()` (`:76-85`). A
    // corpus case whose output depends on `now` therefore does NOT
    // replay identically here — it would differ between two runs on the
    // same host. No shipped case does, which is why nothing has caught
    // it; `with_template_env` takes an injectable `now_ns` for the case
    // that needs one.
    //
    // An earlier reading of the old comment took "replay identically" as
    // covering the clock and concluded PulsusDB was insulated from
    // wall-clock drift where the reference is not (issue #463, plan v10,
    // withdrawn in v11). It is not; the exposure is symmetric.
    Ok(compiled.with_template_env(TemplateEnv::default()))
}

/// The plan context the corpus evaluates under — the same table/budget
/// shape the hermetic metric-agg goldens use (`logql_metric_agg_golden.rs`).
fn ctx() -> PlanCtx<'static> {
    PlanCtx {
        tenant: Box::leak(Box::new(
            pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
        )),
        db: "pulsus",
        streams_idx: "log_streams_idx",
        streams: "log_streams",
        samples: "log_samples",
        rollup_table: "log_metrics_5s",
        rollup_res_ns: 5_000_000_000,
        scan_budget_bytes: 50 * 1024 * 1024 * 1024,
        pipeline_scan_factor: 10,
    }
}

// ---------------------------------------------------------------------
// Duration + label-set literals.
// ---------------------------------------------------------------------

/// Parses a Loki/Prometheus-style duration (`0s`, `250ms`, `1m`, `1h30m`,
/// `1ns`) into nanoseconds. Compound units accumulate left to right.
pub fn parse_duration_ns(text: &str) -> Result<i64, String> {
    let text = text.trim();
    if text.is_empty() {
        return Err("empty duration".to_string());
    }
    let (neg, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let mut total: i64 = 0;
    let mut chars = body.char_indices().peekable();
    let mut any = false;
    while let Some(&(start, character)) = chars.peek() {
        if !character.is_ascii_digit() {
            return Err(format!(
                "duration {text:?}: expected a number at {character:?}"
            ));
        }
        // Scan the numeric run.
        let mut end = start;
        while let Some(&(i, digit)) = chars.peek() {
            if digit.is_ascii_digit() {
                end = i + digit.len_utf8();
                chars.next();
            } else {
                break;
            }
        }
        let num: i64 = body[start..end]
            .parse()
            .map_err(|e| format!("duration {text:?}: bad number: {e}"))?;
        // Scan the unit run (alphabetic + the micro sign).
        let unit_start = end;
        let mut unit_end = end;
        while let Some(&(i, unit_character)) = chars.peek() {
            if unit_character.is_ascii_alphabetic()
                || unit_character == 'µ'
                || unit_character == 'μ'
            {
                unit_end = i + unit_character.len_utf8();
                chars.next();
            } else {
                break;
            }
        }
        let unit = &body[unit_start..unit_end];
        let mult: i64 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            "d" => 86_400_000_000_000,
            "w" => 604_800_000_000_000,
            "" => return Err(format!("duration {text:?}: missing unit after {num}")),
            other => return Err(format!("duration {text:?}: unknown unit {other:?}")),
        };
        total = total
            .checked_add(num.checked_mul(mult).ok_or("duration overflow")?)
            .ok_or("duration overflow")?;
        any = true;
    }
    if !any {
        return Err(format!("duration {text:?}: no components"));
    }
    Ok(if neg { -total } else { total })
}

/// Consumes a `{ k="v", k2="v2" }` label set from the START of `s`,
/// returning the (unsorted) pairs and the byte length consumed (just past
/// the closing `}`). Values are double-quoted with `\"`, `\\`, `\n`, `\t`,
/// `\r` escapes; keys are bare identifiers.
pub fn parse_labelset(text: &str) -> Result<(Vec<(String, String)>, usize), String> {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if i >= bytes.len() || bytes[i] != b'{' {
        return Err(format!("expected a label set `{{...}}` at {text:?}"));
    }
    i += 1;
    let mut pairs = Vec::new();
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            return Err(format!("unterminated label set in {text:?}"));
        }
        if bytes[i] == b'}' {
            i += 1;
            break;
        }
        if bytes[i] == b',' {
            i += 1;
            continue;
        }
        // key
        let key_start = i;
        while i < bytes.len()
            && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.')
        {
            i += 1;
        }
        if i == key_start {
            return Err(format!("expected a label name at byte {i} in {text:?}"));
        }
        let key = text[key_start..i].to_string();
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            return Err(format!("expected `=` after {key:?} in {text:?}"));
        }
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'"' {
            return Err(format!("expected a quoted value for {key:?} in {text:?}"));
        }
        i += 1;
        let mut value = String::new();
        loop {
            if i >= bytes.len() {
                return Err(format!("unterminated string value for {key:?} in {text:?}"));
            }
            let byte = bytes[i];
            if byte == b'\\' {
                i += 1;
                if i >= bytes.len() {
                    return Err(format!("dangling escape for {key:?} in {text:?}"));
                }
                match bytes[i] {
                    b'"' => value.push('"'),
                    b'\\' => value.push('\\'),
                    b'n' => value.push('\n'),
                    b't' => value.push('\t'),
                    b'r' => value.push('\r'),
                    other => {
                        value.push('\\');
                        value.push(other as char);
                    }
                }
                i += 1;
            } else if byte == b'"' {
                i += 1;
                break;
            } else {
                // Copy one UTF-8 char.
                let ch_len = utf8_len(byte);
                value.push_str(&text[i..i + ch_len]);
                i += ch_len;
            }
        }
        pairs.push((key, value));
    }
    Ok((pairs, i))
}

fn utf8_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first >> 5 == 0b110 {
        2
    } else if first >> 4 == 0b1110 {
        3
    } else {
        4
    }
}

/// Renders label pairs as PulsusDB's canonical flat JSON (sorted keys),
/// the shape `pulsus_read::canonical_labels` reads back.
fn labels_to_json(pairs: &[(String, String)]) -> String {
    let mut sorted = pairs.to_vec();
    sorted.sort();
    let mut out = String::from("{");
    for (idx, (name, value)) in sorted.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        json_string(name, &mut out);
        out.push(':');
        json_string(value, &mut out);
    }
    out.push('}');
    out
}

fn json_string(text: &str, out: &mut String) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            other => out.push(other),
        }
    }
    out.push('"');
}

// ---------------------------------------------------------------------
// Parsed commands.
// ---------------------------------------------------------------------

/// One declared stream in a `load` block.
#[derive(Debug, Clone)]
pub struct StreamSpec {
    pub labels: Vec<(String, String)>,
    pub service: String,
    /// `(timestamp_ns, structured metadata as canonical JSON, body)`.
    ///
    /// The metadata field is `""` — never `"{}"` — when the sample line
    /// carries no `sm{...}` token, which is exactly what the writer stores
    /// for an entry with none (`structured_metadata_json`, issue #249).
    pub samples: Vec<(i64, String, String)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvalMode {
    /// Compare as a set (streams / instant vector).
    Value,
    /// Compare as an ordered list (`sort`/`sort_desc`).
    Ordered,
    /// The query must error; the (required) assert line matches the
    /// produced error text — `msg:` as a substring, `msg_exact:`
    /// byte-exactly (issue #240).
    Fail,
    /// Compare as a set, like [`EvalMode::Value`], but **within the
    /// tolerance the entry carries** (issue #507): `eval_approx
    /// <tolerance> instant at <T> <query>`.
    ///
    /// Admitted for a query the database reduces, and no other.
    ///
    /// A NEW verb rather than a flag on `eval`, so every entry written
    /// before this one parses and compares through exactly the code it
    /// did before — the extension point this grammar already used three
    /// times.
    ///
    /// The tolerance is `2(n−1)·u·Σ|vᵢ|`, the most two evaluation orders
    /// of the same values can differ by; issue #507's statement chose its
    /// own summation order. It is REFUSED on any other query, which is
    /// what stops it being reached for to silence an unrelated failure.
    Approx,
}

/// A range eval's grid: `range from <T0> to <T1> step <S>` (issue #227).
#[derive(Debug, Clone, Copy)]
pub struct RangeEval {
    pub start_ns: i64,
    pub end_ns: i64,
    pub step_ns: u64,
}

/// An `eval detected` directive's request limits (issue #244). Defaults
/// mirror the server's `DEFAULT_LINE_LIMIT` (100) / `DEFAULT_FIELD_LIMIT`
/// (1000) — the reference's own defaults.
#[derive(Debug, Clone, Copy)]
pub struct DetectedEval {
    pub line_limit: u32,
    pub field_limit: u32,
}

#[derive(Debug, Clone)]
pub struct EvalCmd {
    pub line: usize,
    pub at_ns: i64,
    /// `Some` for a `range from <T0> to <T1> step <S>` eval (issue #227); the
    /// matrix result's `(ts, value)` points are compared exactly. `None` =
    /// the instant eval (uses `at_ns`).
    pub range: Option<RangeEval>,
    /// `Some` for an `eval detected at <T>` directive (issue #244).
    pub detected: Option<DetectedEval>,
    pub mode: EvalMode,
    pub query: String,
    /// Raw expected result lines (interpreted at compare time by result
    /// kind); empty = an empty result.
    pub expected: Vec<String>,
    /// `eval_fail` only: the required error assertion (issue #240 —
    /// exactly one per `eval_fail`, enforced at parse time).
    pub fail_msg: Option<FailAssert>,
    /// `eval_approx` only (issue #507): the per-entry tolerance. `None`
    /// for every other verb, and `None` is what selects the `to_bits()`
    /// comparison, so no existing entry can reach the tolerance path.
    pub tolerance: Option<f64>,
    /// `eval`/`eval_ordered` only: the `warning: <text>` assertion lines
    /// (issue #277), in the order written. Compared for EXACT equality
    /// including order against the accumulated
    /// [`pulsus_read::Warnings`], so the reference's byte-lexicographic
    /// render is pinned by the corpus and not only by a unit test. An
    /// empty vector asserts the query produced NO warnings — every
    /// pre-#277 case therefore asserts silence, which is what makes a
    /// spurious warning a corpus failure.
    pub expected_warnings: Vec<String>,
}

/// `eval_fail`'s single assert line (issue #240): `msg:` gates a
/// substring; `msg_exact:` gates the WHOLE produced error, byte-exactly.
/// Values are trimmed — a named limitation; none of the pinned bodies has
/// significant leading/trailing whitespace.
#[derive(Debug, Clone)]
pub enum FailAssert {
    Contains(String),
    Exact(String),
}

#[derive(Debug, Clone)]
pub enum Command {
    Clear,
    Load(Vec<StreamSpec>),
    Eval(EvalCmd),
}

/// Counts of each executed directive — the corpus test asserts every kind
/// is exercised (mirrors promqltest's grammar-coverage gate).
#[derive(Debug, Clone, Copy, Default)]
pub struct DirectiveCounts {
    pub clear: usize,
    pub load: usize,
    pub eval_value: usize,
    pub eval_ordered: usize,
    pub eval_fail: usize,
    /// `eval_approx <tolerance>` (issue #507).
    pub eval_approx: usize,
    pub streams_cases: usize,
    pub vector_cases: usize,
    pub scalar_cases: usize,
    /// Range (`eval range`) matrix results (issue #227).
    pub matrix_cases: usize,
    /// `eval detected` results (issue #244). Also counted in
    /// `eval_value`, so `count_eval_directives` needs no change.
    pub detected_cases: usize,
}

/// One executed case's outcome.
#[derive(Debug, Clone)]
pub struct CaseReport {
    pub line: usize,
    pub query: String,
    pub mode: EvalMode,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone)]
pub struct FileRun {
    pub file: String,
    pub cases: Vec<CaseReport>,
    pub counts: DirectiveCounts,
}

// ---------------------------------------------------------------------
// Parsing.
// ---------------------------------------------------------------------

fn is_comment_or_blank(line: &str) -> bool {
    let trimmed = line.trim();
    trimmed.is_empty() || trimmed.starts_with('#')
}

fn is_indented(line: &str) -> bool {
    line.starts_with(' ') || line.starts_with('\t')
}

/// Parses a `.test` file into its command stream. `Err` = a grammar error
/// (hard, loud, file-fatal), not a per-case failure.
pub fn parse_file(file: &str, text: &str) -> Result<Vec<Command>, String> {
    let lines: Vec<&str> = text.lines().collect();
    let mut commands = Vec::new();
    let mut idx = 0;
    while idx < lines.len() {
        let raw = lines[idx];
        if is_comment_or_blank(raw) {
            idx += 1;
            continue;
        }
        if is_indented(raw) {
            return Err(format!(
                "{file}:{}: indented line without an owning directive: {raw:?}",
                idx + 1
            ));
        }
        let directive = raw.trim();
        if directive == "clear" {
            commands.push(Command::Clear);
            idx += 1;
        } else if directive == "load" {
            let (streams, next) = parse_load_block(file, &lines, idx + 1)?;
            commands.push(Command::Load(streams));
            idx = next;
        } else if let Some(rest) = strip_eval_prefix(directive) {
            let (cmd, next) = parse_eval(file, rest, &lines, idx)?;
            commands.push(Command::Eval(cmd));
            idx = next;
        } else {
            return Err(format!(
                "{file}:{}: unknown directive: {directive:?}",
                idx + 1
            ));
        }
    }
    Ok(commands)
}

/// Splits a `load` block's indented body into streams. A header line is
/// `{labels} [service=x]`; a sample line is `<offset> <body>`. Both attach
/// to the most recent header.
fn parse_load_block(
    file: &str,
    lines: &[&str],
    start: usize,
) -> Result<(Vec<StreamSpec>, usize), String> {
    let mut streams: Vec<StreamSpec> = Vec::new();
    let mut idx = start;
    while idx < lines.len() {
        let raw = lines[idx];
        if raw.trim().is_empty() {
            idx += 1;
            break;
        }
        if is_comment_or_blank(raw) {
            idx += 1;
            continue;
        }
        if !is_indented(raw) {
            break;
        }
        let content = raw.trim();
        if content.starts_with('{') {
            let (labels, consumed) = parse_labelset(content).map_err(|e| fmt_err(file, idx, e))?;
            let tail = content[consumed..].trim();
            let service = if let Some(svc) = tail.strip_prefix("service=") {
                svc.trim().to_string()
            } else if !tail.is_empty() {
                return Err(fmt_err(
                    file,
                    idx,
                    format!("unexpected text after stream labels: {tail:?}"),
                ));
            } else {
                labels
                    .iter()
                    .find(|(k, _)| k == "service_name")
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default()
            };
            streams.push(StreamSpec {
                labels,
                service,
                samples: Vec::new(),
            });
        } else {
            let stream = streams
                .last_mut()
                .ok_or_else(|| fmt_err(file, idx, "sample line before any stream header".into()))?;
            let (offset, rest) = content
                .split_once(char::is_whitespace)
                .ok_or_else(|| fmt_err(file, idx, "sample line needs `<offset> <body>`".into()))?;
            let ts = parse_duration_ns(offset).map_err(|e| fmt_err(file, idx, e))?;
            let (sm, body) = parse_sample_metadata(rest).map_err(|e| fmt_err(file, idx, e))?;
            stream.samples.push((ts, sm, body));
        }
        idx += 1;
    }
    Ok((streams, idx))
}

/// Splits a sample line's remainder into `(structured metadata JSON, body)`
/// (issue #249).
///
/// After the offset token, if what follows begins with `sm{`, everything
/// through the MATCHING `}` is that entry's structured metadata — parsed by
/// the same [`parse_labelset`] the stream header uses and rendered to
/// canonical sorted-key JSON by the same [`labels_to_json`], so the corpus
/// cannot disagree with the store about what a metadata set means. The body
/// is the remainder, `trim_start`ed.
///
/// `sm{}` is the explicit-empty form, and it is the ESCAPE for a body that
/// must itself begin with `sm{`. An absent token yields `""` — never `"{}"`
/// — which is the stored representation of "no structured metadata".
fn parse_sample_metadata(rest: &str) -> Result<(String, String), String> {
    // `split_once` leaves the separator's trailing run, so the token starts
    // after a trim — not at byte 0.
    let rest = rest.trim_start();
    let Some(after) = rest.strip_prefix("sm") else {
        return Ok((String::new(), rest.to_string()));
    };
    if !after.starts_with('{') {
        return Ok((String::new(), rest.to_string()));
    }
    let (pairs, consumed) = parse_labelset(after)?;
    let body = after[consumed..].trim_start().to_string();
    Ok((labels_to_json(&pairs), body))
}

/// Strips the `eval`/`eval_ordered`/`eval_fail`/`eval_approx` verb;
/// returns `(mode, "instant at <T> <query>")`.
///
/// `eval_approx` is matched BEFORE `eval `, because the verbs are matched
/// by prefix and `"eval_approx "` does not start with `"eval "` — the
/// ordering is what the two existing underscore verbs already rely on.
/// Its tolerance token is consumed by [`parse_eval`], not here, so this
/// function keeps returning a pair.
fn strip_eval_prefix(directive: &str) -> Option<(EvalMode, &str)> {
    if let Some(rest) = directive.strip_prefix("eval_ordered ") {
        Some((EvalMode::Ordered, rest))
    } else if let Some(rest) = directive.strip_prefix("eval_fail ") {
        Some((EvalMode::Fail, rest))
    } else if let Some(rest) = directive.strip_prefix("eval_approx ") {
        Some((EvalMode::Approx, rest))
    } else if let Some(rest) = directive.strip_prefix("eval ") {
        Some((EvalMode::Value, rest))
    } else {
        None
    }
}

/// **`eval_approx` is admitted only for a query the DATABASE aggregates**
/// (issue #507, review round 2; since issue #624, part 4b, a reduced plan).
///
/// The condition is whether the planner lowers the aggregation, and the
/// only thing that knows is the planner — so this PLANS the entry's own
/// query at the entry's own window and requires `MetricValue::Reduced`.
///
/// **Asking the planner rather than restating it** is what stops this
/// drifting from `plan.rs`'s `reduced_unwrap_route`: a change to it moves
/// this check with it.
///
/// A tolerance that could be written on any entry would be reached for
/// whenever an unrelated comparison failed. The refusal names what it saw.
fn approx_query_lowers(query: &str, spec: QuerySpec) -> Result<(), String> {
    use pulsus_read::logql::sql::MetricValue;
    let expr = pulsus_logql::parse(query).map_err(|e| format!("eval_approx: {e}"))?;
    let params = QueryParams {
        spec,
        limit: 100,
        direction: Direction::Backward,
    };
    let planned = plan(&expr, &params, &ctx()).map_err(|e| format!("eval_approx: {e}"))?;
    let leaves: Vec<&MetricPlan> = match &planned {
        Plan::Metric(mp) => vec![mp],
        Plan::MetricBinary(node) => node.leaves(),
        Plan::Streams(_) => Vec::new(),
    };
    if leaves.is_empty() {
        return Err(
            "eval_approx applies to a range aggregation the database can compute; this query \
             has none"
                .to_string(),
        );
    }
    let client_side: Vec<String> = leaves
        .iter()
        .filter(|mp| !matches!(mp.value, MetricValue::Reduced(_)))
        .map(|mp| format!("{} ({})", mp.op, mp.routing.reason))
        .collect();
    if !client_side.is_empty() {
        return Err(format!(
            "eval_approx is admitted only where the aggregation moves to the database, so its \
             summation order is the database's; this query is evaluated here instead: {}",
            client_side.join(", ")
        ));
    }
    Ok(())
}

fn parse_eval(
    file: &str,
    (mode, rest): (EvalMode, &str),
    lines: &[&str],
    directive_idx: usize,
) -> Result<(EvalCmd, usize), String> {
    // Issue #507: `eval_approx` carries its tolerance between the verb
    // and the window, so it is consumed here and every other verb sees the
    // `rest` it saw before — the whole grammar below is untouched.
    let (tolerance, rest) = if mode == EvalMode::Approx {
        let (tok, tail) = rest.split_once(char::is_whitespace).ok_or_else(|| {
            fmt_err(
                file,
                directive_idx,
                "eval_approx needs `<tolerance> instant at <T> <query>`".into(),
            )
        })?;
        let tolerance: f64 = tok.parse().map_err(|error| {
            fmt_err(
                file,
                directive_idx,
                format!("eval_approx tolerance {tok:?} is not a number: {error}"),
            )
        })?;
        if !tolerance.is_finite() || tolerance < 0.0 {
            return Err(fmt_err(
                file,
                directive_idx,
                format!("eval_approx tolerance must be finite and non-negative, got {tok:?}"),
            ));
        }
        (Some(tolerance), tail.trim_start())
    } else {
        (None, rest)
    };
    let (at_ns, range, detected, query) = if let Some(rest) = rest.strip_prefix("instant at ") {
        let (at_tok, query) = rest
            .split_once(char::is_whitespace)
            .ok_or_else(|| fmt_err(file, directive_idx, "eval needs `<T> <query>`".into()))?;
        let at_ns = parse_duration_ns(at_tok).map_err(|e| fmt_err(file, directive_idx, e))?;
        (at_ns, None, None, query.trim().to_string())
    } else if let Some(rest) = rest.strip_prefix("detected at ") {
        // Issue #244: `eval detected at <T> [line_limit=<N>]
        // [field_limit=<N>] <query>`. `eval_ordered`/`eval_fail` have no
        // detected form — the grammar rejects them file-fatally.
        if mode != EvalMode::Value {
            return Err(fmt_err(
                file,
                directive_idx,
                "`detected` evals support only the plain `eval` verb (`eval_ordered`/`eval_fail \
                 detected` are not part of the grammar)"
                    .into(),
            ));
        }
        let (at_tok, mut tail) = rest.split_once(char::is_whitespace).ok_or_else(|| {
            fmt_err(
                file,
                directive_idx,
                "eval detected needs `<T> [line_limit=<N>] [field_limit=<N>] <query>`".into(),
            )
        })?;
        let at_ns = parse_duration_ns(at_tok).map_err(|e| fmt_err(file, directive_idx, e))?;
        let mut line_limit: Option<u32> = None;
        let mut field_limit: Option<u32> = None;
        loop {
            let trimmed = tail.trim_start();
            let key = if trimmed.starts_with("line_limit=") {
                "line_limit"
            } else if trimmed.starts_with("field_limit=") {
                "field_limit"
            } else {
                tail = trimmed;
                break;
            };
            let (tok, next_tail) = trimmed.split_once(char::is_whitespace).ok_or_else(|| {
                fmt_err(
                    file,
                    directive_idx,
                    format!("eval detected: `{key}=` must be followed by the query"),
                )
            })?;
            let value_str = &tok[key.len() + 1..];
            let value: u32 = value_str.parse().map_err(|_| {
                fmt_err(
                    file,
                    directive_idx,
                    format!("eval detected: {key} needs a positive integer, got {value_str:?}"),
                )
            })?;
            if value == 0 || value > 5000 {
                return Err(fmt_err(
                    file,
                    directive_idx,
                    format!("eval detected: {key} must be in 1..=5000, got {value}"),
                ));
            }
            let slot = if key == "line_limit" {
                &mut line_limit
            } else {
                &mut field_limit
            };
            if slot.is_some() {
                return Err(fmt_err(
                    file,
                    directive_idx,
                    format!("eval detected: repeated {key}"),
                ));
            }
            *slot = Some(value);
            tail = next_tail;
        }
        if !tail.starts_with('{') {
            return Err(fmt_err(
                file,
                directive_idx,
                format!("eval detected: the query must start with `{{`, got {tail:?}"),
            ));
        }
        (
            at_ns,
            None,
            Some(DetectedEval {
                line_limit: line_limit.unwrap_or(100),
                field_limit: field_limit.unwrap_or(1000),
            }),
            tail.to_string(),
        )
    } else if let Some(rest) = rest.strip_prefix("range from ") {
        // `<T0> to <T1> step <S> <query>` (issue #227). The query may contain
        // spaces, so split off exactly the 5 fixed grid tokens first.
        let parts: Vec<&str> = rest.splitn(6, ' ').collect();
        if parts.len() != 6 || parts[1] != "to" || parts[3] != "step" {
            return Err(fmt_err(
                file,
                directive_idx,
                "eval range needs `from <T0> to <T1> step <S> <query>`".into(),
            ));
        }
        let start_ns = parse_duration_ns(parts[0]).map_err(|e| fmt_err(file, directive_idx, e))?;
        let end_ns = parse_duration_ns(parts[2]).map_err(|e| fmt_err(file, directive_idx, e))?;
        let step_i = parse_duration_ns(parts[4]).map_err(|e| fmt_err(file, directive_idx, e))?;
        if step_i <= 0 {
            return Err(fmt_err(
                file,
                directive_idx,
                "eval range step must be > 0".into(),
            ));
        }
        (
            0,
            Some(RangeEval {
                start_ns,
                end_ns,
                step_ns: step_i as u64,
            }),
            None,
            parts[5].trim().to_string(),
        )
    } else {
        return Err(fmt_err(
            file,
            directive_idx,
            "only `instant at <T>`, `detected at <T>` and `range from <T0> to <T1> step <S>` \
             evals are supported"
                .into(),
        ));
    };

    let mut expected = Vec::new();
    let mut expected_warnings: Vec<String> = Vec::new();
    let mut fail_msg = None;
    let mut idx = directive_idx + 1;
    while idx < lines.len() {
        let raw = lines[idx];
        if raw.trim().is_empty() {
            idx += 1;
            break;
        }
        if !is_indented(raw) {
            break;
        }
        let content = raw.trim();
        if content.starts_with('#') {
            idx += 1;
            continue;
        }
        // Issue #277: `warning: <text>` inside an `eval`/`eval_ordered`
        // block. Rejected file-fatally on `eval_fail`, which owns
        // `msg:`/`msg_exact:` — a query that ERRORS produces no response
        // envelope, so a warning assertion there could never be
        // satisfied and is a mistake rather than an expectation.
        if let Some(warning) = content.strip_prefix("warning:") {
            if mode == EvalMode::Fail {
                return Err(fmt_err(
                    file,
                    idx,
                    "eval_fail carries `msg:`/`msg_exact:`, never `warning:` (a failing query \
                     emits no warnings envelope)"
                        .into(),
                ));
            }
            let warning = warning.trim();
            if warning.is_empty() {
                return Err(fmt_err(
                    file,
                    idx,
                    "`warning:` line has an empty value".into(),
                ));
            }
            expected_warnings.push(warning.to_string());
            idx += 1;
            continue;
        }
        if mode == EvalMode::Fail {
            // Exactly ONE assert line per eval_fail; `msg_exact:` first
            // (note `"msg_exact:".strip_prefix("msg:")` is None — the
            // fourth byte is `_` — so the order is for clarity only).
            let assert = if let Some(msg) = content.strip_prefix("msg_exact:") {
                FailAssert::Exact(msg.trim().to_string())
            } else if let Some(msg) = content.strip_prefix("msg:") {
                FailAssert::Contains(msg.trim().to_string())
            } else {
                return Err(fmt_err(
                    file,
                    idx,
                    format!(
                        "eval_fail expects a `msg: <substring>` or `msg_exact: <text>` line, \
                         got {content:?}"
                    ),
                ));
            };
            let value = match &assert {
                FailAssert::Contains(v) | FailAssert::Exact(v) => v,
            };
            if value.is_empty() {
                return Err(fmt_err(
                    file,
                    idx,
                    "eval_fail assert line has an empty value".into(),
                ));
            }
            if fail_msg.is_some() {
                return Err(fmt_err(
                    file,
                    idx,
                    "eval_fail carries more than one assert line (exactly one \
                     `msg:`/`msg_exact:` is required)"
                        .into(),
                ));
            }
            fail_msg = Some(assert);
        } else {
            expected.push(content.to_string());
        }
        idx += 1;
    }

    // The control that stops the tolerance being reached for: it is
    // admitted only where the database chooses the summation order, which
    // is the PLANNER's answer over this entry's own window.
    if mode == EvalMode::Approx {
        let spec = match range {
            Some(r) => QuerySpec::Range {
                start_ns: r.start_ns,
                end_ns: r.end_ns,
                step_ns: r.step_ns,
            },
            None => QuerySpec::Instant { at_ns },
        };
        if let Err(e) = approx_query_lowers(&query, spec) {
            return Err(fmt_err(file, directive_idx, e));
        }
    }
    if mode == EvalMode::Fail && fail_msg.is_none() {
        return Err(fmt_err(
            file,
            directive_idx,
            "eval_fail requires exactly one `msg: <substring>` or `msg_exact: <text>` line".into(),
        ));
    }

    Ok((
        EvalCmd {
            line: directive_idx + 1,
            at_ns,
            range,
            detected,
            mode,
            query,
            expected,
            fail_msg,
            tolerance,
            expected_warnings,
        },
        idx,
    ))
}

fn fmt_err(file: &str, idx: usize, msg: String) -> String {
    format!("{file}:{}: {msg}", idx + 1)
}

// ---------------------------------------------------------------------
// The hermetic store.
// ---------------------------------------------------------------------

#[derive(Debug, Clone)]
struct StoredStream {
    fingerprint: u128,
    base: Vec<(String, String)>,
    /// `(timestamp_ns, structured metadata JSON, body)` — see
    /// [`StreamSpec::samples`].
    samples: Vec<(i64, String, String)>,
}

#[derive(Debug, Default)]
pub struct Store {
    meta: HashMap<Fingerprint, StreamMetaRow>,
    rows: Vec<MetricScanRow>,
    streams: Vec<StoredStream>,
    next_fp: u64,
}

impl Store {
    fn clear(&mut self) {
        self.meta.clear();
        self.rows.clear();
        self.streams.clear();
        // fingerprints stay monotone across a clear (identity is irrelevant
        // to the pure functions; distinctness is all that matters).
    }

    fn load(&mut self, streams: &[StreamSpec]) {
        for spec in streams {
            self.next_fp += 1;
            let fp = self.next_fp;
            let mut base = spec.labels.clone();
            base.sort();
            self.meta.insert(
                Fingerprint::from_raw(u128::from(fp)),
                StreamMetaRow {
                    fingerprint: Fingerprint::from_raw(u128::from(fp)),
                    service: spec.service.clone(),
                    labels: labels_to_json(&spec.labels),
                },
            );
            for (ts, sm, body) in &spec.samples {
                self.rows.push(MetricScanRow {
                    fingerprint: Fingerprint::from_raw(u128::from(fp)),
                    timestamp_ns: *ts,
                    body: body.clone(),
                    structured_metadata: sm.clone(),
                    rx: Vec::new(),
                });
            }
            self.streams.push(StoredStream {
                fingerprint: u128::from(fp),
                base,
                samples: spec.samples.clone(),
            });
        }
    }
}

// ---------------------------------------------------------------------
// Evaluation.
// ---------------------------------------------------------------------

/// A resolved query result — log streams, a metric value, or a
/// detected-fields table (issue #244).
enum Outcome {
    /// `(sorted labels, timestamp_ns, line)` per surviving entry.
    Streams(Vec<StreamEntry>),
    /// The metric result and the [`pulsus_read::Warnings`] the evaluation
    /// accumulated, already rendered in wire order (issue #277). Log and
    /// detected-field queries have no warnings surface at all, so their
    /// arms carry none.
    Metric(QueryResult, Vec<String>),
    /// Label-sorted `/detected_fields` entries (issue #244).
    Detected(Vec<DetectedFieldOut>),
}

/// Issue #244, `eval detected` step (d): every loaded sample across the
/// section's WHOLE unfiltered stream set must carry a distinct timestamp
/// (authoring rule A2) — newest-first feeding order is otherwise
/// underdetermined where the engine's keyset order would consult the raw
/// body. A duplicate is a GRAMMAR error (file-fatal), never a case
/// failure.
fn validate_distinct_timestamps(store: &Store) -> Result<(), String> {
    let mut seen: HashMap<i64, ()> = HashMap::new();
    for stream in &store.streams {
        for (ts, _, _) in &stream.samples {
            if seen.insert(*ts, ()).is_some() {
                return Err(format!(
                    "eval detected requires distinct timestamps across every loaded sample \
                     (authoring rule A2); {ts}ns is loaded twice"
                ));
            }
        }
    }
    Ok(())
}

/// Issue #244: replays `/detected_fields` over the loaded section through
/// the engine's own [`DetectedFieldsProbe`] (the production accumulator +
/// feeder). Matchers are NOT applied — the section's loaded streams ARE
/// the query scope (the module-doc contract: the real engine resolves
/// matchers in stage-1 SQL, which this hermetic runner does not execute);
/// only the pipeline runs. Feeding order is newest-first by
/// `timestamp_ns` DESC, ties `(fingerprint, body)` ASC — the engine's
/// stage-3 `ORDER BY … DESC` under `Direction::Backward`, the reference's
/// `Direction: logproto.BACKWARD`.
fn evaluate_detected(
    store: &Store,
    query: &str,
    de: DetectedEval,
    at_ns: i64,
) -> Result<Outcome, String> {
    // (a) parse; a metric expression is a case failure with the engine's
    // own text — issue #278 takes that rejection from the PLANNER rather
    // than restating it here (the two strings were already identical).
    let expr = parse(query).map_err(|e| e.to_string())?;
    reject_metadata_for_label_leg(store, "`eval detected`")?;
    // (b) plan, mirroring `exec.rs`'s `/detected_fields` entry, then
    // compile the PLANNED pipeline; a compile error is a case failure.
    //
    // The bounds are INERT — the runner feeds every loaded row whatever
    // the window says (the module-doc contract: dataset == query scope).
    // They exist only so `plan()` sees the same request shape the engine
    // builds, and so the pushed-down line filters land in `sp.pipeline`
    // where this runner can execute them.
    let qp = QueryParams {
        spec: QuerySpec::Range {
            start_ns: 0,
            end_ns: at_ns,
            step_ns: 1_000_000_000,
        },
        limit: de.line_limit,
        direction: Direction::Backward,
    };
    let sp = match plan(&expr, &qp, &ctx()).map_err(|e| e.to_string())? {
        Plan::Streams(sp) => sp,
        _ => {
            return Err(
                "detected_fields requires a log stream selector query (a metric query has no \
                 per-entry fields)"
                    .to_string(),
            );
        }
    };
    let compiled = compile_for_corpus(&sp.pipeline)?;
    // (c) flatten EVERY loaded stream's samples (no matcher filtering).
    let mut rows: Vec<(u128, i64, &str)> = Vec::new();
    for stream in &store.streams {
        for (ts, _sm, body) in &stream.samples {
            rows.push((stream.fingerprint, *ts, body.as_str()));
        }
    }
    // (e) newest-first by timestamp DESC, ties (fingerprint, body) ASC.
    rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| (a.0, a.2).cmp(&(b.0, b.2))));
    // (f) every loaded stream is registered; (g) feed in order — the
    // probe applies the `matched >= line_limit` gate. Built with the
    // PRODUCTION `MAX_DETECTED_FIELD_BYTES`.
    let mut probe = DetectedFieldsProbe::new(de.line_limit, de.field_limit);
    for stream in &store.streams {
        probe.add_stream(Fingerprint::from_raw(stream.fingerprint), &stream.base);
    }
    for (fp, ts, body) in rows {
        probe
            .feed_row(&compiled, Fingerprint::from_raw(fp), ts, body, "")
            .map_err(|e| e.to_string())?;
    }
    // (h) a budget-capped case is a case failure — no corpus expectation
    // may depend on the byte budget.
    let (fields, retention_capped) = probe.finish();
    if retention_capped {
        return Err("retention capped — a corpus case must not depend on the byte budget".into());
    }
    Ok(Outcome::Detected(fields))
}

/// The runner's STREAMS and `detected` legs evaluate `CompiledPipeline::run`
/// over the stream's base labels only — they do not merge structured
/// metadata, because issue #249 extended the DSL for the METRIC path and
/// deliberately did not touch the streams evaluator.
///
/// A silently metadata-blind streams eval would answer a `sm{...}`-bearing
/// section with the wrong label set and look like a corpus value that simply
/// disagreed. So it is a GRAMMAR error (file-fatal) instead: a section whose
/// `load` carries structured metadata may only be evaluated by metric
/// queries until the streams leg is taught the merge.
fn reject_metadata_for_label_leg(store: &Store, leg: &str) -> Result<(), String> {
    if store
        .streams
        .iter()
        .any(|s| s.samples.iter().any(|(_, sm, _)| !sm.is_empty()))
    {
        return Err(format!(
            "{leg} evals are structured-metadata-blind in this runner (issue #249 extended the \
             DSL for the metric path only); this section's `load` carries `sm{{...}}`"
        ));
    }
    Ok(())
}

fn evaluate(store: &Store, query: &str, spec: QuerySpec) -> Result<Outcome, String> {
    let expr = parse(query).map_err(|e| e.to_string())?;
    match &expr {
        Expr::Log(_) => {
            if matches!(spec, QuerySpec::Range { .. }) {
                return Err("a `range` eval requires a metric query".to_string());
            }
            reject_metadata_for_label_leg(store, "streams")?;
            // Issue #278: through `plan()`, the real chain — the range
            // rejection and the metadata refusal stay AHEAD of it so no
            // committed `eval_fail` row's message changes.
            let params = QueryParams {
                spec,
                limit: 100,
                direction: Direction::Backward,
            };
            let sp = match plan(&expr, &params, &ctx()).map_err(|e| e.to_string())? {
                Plan::Streams(sp) => sp,
                _ => return Err("a log expression planned to a metric query".to_string()),
            };
            let compiled = compile_for_corpus(&sp.pipeline)?;
            let mut out = Vec::new();
            for stream in &store.streams {
                for (ts, _sm, body) in &stream.samples {
                    if let Some(entry) = compiled
                        .run(body, &stream.base, *ts)
                        .map_err(|e| e.to_string())?
                    {
                        let mut labels: Vec<(String, String)> = entry
                            .labels
                            .iter()
                            .map(|(k, v)| (k.to_string(), v.to_string()))
                            .collect();
                        labels.sort();
                        out.push((labels, *ts, entry.line.into_owned()));
                    }
                }
            }
            Ok(Outcome::Streams(out))
        }
        Expr::Metric(_) => {
            let params = QueryParams {
                spec,
                limit: 100,
                direction: Direction::Backward,
            };
            let mut warnings = Warnings::new();
            // Issue #236: the final-result series gate the engine applies
            // to an untagged request on its `Plan::Metric`/`Plan::MetricBinary` arms, so
            // corpus `eval_fail` cases can pin the reference's verbatim
            // `maximum number of series (500) …` body. Applied here and
            // never inside `eval_leaf`/`eval_node`, mirroring the engine:
            // intermediates are uncapped.
            //
            // Issue #277: and the gate is skipped for a ROOT
            // `variants(...)` through the engine's OWN predicate
            // (`final_series_gate_applies`), never a copy of it — that
            // root is capped per variant and skips-with-a-warning
            // instead.
            let result = match plan(&expr, &params, &ctx()).map_err(|e| e.to_string())? {
                Plan::Metric(mp) => {
                    let result = eval_leaf(&mp, store)?;
                    ensure_result_series(&result).map_err(|e| e.to_string())?;
                    result
                }
                Plan::MetricBinary(node) => {
                    let result = eval_node(&node, store, &mut warnings)?;
                    if final_series_gate_applies(&node) {
                        ensure_result_series(&result).map_err(|e| e.to_string())?;
                    }
                    result
                }
                Plan::Streams(_) => {
                    return Err("a metric expression planned to a streams query".to_string());
                }
            };
            Ok(Outcome::Metric(result, warnings.as_strings()))
        }
    }
}

/// Evaluates one metric leaf over the store — the engine's exact
/// post-fetch sequence (compile → aggregate → vector aggs).
///
/// **A plan with no client aggregation is evaluated down the fallback the
/// engine itself takes** (issue #507). Since W2 a clean bucketed chain
/// lowers the aggregation into SQL and plans `client: None`; this runner
/// holds its rows in memory and never issues a statement, so it cannot
/// execute that path. It builds the client aggregation the lowered chain
/// is equivalent to — `bucketed_fallback_client_agg`, the SAME function
/// the engine's capability join uses — and evaluates that.
///
/// So the corpus checks the ANSWER these queries must give and does not
/// check that the lowered statement gives it. That second half is the
/// live differential's, and the two are not interchangeable: a defect in
/// the grid column would leave this suite green.
fn eval_leaf(mp: &MetricPlan, store: &Store) -> Result<QueryResult, String> {
    let fallback;
    let client = match mp.client.as_ref() {
        Some(client) => client,
        None => {
            // **Which fallback depends on what the plan lowers.** A
            // counting plan is equivalent to an empty pipeline; an
            // unwrapped one is not, and taking the counting fallback for
            // it answers the SAMPLE COUNT instead of the aggregate —
            // measured at three where the answer is `0.6000000000000001`
            // (review round 2, found by the first corpus entry that
            // lowers).
            //
            // **Issue #544: a plan whose metadata filter compiled into
            // the statement carries the stage it would have had**, and
            // that stage is the one to take — it holds the filter. The
            // empty-pipeline counting fallback would filter nothing and
            // answer the whole window: measured on the corpus's
            // `count_over_time({service_name="sm"} | trace="a" [5m])`,
            // four series where the answer is two.
            fallback = match mp
                .metadata_lowering
                .as_ref()
                .and_then(|m| m.client_without_lowering.clone())
            {
                Some(restored) => restored,
                None => match &mp.value {
                    pulsus_read::logql::sql::MetricValue::Shaped(_) => {
                        bucketed_fallback_client_agg(mp)
                    }
                    // Issue #624, part 2: a staged plan carries the
                    // aggregation today's route runs.
                    pulsus_read::logql::sql::MetricValue::Staged(staged) => {
                        staged.todays_route.clone()
                    }
                    // Issue #624, part 4: so does a reduced one.
                    pulsus_read::logql::sql::MetricValue::Reduced(reduced) => {
                        reduced.todays_route.clone()
                    }
                },
            };
            &fallback
        }
    };
    let compiled = compile_for_corpus(&client.pipeline)?;
    // Issue #236 Part B: the folded seam, so the corpus exercises the
    // engine's ACTUAL sequence — innermost aggregation folded at the leaf
    // on a range query, the remaining prefix materialised — rather than a
    // materialising approximation of it.
    run_client_agg_rows_folded(
        &store.rows,
        &compiled,
        &store.meta,
        client,
        match mp.step_ns {
            // Issue #624, part 5: an instant query lowered at its one grid
            // point is evaluated as the instant query it answers.
            Some(_) if mp.answers_instant() => ClientWindow::Instant {
                start_ns: mp.start_ns,
                end_ns: mp.end_ns,
            },
            Some(step_ns) => ClientWindow::Range {
                grid_start_ns: mp.grid_start_ns,
                end_ns: mp.end_ns,
                step_ns,
                range_ns: mp.range_ns,
                // Issue #343: the plan's bounds are already offset-shifted.
                offset_ns: mp.offset_ns,
            },
            None => ClientWindow::Instant {
                start_ns: mp.grid_start_ns,
                end_ns: mp.end_ns,
            },
        },
        mp.rate_window_ns,
        &mp.vector_aggs,
    )
    .map_err(|e| e.to_string())
}

/// Issue #272: a post-order fold over a value stack, mirroring the
/// engine's `run_metric_node`. Left-to-right post-order evaluates `lhs`'s
/// whole subtree before `rhs`'s, so every corpus expectation is
/// unchanged.
pub fn eval_node(
    node: &MetricNode,
    store: &Store,
    warnings: &mut Warnings,
) -> Result<QueryResult, String> {
    let mut nodes = Vec::new();
    pulsus_logql::walk::postorder_into::<pulsus_read::logql::MetricNodeScc>(node, &mut nodes);
    let mut vals: Vec<QueryResult> = Vec::with_capacity(nodes.len());
    for node in nodes {
        let value = match node {
            MetricNode::Scalar(v) => QueryResult::Scalar(*v),
            MetricNode::VectorLit { value, window } => {
                materialize_vector_lit(*value, window).map_err(|e| e.to_string())?
            }
            MetricNode::Leaf(mp) => eval_leaf(mp, store)?,
            MetricNode::Binary {
                op,
                return_bool,
                matching,
                ..
            } => {
                let right = vals.pop().expect("post-order pushes rhs");
                let left = vals.pop().expect("post-order pushes lhs");
                combine_binary(*op, *return_bool, matching.as_ref(), left, right)
                    .map_err(|e| e.to_string())?
            }
            MetricNode::VectorAgg { aggs, .. } => {
                let inner = vals.pop().expect("post-order pushes inner");
                apply_vector_aggs(inner, aggs).map_err(|e| e.to_string())?
            }
            // `label_replace(...)` (issue #276): the engine's exact
            // post-fetch transform, charging path included.
            MetricNode::LabelReplace { spec, .. } => {
                let inner = vals.pop().expect("post-order pushes inner");
                apply_label_replace(inner, spec).map_err(|e| e.to_string())?
            }
            // Issue #873: the database counts, and there is none here.
            MetricNode::Compare(_) => return Err("compare() needs a database".to_string()),
            // `variants(...) of (...)` (issue #221): the pure twin of the
            // live engine's fan-out — the SAME `VariantArena` +
            // `VariantsAggState`, so corpus cases exercise the identical
            // charging path. The common pipeline comes from the scan plan
            // (already truncated at any dead common-range `unwrap`).
            MetricNode::Variants { scan, variants, .. } => {
                // Issue #278: the ONE leg `compile_for_corpus` cannot
                // reach. `VariantArena::build` compiles the COMMON
                // pipeline itself (`variants.rs:513`) with the pushdown
                // ACTIVE — correct in production, where stage-3 SQL
                // applies those filters, and wrong here, where nothing
                // does. A hermetic case would silently not apply them,
                // so it is refused instead of answered.
                if !scan.extra_predicates.is_empty() {
                    return Err(format!(
                        "issue #278: the variants COMMON range carries {} line filter(s) the \
                         planner pushes into SQL, and `VariantArena::build` compiles the common \
                         pipeline with the pushdown active, below this runner's reach. A \
                         hermetic case would silently not apply them. Use a label filter on the \
                         common side (b13_variants.test W11/W12) or cover the case on the live \
                         path.",
                        scan.extra_predicates.len()
                    ));
                }
                let common = scan
                    .client
                    .as_ref()
                    .ok_or_else(|| "variants scan plan must be client-aggregated".to_string())?;
                run_variants_rows(
                    &store.rows,
                    &store.meta,
                    &common.pipeline,
                    variants,
                    warnings,
                )
                .map_err(|e| e.to_string())?
            }
        };
        vals.push(value);
    }
    Ok(vals.pop().expect("a post-order fold leaves one value"))
}

// ---------------------------------------------------------------------
// Comparison.
// ---------------------------------------------------------------------

fn judge(cmd: &EvalCmd, outcome: Result<Outcome, String>) -> (bool, String) {
    match cmd.mode {
        EvalMode::Fail => match outcome {
            Ok(_) => (
                false,
                "eval_fail expected the query to error but it succeeded".to_string(),
            ),
            Err(text) => match &cmd.fail_msg {
                Some(FailAssert::Contains(m)) if !text.contains(m.as_str()) => (
                    false,
                    format!("error {text:?} does not contain the required substring {m:?}"),
                ),
                Some(FailAssert::Exact(m)) if text != *m => (
                    false,
                    format!("error {text:?} != the required exact text {m:?}"),
                ),
                _ => (true, String::new()),
            },
        },
        EvalMode::Value | EvalMode::Ordered | EvalMode::Approx => match outcome {
            Err(text) => (false, format!("query errored: {text}")),
            Ok(Outcome::Streams(actual)) => {
                judge_warnings(cmd, &[], compare_streams(&cmd.expected, actual))
            }
            Ok(Outcome::Metric(result, warnings)) => {
                judge_warnings(cmd, &warnings, compare_metric(cmd, result))
            }
            Ok(Outcome::Detected(fields)) => {
                judge_warnings(cmd, &[], compare_detected(&cmd.expected, &fields))
            }
        },
    }
}

/// Issue #277: folds the `warning:` assertion into a case's verdict.
/// EXACT equality including ORDER — the reference renders its warning set
/// byte-lexicographically (`pkg/logqlmodel/metadata/context.go:80-92 @
/// grafana/loki v3.7.4 b318f2829f0ae2094ab3a1e90780450e9e4b03be`), so a
/// case that pins two warnings pins their sequence too. A case with no
/// `warning:` line asserts the query emitted NONE.
fn judge_warnings(cmd: &EvalCmd, actual: &[String], value: (bool, String)) -> (bool, String) {
    if cmd.expected_warnings == actual {
        return value;
    }
    let detail = format!(
        "warnings mismatch:\n  want ({}): {:?}\n  got  ({}): {:?}",
        cmd.expected_warnings.len(),
        cmd.expected_warnings,
        actual.len(),
        actual,
    );
    // A value mismatch is reported alongside, never hidden by, the
    // warning mismatch.
    match value {
        (true, _) => (false, detail),
        (false, d) => (false, format!("{detail}\n{d}")),
    }
}

/// Issue #244: compares a detected-fields table as an ORDERED list (the
/// engine sorts by label; expected blocks must be label-sorted —
/// authoring rule A4). One expected line per field: `<label> <type>
/// <cardinality> <parsers>`, exactly four whitespace-delimited tokens;
/// `<parsers>` is `-` or a comma-separated list of `json`/`logfmt` in
/// encounter order.
fn compare_detected(expected: &[String], actual: &[DetectedFieldOut]) -> (bool, String) {
    let mut want: Vec<(String, String, u64, Vec<String>)> = Vec::new();
    for line in expected {
        match parse_expected_detected(line) {
            Ok(e) => want.push(e),
            Err(e) => return (false, format!("bad expected detected line: {e}")),
        }
    }
    let got: Vec<(String, String, u64, Vec<String>)> = actual
        .iter()
        .map(|field| {
            (
                field.label.clone(),
                field.field_type.to_string(),
                field.cardinality,
                field.parsers.iter().map(|p| p.to_string()).collect(),
            )
        })
        .collect();
    if want == got {
        (true, String::new())
    } else {
        let fmt = |items: &[(String, String, u64, Vec<String>)]| {
            items
                .iter()
                .map(|(label, kind, cardinality, parsers)| {
                    let parsers = if parsers.is_empty() {
                        "-".to_string()
                    } else {
                        parsers.join(",")
                    };
                    format!("{label} {kind} {cardinality} {parsers}")
                })
                .collect::<Vec<_>>()
                .join("; ")
        };
        (
            false,
            format!(
                "detected fields mismatch:\n  want ({}): {}\n  got  ({}): {}",
                want.len(),
                fmt(&want),
                got.len(),
                fmt(&got),
            ),
        )
    }
}

fn parse_expected_detected(line: &str) -> Result<(String, String, u64, Vec<String>), String> {
    let toks: Vec<&str> = line.split_whitespace().collect();
    if toks.len() != 4 {
        return Err(format!(
            "expected exactly `<label> <type> <cardinality> <parsers>`: {line:?}"
        ));
    }
    let cardinality: u64 = toks[2]
        .parse()
        .map_err(|e| format!("bad cardinality {:?}: {e}", toks[2]))?;
    let parsers: Vec<String> = if toks[3] == "-" {
        Vec::new()
    } else {
        toks[3]
            .split(',')
            .map(|pattern| {
                if pattern == "json" || pattern == "logfmt" {
                    Ok(pattern.to_string())
                } else {
                    Err(format!("unknown parser {pattern:?} (json/logfmt or `-`)"))
                }
            })
            .collect::<Result<_, String>>()?
    };
    Ok((
        toks[0].to_string(),
        toks[1].to_string(),
        cardinality,
        parsers,
    ))
}

fn compare_streams(expected: &[String], actual: Vec<StreamEntry>) -> (bool, String) {
    let mut want = Vec::new();
    for line in expected {
        match parse_expected_stream(line) {
            Ok(e) => want.push(e),
            Err(e) => return (false, format!("bad expected stream line: {e}")),
        }
    }
    let mut got = actual;
    want.sort();
    got.sort();
    if want == got {
        (true, String::new())
    } else {
        (
            false,
            format!(
                "streams mismatch:\n  want ({}): {}\n  got  ({}): {}",
                want.len(),
                fmt_streams(&want),
                got.len(),
                fmt_streams(&got),
            ),
        )
    }
}

/// Parses one corpus `{labels} <ts> <line>` expectation. Public so the
/// live replay (issue #352 step 3) reads expectations through the SAME
/// parser the hermetic corpus uses — a second reader would be a second
/// source of truth for what the corpus says.
pub fn parse_expected_stream(line: &str) -> Result<StreamEntry, String> {
    let (mut labels, consumed) = parse_labelset(line)?;
    labels.sort();
    let rest = line[consumed..].trim_start();
    let (ts_tok, body) = rest
        .split_once(char::is_whitespace)
        .ok_or_else(|| format!("expected `{{labels}} <ts> <line>`: {line:?}"))?;
    let ts = parse_duration_ns(ts_tok)?;
    Ok((labels, ts, body.trim_start().to_string()))
}

fn fmt_streams(items: &[StreamEntry]) -> String {
    items
        .iter()
        .map(|(l, ts, line)| format!("{} @{ts} {line:?}", fmt_labels(l)))
        .collect::<Vec<_>>()
        .join("; ")
}

fn compare_metric(cmd: &EvalCmd, result: QueryResult) -> (bool, String) {
    match result {
        QueryResult::Vector(items) => {
            let mut actual: Vec<VectorEntry> = items
                .into_iter()
                .map(|series| {
                    let mut labels = series.labels;
                    labels.sort();
                    (labels, series.value)
                })
                .collect();
            let mut want: Vec<VectorEntry> = Vec::new();
            for line in &cmd.expected {
                match parse_expected_vector(line) {
                    Ok(e) => want.push(e),
                    Err(e) => return (false, format!("bad expected vector line: {e}")),
                }
            }
            if cmd.mode == EvalMode::Ordered {
                compare_vector_ordered(&want, &actual, cmd.tolerance)
            } else {
                want.sort_by(|a, b| a.0.cmp(&b.0));
                actual.sort_by(|a, b| a.0.cmp(&b.0));
                compare_vector_ordered(&want, &actual, cmd.tolerance)
            }
        }
        QueryResult::Scalar(v) => {
            if cmd.expected.len() != 1 {
                return (
                    false,
                    format!(
                        "scalar result expects exactly one bare value line, got {:?}",
                        cmd.expected
                    ),
                );
            }
            match cmd.expected[0].trim().parse::<f64>() {
                Ok(want) if values_agree(want, v, cmd.tolerance) => (true, String::new()),
                Ok(want) => (false, format!("scalar mismatch: got {v}, want {want}")),
                Err(e) => (
                    false,
                    format!("bad expected scalar {:?}: {e}", cmd.expected[0]),
                ),
            }
        }
        QueryResult::Matrix(series) => compare_matrix(&cmd.expected, series, cmd.tolerance),
        other => (
            false,
            format!("unexpected result kind for an instant eval: {other:?}"),
        ),
    }
}

/// Compares a range (`eval range`) matrix result (issue #227): each expected
/// line is `{labels} <offset1> <value1> <offset2> <value2> ...` — the series'
/// sorted `(timestamp_ns, value)` points, compared with EXACT-f64 equality.
/// An empty window emits no point, so the offsets are explicit (gaps show as
/// missing offsets, never as zeros).
fn compare_matrix(
    expected: &[String],
    series: Vec<MatrixSeries>,
    tolerance: Option<f64>,
) -> (bool, String) {
    let mut want: Vec<(Labels, Vec<(i64, f64)>)> = Vec::new();
    for line in expected {
        match parse_expected_matrix(line) {
            Ok(e) => want.push(e),
            Err(e) => return (false, format!("bad expected matrix line: {e}")),
        }
    }
    let mut got: Vec<(Labels, Vec<(i64, f64)>)> = series
        .into_iter()
        .map(|sample| {
            let mut labels = sample.labels;
            labels.sort();
            let mut points = sample.points;
            points.sort_by_key(|(t, _)| *t);
            (labels, points)
        })
        .collect();
    want.sort_by(|a, b| a.0.cmp(&b.0));
    got.sort_by(|a, b| a.0.cmp(&b.0));
    if want.len() != got.len() {
        return (
            false,
            format!(
                "series count mismatch: got {}, want {}",
                got.len(),
                want.len()
            ),
        );
    }
    for (wanted, found) in want.iter().zip(&got) {
        if wanted.0 != found.0 {
            return (
                false,
                format!(
                    "series label mismatch: got {}, want {}",
                    fmt_labels(&found.0),
                    fmt_labels(&wanted.0)
                ),
            );
        }
        if wanted.1.len() != found.1.len() {
            return (
                false,
                format!(
                    "point count mismatch for {}: got {:?}, want {:?}",
                    fmt_labels(&wanted.0),
                    found.1,
                    wanted.1
                ),
            );
        }
        for ((wt, wv), (gt, gv)) in wanted.1.iter().zip(&found.1) {
            if wt != gt || !values_agree(*wv, *gv, tolerance) {
                return (
                    false,
                    format!(
                        "point mismatch for {}: got ({gt}, {gv}), want ({wt}, {wv})",
                        fmt_labels(&wanted.0),
                    ),
                );
            }
        }
    }
    (true, String::new())
}

fn parse_expected_matrix(line: &str) -> Result<(Labels, Vec<(i64, f64)>), String> {
    let (mut labels, consumed) = parse_labelset(line)?;
    labels.sort();
    let rest = line[consumed..].trim();
    let toks: Vec<&str> = rest.split_whitespace().collect();
    if !toks.len().is_multiple_of(2) {
        return Err(format!(
            "matrix line needs `<offset> <value>` pairs after the labels: {line:?}"
        ));
    }
    let mut points = Vec::new();
    for pair in toks.chunks(2) {
        let ts = parse_duration_ns(pair[0])?;
        let value = pair[1]
            .parse::<f64>()
            .map_err(|e| format!("bad value {:?}: {e}", pair[1]))?;
        points.push((ts, value));
    }
    Ok((labels, points))
}

/// Whether an expected value and a produced one agree (issue #507).
///
/// `None` — every verb but `eval_approx` — is the `f64::to_bits()`
/// equality this corpus has always used, reached through the same
/// comparison sites as before, so no existing entry's verdict can move.
///
/// `Some(t)` is a magnitude comparison, **and it is not weaker than the
/// exact one in any dimension that is not summation order**. Two cases
/// have to be taken out of the magnitude test to keep that true, and both
/// are live rather than defensive:
///
/// * **NaN.** `NaN <= t` is false in Rust, so a magnitude test would
///   reject a NaN against an IDENTICAL NaN, which the exact path accepts.
///   Left to the magnitude test the tolerance path would be stricter here,
///   not weaker — and stricter for a reason that has nothing to do with
///   rounding. The exact rule is the right one: a NaN is not a rounding
///   difference.
/// * **Signed zero.** `(+0.0 − −0.0).abs()` is `0`, so the magnitude test
///   accepts `+0.0` against `−0.0` at any tolerance **including `t = 0`**,
///   where the exact path rejects them. That is the dimension the
///   tolerance must not silently widen.
pub fn values_agree(want: f64, got: f64, tolerance: Option<f64>) -> bool {
    let Some(tolerance) = tolerance else {
        return want.to_bits() == got.to_bits();
    };
    if want.is_nan() || got.is_nan() {
        return want.to_bits() == got.to_bits();
    }
    if want == 0.0 && got == 0.0 {
        return want.is_sign_negative() == got.is_sign_negative();
    }
    (want - got).abs() <= tolerance
}

fn compare_vector_ordered(
    want: &[VectorEntry],
    actual: &[VectorEntry],
    tolerance: Option<f64>,
) -> (bool, String) {
    if want.len() != actual.len() {
        return (
            false,
            format!(
                "series count mismatch: got {} [{}], want {} [{}]",
                actual.len(),
                fmt_vector(actual),
                want.len(),
                fmt_vector(want),
            ),
        );
    }
    for (i, (wanted, found)) in want.iter().zip(actual).enumerate() {
        if wanted.0 != found.0 {
            return (
                false,
                format!(
                    "label mismatch at position {i}: got {}, want {}",
                    fmt_labels(&found.0),
                    fmt_labels(&wanted.0)
                ),
            );
        }
        if !values_agree(wanted.1, found.1, tolerance) {
            return (
                false,
                format!(
                    "value mismatch at position {i} for {}: got {}, want {} (exact f64 bits differ)",
                    fmt_labels(&wanted.0),
                    found.1,
                    wanted.1
                ),
            );
        }
    }
    (true, String::new())
}

fn parse_expected_vector(line: &str) -> Result<VectorEntry, String> {
    let (mut labels, consumed) = parse_labelset(line)?;
    labels.sort();
    let value_str = line[consumed..].trim();
    let value = value_str
        .parse::<f64>()
        .map_err(|e| format!("bad value {value_str:?}: {e}"))?;
    Ok((labels, value))
}

fn fmt_labels(labels: &[(String, String)]) -> String {
    let mut out = String::from("{");
    for (i, (name, value)) in labels.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str(name);
        out.push('=');
        out.push_str(&format!("{value:?}"));
    }
    out.push('}');
    out
}

fn fmt_vector(items: &[VectorEntry]) -> String {
    items
        .iter()
        .map(|(l, v)| format!("{} {v}", fmt_labels(l)))
        .collect::<Vec<_>>()
        .join("; ")
}

// ---------------------------------------------------------------------
// Driver.
// ---------------------------------------------------------------------

/// Parses and replays one `.test` file. `Err` = a grammar error (file
/// fatal); individual case failures are reported per case.
pub fn run_file(file: &str, text: &str) -> Result<FileRun, String> {
    let commands = parse_file(file, text)?;
    let mut store = Store::default();
    let mut cases = Vec::new();
    let mut counts = DirectiveCounts::default();

    for command in &commands {
        match command {
            Command::Clear => {
                counts.clear += 1;
                store.clear();
            }
            Command::Load(streams) => {
                counts.load += 1;
                store.load(streams);
            }
            Command::Eval(cmd) => {
                match cmd.mode {
                    EvalMode::Value => counts.eval_value += 1,
                    EvalMode::Ordered => counts.eval_ordered += 1,
                    EvalMode::Fail => counts.eval_fail += 1,
                    EvalMode::Approx => counts.eval_approx += 1,
                }
                let outcome = if let Some(de) = cmd.detected {
                    // Issue #244 step (d): the duplicate-timestamp check is
                    // a GRAMMAR error (file-fatal), not a case failure.
                    validate_distinct_timestamps(&store)
                        .map_err(|e| format!("{file}:{}: {e}", cmd.line))?;
                    evaluate_detected(&store, &cmd.query, de, cmd.at_ns)
                } else {
                    let spec = match cmd.range {
                        Some(r) => QuerySpec::Range {
                            start_ns: r.start_ns,
                            end_ns: r.end_ns,
                            step_ns: r.step_ns,
                        },
                        None => QuerySpec::Instant { at_ns: cmd.at_ns },
                    };
                    evaluate(&store, &cmd.query, spec)
                };
                match &outcome {
                    Ok(Outcome::Streams(_)) => counts.streams_cases += 1,
                    Ok(Outcome::Metric(QueryResult::Scalar(_), _)) => counts.scalar_cases += 1,
                    Ok(Outcome::Metric(QueryResult::Matrix(_), _)) => counts.matrix_cases += 1,
                    Ok(Outcome::Metric(..)) => counts.vector_cases += 1,
                    Ok(Outcome::Detected(_)) => counts.detected_cases += 1,
                    Err(_) => {}
                }
                let (passed, detail) = judge(cmd, outcome);
                cases.push(CaseReport {
                    line: cmd.line,
                    query: cmd.query.clone(),
                    mode: cmd.mode,
                    passed,
                    detail,
                });
            }
        }
    }

    Ok(FileRun {
        file: file.to_string(),
        cases,
        counts,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue #249 AC-13 — the `sm{...}` DSL token's round trip.
    ///
    /// `sm{a="1"}` parses to the canonical sorted-key JSON the store keeps;
    /// an ABSENT token yields `""`, never `"{}"` (which is what the writer
    /// stores for an entry with no metadata, so the corpus and the store
    /// agree on the empty case); and `sm{}` is the escape that lets a body
    /// literally begin with `sm{`.
    #[test]
    fn the_sm_dsl_token_round_trips_and_sm_braces_escape_a_literal_body() {
        // Canonical, sorted, JSON-escaped by the SAME renderer the store's
        // label sets use.
        assert_eq!(
            parse_sample_metadata(r#" sm{b="2", a="1"}  the body"#).unwrap(),
            (r#"{"a":"1","b":"2"}"#.to_string(), "the body".to_string())
        );
        assert_eq!(
            parse_sample_metadata(r#" sm{a="1"}  x"#).unwrap(),
            (r#"{"a":"1"}"#.to_string(), "x".to_string())
        );

        // ABSENT: "" and never "{}".
        let (sm, body) = parse_sample_metadata("  plain body text").unwrap();
        assert_eq!(sm, "", "an absent token is the stored empty representation");
        assert_ne!(sm, "{}", "and specifically NOT `{{}}`");
        assert_eq!(body, "plain body text");

        // `sm{}` — the explicit-empty form, which is also the escape.
        let (sm, body) = parse_sample_metadata(r#" sm{}  sm{literal-brace-body}"#).unwrap();
        assert_eq!(sm, "{}", "an explicit empty set renders as `{{}}`");
        assert_eq!(
            body, "sm{literal-brace-body}",
            "and the body may then begin with `sm{{`"
        );

        // A body that merely STARTS with `sm` but is not the token.
        assert_eq!(
            parse_sample_metadata(" smoke=1 level=warn").unwrap(),
            (String::new(), "smoke=1 level=warn".to_string())
        );

        // End to end through the load-block parser: the token becomes the
        // sample's metadata and the rest becomes its body.
        let lines = vec![
            r#"  {app="x", service_name="s"}"#,
            r#"  10s  sm{trace="a"}  hello world"#,
            "  20s  no metadata here",
            "",
        ];
        let (streams, _) = parse_load_block("t", &lines, 0).expect("parses");
        assert_eq!(streams.len(), 1);
        assert_eq!(
            streams[0].samples,
            vec![
                (
                    10_000_000_000i64,
                    r#"{"trace":"a"}"#.to_string(),
                    "hello world".to_string()
                ),
                (
                    20_000_000_000i64,
                    String::new(),
                    "no metadata here".to_string()
                ),
            ]
        );
    }

    #[test]
    fn duration_parser_handles_units_and_compounds() {
        assert_eq!(parse_duration_ns("0s").unwrap(), 0);
        assert_eq!(parse_duration_ns("5s").unwrap(), 5_000_000_000);
        assert_eq!(parse_duration_ns("250ms").unwrap(), 250_000_000);
        assert_eq!(parse_duration_ns("1m").unwrap(), 60_000_000_000);
        assert_eq!(parse_duration_ns("1h30m").unwrap(), 5_400_000_000_000);
        assert_eq!(parse_duration_ns("1ns").unwrap(), 1);
        assert!(parse_duration_ns("5").is_err(), "a unit is required");
        assert!(parse_duration_ns("").is_err());
    }

    #[test]
    fn labelset_parser_reads_pairs_and_escapes() {
        let (pairs, consumed) = parse_labelset(r#"{env="prod", msg="a\"b\\c"} tail"#).unwrap();
        assert_eq!(
            pairs,
            vec![
                ("env".to_string(), "prod".to_string()),
                ("msg".to_string(), "a\"b\\c".to_string()),
            ]
        );
        assert_eq!(
            r#"{env="prod", msg="a\"b\\c"} tail"#[consumed..].trim(),
            "tail"
        );
    }

    #[test]
    fn empty_labelset_is_valid() {
        let (pairs, _) = parse_labelset("{} 1").unwrap();
        assert!(pairs.is_empty());
    }

    // -- Issue #244: the `eval detected` directive ------------------------

    const DETECTED_DATASET: &str = "load\n  {app=\"x\", service_name=\"svc\"} service=svc\n\
                                    \t10s  {\"lvl\":\"info\",\"uid\":\"u1\"}\n\
                                    \t20s  {\"lvl\":\"warn\",\"uid\":\"u2\"}\n\n";

    #[test]
    fn eval_detected_defaults_to_line_limit_100_and_field_limit_1000() {
        let text = format!(
            "{DETECTED_DATASET}eval detected at 60s {{app=\"x\"}}\n\
             \tlvl string 2 json\n\tuid string 2 json\n"
        );
        let commands = parse_file("inline/detected_defaults.test", &text).expect("parse");
        let Some(Command::Eval(cmd)) = commands.last() else {
            panic!("eval command expected");
        };
        let de = cmd.detected.expect("detected eval");
        assert_eq!(de.line_limit, 100, "the server DEFAULT_LINE_LIMIT");
        assert_eq!(de.field_limit, 1000, "the server DEFAULT_FIELD_LIMIT");
        let run = run_file("inline/detected_defaults.test", &text).expect("run");
        assert!(run.cases[0].passed, "{}", run.cases[0].detail);
        assert_eq!(run.counts.detected_cases, 1);
        assert_eq!(
            run.counts.eval_value, 1,
            "detected counts as eval_value too"
        );
    }

    #[test]
    fn eval_detected_grammar_errors_are_file_fatal() {
        // (1) repeated key.
        let text = format!(
            "{DETECTED_DATASET}eval detected at 60s line_limit=5 line_limit=6 {{app=\"x\"}}\n"
        );
        let err = run_file("inline/g1.test", &text).expect_err("repeated key");
        assert!(err.contains("repeated line_limit"), "{err}");
        // (2) non-numeric / zero / over-5000 values.
        let text = format!("{DETECTED_DATASET}eval detected at 60s line_limit=abc {{app=\"x\"}}\n");
        let err = run_file("inline/g2.test", &text).expect_err("non-numeric");
        assert!(err.contains("positive integer"), "{err}");
        let text = format!("{DETECTED_DATASET}eval detected at 60s field_limit=0 {{app=\"x\"}}\n");
        let err = run_file("inline/g2b.test", &text).expect_err("zero");
        assert!(err.contains("1..=5000"), "{err}");
        let text =
            format!("{DETECTED_DATASET}eval detected at 60s line_limit=5001 {{app=\"x\"}}\n");
        let err = run_file("inline/g2c.test", &text).expect_err("over 5000");
        assert!(err.contains("1..=5000"), "{err}");
        // (3) the query must start with `{`.
        let text =
            format!("{DETECTED_DATASET}eval detected at 60s count_over_time({{app=\"x\"}}[1m])\n");
        let err = run_file("inline/g3.test", &text).expect_err("non-selector query");
        assert!(err.contains("must start with `{`"), "{err}");
        // (4) eval_ordered / eval_fail have no detected form.
        let text = format!("{DETECTED_DATASET}eval_ordered detected at 60s {{app=\"x\"}}\n");
        let err = run_file("inline/g4.test", &text).expect_err("ordered detected");
        assert!(err.contains("only the plain `eval` verb"), "{err}");
        let text = format!("{DETECTED_DATASET}eval_fail detected at 60s {{app=\"x\"}}\n\tmsg: x\n");
        let err = run_file("inline/g4b.test", &text).expect_err("fail detected");
        assert!(err.contains("only the plain `eval` verb"), "{err}");
    }

    #[test]
    fn eval_detected_duplicate_timestamps_are_a_grammar_error() {
        let text = "load\n  {app=\"x\", service_name=\"svc\"} service=svc\n\
                    \t10s  {\"a\":1}\n\t10s  {\"b\":2}\n\n\
                    eval detected at 60s {app=\"x\"}\n\ta int 1 json\n";
        let err = run_file("inline/dup_ts.test", text).expect_err("duplicate ts");
        assert!(err.contains("distinct timestamps"), "{err}");
    }

    /// The §5 selector-scoping contract, locked so it cannot be silently
    /// "fixed" into matcher filtering: a section loading TWO streams with
    /// a selector naming only one still accumulates fields from BOTH (the
    /// loaded streams ARE the query scope; the real engine resolves
    /// matchers in stage-1 SQL, which the hermetic runner never executes).
    #[test]
    fn eval_detected_accumulates_from_every_loaded_stream_not_just_the_selector_match() {
        let text = "load\n  {app=\"x\", service_name=\"svc\"} service=svc\n\
                    \t10s  {\"from_x\":1}\n\n\
                    load\n  {app=\"y\", service_name=\"svc\"} service=svc\n\
                    \t20s  {\"from_y\":2}\n\n\
                    eval detected at 60s {app=\"x\"}\n\
                    \tfrom_x int 1 json\n\tfrom_y int 1 json\n";
        let run = run_file("inline/scoping.test", text).expect("run");
        assert!(
            run.cases[0].passed,
            "both loaded streams must contribute: {}",
            run.cases[0].detail
        );
    }

    /// The metric-expression case failure carries the engine's own text,
    /// and a `{`-prefixed metric query is unreachable (grammar rejects
    /// non-`{` starts), so this exercises the parse-level arm via a
    /// selector-shaped query that parses as a log expr — the metric arm is
    /// pinned by `evaluate_detected` directly.
    #[test]
    fn evaluate_detected_rejects_a_metric_query_with_the_engine_text() {
        let store = Store::default();
        let err = evaluate_detected(
            &store,
            "count_over_time({app=\"x\"}[1m])",
            DetectedEval {
                line_limit: 100,
                field_limit: 1000,
            },
            60_000_000_000,
        )
        .err()
        .expect("metric query must fail");
        assert_eq!(
            err,
            "detected_fields requires a log stream selector query (a metric query has no \
             per-entry fields)"
        );
    }
}

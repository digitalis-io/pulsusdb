//! **Every statement this engine renders for the thirty queries below.**
//!
//! # What this freeze is, and what it is not
//!
//! **It is an external audit anchor, not a self-check.** A reader
//! re-derives its digest by running [`render`] in a worktree of their own
//! and comparing. That protection is exercised by a person; it is worth
//! exactly as much as that comparison.
//!
//! What it is NOT: a check that a coordinated edit of the generator, the
//! golden and the digest is impossible. It is not. Measured at issue
//! #548's merge base, three probes on the generator:
//!
//! ```text
//!   generator edit                      digest      lines   bytes    entries
//!   STEP_MS   60,000 -> 30,000          87c1641f     510    26,727     30
//!   START_MS  moved one minute later    c278302d     510    26,727     30
//!   one query swapped for another       2568fffd     523    27,506     30
//!   one query dropped (time())          a1cb6b7e     506    26,636     29
//! ```
//!
//! [`the_freeze_has_the_published_entry_line_and_byte_counts`] catches
//! the last two — an edit that changes the entry count or the rendered
//! size. Nothing mechanical catches the first two, and the four constants
//! it asserts are published in the issue's implementation notes so that
//! silencing it means editing four numbers a reader can check.
//!
//! **And it is a characterization of the BUILDERS, not of what the server
//! sends.** [`render`] calls `pulsus_promql::plan`,
//! `metrics::stage::node_verdicts` and the statement builders directly.
//! Measured at issue #548's base: inserting
//! `let lower_excl = lower_excl + 1;` after `sel.fetch_window(..)` in
//! `crates/pulsus-read/src/metrics/exec.rs` shifts every fetch window the
//! engine sends and leaves this digest unmoved with all of
//! `pulsus-read --lib` green. That hole is what
//! `tests/live_metrics_plan_parts.rs` exists for: it reads the statements
//! back out of `system.query_log`.
//!
//! # Issue #549 moved it, and which four entries moved
//!
//! `max by (status) (…)`, `min without (instance) (…)`, `count(…)` and
//! `group(…)` over a plain instant selector now compile into ONE
//! statement over both sample tables instead of a float fetch and a
//! complementary histogram fetch. So the corpus went from 60 statements
//! to 56 across the same 30 entries, and every other entry is
//! byte-identical.
//!
//! # Issue #579 moved it, and which entry moved
//!
//! `sum by (status) (rate(…[5m]))` now compiles into ONE statement that
//! returns one row per group per step, over both sample tables, instead
//! of a float fetch and a histogram fetch: 56 statements became 55, and
//! every other entry is byte-identical.
//!
//! Issue #579 part 2 moved the text of the four entries that push: the
//! run statement's NaN rule and the shape-A statement's sort key fold by
//! a member's position in `fps` instead of its fingerprint. The statement
//! count and every other entry are unchanged.
//!
//! Issue #579 part 3 moved the text of the one shape-A entry: its
//! statement reads the selector's ID statement in place of an ID list and
//! computes each series' group key from its stored labels, so the entry
//! states its grouping where it stated the `gids`. The statement count and
//! every other entry are unchanged.
//!
//! # Issue #18 part 3 moved it, and which statements moved
//!
//! Two floats at one millisecond are read in value-bits order. The 25
//! float fetches end `ORDER BY fingerprint, unix_milli,
//! reinterpretAsUInt64(value)`, and the 4 grouped instant reads order each
//! series' window `ts, is_hist, reinterpretAsUInt64(v)`, so the covering
//! sample they pick is the one the unpushed route picks. The histogram
//! fetches, the shape-A statement and the statement count are unchanged;
//! every other line that moved is a marker's offset. 43,648 bytes became
//! 44,444, and the digest moved from `d4a15a8a…` to `538e6d01…`.
//!
//! # Issue #399 moved it, and which statements moved
//!
//! A fingerprint list renders `'<decimal>'` elements in place of
//! `toUInt128('<decimal>')`, and the grouped reads' `fps` array is
//! `CAST([…], 'Array(UInt128)')`: 50 `fingerprint IN (…)` lists and 4
//! arrays. Applying exactly those two substitutions to the earlier golden
//! gives this one's statements; every other line that moved is a marker's
//! offset or length. 44,444 bytes became 42,758, and the digest moved from
//! `538e6d01…` to `0c7040d9…`.
//!
//! # Issue #913 moved it, and which statements moved
//!
//! Statement 1 holds its lookup in one scalar set, `SELECT
//! arrayJoin((SELECT groupUniqArray(fingerprint) FROM (…))) AS
//! fingerprint`, its lookup lines two spaces deeper. The shape-A entry
//! nests statement 1 three times and is the one statement that moved;
//! every other line that moved is a marker's offset or length. 42,758
//! bytes became 43,049, and the digest moved from `0c7040d9…` to
//! `38731f06…`.
//!
//! Issue #913 part 5 moved the shape-A entry's windows stage: each step's
//! first and last sample come from two bucket arrays, `c` and `d`, in
//! place of two sorts with the step boundaries. Applying that rewrite to
//! the earlier golden gives this one's statements; every other line that
//! moved is a marker's offset or length. 43,049 bytes became 42,635, and
//! the digest moved from `38731f06…` to `52be4aca…`.
//!
//! Issue #989 step P5a writes the grouped reads' array in parentheses,
//! `fingerprint IN (fps)`: the two reads of each of the four grouped
//! statements moved, and the markers after them. 42,635 bytes became 42,651,
//! and the digest moved from `52be4aca…` to `c1971232…`.
//!
//! Issue #989 step P6a computes `stddev` in the database, so the entry that
//! stood for an aggregation read in is `quantile by (status) (2, …)`, whose
//! parameter is out of range: the same two statements, and the markers after
//! its longer heading. 42,651 bytes became 42,656, and the digest moved from
//! `c1971232…` to `fec3932f…`.
//!
//! Issue #989 writes each counter restart only to the steps that hold it:
//! the shape-A entry's windows stage carries `ks`, each step's base and its
//! restarts, in place of `rs`, the series' list of them. That one statement
//! moved, and the markers after it. 42,656 bytes became 42,635, and the
//! digest moved from `fec3932f…` to `8fbf6019…`.
//!
//! Issue #989 step P8a writes an aggregate over a range function from
//! stages, its series numbered in a table sent beside the statement: the
//! shape-A entry is that statement, whose sets are read from that table, and
//! the markers after it moved. 42,635 bytes became 40,576, and the digest
//! moved from `8fbf6019…` to `7f663927…`.
//!
//! # Every boundary in this golden is writer-emitted
//!
//! The writer emits `-- statement[i]` before each statement, and the live
//! corpus check (`tests/live_sql_corpus_ast.rs`) splits on those markers.
//! No rule infers a boundary from a keyword: the four grouped statements
//! BEGIN with the binding keyword, so a "a line starting `SELECT ` in
//! column 0" rule would find their inner `SELECT` and feed a parser only
//! the tail — under which a prohibited relational binding becomes a clean
//! tree. The marker prefix is reserved: [`render`] refuses to emit a
//! statement containing it.

use sha2::{Digest, Sha256};

use pulsus_model::{Fingerprint, FpLiteral};
use pulsus_promql::{DEFAULT_LOOKBACK_MS, PlanParams, parse, plan};
use pulsus_read::metrics::grouped::Grid;
use pulsus_read::metrics::{grouped, render, stage};

/// The marker the writer emits before every statement, and the prefix the
/// live corpus check splits on (issue #549).
///
/// **RESERVED.** [`render`] refuses to emit a statement whose text
/// contains it, so a comment of that shape inside a statement cannot
/// manufacture an extra part for the splitter to find.
const STATEMENT_MARKER: &str = "-- statement[";

/// One marker line, rendered:
///
/// ```text
/// -- statement[003] offset=00001274 len=000412
/// ```
///
/// **Every field is fixed width**, so the line's own length does not
/// depend on the numbers in it — which is what lets the writer compute
/// the offset of the statement that follows in ONE pass: it is the
/// output length plus [`MARKER_LEN`].
///
/// The offset and length are what the corpus check splits on. No rule
/// downstream infers a boundary from the text, because the four grouped
/// statements begin with the binding keyword and a keyword rule would
/// find their inner `SELECT` and hand a parser only the tail.
const MARKER_LEN: usize = "-- statement[000] offset=00000000 len=000000\n".len();

fn marker_line(index: usize, offset: usize, len: usize) -> String {
    let line = format!("{STATEMENT_MARKER}{index:03}] offset={offset:08} len={len:06}\n");
    assert_eq!(line.len(), MARKER_LEN, "the marker line is fixed width");
    line
}

/// The group id of each of [`FPS`], **stated here rather than resolved**:
/// the grouped read assigns group ids in our own process from the label
/// sets the resolver returned, and this freeze has no resolver. Writing
/// them out keeps the golden from moving with a fixture it does not have.
const GIDS: [u32; 3] = [0, 1, 0];

const GOLDEN: &str = include_str!("golden/promql_statements.txt");
const PINNED: &str = include_str!("golden/promql_statements.sha256");

/// The three constants published on issue #548 before the code existed;
/// the line and byte counts re-taken by issue #623, whose sample statements
/// carry no metric name, again by issue #579 and its parts 2 and 3, by
/// issue #635 part 4, whose statements each carry the tenant, and by issue
/// #18 part 3, whose float reads carry the value-bits key, by issue
/// #399, whose fingerprint lists render as literals, and by issue #913,
/// whose statement 1 holds its lookup in one scalar set.
const ENTRIES: usize = 30;
const LINES: usize = 746;
const BYTES: usize = 40_576;
/// The statements the writer's markers declare. Sixty before issue #549;
/// four entries now send ONE statement where they sent two, and issue #579
/// made it five.
const STATEMENTS: usize = 55;

const START_MS: i64 = 1_782_907_200_000;
const END_MS: i64 = 1_782_928_800_000;
const STEP_MS: i64 = 60_000;
const FPS_RAW: [u128; 3] = [101, 205, 990];

/// The frozen fingerprint set, minted — every builder takes literals
/// (issue #498).
fn fps() -> [FpLiteral; 3] {
    FPS_RAW.map(|v| Fingerprint::from_raw(v).sql_literal())
}
const SAMPLES: &str = "metric_samples";
const HIST: &str = "metric_hist_samples";

/// (query, instant?)
#[rustfmt::skip]
const QUERIES: &[(&str, bool)] = &[
    ("http_requests_total{status=\"500\"}", false),
    ("abs(http_requests_total{status=\"500\"})", false),
    ("max by (status) (http_requests_total{status=\"500\"})", false),
    ("min without (instance) (http_requests_total{status=\"500\"})", false),
    ("count(http_requests_total{status=\"500\"})", false),
    ("group(http_requests_total{status=\"500\"})", false),
    ("topk(3, http_requests_total{status=\"500\"})", false),
    ("count_values(\"v\", http_requests_total{status=\"500\"})", false),
    ("quantile by (status) (2, http_requests_total{status=\"500\"})", false),
    ("histogram_quantile(0.5, http_requests_total{status=\"500\"})", false),
    ("label_replace(http_requests_total{status=\"500\"}, \"l\", \"$1\", \"status\", \"(.*)\")", false),
    ("timestamp(http_requests_total{status=\"500\"})", false),
    ("absent(http_requests_total{status=\"500\"})", false),
    ("sort_desc(http_requests_total{status=\"500\"})", true),
    ("rate(http_requests_total{status=\"500\"}[5m])", false),
    ("sum by (status) (rate(http_requests_total{status=\"500\"}[5m]))", false),
    ("max_over_time(http_requests_total{status=\"500\"}[1m])", false),
    ("quantile_over_time(0.5, http_requests_total{status=\"500\"}[10m])", false),
    ("avg_over_time(http_requests_total{status=\"500\"}[5m] offset 1h)", false),
    ("sum_over_time(http_requests_total{status=\"500\"}[5m] @ 1782900000)", false),
    ("rate(http_requests_total{status=\"500\"}[5m:1m])", false),
    ("http_requests_total{status=\"500\"}[5m]", true),
    ("time()", false),
    ("vector(1)", false),
    ("pi()", false),
    ("info(http_requests_total{status=\"500\"})", false),
    ("rate(http_requests_total{status=\"500\"}[5m]) / on (instance) rate(http_errors_total{status=\"500\"}[5m])", false),
    ("http_requests_total{status=\"500\"} and http_requests_total{status=\"200\"}", false),
    ("http_requests_total{status=\"500\"} * 100", false),
    ("{__name__=~\"http_.*\",status=\"500\"}", false),
];

fn render() -> String {
    let mut out = String::new();
    let mut statement = 0usize;
    // Emits one statement, preceded by its marker. Every boundary in this
    // golden is WRITER-EMITTED: no rule downstream infers one from a
    // keyword, because the grouped statement begins with `WITH` and a
    // keyword rule would find its inner `SELECT` and feed a parser only
    // the tail.
    let mut emit = |out: &mut String, sql: &str| {
        assert!(
            !sql.contains(STATEMENT_MARKER),
            "a statement contains the reserved marker prefix {STATEMENT_MARKER:?}"
        );
        let offset = out.len() + MARKER_LEN;
        out.push_str(&marker_line(statement, offset, sql.len()));
        assert_eq!(
            out.len(),
            offset,
            "the declared offset is where the bytes are"
        );
        out.push_str(sql);
        out.push('\n');
        statement += 1;
    };
    for (query, instant) in QUERIES {
        let params = PlanParams {
            start_ms: START_MS,
            end_ms: if *instant { START_MS } else { END_MS },
            step_ms: if *instant { 0 } else { STEP_MS },
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: true,
        };
        out.push_str(&format!("== {query} ==\n"));
        out.push_str(&format!(
            "params start_ms={} end_ms={} step_ms={}\n",
            params.start_ms, params.end_ms, params.step_ms
        ));
        let query_plan = plan(&parse(query).expect("parse"), params).expect("plan");
        out.push_str(&format!("selectors {}\n", query_plan.selectors.len()));
        // Issue #549: the same decision `exec` takes, so an eligibility
        // change reaches this golden.
        // Issue #579: any node, either shape.
        let no_arms = std::collections::HashMap::new();
        let pushed: Vec<stage::PushShape> =
            stage::node_verdicts(&query_plan, &params, true, &no_arms)
                .into_iter()
                .filter_map(Result::ok)
                .collect();
        for (i, sel) in query_plan.selectors.iter().enumerate() {
            let (lo, hi) = sel.fetch_window(&params);
            out.push_str(&format!(
                "-- selector[{i}] name={} range_ms={} window=({lo}, {hi}]\n",
                sel.metric_name.as_deref().unwrap_or("<none>"),
                sel.range_ms
                    .map_or_else(|| "-".to_string(), |r| r.to_string()),
            ));
            let owner = pushed
                .iter()
                .find(|n| n.selector() == sel.id)
                .map(|n| &n.kind);
            match (owner, &sel.metric_name) {
                // Issue #579: ONE statement per node, over both tables.
                // Issue #989 step P8a: its series, numbered, are in the
                // table sent beside it.
                (Some(stage::Stage::Range(shape)), Some(name)) => {
                    out.push_str(&format!(
                        "-- pushed op={:?} func={:?} grouping={:?}\n",
                        shape.op, shape.func, shape.grouping
                    ));
                    emit(
                        &mut out,
                        &render::stages::fold_statement(&render::stages::FoldSql {
                            grid: shape.grid,
                            side: render::grouped::SideSql {
                                tenant: &no_tenant(),
                                samples_table: SAMPLES,
                                labels_table: "metric_labels",
                                series: render::grouped::SideSeries::Table {
                                    name: render::names::TableName::Lhs,
                                    ids: "",
                                },
                                metric_name: name,
                                func: shape.func,
                                range_ms: shape.range_ms,
                                scale: None,
                                grid: shape.grid,
                                window: (lo, hi),
                                level: None,
                            },
                            pair: None,
                            op: shape.op,
                            steps: &pulsus_read::metrics::grouped::ScalarSteps::NONE,
                            hist_samples_table: HIST,
                            hist_parts: None,
                        }),
                    );
                }
                // ONE statement, over both tables, with the group ids
                // stated above.
                (Some(stage::Stage::Instant(shape)), Some(_)) => {
                    out.push_str(&format!("-- grouped op={:?} gids={GIDS:?}\n", shape.op));
                    emit(
                        &mut out,
                        &render::grouped::grouped_fetch(
                            &no_tenant(),
                            SAMPLES,
                            HIST,
                            &fps(),
                            &GIDS,
                            shape.grid,
                            lo,
                            hi,
                            shape.op,
                            &pulsus_read::metrics::grouped::ScalarSteps::NONE,
                            render::grouped::RunShape::of(
                                shape.grid,
                                lo,
                                hi,
                                grouped::RunForm::PerPoint,
                            ),
                        ),
                    );
                }
                (_, Some(_)) => {
                    emit(
                        &mut out,
                        &render::sample::sample_fetch(&no_tenant(), SAMPLES, &fps(), lo, hi),
                    );
                    emit(
                        &mut out,
                        &render::sample::hist_sample_fetch(&no_tenant(), HIST, &fps(), lo, hi),
                    );
                }
                (_, None) => {
                    emit(
                        &mut out,
                        &render::sample::sample_fetch_multi(&no_tenant(), SAMPLES, &fps(), lo, hi)
                            .expect("fits"),
                    );
                    emit(
                        &mut out,
                        &render::sample::hist_sample_fetch_multi(
                            &no_tenant(),
                            HIST,
                            &fps(),
                            lo,
                            hi,
                        )
                        .expect("fits"),
                    );
                }
            }
        }
        out.push('\n');
    }
    out
}

/// The statement count the markers declare — the tripwire, not the
/// protection (issue #549). The protection is the live corpus check,
/// which asserts byte coverage first and then parses.
#[test]
fn the_freeze_declares_its_statement_count() {
    assert_eq!(
        GOLDEN.matches(STATEMENT_MARKER).count(),
        STATEMENTS,
        "the golden's `{STATEMENT_MARKER}` marker count"
    );
    // The markers are numbered 0..STATEMENTS, in order, with none
    // missing — so a splitter that walks them cannot silently skip one —
    // and each one's declared span holds the bytes it says it does.
    for i in 0..STATEMENTS {
        let at = GOLDEN
            .find(&format!("{STATEMENT_MARKER}{i:03}]"))
            .unwrap_or_else(|| panic!("marker {i} is missing"));
        let line = &GOLDEN[at..at + MARKER_LEN];
        let offset: usize = line[line.find("offset=").expect("offset") + 7..][..8]
            .parse()
            .expect("offset digits");
        let len: usize = line[line.find("len=").expect("len") + 4..][..6]
            .parse()
            .expect("len digits");
        assert_eq!(
            offset,
            at + MARKER_LEN,
            "marker {i}: the span starts after the marker"
        );
        assert!(
            offset + len <= GOLDEN.len(),
            "marker {i}: the span runs past the file"
        );
        assert!(
            !GOLDEN[offset..offset + len].contains(STATEMENT_MARKER),
            "marker {i}: the span swallows another marker"
        );
    }
}

/// The reserved prefix is refused rather than escaped: a statement
/// carrying it would give the splitter an extra boundary to find.
#[test]
fn the_writer_refuses_a_statement_carrying_the_reserved_marker() {
    // The refusal is an assertion inside `render`'s `emit`, which cannot
    // be reached without a builder that emits the prefix. What IS
    // checkable here is that no statement the builders produce carries
    // it, which is the same claim from the other side.
    for line in GOLDEN.lines() {
        if let Some(rest) = line.strip_prefix(STATEMENT_MARKER) {
            assert!(
                rest.split(']')
                    .next()
                    .is_some_and(|n| n.parse::<usize>().is_ok()),
                "a marker line that is not a marker: {line}"
            );
        }
    }
}

/// Criterion 1, half one: the committed golden is the file whose digest
/// was published on the issue before any of this code existed.
#[test]
fn the_promql_statement_freeze_matches_its_committed_digest() {
    let digest = Sha256::digest(GOLDEN.as_bytes());
    assert_eq!(
        format!("{digest:x}"),
        PINNED.trim(),
        "crates/pulsus-read/tests/golden/promql_statements.txt was edited without its digest \
         (issue #548 criterion 1). The digest published on the issue is \
         1ae98d4165013f726354bc462da2e8df7c470874b0908e26a26fb56bff725d08, re-derivable by \
         running this file's `render` against 8f3348e8."
    );
}

/// The planner and the statement builders still render, byte for byte,
/// what the committed golden holds.
#[test]
fn every_statement_is_the_one_the_committed_golden_holds() {
    let rendered = render();
    if rendered != GOLDEN {
        let (rendered_line, golden_line) = first_difference(&rendered, GOLDEN);
        panic!(
            "a statement moved from the one the committed golden holds.\n\
             rendered: {rendered_line:?}\n  golden: {golden_line:?}\n\
             Regenerating this golden against a changed tree moves the digest away from a \
             number already published; say in the notes which query's statement moved and why."
        );
    }
}

/// The entry, line and byte counts published in the implementation notes.
///
/// A count and two sizes — exact content is criterion 1's business, and
/// criterion 1 is an external audit rather than a self-check.
#[test]
fn the_freeze_has_the_published_entry_line_and_byte_counts() {
    assert_eq!(QUERIES.len(), ENTRIES, "the generator's own query list");
    assert_eq!(
        GOLDEN.matches("== ").count(),
        ENTRIES,
        "the golden's `== ` entry count"
    );
    assert_eq!(GOLDEN.lines().count(), LINES, "the golden's line count");
    assert_eq!(GOLDEN.len(), BYTES, "the golden's byte length");
}

/// **The statement `docs/schemas.md` §2.3 prints IS the one the builder
/// renders** — the doc-consistency pattern the TraceQL SQL suites already
/// use, and the reason §2.3 can say "this is what the database receives"
/// rather than showing a transcription of it.
///
/// The literals are the ones §2.3 names in its own prose, so a reader can
/// check the block against the sentence above it, and a change to any
/// layer of the statement fails here until the document is regenerated
/// with it.
#[test]
fn the_grouped_statement_in_schemas_md_is_the_one_the_builder_renders() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("workspace root");
    let schemas = std::fs::read_to_string(root.join("docs/schemas.md")).expect("read schemas.md");
    let rendered = render::grouped::grouped_fetch(
        &no_tenant(),
        SAMPLES,
        HIST,
        &fps(),
        &GIDS,
        Grid {
            start_ms: 1_782_907_200_000,
            step_ms: 15_000,
            points: 241,
            lookback_ms: 300_000,
            later_ms: Some(0),
        },
        1_782_906_900_000,
        1_782_910_800_000,
        grouped::GroupedOp::Max,
        &pulsus_read::metrics::grouped::ScalarSteps::NONE,
        render::grouped::RunShape::PerPoint,
    );
    assert!(
        schemas.contains(&rendered),
        "docs/schemas.md §2.3 must print the grouped instant read the builder renders, byte for \
         byte. It does not; regenerate the block from the builder rather than editing it by hand."
    );
    // And the sentences beside it, which the block alone cannot carry.
    for needle in [
        "the grouped instant read (issue #549)",
        "`min`, `max`, `count`, `group`, `stddev`, `stdvar` and `quantile`",
        "group key never enters the SQL",
        "`pushed_rows <= 2 * raw_rows`",
    ] {
        assert!(
            schemas.contains(needle),
            "docs/schemas.md §2.3 must say {needle:?} beside the block"
        );
    }

    // **And every claim the route retired must not come back** (review
    // round 1 finding 4; round 2 findings 1 and 2). Each shipped for a
    // while beside a route that contradicted it, and each is a plain
    // string, so absence is checkable where the claim itself is not:
    //
    //   "never in ClickHouse SQL"                four aggregations now are
    //   "answered entirely from the label cache" withdrawn by issue #33
    //   "The factor is series divided by groups" the run count is a
    //                                            transition count
    //   "generated-SQL example in this document  no suite executes one;
    //    is executable"                          several carry placeholders
    //   "at least half as many rows as the raw   a declined corpus returns
    //    read"                                   3 rows against 723
    //   "cannot return fewer rows than the raw   the same claim, in the
    //    read"                                   wording the code carried
    //
    // The last two are the same claim in two wordings, and it has already
    // survived one correction — it was fixed in two places while it stood
    // in four. A string gate is what stops the third recurrence.
    //
    // The issue #33 erratum in architecture.md is not caught by the
    // second: it says "originally answered from the label cache", in the
    // past tense, which is a record of the withdrawal rather than a claim.
    let config =
        std::fs::read_to_string(root.join("docs/configuration.md")).expect("read configuration.md");
    for (doc, text) in [
        ("docs/schemas.md", &schemas),
        ("docs/configuration.md", &config),
    ] {
        for retired in [
            "never in ClickHouse SQL",
            "answered entirely from the label cache",
            "The factor is series divided by groups",
            "generated-SQL example in this document is executable",
            "at least half as many rows as the raw read",
            "cannot return fewer rows than the raw read",
        ] {
            assert!(
                !text.contains(retired),
                "{doc} carries the retired claim {retired:?}; the shipped route contradicts it"
            );
        }
    }
}

/// The first line the two texts disagree on, so a failure names the byte
/// that moved rather than printing 26,727 of them.
fn first_difference<'a>(left: &'a str, right: &'a str) -> (&'a str, &'a str) {
    for (left_line, right_line) in left.lines().zip(right.lines()) {
        if left_line != right_line {
            return (left_line, right_line);
        }
    }
    ("<one text is a prefix of the other>", "")
}

/// Writes the golden and its digest. `#[ignore]`d: it is the capture
/// step, run once at the merge base, never as part of a suite.
#[test]
#[ignore = "regenerates the golden; run only to capture at a named commit"]
fn zz_regenerate_golden() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden");
    let body = render();
    let digest = Sha256::digest(body.as_bytes());
    std::fs::write(dir.join("promql_statements.txt"), &body).expect("write golden");
    std::fs::write(
        dir.join("promql_statements.sha256"),
        format!("{digest:x}\n"),
    )
    .expect("write digest");
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}

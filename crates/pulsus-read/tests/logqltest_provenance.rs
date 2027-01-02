//! Issue #240: the provenance / surface gates behind the LogQL error
//! envelope change (shaped on `traces_alloc_audit.rs`'s source-census
//! idiom). Every check here is fail-closed:
//!
//! - **A/B** — the `msg_exact:` corpus values and the committed
//!   `pulsus-240-bodies` capture table in `logqltest/PROVENANCE.md` are
//!   the SAME set, both directions (a body nobody captured cannot be
//!   pinned; a captured body cannot silently drop out of the corpus).
//!   The table carries exactly the rows B1–B3: the fourth candidate
//!   (B4, the `variants` unwrap-arity body) is provenance-BLOCKED —
//!   the reference nil-panics on that exact query, and a capture of a
//!   different, non-`variants` query must not be substituted (issue
//!   #240 AC10; see PROVENANCE.md §#240).
//! - **C** — `ReadError::PipelineInvalid` construction census over
//!   `src/logql/*.rs` production regions (every construction is the
//!   canonical multi-line form the sweep counted, with pinned per-file
//!   totals), plus the §3.4 anchoring guard: the interpolating anchored
//!   template `^(?:{` exists at exactly two committed sites.
//! - **D** — `escape.rs`'s constrained surface: CONSTRAIN (D1 no
//!   `impl`/`trait`/`extern`/`macro_rules!`/`include!`; D2 attribute
//!   allowlist; D3 top-level items ∈ {`use`, `fn`, `mod`}), THEN
//!   ENUMERATE (D4 the `ESCAPE_ITEMS` table by visibility and full
//!   signature, both directions; D5 no re-exports; D6 test-region
//!   kinds), plus D7's exemption call-site table.
//! - **F** — a `corpus-counts: none` region states no count the corpus
//!   derives. Issue #248 corrected one stale copy per round for three
//!   rounds without the class ever failing a test; this is the test.
//!
//! Layering (so no check is mistaken for another): Check D bounds
//! `escape.rs`'s **surface**; cross-module reach of the private raw
//! escapers is **rustc**'s job (E0603/E0624, measured on this layout);
//! the `_checked` **bodies** are the mutation tests' job (AC7(e)).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

fn manifest_path(rel: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(rel)
}

fn read(rel: &str) -> String {
    let path = manifest_path(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path:?}: {e}"))
}

// ---------------------------------------------------------------------
// Checks A + B — capture table <-> corpus `msg_exact:` values.
// ---------------------------------------------------------------------

/// One row of the `pulsus-240-bodies` fenced block:
/// `| id | corpus-file | source | value |`.
struct BodyRow {
    id: String,
    file: String,
    value: String,
}

fn provenance_body_rows() -> Vec<BodyRow> {
    let text = read("tests/logqltest/PROVENANCE.md");
    let start = text
        .find("```pulsus-240-bodies")
        .expect("PROVENANCE.md must carry the pulsus-240-bodies fenced block");
    let block = &text[start..];
    let end = block[3..].find("```").expect("unterminated fenced block") + 3;
    let mut rows = Vec::new();
    for line in block[..end].lines().skip(1) {
        let line = line.trim();
        if !line.starts_with('|') || line.starts_with("| id") || line.starts_with("|--") {
            continue;
        }
        let cells: Vec<&str> = line.trim_matches('|').split('|').map(str::trim).collect();
        assert_eq!(cells.len(), 4, "malformed pulsus-240-bodies row: {line:?}");
        assert!(
            cells[2].starts_with("wave0 ") || cells[2].starts_with("probe:https://"),
            "row {} source must be `wave0 <date>` or `probe:<immutable URL>`: {:?}",
            cells[0],
            cells[2]
        );
        rows.push(BodyRow {
            id: cells[0].to_string(),
            file: cells[1].to_string(),
            value: cells[3].to_string(),
        });
    }
    // Exactly B1–B3. B4 is provenance-BLOCKED (issue #240 AC10): the
    // reference nil-panics on the variants-form query, so no applicable
    // capture exists, and a different query's capture must not be
    // substituted. Re-adding a B4 row is the review event — it requires
    // an applicable v3.7.4 capture (or immutable probe URL) first.
    let ids: Vec<&str> = rows.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(
        ids,
        ["B1", "B2", "B3"],
        "pulsus-240-bodies must carry exactly the rows B1-B3 (B4 is blocked, \
         see PROVENANCE.md, issue #240 section)"
    );
    rows
}

fn corpus_msg_exact_values() -> Vec<(String, usize, String)> {
    let dir = manifest_path("tests/logqltest/corpus");
    let mut out = Vec::new();
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .expect("corpus dir")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "test"))
        .collect();
    files.sort();
    for file in &files {
        let text = std::fs::read_to_string(file).expect("read corpus file");
        for (i, line) in text.lines().enumerate() {
            if let Some(value) = line.trim().strip_prefix("msg_exact:") {
                out.push((
                    file.file_name().unwrap().to_string_lossy().to_string(),
                    i + 1,
                    value.trim().to_string(),
                ));
            }
        }
    }
    out
}

#[test]
fn check_a_and_b_capture_rows_and_msg_exact_values_are_the_same_set() {
    let rows = provenance_body_rows();
    let corpus = corpus_msg_exact_values();
    let mut errors = String::new();
    // A (forward): every row's value appears verbatim as a `msg_exact:`
    // value in the corpus file the row names.
    for row in &rows {
        if !corpus
            .iter()
            .any(|(file, _, v)| *file == row.file && *v == row.value)
        {
            let _ = writeln!(
                errors,
                "check A: row {} names no matching `msg_exact:` in {} (value {:?})",
                row.id, row.file, row.value
            );
        }
    }
    // B (reverse): every corpus `msg_exact:` value appears as some row.
    for (file, line, value) in &corpus {
        if !rows.iter().any(|r| r.value == *value && r.file == *file) {
            let _ = writeln!(
                errors,
                "check B: {file}:{line} pins a `msg_exact:` value with no \
                 pulsus-240-bodies capture row: {value:?}"
            );
        }
    }
    assert!(errors.is_empty(), "{errors}");
}

// ---------------------------------------------------------------------
// Check C — construction census + the §3.4 anchoring guard.
// ---------------------------------------------------------------------

/// Blanks `//`-family comments and string literals. A `/*` that closes
/// on the same line is allowed (one committed occurrence:
/// `plan.rs`'s `/*force_client=*/` inline marker); an unterminated one
/// FAILS — this scanner is line-oriented by design.
fn blank_comments_and_strings(file: &str, src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    for (i, line) in src.lines().enumerate() {
        let mut blanked = String::with_capacity(line.len());
        let mut chars = line.chars().peekable();
        while let Some(character) = chars.next() {
            match character {
                '/' if chars.peek() == Some(&'/') => break, // line comment
                '/' if chars.peek() == Some(&'*') => {
                    chars.next();
                    // must close on the SAME line
                    let mut closed = false;
                    while let Some(inner) = chars.next() {
                        if inner == '*' && chars.peek() == Some(&'/') {
                            chars.next();
                            closed = true;
                            break;
                        }
                    }
                    assert!(
                        closed,
                        "{file}:{}: unterminated `/*` — this census is line-oriented; \
                         close the block comment on the same line or restructure",
                        i + 1
                    );
                }
                '"' => {
                    blanked.push('_');
                    while let Some(inner) = chars.next() {
                        if inner == '\\' {
                            chars.next();
                        } else if inner == '"' {
                            break;
                        }
                    }
                }
                other => blanked.push(other),
            }
        }
        out.push_str(&blanked);
        out.push('\n');
    }
    out
}

fn logql_source_files() -> Vec<(String, String)> {
    let dir = manifest_path("src/logql");
    let mut files: Vec<PathBuf> = [dir.clone(), dir.join("exec")]
        .iter()
        .flat_map(|d| std::fs::read_dir(d).expect("logql src dir"))
        .map(|e| e.expect("entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "rs"))
        .collect();
    files.sort();
    assert!(files.len() >= 10, "logql sources: {files:?}");
    files
        .into_iter()
        .map(|path| {
            let name = path
                .strip_prefix(&dir)
                .unwrap()
                .to_string_lossy()
                .to_string();
            let text = std::fs::read_to_string(&path).expect("read");
            (name, text)
        })
        .collect()
}

#[test]
fn check_c_pipeline_invalid_constructions_are_canonical_and_counted() {
    // Per-file production construction totals, pinned (issue #240 §2 A1:
    // 31 production sites, by file — 35 after issue #236, which added
    // `fold_off_grid` (Part B's off-grid internal-invariant breach) and
    // the three instant-window narrowing refusals Part D introduced at
    // `run_metric_client`, `run_client_agg_rows_folded` and
    // `VariantsAggState::new` — 37 after issue #276, which added
    // `label_replace`'s two rejections in `plan.rs`: the wrapped-form
    // regex error in `LabelReplaceSpec::compile` and the scalar-operand
    // rejection in `fold_plan_ops`).
    //
    // Issue #299 split `exec.rs` into ten flat modules, so `exec.rs`'s 20
    // are now spread over five of them. That redistribution left the
    // TOTAL at 20, and #240's sweep numbers stood: it moved sites, it did
    // not create them.
    //
    // Issue #241 adds TWO, both in `exec.rs`, and they are the first
    // additions to the exec family since the split: `run_metric_inner`'s
    // SQL-aggregated RANGE arm and its `explain_metric_into` twin were
    // structurally unreachable (`metric_plan` forces `client = Some(..)`
    // for every `QuerySpec::Range`) and are replaced by an internal
    // refusal rather than deleted outright, so a planner change that
    // reintroduces the state is a named 4xx instead of a wrong answer.
    // The exec family is therefore 22. #240's sweep numbers stand: both
    // refusals are internal-invariant messages carrying no regex and no
    // reference-verbatim text, which is the property #240's sweep is
    // about.
    let expected: BTreeMap<&str, usize> = BTreeMap::from([
        // Issue #272 moved `build_metric_node` — and with it ONE
        // `PipelineInvalid` construction, the `Vector`-over-`Literal`
        // rejection — into `plan_legacy_descent.rs`. Issue #293 converted
        // that walk and deleted the module, moving the construction back:
        // 13 + 1 -> 14, total unchanged both times.
        // Issue #344's grammar half added TWO: the range-aggregation
        // grouping refusal in `metric_plan` and its `variants(...)`-arm
        // twin, both built from one constant so they could not drift.
        // 16 -> 18. Its EXECUTION half takes both back out — grouped
        // range aggregations now run — and adds none: 18 -> 16, the
        // pre-#344 figure, with the constant deleted. #240's sweep
        // numbers stand across both moves, since neither refusal carried
        // a regex or reference-verbatim text.
        // Issue #343 is net ZERO here, and the zero is the finding. The
        // two interim `offset is parsed but not yet evaluated` refusals
        // were replaced by the planner's window shift, and an earlier
        // draft added one back — a `variants(...)` refusal for a variant
        // whose offset differed from the common range's. Probing the
        // pinned v3.7.4 container refuted it: the reference PLANS that
        // shape (200, the shifted data where the common window covers it,
        // empty where it does not), so refusing it was a divergence
        // dressed as safety. Both out, none in: 18 stands, and so do
        // #240's sweep numbers.
        // Issue #400 Stage 2 adds `LabelReplaceSpec::compile`'s
        // reject-only pre-check, taken on the UNREWRITTEN pattern before
        // `re2_pattern_to_rust` runs. #240's sweep numbers stand: the
        // refusal keeps the site's existing `invalid regex in
        // label_replace: ` prefix and quotes no reference-verbatim text,
        // and the WRAPPED-form reporting (#276) is on the other branch,
        // untouched.
        // Issue #507 (W2) takes TWO out of `exec.rs` and adds none:
        // 14 -> 12. Both were the same refusal — a range metric plan
        // reaching the SQL-aggregated path — one in the reader and its
        // deliberate twin in EXPLAIN, each arguing the state was
        // structurally unreachable. The routing relaxation makes the
        // state reachable and both arms now serve it. #240's sweep
        // numbers stand: neither carried a regex or reference-verbatim
        // text.
        // Issue #624 adds ONE to `exec.rs`: 12 -> 13, the bucketed range
        // fold's report of a row inside the grid's span but off its points
        // — an internal defect of the statement, the `fold.rs` arrangement.
        // #240's sweep numbers stand: it carries no regex and no
        // reference-verbatim text.
        ("plan.rs", 17),
        // Issue #234 split `exec.rs` into `exec/`; its 13 are now these.
        ("exec/detected_reads.rs", 1),
        ("exec/discovery.rs", 1),
        ("exec/metric_routes.rs", 2),
        ("exec/pushdown_range.rs", 1),
        ("exec/stats.rs", 4),
        ("exec/tail_state.rs", 1),
        ("exec/volume.rs", 3),
        ("client_agg.rs", 1),
        // Issue #873: a stage of the range that is refused, a grid that
        // cannot be laid, and a field asked for by name that is a list or an
        // object. #240's sweep numbers stand: none carries a regex or
        // reference-verbatim text.
        ("compare.rs", 3),
        ("fold.rs", 1),
        ("post_agg.rs", 5),
        ("variants.rs", 1),
        ("error.rs", 1),
    ]);
    let mut errors = String::new();
    let mut anchored_hits: Vec<String> = Vec::new();
    for (file, text) in logql_source_files() {
        // The §3.4 anchoring guard runs BEFORE blanking: the escaper and
        // the validator legitimately hold the template inside strings.
        for (i, line) in text.lines().enumerate() {
            if line.contains("^(?:{") {
                anchored_hits.push(format!("{file}:{}", i + 1));
            }
        }
        // Exactly one `mod tests {`, trailing.
        let test_marks: Vec<usize> = text.match_indices("mod tests {").map(|(i, _)| i).collect();
        assert!(
            test_marks.len() <= 1,
            "{file}: more than one `mod tests {{`"
        );
        let truncated = match test_marks.first() {
            Some(&idx) => {
                for tail_line in text[idx..].lines().skip(1) {
                    let first = tail_line.chars().next();
                    assert!(
                        !matches!(first, Some(c) if c.is_alphanumeric() || c == '#'),
                        "{file}: `mod tests` must be the trailing region                          (found a column-0 item after it: {tail_line:?})"
                    );
                }
                &text[..idx]
            }
            None => &text[..],
        };
        let blanked = blank_comments_and_strings(&file, truncated);
        for (i, line) in blanked.lines().enumerate() {
            let mut rest = line;
            while let Some(pos) = rest.find("ReadError::PipelineInvalid") {
                let after = &rest[pos + "ReadError::PipelineInvalid".len()..];
                // Canonical construction form: ` {` ends the line (the
                // A1 sweep's `ReadError::PipelineInvalid \{$` shape).
                if after.trim() != "{" {
                    let _ = writeln!(
                        errors,
                        "{file}:{}: non-canonical `ReadError::PipelineInvalid` occurrence in a \
                         production region — construct it as the multi-line struct literal \
                         (`ReadError::PipelineInvalid {{` ending the line) so the census can \
                         count it, or move it below `mod tests`",
                        i + 1
                    );
                }
                rest = after;
            }
        }
        let count = blanked
            .lines()
            .filter(|l| l.trim_end().ends_with("ReadError::PipelineInvalid {"))
            .count();
        let want = expected.get(file.as_str()).copied().unwrap_or(0);
        if count != want {
            let _ = writeln!(
                errors,
                "{file}: {count} production `ReadError::PipelineInvalid` constructions, \
                 pinned {want} — re-derive the census and update BOTH this pin and the \
                 issue-#240 sweep numbers"
            );
        }
    }
    // §3.4: the interpolating anchored template may exist at exactly
    // THREE committed sites — the escaper, the byte-identity replica in
    // the escaper's OWN tests (issue #331 fix round 1: the corpus-wide
    // crossing that pins `ch_regex_anchored`'s Verbatim output against
    // the pre-#331 construction has to spell that construction, and it
    // lives beside the module-private escaper because nothing outside
    // the module can call it), and `pulsus-re2`'s
    // `compile_user_regex_anchored` — which counts TWICE, because this
    // scan runs over raw lines and that function's doc comment spells the
    // wrapper it builds. That is deliberate on both sides: a reader of
    // the entry point should see the exact form, and the count here is
    // exact, so a third occurrence in that file still fails.
    //
    // It used to be four: `pipeline.rs`'s validator and (issue #276)
    // `plan.rs`'s `LabelReplaceSpec::compile` each built the wrapper by
    // hand. Issue #291 routed both through the shared budgeted entry
    // point, so the two hand-built sites became one shared one and the
    // count fell by one. What #276 established about `label_replace`
    // still holds and is still not the checked-escape seam: its pattern
    // never reaches SQL (the transform runs over the evaluated result),
    // the anchored text it compiles is the #317 RE2→Rust REWRITE of
    // the user's pattern (not the bytes the SQL seam validates), and its
    // compile error must surface the WRAPPED form — the #240
    // asymmetry — which the `bad_regex`-routed seams must never
    // produce. Routing it through the budget changed none of that: the
    // entry point returns the engine's error untouched and the site
    // still renders the wrapped form.
    // Issue #291 moved the pipeline and `label_replace` constructions OUT
    // of `src/logql` and into the one shared budgeted entry point, which
    // this walk cannot see — so the walk is EXTENDED to it rather than
    // the two entries being dropped. Dropping them would have left the
    // guard passing while the thing it guards moved out of its domain,
    // which is the failure this file exists to make impossible.
    {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../pulsus-re2/src/compile_budget.rs");
        let text = std::fs::read_to_string(&path).expect("pulsus-re2 compile_budget.rs");
        for (i, line) in text.lines().enumerate() {
            if line.contains("^(?:{") {
                anchored_hits.push(format!("compile_budget.rs:{}", i + 1));
            }
        }
    }
    anchored_hits.sort();
    let allowed: &[(&str, usize)] = &[("escape.rs", 2), ("compile_budget.rs", 2)];
    let total: usize = allowed.iter().map(|(_, n)| n).sum();
    if anchored_hits.len() != total
        || !allowed
            .iter()
            .all(|(f, n)| anchored_hits.iter().filter(|h| h.starts_with(f)).count() == *n)
    {
        let _ = writeln!(
            errors,
            "anchoring guard: `^(?:{{` must occur at exactly three sites (escape.rs's \
             escaper and its tests' pre-#331 replica, and pulsus-re2's \
             `compile_user_regex_anchored`), found {anchored_hits:?} — every OTHER \
             site must build the anchored form through \
             `escape::ch_regex_anchored_checked` or \
             `pulsus_re2::compile_user_regex_anchored`, never by hand"
        );
    }
    assert!(errors.is_empty(), "{errors}");
}

// ---------------------------------------------------------------------
// Check D — escape.rs: CONSTRAIN, THEN ENUMERATE. Fail-closed.
// ---------------------------------------------------------------------

/// Committed verbatim; a diff to this array is the review event. EVERY
/// top-level item, private ones included.
const ESCAPE_ITEMS: &[&str] = &[
    "use super::pipeline::PipelineError",
    "use pulsus_re2::ClickhouseMatchStrategy",
    "pub fn ch_string(s: &str) -> String",
    "pub fn ch_like_contains(needle: &str) -> String",
    "pub fn ch_ident(s: &str) -> String",
    "fn anchored_match_regex(pat: &str) -> String",
    "fn unanchored_match_regex(pat: &str) -> String",
    "fn ch_regex_anchored(pat: &str) -> String",
    "fn ch_regex_unanchored(pat: &str) -> String",
    "pub(crate) fn ch_regex_anchored_checked(pat: &str) -> Result<String, PipelineError>",
    "pub(crate) fn ch_regex_unanchored_checked(pat: &str) -> Result<String, PipelineError>",
    "pub(crate) fn ch_regex_capture_checked(pat: &str) -> Result<String, PipelineError>",
    "pub(crate) fn ch_regex_anchored_promql_re2(_authority: crate::metrics::PromqlRe2Fallback, pat: &str) -> String",
    "mod tests",
];

const D1_RULE: &str = "escape.rs is a leaf escaping module. These constructs can expose an item \
with no `pub` on its own line, or inject an item this text does not contain — measured: a \
foreign trait implemented here for a type another module owns is callable from `logql/` with \
zero `pub` tokens in this file. If you have a genuine need for one, this gate is the \
conversation. (Check D bounds escape.rs's SURFACE; cross-module reach of the private escapers \
is rustc's job, and the `_checked` bodies are the AC7(e) mutation tests' job.)";

#[test]
fn check_d_escape_rs_surface_is_allowlisted_and_fail_closed() {
    let file = "escape.rs";
    // NOT truncated at `mod tests` — a `pub` item in a `#[cfg(test)]`
    // module is reachable from another module's tests in a test build.
    let text = read("src/logql/escape.rs");
    let mut errors = String::new();

    // --- D1: no visibility-hiding or item-injecting constructs.
    let blanked_full = blank_comments_and_strings(file, &text);
    for (i, line) in blanked_full.lines().enumerate() {
        // Strip any leading visibility/unsafety so `pub(crate) unsafe
        // impl …` cannot hide the keyword, then match it as the first
        // delimited token of the line.
        let mut head = line.trim_start();
        loop {
            if let Some(rest) = head.strip_prefix("pub(") {
                head = rest
                    .split_once(')')
                    .map(|(_, r)| r.trim_start())
                    .unwrap_or("");
            } else if let Some(rest) = head.strip_prefix("pub ") {
                head = rest.trim_start();
            } else if let Some(rest) = head.strip_prefix("unsafe ") {
                head = rest.trim_start();
            } else {
                break;
            }
        }
        for kw in ["impl", "trait", "extern"] {
            let hit = head == kw
                || head.starts_with(&format!("{kw} "))
                || head.starts_with(&format!("{kw}<"))
                || head.starts_with(&format!("{kw}{{"));
            if hit {
                let _ = writeln!(
                    errors,
                    "D1 {file}:{}: `{kw}` is forbidden. {D1_RULE}",
                    i + 1
                );
            }
        }
        for token in ["macro_rules!", "include!"] {
            if line.contains(token) {
                let _ = writeln!(
                    errors,
                    "D1 {file}:{}: `{token}` is forbidden. {D1_RULE}",
                    i + 1
                );
            }
        }
    }

    // --- D2: attribute allowlist (excludes derive/macro_export/no_mangle/
    // export_name/path and every proc-macro attribute WITHOUT enumerating
    // them).
    for (i, line) in text.lines().enumerate() {
        let trimmed = line.trim();
        if (trimmed.starts_with("#[") || trimmed.starts_with("#!["))
            && trimmed != "#[cfg(test)]"
            && trimmed != "#[test]"
        {
            let _ = writeln!(
                errors,
                "D2 {file}:{}: attribute {trimmed:?} is not on the allowlist \
                     (#[cfg(test)] / #[test]). {D1_RULE}",
                i + 1
            );
        }
    }

    // --- D3/D4/D5/D6: item scan over the blanked text, bracket-aware.
    #[derive(Debug)]
    struct Item {
        line: usize,
        normalized: String, // "<vis> <kind> <name+signature>"
        kind: &'static str,
        vis: String,
        in_tests: bool,
    }
    let mut items: Vec<Item> = Vec::new();
    let mut depth: i64 = 0;
    let mut pending: Option<(usize, String)> = None; // multi-line signature
    let mut tests_depth: Option<i64> = None; // depth at which `mod tests` opened
    for (i, raw) in blanked_full.lines().enumerate() {
        let trimmed = raw.trim();
        let depth_before = depth;
        for character in raw.chars() {
            match character {
                '{' | '(' | '[' => depth += 1,
                '}' | ')' | ']' => depth -= 1,
                _ => {}
            }
        }
        if let Some(td) = tests_depth
            && depth < td
        {
            tests_depth = None;
        }
        let in_tests = tests_depth.is_some();
        let item_scope_depth = if in_tests { 1 } else { 0 };
        if pending.is_none() {
            if depth_before == item_scope_depth
                && !trimmed.is_empty()
                && !trimmed.starts_with("#[")
                && !trimmed.starts_with('}')
            {
                pending = Some((i + 1, String::new()));
            } else {
                continue;
            }
        }
        if let Some((start, sig)) = &mut pending {
            if !sig.is_empty() {
                sig.push(' ');
            }
            sig.push_str(trimmed);
            // The item's signature ends where its body opens (`{`), the
            // declaration ends (`;`), or a one-line item closes its own
            // body (`… { … }` returning to the scope depth).
            let done = trimmed.ends_with('{')
                || trimmed.ends_with(';')
                || (trimmed.ends_with('}') && depth == item_scope_depth);
            if done {
                let start = *start;
                let mut normalized = sig.trim_end_matches(['{', ';']).trim().to_string();
                // Collapse whitespace and rustfmt wrapping artifacts
                // (`( `, ` )`, trailing `,` before `)`) so a re-wrapped
                // signature normalizes identically — AC7(d)(vi).
                normalized = normalized.split_whitespace().collect::<Vec<_>>().join(" ");
                normalized = normalized
                    .replace("( ", "(")
                    .replace(", )", ")")
                    .replace(" )", ")");
                let after_vis = normalized
                    .strip_prefix("pub(crate) ")
                    .or_else(|| normalized.strip_prefix("pub(super) "))
                    .or_else(|| normalized.strip_prefix("pub "))
                    .unwrap_or(&normalized);
                let vis = normalized[..normalized.len() - after_vis.len()]
                    .trim()
                    .to_string();
                let kind = if after_vis.starts_with("use ") || after_vis == "use" {
                    "use"
                } else if after_vis.starts_with("fn ") {
                    "fn"
                } else if after_vis.starts_with("mod ") {
                    "mod"
                } else {
                    "other"
                };
                items.push(Item {
                    line: start,
                    normalized,
                    kind,
                    vis,
                    in_tests,
                });
                // Only a mod whose body is still OPEN starts a test
                // region (a one-line `mod x { … }` has already closed).
                if kind == "mod" && !in_tests && depth == item_scope_depth + 1 {
                    tests_depth = Some(depth);
                }
                pending = None;
            }
        }
    }

    let mut top_level: Vec<&Item> = Vec::new();
    for item in &items {
        if item.in_tests {
            // D6: the test region holds only visibility-free `fn`s (and
            // plain `use` imports — the pre-existing `use super::*;`;
            // a type/impl/const would need reclassifying here first).
            if !(item.kind == "fn" || item.kind == "use") || !item.vis.is_empty() {
                let _ = writeln!(
                    errors,
                    "D6 {file}:{}: test-region item must be a visibility-free `fn` \
                     (or a plain `use`): {:?}",
                    item.line, item.normalized
                );
            }
            continue;
        }
        // D3: top-level kind allowlist.
        if !matches!(item.kind, "use" | "fn" | "mod") {
            let _ = writeln!(
                errors,
                "D3 {file}:{}: top-level item kind must be use/fn/mod: {:?}. {D1_RULE}",
                item.line, item.normalized
            );
            continue;
        }
        // D5: no re-exports.
        if item.kind == "use" && !item.vis.is_empty() {
            let _ = writeln!(
                errors,
                "D5 {file}:{}: re-export (`{} use`) is forbidden: {:?}",
                item.line, item.vis, item.normalized
            );
        }
        top_level.push(item);
    }

    // D4: item table equality, both directions, visibility + signature.
    let found: Vec<&str> = top_level.iter().map(|i| i.normalized.as_str()).collect();
    if found != ESCAPE_ITEMS {
        let _ = writeln!(
            errors,
            "D4 {file}: top-level items do not match ESCAPE_ITEMS.\n  found:\n    {}\n  \
             pinned:\n    {}\n  (private items are in the table too — an escaper silently \
             gaining `pub`, or a signature losing its `Result`, fails here)",
            found.join("\n    "),
            ESCAPE_ITEMS.join("\n    ")
        );
    }

    assert!(errors.is_empty(), "{errors}");
}

/// Issue #450 AC3b, issue #757 — the pruning residual is stated where the
/// renderer is read, not only in the issue trail.
///
/// `idx_body_ngrams`, the `ngrambf_v1` index on `lowerUTF8(body)`, serves
/// the lowered-literal check in front of `ch_like_contains`'s `body LIKE`
/// through the needle's four-character sequences (issues #757, #839). The next reader of this function is entitled to
/// learn that from the function, and where a whole-word search goes
/// instead. The markers `idx_body_ngrams`, `four-character` and `word(`
/// each sit on one line of that paragraph. Isolating the contiguous `///`
/// block immediately above the signature — rather than searching the whole
/// file — is what makes the check discriminating: moving the paragraph
/// somewhere else in `escape.rs` fails it.
#[test]
fn check_d8_the_like_renderer_states_its_pruning_residual() {
    let text = read("src/logql/escape.rs");
    const SIG: &str = "pub fn ch_like_contains(needle: &str) -> String {";
    let (before, _) = text
        .split_once(SIG)
        .unwrap_or_else(|| panic!("escape.rs must declare `{SIG}`"));
    let doc: Vec<&str> = before
        .lines()
        .rev()
        .take_while(|l| l.trim_start().starts_with("///"))
        .collect();
    assert!(
        !doc.is_empty(),
        "`ch_like_contains` must carry a doc comment stating its pruning residual"
    );
    let doc = doc.join("\n");
    for marker in ["idx_body_ngrams", "four-character", "word("] {
        assert!(
            doc.contains(marker),
            "the doc block immediately above `ch_like_contains` must state its pruning \
             residual: {marker:?} is missing from:\n{doc}"
        );
    }
}

/// D7 (secondary; D1–D6 cannot see other files): the exemption
/// call-site table. One entry since issue #282 retired TraceQL's
/// placeholder token — `traces/sql_text.rs` renders through
/// `ch_regex_anchored_checked` and holds no capability at all.
///
/// Issue #315 moved the entry from `metrics/sql.rs` to
/// `metrics/render/series_where.rs`. The replaced row pinned `sql.rs` at
/// `(4, 2)`: 4 production spellings — the `Re`/`Nre` arms of its two
/// predicate renderers, `matcher_predicate` and `metric_name_predicate` —
/// plus 2 in its tests. This table pins the single production call inside
/// the leaf's `anchored_re2_literal`; the test sites are gone because
/// tests now obtain the rendering through the `_for_test` seam. A rise,
/// or a second file appearing, is still the review event.
#[test]
fn check_d7_exemption_call_sites_match_the_committed_table() {
    let cases = [(
        "src/metrics/render/series_where.rs",
        "ch_regex_anchored_promql_re2(",
        1,
        0,
    )];
    // The builders' own file must hold NO escaper spelling. This is a
    // textual CENSUS, deliberately: it catches drift — the call pasted
    // back — never capability, since a `use … as` alias evades any grep.
    // The capability claim is rustc's (issue #315 review round 2): the
    // escaper's token has a private field and private `new` inside
    // series_where.rs, so the aliased call this census cannot see fails
    // to compile — `E0624` — from sql.rs and every other module alike
    // (series_where.rs's module doc carries the measured battery).
    for builders in ["src/metrics/sql.rs", "src/metrics/render/series.rs"] {
        assert_eq!(
            read(builders)
                .matches("ch_regex_anchored_promql_re2(")
                .count(),
            0,
            "{builders} must reach the escaper only through \
             series_where.rs's sealed renderer"
        );
    }
    for (rel, needle, want_prod, want_test) in cases {
        let text = read(rel);
        let split = text.find("mod tests {").unwrap_or(text.len());
        let count_in = |source: &str| {
            source
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .map(|l| l.matches(needle).count())
                .sum::<usize>()
        };
        // Import lines never match: the needle includes the call paren.
        let prod: usize = count_in(&text[..split]);
        let test = count_in(&text[split..]);
        assert_eq!(
            (prod, test),
            (want_prod, want_test),
            "{rel}: {needle} production/test call sites drifted from the committed table"
        );
    }
}

// ---------------------------------------------------------------------
// Check E (issue #352): every corpus directive carries a provenance
// marker, and the counts are PINNED.
// ---------------------------------------------------------------------

/// **A replay validates the VALUE, not the provenance.** That distinction
/// is the reason this check exists and the reason it is not a replay.
///
/// "This expectation was captured from the reference, not hand-authored"
/// is a fact about what happened at capture time. No mechanism we can
/// build re-establishes it: a hand-authored value that happens to be
/// correct passes any replay, and a genuine capture that has gone stale
/// fails one. Issue #352's two known instances sit on opposite sides of
/// that line — the never-true one was a PROVENANCE failure caught only
/// incidentally, because its value was also wrong, and had the false
/// capture been accidentally right nothing would have flagged it.
///
/// So this check does the one thing that is actually checkable: it makes
/// every row's claim EXPLICIT and COUNTED, so an unmarked row cannot
/// enter the corpus unnoticed. A future live replay leg (issue #352 step
/// 2) rests on these markers to decide what it may compare; it does not
/// and cannot verify them.
///
/// **`unmarked` is asserted at zero, not printed.** A census of what we
/// have cannot detect what nobody marked, so the count has to be a gate:
/// a new corpus file lands unmarked and this fails. That is deliberate —
/// the issue's own count went stale between filing and pickup (26 of 31
/// became 27 of 32) because a new file arrived carrying an unchecked
/// claim, which is the defect reproducing itself while being described.
#[derive(Debug, PartialEq, Eq, Clone)]
enum Provenance {
    Captured,
    Derived,
    Divergence(String),
    Ported(String),
}

fn parse_provenance(value: &str) -> Result<Provenance, String> {
    let marker = value.trim();
    if marker == "captured" {
        return Ok(Provenance::Captured);
    }
    if marker == "derived" {
        return Ok(Provenance::Derived);
    }
    for (prefix, ctor) in [
        (
            "divergence(",
            Provenance::Divergence as fn(String) -> Provenance,
        ),
        ("ported(", Provenance::Ported as fn(String) -> Provenance),
    ] {
        if let Some(rest) = marker.strip_prefix(prefix)
            && let Some(inner) = rest.strip_suffix(')')
            && !inner.is_empty()
        {
            return Ok(ctor(inner.to_string()));
        }
    }
    Err(format!(
        "unknown provenance {marker:?} (expected captured | derived | \
         divergence(<ledger-id>) | ported(<source>))"
    ))
}

/// Every `eval`/`eval_fail` directive in the corpus, with the provenance
/// in force for it: its own preceding `# provenance:` line when present,
/// else the file-level default, else `None` (unmarked).
fn corpus_directive_provenance() -> Vec<(String, usize, String, Option<Provenance>)> {
    let dir = manifest_path("tests/logqltest/corpus");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .expect("corpus dir")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|e| e == "test"))
        .collect();
    files.sort();
    let mut out = Vec::new();
    for path in files {
        let name = path
            .file_name()
            .expect("file name")
            .to_string_lossy()
            .into_owned();
        let text = std::fs::read_to_string(&path).expect("corpus file");
        let lines: Vec<&str> = text.lines().collect();
        // File-level default: the first `# provenance:` line that is not
        // immediately followed by a directive it would be overriding.
        let mut file_default: Option<Provenance> = None;
        let mut pending: Option<Provenance> = None;
        for (i, raw) in lines.iter().enumerate() {
            if let Some(rest) = raw.trim().strip_prefix("# provenance:") {
                let provenance =
                    parse_provenance(rest).unwrap_or_else(|e| panic!("{name}:{}: {e}", i + 1));
                let next_is_directive = lines.get(i + 1).is_some_and(|l| l.starts_with("eval"));
                if next_is_directive {
                    pending = Some(provenance);
                } else if file_default.is_none() {
                    file_default = Some(provenance);
                } else {
                    panic!("{name}:{}: a second file-level provenance marker", i + 1);
                }
                continue;
            }
            if raw.starts_with("eval") {
                let provenance = pending.take().or_else(|| file_default.clone());
                out.push((name.clone(), i + 1, raw.trim().to_string(), provenance));
            }
        }
    }
    out
}

/// The ledger ids a `divergence(...)` marker may name — the `### \`id\``
/// headings of the logs differential ledger.
fn ledger_ids() -> Vec<String> {
    let text = read("../../docs/benchmarks/logs-differential-ledger.md");
    text.lines()
        .filter_map(|l| l.strip_prefix("### `"))
        .filter_map(|l| l.split('`').next())
        .map(|s| s.to_string())
        .collect()
}

#[test]
fn check_e_every_corpus_directive_carries_a_counted_provenance_marker() {
    let rows = corpus_directive_provenance();

    // The scan must be finding the corpus: an empty or tiny result would
    // make every assertion below vacuous.
    assert!(
        rows.len() > 900,
        "expected the whole corpus, found {} directives",
        rows.len()
    );

    // (1) UNMARKED IS A GATE, NOT A REPORT. A new corpus file — or a new
    // row in a file whose default does not apply — fails here rather
    // than joining the corpus with an unchecked claim.
    let unmarked: Vec<String> = rows
        .iter()
        .filter(|(_, _, _, p)| p.is_none())
        .map(|(f, n, d, _)| format!("{f}:{n}: {}", &d[..d.len().min(70)]))
        .collect();
    assert!(
        unmarked.is_empty(),
        "{} corpus directives carry no provenance marker — add a file-level \
         `# provenance:` line or a per-row override (issue #352):\n{}",
        unmarked.len(),
        unmarked.join("\n")
    );

    // (2) Pinned totals, so a class silently changing size fails.
    let count = |wanted: &dyn Fn(&Provenance) -> bool| {
        rows.iter()
            .filter(|(_, _, _, p)| p.as_ref().is_some_and(wanted))
            .count()
    };
    let captured = count(&|p| matches!(p, Provenance::Captured));
    let derived = count(&|p| matches!(p, Provenance::Derived));
    let divergence = count(&|p| matches!(p, Provenance::Divergence(_)));
    let ported = count(&|p| matches!(p, Provenance::Ported(_)));
    assert_eq!(
        (captured, derived, divergence, ported, rows.len()),
        (CAPTURED, DERIVED, DIVERGENCE, PORTED, TOTAL),
        "corpus provenance counts moved (captured, derived, divergence, ported, total) \
         — update these pins and the figure quoted on issue #352"
    );

    // (3) Every `divergence(<id>)` names a REAL ledger row. A marker
    // pointing at nothing is the drift this check exists to stop.
    let ids = ledger_ids();
    for (file, line_number, _, provenance) in &rows {
        if let Some(Provenance::Divergence(id)) = provenance {
            assert!(
                ids.contains(id),
                "{file}:{line_number}: provenance names ledger row {id:?}, which does not exist \
                 in docs/benchmarks/logs-differential-ledger.md (have: {ids:?})"
            );
        }
    }
}

/// The reverse direction of check E(3): a ledger row that says a corpus
/// file gates it must be named by a marker in that file. Without this,
/// a ledger row could claim corpus coverage that no row provides.
#[test]
fn check_e_ledger_rows_claiming_corpus_gating_are_named_by_a_marker() {
    let ledger = read("../../docs/benchmarks/logs-differential-ledger.md");
    let rows = corpus_directive_provenance();
    let marked: Vec<(&String, &String)> = rows
        .iter()
        .filter_map(|(file, _, _, provenance)| match provenance {
            Some(Provenance::Divergence(id)) => Some((file, id)),
            _ => None,
        })
        .collect();

    // A ledger section that says "Gated by `<file>.test`" must have a
    // divergence marker in that file naming this section's id.
    let mut current: Option<String> = None;
    let mut missing = Vec::new();
    for line in ledger.lines() {
        if let Some(rest) = line.strip_prefix("### `") {
            current = rest.split('`').next().map(|s| s.to_string());
        }
        if let (Some(id), Some(at)) = (current.as_ref(), line.find("Gated by `")) {
            let tail = &line[at + "Gated by `".len()..];
            if let Some(file) = tail.split('`').next()
                && file.ends_with(".test")
                && !marked.iter().any(|(f, mid)| *f == file && *mid == id)
            {
                missing.push(format!(
                    "ledger `{id}` says it is gated by {file}, but no \
                                      `# provenance: divergence({id})` marker exists there"
                ));
            }
        }
    }
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}

// ---------------------------------------------------------------------
// Check F — a `corpus-counts: none` region states no corpus count.
// ---------------------------------------------------------------------

/// Where a marked region may live: (directory relative to this crate,
/// extensions scanned). Directories, not a file list, so a new file next
/// to the ones below is covered the day it is written.
const NO_COUNT_ROOTS: &[(&str, &[&str])] = &[
    ("tests", &["rs", "md"]),
    ("../../.github/workflows", &["yml"]),
    ("../../docs", &["md"]),
];

/// Every region that must still exist, as `(file, region id)`. A
/// renamed, mistyped or deleted marker would otherwise turn this check
/// into a green no-op — the exact failure mode that let three stale
/// counts through.
///
/// This lists REGIONS, not files, and that distinction is the finding it
/// was rewritten for: `PROVENANCE.md` carries two regions, so a
/// file-name list stayed GREEN when the first marker pair was deleted
/// and the second one kept the file in the set. Each open marker now
/// names its own id (`corpus-counts: none (<id>)`) and its `end` repeats
/// it, so losing, renaming or gutting any single region fails here by
/// name.
const NO_COUNT_REQUIRED: &[(&str, &str)] = &[
    ("PROVENANCE.md", "provenance-replay-coverage"),
    ("PROVENANCE.md", "provenance-template-corpus"),
    ("logqltest_replay.rs", "replay-module-doc"),
    ("logqltest_replay.rs", "replay-absolute-timestamp"),
    ("logqltest_replay.rs", "replay-coverage-constants"),
    ("logqltest_provenance.rs", "provenance-corpus-constants"),
    ("ci.yml", "ci-replay-leg"),
];

/// **The STANDARD spelling of every English cardinal below 10^21.**
///
/// Where it comes from: spell any non-negative integer below 10^21 the
/// ordinary way and the result is built out of exactly these tokens,
/// combined with hyphens and juxtaposition — the units and teens below
/// twenty, the eight tens, and the scale words.
/// [`spelling_uses_only_this_set`] re-derives that from an independent
/// speller, so this set is complete *for what a speller emits* and
/// carries nothing dead.
///
/// **That is a narrower claim than "the closed lexicon of English
/// cardinals", which is what this doc said in issue #248 round 5 and
/// which was false by the next review round: `nought` is an English
/// cardinal zero, it is not a token any speller emits, and `nought rows`
/// went straight through.** English keeps more than one spelling for the
/// same cardinal, so a speller cannot enumerate them; the extra ones are
/// listed in [`NUMERAL_VARIANTS`], by hand and WITHOUT a completeness
/// claim. What is closed here is the standard-spelling side alone.
///
/// Where it stops on the other axis: 10^21. `sextillion` and the
/// Latinate series above it are not here, on the ground that a corpus
/// count reaching 10^21 is not the failure this guard exists for.
/// Extending the set upward is mechanical if that ever stops being true.
const CARDINAL_NUMERALS: &[&str] = &[
    // Units and teens — every integer below twenty.
    "zero",
    "one",
    "two",
    "three",
    "four",
    "five",
    "six",
    "seven",
    "eight",
    "nine",
    "ten",
    "eleven",
    "twelve",
    "thirteen",
    "fourteen",
    "fifteen",
    "sixteen",
    "seventeen",
    "eighteen",
    "nineteen",
    // Tens.
    "twenty",
    "thirty",
    "forty",
    "fifty",
    "sixty",
    "seventy",
    "eighty",
    "ninety",
    // Scales, ascending to 10^18.
    "hundred",
    "thousand",
    "million",
    "billion",
    "trillion",
    "quadrillion",
    "quintillion",
];

/// Non-standard spellings of a cardinal — mostly of zero.
///
/// **Not complete, and deliberately so.** These are the words that name
/// an exact cardinal but that no speller produces, so
/// [`spelling_uses_only_this_set`] cannot derive them and cannot check
/// them: each is here because somebody wrote it down. `nought` arrived
/// as a review finding on issue #248 (round 6) after the round-5 doc
/// claimed the numeral side was closed.
///
/// **What is deliberately NOT here, and why.** `ought` is a dialect zero
/// ("ought-six") and a very common modal verb; `none`, `both`, `single`
/// and `a` name exact quantities and are ordinary English function
/// words. Adding any of them would redden prose that states no count at
/// all, and a guard that reddens on "we ought to" gets switched off
/// within a week — so the guard keeps the false-negative instead, and
/// says so. Archaic and dialect spellings beyond this list are out of
/// scope for the same reason.
const NUMERAL_VARIANTS: &[&str] = &["nought", "naught", "aught", "nil", "zilch"];

/// Quantity words that are NOT cardinal numerals.
///
/// **This list is not complete and cannot be made complete**, and that is
/// stated here rather than implied: English has an open supply of vague
/// quantifiers (`a handful`, `a bunch`, `plenty`, `umpteen`), so no
/// enumeration terminates. It carries the ones already known to have
/// evaded the guard, and the residual is named in
/// [`check_f_marked_regions_state_no_corpus_count`]'s doc.
const INEXACT_QUANTITY_WORDS: &[&str] = &["dozen", "score", "couple", "handful"];

/// Whether a token spells a quantity.
///
/// A hyphenated compound counts when EVERY part does: `twenty-one` and
/// `thirty-five` are numbers, `one-off` and `well-formed` are not. A
/// trailing plural `s` is stripped first, so `hundreds` and `dozens`
/// resolve like their singulars.
fn is_number_word(tok: &str) -> bool {
    let lower = tok.to_ascii_lowercase();
    let known = |phrase: &str| {
        let singular = phrase.strip_suffix('s').unwrap_or(phrase);
        CARDINAL_NUMERALS.contains(&singular)
            || NUMERAL_VARIANTS.contains(&singular)
            || INEXACT_QUANTITY_WORDS.contains(&singular)
    };
    let mut parts = lower.split('-').filter(|p| !p.is_empty()).peekable();
    parts.peek().is_some() && parts.all(known)
}

/// Every count claim on one line of prose, as `(token, why)`.
///
/// The rule is INVERTED from the one this replaces. That one asked
/// whether a number word was followed by a noun from a `COUNT_NOUNS`
/// list — an AND over two open-ended enumerations, so a miss in either
/// one shipped as a silent pass, and four rounds of review each found
/// the next missing word. This one asks only whether the token is a
/// number: a marked region may contain no digit and no numeral, whatever
/// follows it. There is nothing left to enumerate on the noun side; on
/// the numeral side [`CARDINAL_NUMERALS`] is complete for standard
/// spellings and nothing more, with [`NUMERAL_VARIANTS`] a hand list of
/// non-standard ones that is labelled incomplete and is not claimed to
/// cover the remainder.
///
/// The cost is deliberate: prose inside a marked region cannot say "one
/// level up" or "the two halves" either. That is the contract — these
/// regions describe WHICH rows moved and why, and the quantities live on
/// the constants that recompute them.
fn count_claims(prose: &str) -> Vec<(String, &'static str)> {
    let cleaned = strip_code_spans(prose);
    let toks: Vec<&str> = cleaned.split_whitespace().map(trimmed_token).collect();
    let mut out = Vec::new();
    for (i, tok) in toks.iter().enumerate() {
        if tok.chars().any(|c| c.is_ascii_digit())
            && !is_allowed_numeric(tok, i.checked_sub(1).map(|p| toks[p]))
        {
            out.push((
                (*tok).to_string(),
                "a count belongs on the constant that recomputes it, not in prose",
            ));
        } else if is_number_word(tok) {
            out.push((
                (*tok).to_string(),
                "spell out no quantity here; name the rows and point at the constant",
            ));
        }
    }
    out
}

fn files_under(dir: &Path, exts: &[&str], out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        panic!("check F root {dir:?} does not exist");
    };
    let mut entries: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            files_under(&path, exts, out);
        } else if path
            .extension()
            .is_some_and(|e| exts.iter().any(|x| *x == e.to_string_lossy()))
        {
            out.push(path);
        }
    }
}

/// One marked region: the id its markers carry, where it opens, and its
/// comment/prose lines with the marker lines themselves dropped. Code is
/// not scanned: the counts BELONG in code.
#[derive(Debug)]
struct MarkedRegion {
    id: String,
    open_line: usize,
    /// Every scanned line, the two marker lines' own tails included.
    prose: Vec<(usize, String)>,
    /// Of those, the lines BETWEEN the markers. Markers around nothing
    /// would otherwise satisfy the "this region still has prose" floor.
    body_lines: usize,
}

/// The id a marker line carries, e.g. `corpus-counts: none (ci-replay-leg)`.
///
/// Required, and required to match on the region's `end`: an id is what
/// makes a LOST region visible to [`NO_COUNT_REQUIRED`], which a file
/// name cannot do for the second region in a file.
fn marker_id(path: &Path, line_no: usize, kind: &str, rest: &str) -> String {
    let rest = rest.trim();
    let id = rest
        .strip_prefix('(')
        .and_then(|r| r.split(')').next())
        .unwrap_or_default();
    assert!(
        !id.is_empty()
            && id
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'),
        "{path:?}:{line_no}: `corpus-counts: {kind}` must name its region, as \
         `corpus-counts: {kind} (<id>)` with a lowercase-and-dashes id — an unnamed region \
         cannot be missed when it disappears (see NO_COUNT_REQUIRED)"
    );
    id.to_string()
}

/// What a marker line says after its id, scanned like any other prose —
/// otherwise the one line the parser consumes is the one line a count
/// could hide on.
fn marker_prose(line_no: usize, rest: &str) -> Vec<(usize, String)> {
    let tail = rest
        .trim()
        .split_once(')')
        .map(|(_, tail)| tail.trim())
        .unwrap_or("");
    if tail.is_empty() {
        Vec::new()
    } else {
        vec![(line_no, tail.to_string())]
    }
}

fn marked_regions(path: &Path, text: &str) -> Vec<MarkedRegion> {
    let is_md = path.extension().is_some_and(|e| e == "md");
    let is_yml = path.extension().is_some_and(|e| e == "yml");
    let mut out: Vec<MarkedRegion> = Vec::new();
    let mut open: Option<MarkedRegion> = None;
    let mut in_fence = false;
    for (i, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if is_md && line.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        // A marker OPENS a line, after whatever comment syntax the file
        // uses; a mention of one mid-sentence (this file's own prose, and
        // PROVENANCE.md's statement of the rule) is not a marker.
        let bare = line
            .trim_start_matches("<!--")
            .trim_start_matches("//!")
            .trim_start_matches("///")
            .trim_start_matches("//")
            .trim_start_matches('#')
            .trim();
        if let Some(rest) = bare.strip_prefix("corpus-counts: none") {
            assert!(
                open.is_none(),
                "{path:?}:{}: a `corpus-counts: none` region is already open",
                i + 1
            );
            // The marker line's OWN tail is prose too: regions open with
            // `none (<id>) — why this region exists`, and skipping the
            // whole line would leave exactly one line nobody scans.
            open = Some(MarkedRegion {
                id: marker_id(path, i + 1, "none", rest),
                open_line: i + 1,
                prose: marker_prose(i + 1, rest),
                body_lines: 0,
            });
            continue;
        }
        if let Some(rest) = bare.strip_prefix("corpus-counts: end") {
            let mut region = open.take().unwrap_or_else(|| {
                panic!("{path:?}:{}: `corpus-counts: end` closes nothing", i + 1)
            });
            region.prose.extend(marker_prose(i + 1, rest));
            let id = marker_id(path, i + 1, "end", rest);
            assert_eq!(
                id,
                region.id,
                "{path:?}:{}: `corpus-counts: end ({id})` closes the region opened at line {} as \
                 `{}` — the ids must match, or a region can be silently re-labelled out of \
                 NO_COUNT_REQUIRED",
                i + 1,
                region.open_line,
                region.id
            );
            out.push(region);
            continue;
        }
        let Some(region) = open.as_mut() else {
            continue;
        };
        if in_fence {
            continue;
        }
        let prose = if is_md {
            Some(line)
        } else if is_yml {
            line.strip_prefix('#')
        } else {
            line.strip_prefix("//!")
                .or_else(|| line.strip_prefix("///"))
                .or_else(|| line.strip_prefix("//"))
        };
        // Blank lines are not prose: a region gutted down to its markers
        // and a blank line would otherwise clear the "still has text"
        // floor below (it did, on the first run of the mutant battery).
        if let Some(sentence) = prose.map(str::trim).filter(|p| !p.is_empty()) {
            region.prose.push((i + 1, sentence.to_string()));
            region.body_lines += 1;
        }
    }
    if let Some(region) = open {
        panic!(
            "{path:?}: `corpus-counts: none ({})` opened at line {} is never closed",
            region.id, region.open_line
        );
    }
    out
}

/// Drops the spans a count never hides in — backticked code, HTML
/// comments — so what remains is prose a reader reads as a claim.
fn strip_code_spans(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut in_tick = false;
    let mut rest = line;
    while let Some(at) = rest.find("<!--") {
        out.push_str(&rest[..at]);
        match rest[at..].find("-->") {
            Some(end) => rest = &rest[at + end + 3..],
            None => {
                rest = "";
                break;
            }
        }
    }
    out.push_str(rest);
    let mut cleaned = String::with_capacity(out.len());
    for character in out.chars() {
        if character == '`' {
            in_tick = !in_tick;
            cleaned.push(' ');
        } else if !in_tick {
            cleaned.push(character);
        }
    }
    cleaned
}

fn trimmed_token(token: &str) -> &str {
    token
        .trim_start_matches(|c: char| !c.is_alphanumeric() && c != '#')
        .trim_end_matches(|c: char| !c.is_alphanumeric())
}

/// A token carrying digits that is NOT a count: an issue reference, an
/// ISO date, a version, or a plan step. Everything else with a digit in
/// it is a claim about how many, which is what the region forbids.
fn is_allowed_numeric(tok: &str, prev: Option<&str>) -> bool {
    // `#344's` is the same reference as `#344`.
    let tok = tok.split('\'').next().unwrap_or(tok);
    if let Some(rest) = tok.strip_prefix('#') {
        return !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit());
    }
    if tok.len() == 10
        && tok.as_bytes()[4] == b'-'
        && tok.as_bytes()[7] == b'-'
        && tok.chars().filter(|c| c.is_ascii_digit()).count() == 8
    {
        return true;
    }
    if let Some(rest) = tok.strip_prefix('v')
        && rest.chars().all(|c| c.is_ascii_digit() || c == '.')
    {
        return true;
    }
    matches!(
        prev.map(str::to_ascii_lowercase).as_deref(),
        Some("step") | Some("steps")
    )
}

/// **F: inside a `corpus-counts: none` region, prose states no count.**
///
/// Issue #248 corrected a stale corpus count in each of its three
/// rounds — the `today` column, the sentence explaining why that column
/// went, then a delta restated in two more places. Every round fixed the
/// number and none fixed the class, because nothing failed when the next
/// copy drifted. This is that thing.
///
/// **The rule is a prohibition, not a pattern match** (issue #248 round
/// 5). It used to be "a number word followed within three tokens by a
/// noun from `COUNT_NOUNS`" — an AND over two open-ended lists, so a
/// word missing from either shipped as a silent pass. `zero rows` was
/// the fifth such hole found by review, after filename-keyed regions,
/// compound number words, the marker line's own tail and blank lines
/// counting as prose. Adding `zero` would have fixed the instance and
/// left the shape, so the shape went instead: a marked region may carry
/// **no digit and no numeral**, full stop. The noun side no longer
/// exists to be incomplete.
///
/// **The numeral side is complete for standard spellings and no
/// further** (issue #248 round 6). Round 5 said it was closed outright;
/// the next review round injected `nought rows` and it passed, which is
/// the sixth hole. [`CARDINAL_NUMERALS`] is exactly what a speller
/// emits, and [`spelling_uses_only_this_set`] proves it. A spelling
/// OUTSIDE that set is caught only if somebody has written it down:
/// [`NUMERAL_VARIANTS`] holds the ones somebody has (`nought`, `naught`,
/// `aught`, `nil`, `zilch`), is hand-written, is labelled incomplete,
/// and names the words it leaves out on purpose (`ought`, `none`, `a`:
/// exact quantities that are also ordinary function words, whose
/// inclusion would redden count-free prose). It is a sample of the
/// non-standard spellings, never the set of them. So
/// the honest sentence is: **this covers digits, the standard cardinal
/// spellings in full, and the listed variants; it is not closed against
/// archaic or dialect forms.**
///
/// **The guard's own failure surface, bounded on the side that can be.**
/// A guard whose sentence is wider than its assertion is the same defect
/// one level up. Every STRUCTURAL way this one could go quietly green
/// has a mutant that reddens it, and that side is closed (the split
/// below says why); the COUNT-FORM side is a word list, so its rows are
/// the forms already known and not every form there is.
/// Every row below was applied to a real file, run and reverted on issue
/// #248 rounds 5 and 7 (the structural ones on round 4 as well); the
/// count-form rows are additionally COMMITTED as
/// [`every_count_form_known_to_have_evaded_this_guard_is_detected`], so
/// they are re-proved on every run rather than on the day someone ran
/// them:
///
/// | mutant | what fails |
/// |---|---|
/// | a digit count inside a region | [`count_claims`] (committed regression) |
/// | a spelled count, `nine rows` | the same (committed) |
/// | a COMPOUND spelled count, `twenty-one rows` | the same, via [`is_number_word`] (committed) |
/// | a spelled ZERO, `zero rows` | the same (committed) |
/// | a VARIANT zero, `nought rows` | the same, via [`NUMERAL_VARIANTS`] (committed) |
/// | a bare numeral with no noun after it | the same (committed) |
/// | a count on a MARKER line's own tail | the same — the marker's tail is scanned, not skipped |
/// | a marker PAIR deleted | [`NO_COUNT_REQUIRED`] misses the region id |
/// | the open marker alone deleted | `end` closes nothing |
/// | the `end` alone deleted | the next `none` finds a region already open |
/// | an id renamed on one side | open/end ids must match |
/// | an id renamed on both sides | the id is missing from [`NO_COUNT_REQUIRED`] |
/// | an id dropped entirely | a marker must name its region |
/// | a duplicated id | ids must be unique |
/// | a region's prose deleted, markers kept | a required region must still carry prose |
///
/// **Where the table IS exhaustive, and where it is not.** Round 5
/// claimed "there is no fifteenth" over the whole table and the next
/// round found one, so the claim is now split.
///
/// STRUCTURE — exhaustive. A region reaching the scan is exactly four
/// parts (an open marker, an id, a body, an end marker) and the
/// structural rows mutate each part in each way it can go wrong:
/// present/absent, renamed on one side/both, and (for the body)
/// emptied. The marker tokens are two, both above. Blank lines do NOT
/// count as prose, which the mutant table itself found: `M10` first
/// passed because markers around a single empty line cleared the "still
/// has text" floor.
///
/// COUNT FORMS — not exhaustive, and the residual is a WORD LIST, not a
/// shape. Digits are closed by `is_ascii_digit`; standard cardinal
/// spellings are closed by [`spelling_uses_only_this_set`]; variant
/// spellings are a hand list. So the mutant that still exists is
/// "another spelling of a number nobody wrote down", and the next one
/// found extends [`NUMERAL_VARIANTS`] rather than reshaping the rule.
/// Naming that is the point: five rounds tried to close this by adding
/// the word review had just found, and the sixth found the next one.
///
/// What remains is not a hole in the guard but a hole in its INPUT, and
/// it is the next paragraph.
///
/// **What it cannot see, stated rather than implied:** a count inside
/// backticks, a count in a file outside [`NO_COUNT_ROOTS`], a count in a
/// region nobody marked, an ORDINAL standing in for a count ("the third
/// block landed"), a vague quantifier outside the deliberately
/// incomplete [`INEXACT_QUANTITY_WORDS`] ("a bunch", "plenty",
/// "umpteen"), and a spelling of a cardinal outside
/// [`NUMERAL_VARIANTS`] — including the ones that list excludes on
/// purpose ("we ought to", "none of the rows"). Those are the residual
/// the inversion does not remove. The marker is the contract — prose
/// that carries counts must be inside one — and [`NO_COUNT_REQUIRED`]
/// keeps the known regions from evaporating.
#[test]
fn check_f_marked_regions_state_no_corpus_count() {
    let mut files = Vec::new();
    for (root, exts) in NO_COUNT_ROOTS {
        files_under(&manifest_path(root), exts, &mut files);
    }
    let mut violations: Vec<String> = Vec::new();
    // (file name, region id, prose lines) for every region found.
    let mut found: Vec<(String, String, usize)> = Vec::new();
    let mut scanned_lines = 0usize;

    for path in &files {
        let text = std::fs::read_to_string(path).unwrap_or_default();
        if !text.contains("corpus-counts: none") {
            continue;
        }
        let name = path
            .file_name()
            .expect("file name")
            .to_string_lossy()
            .into_owned();
        for region in marked_regions(path, &text) {
            found.push((name.clone(), region.id.clone(), region.body_lines));
            scanned_lines += region.body_lines;
            for (line_no, prose) in region.prose {
                for (tok, why) in count_claims(&prose) {
                    violations.push(format!("{name}:{line_no} ({}): `{tok}` — {why}", region.id));
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "a `corpus-counts: none` region states {} count(s):\n{}",
        violations.len(),
        violations.join("\n")
    );
    // A region id must be unique repo-wide, or `NO_COUNT_REQUIRED` would
    // be satisfied by whichever copy survived.
    let mut ids: Vec<&str> = found.iter().map(|(_, id, _)| id.as_str()).collect();
    ids.sort_unstable();
    let dupes: Vec<&&str> = ids
        .windows(2)
        .filter(|w| w[0] == w[1])
        .map(|w| &w[0])
        .collect();
    assert!(
        dupes.is_empty(),
        "`corpus-counts` region ids must be unique; duplicated: {dupes:?}"
    );

    for (file, id) in NO_COUNT_REQUIRED {
        let region = found.iter().find(|(f, i, _)| f == file && i == id);
        let Some((_, _, prose_lines)) = region else {
            panic!(
                "{file} no longer carries the `corpus-counts: none ({id})` region — a mistyped, \
                 renamed or deleted marker turns this check into a no-op, which is how the class \
                 survived three corrections. A file-name list could not see this: {file} may \
                 hold other regions and stay in the set. Found: {found:?}"
            );
        };
        // Markers around nothing pass every assertion above vacuously.
        assert!(
            *prose_lines > 0,
            "{file}: the `corpus-counts: none ({id})` region has no prose left — the markers \
             survived and the text they govern did not"
        );
    }
    // Coarse backstop on the scan as a whole, above the per-region floor.
    assert!(
        scanned_lines > 60,
        "check F scanned only {scanned_lines} prose lines — the regions have collapsed"
    );
}

/// The count-form mutants of check F, committed instead of hand-applied.
///
/// The name is the honest one: these are the forms KNOWN to have got
/// past this guard, not every form a count can take. The count-form side
/// of the rule is a word list ([`NUMERAL_VARIANTS`]) and cannot claim
/// more — the earlier name said "in every form it can take", which
/// contradicted the exhaustiveness split in
/// [`check_f_marked_regions_state_no_corpus_count`]'s own doc.
///
/// Every entry in the first list is a sentence that either shipped
/// inside a marked region or was injected there by a reviewer and passed
/// — `nought rows` is the round-6 finding, `zero rows` the round-5 one,
/// `twenty-one rows` the round-4 one, `nine rows` the round-3 one. A
/// hand-applied mutant proves the guard catches it on the day it is run;
/// this proves it on every run.
///
/// The first list also carries one sentence per [`NUMERAL_VARIANTS`]
/// entry, so that list cannot shrink silently — the same shape
/// [`spelling_uses_only_this_set`] gives [`CARDINAL_NUMERALS`], which is
/// the only kind of completeness either side can honestly claim.
///
/// The second list is the other direction, and it is the one that keeps
/// the rule usable: an issue reference, a version, a date, a plan step
/// and anything inside backticks are NOT counts, and a guard that
/// reddened on them would be turned off within a week. Its last three
/// entries pin the words [`NUMERAL_VARIANTS`] refuses on that ground.
#[test]
fn every_count_form_known_to_have_evaded_this_guard_is_detected() {
    for prose in [
        // Digits, in the shape that shipped three times.
        "The latest block added 11 rows.",
        // Spelled, plain.
        "The latest block added nine rows.",
        // Spelled, compound (round 4).
        "The latest block added twenty-one rows.",
        // Spelled zero (round 5) — the fifth hole, and the reason the
        // rule became "no numeral" rather than "no known numeral".
        "The latest block added zero rows.",
        // A VARIANT spelling of zero (round 6) — the sixth hole, and the
        // reason the rule no longer claims the numeral side is closed.
        // One per NUMERAL_VARIANTS entry, so deleting any of them reddens
        // here rather than shipping as a silent pass.
        "The latest block added nought rows.",
        "The latest block added naught rows.",
        "The latest block added aught rows.",
        "The latest block added nil rows.",
        "The latest block added zilch rows.",
        // A plural scale word.
        "Hundreds of directives replay against the container.",
        // Quantity words that are not numerals — the deliberately
        // incomplete half of the rule, carrying the ones already known
        // to have evaded it.
        "A dozen more landed in the same capture run.",
        "A handful of rows landed in the same capture run.",
        // No count NOUN anywhere: the old rule needed one within three
        // tokens and this shape walked straight past it.
        "The corpus grew by three.",
        "Rows added: seven",
        // A number word on the far side of the old three-token window.
        "Nine of the rows that the round added were captured.",
    ] {
        assert!(
            !count_claims(prose).is_empty(),
            "check F would not catch {prose:?} inside a marked region"
        );
    }

    for prose in [
        "Issue #248 corrected a stale copy in each round.",
        "Measured on v3.7.4 against the digest-pinned oracle.",
        "Captured 2026-08-06 on the pinned container.",
        "Step 2 of the plan renames the marker.",
        "The value lives on `CAPTURED = 1_208` and is recomputed there.",
        "A one-off mistake is not a numeral, nor is a well-formed pattern.",
        "The prose says which rows moved a figure and why.",
        // The words NUMERAL_VARIANTS leaves out on purpose. Each names an
        // exact quantity and each is an ordinary function word, so the
        // guard keeps the false negative rather than reddening prose that
        // states no count. Pinned here so "just add it" fails loudly.
        "A reviewer ought to read the constant instead.",
        "None of the rows in that block moved.",
        "Both halves of the marker must carry the id.",
    ] {
        assert!(
            count_claims(prose).is_empty(),
            "check F reddens on {prose:?}, which states no count: {:?}",
            count_claims(prose)
        );
    }
}

/// [`CARDINAL_NUMERALS`] is complete for exactly what it claims: every
/// non-negative integer below 10^21 spells out of it and nothing in it
/// is dead.
///
/// It does NOT claim to hold every English word for a cardinal —
/// `nought` is one and is not derivable from a speller. That half lives
/// in [`NUMERAL_VARIANTS`] and is checked by example only.
///
/// The speller carries its OWN literals, duplicated on purpose, so this
/// is a cross-check between two independent listings and not a
/// tautology: deleting `seventy` from [`CARDINAL_NUMERALS`] leaves the
/// speller emitting it and reddens the first assertion, while a typo in
/// the set (`nintey`) leaves a token nothing can spell and reddens the
/// second.
#[test]
fn spelling_uses_only_this_set() {
    fn spell(number: u128, out: &mut Vec<&'static str>) {
        const UNITS: [&str; 20] = [
            "zero",
            "one",
            "two",
            "three",
            "four",
            "five",
            "six",
            "seven",
            "eight",
            "nine",
            "ten",
            "eleven",
            "twelve",
            "thirteen",
            "fourteen",
            "fifteen",
            "sixteen",
            "seventeen",
            "eighteen",
            "nineteen",
        ];
        const TENS: [&str; 10] = [
            "", "", "twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety",
        ];
        const SCALES: [(u128, &str); 7] = [
            (1_000_000_000_000_000_000, "quintillion"),
            (1_000_000_000_000_000, "quadrillion"),
            (1_000_000_000_000, "trillion"),
            (1_000_000_000, "billion"),
            (1_000_000, "million"),
            (1_000, "thousand"),
            (100, "hundred"),
        ];
        for (value, name) in SCALES {
            if number >= value {
                spell(number / value, out);
                out.push(name);
                if !number.is_multiple_of(value) {
                    spell(number % value, out);
                }
                return;
            }
        }
        if number < 20 {
            out.push(UNITS[number as usize]);
        } else {
            out.push(TENS[(number / 10) as usize]);
            if !number.is_multiple_of(10) {
                out.push(UNITS[(number % 10) as usize]);
            }
        }
    }

    // Below a thousand exercises every unit, teen and ten in every
    // combination; the anchors reach each scale word above it.
    let mut reached: BTreeSet<&'static str> = BTreeSet::new();
    let anchors = [
        1_000_000u128,
        1_000_000_000,
        1_000_000_000_000,
        1_000_000_000_000_000,
        1_000_000_000_000_000_000,
        999_999_999_999_999_999_999,
    ];
    for number in (0u128..=1_000).chain(anchors) {
        let mut spelled = Vec::new();
        spell(number, &mut spelled);
        for tok in spelled {
            assert!(
                CARDINAL_NUMERALS.contains(&tok),
                "{number} spells with `{tok}`, which CARDINAL_NUMERALS does not carry"
            );
            reached.insert(tok);
        }
    }
    let dead: Vec<&&str> = CARDINAL_NUMERALS
        .iter()
        .filter(|w| !reached.contains(*w))
        .collect();
    assert!(
        dead.is_empty(),
        "CARDINAL_NUMERALS carries {dead:?}, which no integer below 10^21 spells with — a typo, \
         or a variant spelling that belongs in NUMERAL_VARIANTS instead"
    );
}

/// The other half of the rule: **a count that must appear in prose is
/// gated, not trusted.**
///
/// `docs/features.md` and the logs differential ledger both quote the
/// template-engine corpus's size, and a reader of either would take the
/// figure at face value. They are the same class as the copies issue
/// #248 kept correcting — except that deleting them would remove a scale
/// claim the docs exist to make. So they stay, and this recomputes them
/// from `t1…t6_*.test` and fails when either doc drifts from the corpus,
/// in either direction.
///
/// (The re-derivation recipe in PROVENANCE.md is `grep -ac`, with the
/// `-a`: `t5_time.test` trips GNU grep's binary heuristic and a plain
/// `grep -c '^eval '` silently prints nothing for it, which reads as
/// zero. This check reads the files directly and cannot be fooled that
/// way.)
#[test]
fn check_f_quoted_template_corpus_counts_match_the_corpus() {
    let dir = manifest_path("tests/logqltest/corpus");
    let mut per_file: Vec<(String, usize)> = Vec::new();
    let (mut evals, mut fails) = (0usize, 0usize);
    let mut entries: Vec<PathBuf> = std::fs::read_dir(&dir)
        .expect("corpus dir")
        .flatten()
        .map(|e| e.path())
        .filter(|path| {
            path.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with('t'))
                && path.extension().is_some_and(|e| e == "test")
        })
        .collect();
    entries.sort();
    for path in &entries {
        let text = std::fs::read_to_string(path).expect("read t-file");
        let file_evals = text
            .lines()
            .filter(|l| l.starts_with("eval") && !l.starts_with("eval_fail"))
            .count();
        let file_fails = text.lines().filter(|l| l.starts_with("eval_fail")).count();
        per_file.push((
            path.file_name()
                .expect("name")
                .to_string_lossy()
                .into_owned(),
            file_evals,
        ));
        evals += file_evals;
        fails += file_fails;
    }
    assert!(
        per_file.len() >= 6,
        "expected the whole template corpus, found {per_file:?}"
    );
    let total = evals + fails;
    let breakdown = per_file
        .iter()
        .map(|(_, e)| e.to_string())
        .collect::<Vec<_>>()
        .join("+");

    let features = read("../../docs/features.md");
    let ledger = read("../../docs/benchmarks/logs-differential-ledger.md");
    let pins: &[(&str, &str, String)] = &[
        (
            "docs/features.md",
            &features,
            format!(
                "{total} container-captured corpus directives ({evals} `eval` + {fails} `eval_fail`"
            ),
        ),
        (
            "docs/benchmarks/logs-differential-ledger.md",
            &ledger,
            format!("{total} container-captured corpus directives — {evals} `eval`"),
        ),
        (
            "docs/benchmarks/logs-differential-ledger.md",
            &ledger,
            format!("({breakdown} across"),
        ),
        (
            "docs/benchmarks/logs-differential-ledger.md",
            &ledger,
            format!("{fails} `eval_fail` reject-parity cases"),
        ),
    ];
    for (name, text, want) in pins {
        assert!(
            text.contains(want.as_str()),
            "{name} no longer says {want:?}. The template corpus now holds {evals} `eval` + \
             {fails} `eval_fail` = {total} directives ({breakdown}); update the doc, or — if \
             you reworded rather than re-counted — update this pin."
        );
    }
}

// corpus-counts: none (provenance-corpus-constants) — the values below are
// recomputed from the corpus and asserted by `check_e_...`; the prose says which rows moved them and
// why, never how many. Issue #248 restated a delta here and got it wrong
// while the arithmetic beside it was right, which is the whole reason the
// rule is now mechanical (`check_f_marked_regions_state_no_corpus_count`).
/// Pinned corpus provenance counts (issue #352 step 1).
///
/// Issue #344 (execution half): `b18_range_agg_grouping.test` gained
/// `eval` rows — the accepted operations executed, the
/// `by`/`without`/empty-list/duplicate/absent-name shapes, `by` on the
/// unwrapped label, and the `eval range` rows for the sliding path
/// (which include the cross-stream `StableHash` tie). Every value came
/// from a fresh capture against the pinned v3.7.4 container, so they
/// carry the file's `captured` default; no pre-existing `eval_fail` row
/// was removed, but its "not yet executed" refusals became `eval` rows.
/// More landed with the instant `first`/`last` delivery-order fix in the
/// same issue — the cross-stream tie rows that were briefly excluded
/// while our instant reducer still used a value tiebreak. The first
/// added the fingerprint-vs-`StableHash` inversion section,
/// `avg_over_time`'s ungrouped recurrence pin and the post-unwrap-filter
/// error pair, and removed the grouped `avg_over_time` row whose
/// captured value was a frontend-dependent `sum/count` rather than the
/// reducer's.
///
/// Issue #248 added `b20_nested_ip.test` — `eval` plus `eval_fail` rows,
/// in a single capture run against the pinned v3.7.4 container (accept/reject
/// disposition AND every value). They carry the file's `captured`
/// default; as elsewhere, an `eval_fail`'s `msg:` gate is PulsusDB's own
/// wording while the REJECTION it pins was captured. Its second round
/// added the error-ordering block to the same file, captured in the same
/// way from the same image: a numeric conversion failing to the LEFT of a
/// leaf that reads the error state, plus the chained-short-circuit rows.
///
/// Issue #241 adopted the formerly-EXCLUDED `by`-over-a-missing-label
/// sub-cases held open in the variants, `label_replace` and
/// grouping-dedup files, and pinned the general shape they are instances
/// of alongside them: the raw-stream-label forms, the
/// present-name-plus-absent-name and all-absent `by` forms, and the
/// `without` forms that the divergence never touched. Re-captured against
/// the pinned v3.7.4 container in the same run, so they carry each file's
/// `captured` default.
///
/// Issue #334 added `b21_key_collisions.test` — what happens when several
/// extractions want the same label name — captured against the pinned
/// v3.7.4 container, same file-level `captured` default.
///
/// Issue #247 added `b22_logfmt_expr_reject.test` — which `| logfmt
/// <id>="<expr>"` extraction expressions are refused, and what a
/// surviving expression resolves to — captured against the pinned
/// v3.7.4 container over a window ENDING AT NOW (over a stale window the
/// reference SERVES every sub-grammar rejection instead of refusing it),
/// same file-level `captured` default. As elsewhere, an `eval_fail`'s
/// `msg:` gate is PulsusDB's own wording while the REJECTION it pins was
/// captured.
///
/// Issue #389 added `b23_json_raw_read.test` — how a JSON value is read
/// OUT of a log line: the rows where bytes follow a complete value at
/// every entrypoint that reads the line (`| json`, `| json <id>="<path>"`
/// and `| unpack`), the targeted form's own first-byte gate and its
/// missing-path fill, the object and array arms that hand back the
/// document's own bytes, and the duplicated-key rows the span search has
/// to backtrack through. Captured against the pinned v3.7.4 container in
/// a single run, same file-level `captured` default. The rows where the
/// reference's non-validating scan reads past a line that is malformed
/// in the MIDDLE carry their own `divergence` marker instead and move
/// `DIVERGENCE`, not this constant.
///
/// Issue #397 added the `W` section to `b13_variants.test` — the
/// bare/wrapped split in a variant's own pipeline — captured against the
/// pinned reference container in a single run, over a load pushed at a
/// step-aligned base so the range rows' grid coincides with the corpus
/// grid. Same file-level `captured` default; the rows pinning the
/// reference's surviving-error surface there carry a
/// `divergence(variants-surviving-error-status)` marker instead and move
/// `DIVERGENCE`, not this constant.
///
/// Issue #393 added `b24_logfmt_expr_eval.test` — what a SURVIVING
/// `| logfmt <id>="<expr>"` extraction EVALUATES to, where
/// `b22_logfmt_expr_reject.test` asks which expressions are refused: the
/// pre-seeded empty label a miss leaves behind, the sanitization of the
/// LINE key before it is compared, the identifier that aliases a line
/// key, document-order last-write-wins, and the `U+FFFD` emptying rule.
/// Captured against the pinned v3.7.4 container in a single run over a
/// window ending at now, same file-level `captured` default. Its rows
/// where several identifiers share a source key carry
/// `divergence(logfmt-expression-duplicate-source-key-tiebreak)` instead
/// and move `DIVERGENCE`, not this constant — the reference has no answer
/// there.
/// Issue #400 added `b24_string_escapes.test` — what a double-quoted
/// LogQL string DECODES to. Its `eval` rows pin that by the lines a
/// query returns; its `eval_fail` rows pin the escapes the grammar
/// refuses, so this file is not lines alone. Captured against the pinned
/// v3.7.4 image over a window ending at now, same file-level `captured`
/// default — in SEPARATE runs, on fresh containers from that same digest
/// and config: the short-escape section was added a round later, and the
/// file's own header names which section came from which container. Its
/// `eval_fail` rows gate on PulsusDB's own wording, as elsewhere, while
/// the REJECTION each pins was captured.
///
/// Issue #249 added `b25_structured_metadata.test`, whose rows all sit
/// under that file's `captured` default: every expected value was read off
/// the pinned v3.7.4 container, in a session against a freshly created
/// container, with `discover_log_levels: false`. See `PROVENANCE.md`
/// §"Issue #249" for the query strings, the push payload and the raw
/// response bodies.
///
/// Issue #277 added `b21_variant_series_cap.test`, whose rows all sit
/// under that file's `captured` default: every expectation was GENERATED
/// from the pinned v3.7.4 container's own response bytes in a single
/// session with `enable_multi_variant_queries: true`, never transcribed
/// by hand.
/// Its deliberate range divergence keeps the reference's captured
/// behaviour beside it as a `# reference:` annotation rather than as a
/// `divergence(...)` marker, because the row's own expectation is still a
/// capture of the reference's values — only the skip DECISION is ours.
/// Issue #400's second stage added `b25_re2_reject_parity.test`, whose
/// rows are all `captured`: its `eval` controls and its `eval_fail` rows
/// were each measured on `pulsus-c400-loki` (the pinned digest) at the
/// query text committed in the file, on the date its header records.
///
/// Issue #388 added `b25_pattern_expr_reject.test` and
/// `b26_json_expr.test`, whose rows all sit under their files'
/// `captured` default: every status and every label value was measured
/// on `pulsus-c388-loki` (the same pinned digest) at the query text
/// committed in each file. The files are separate for the reason their
/// headers give — a pattern rejection is raised at `ParseExpr` and is
/// window-independent, a json rejection at `Stage()` and is not; the
/// json file's capture depended on the window ending at `now`, the
/// pattern file's did not.
/// Issue #294 added `t6_errors_edges.test`'s raw-byte `duration` /
/// `duration_seconds` failure rows, captured 2026-08-26 on the same
/// pinned digest under that file's `captured` default.
/// Issue #507 moved the `b23_json_raw_read.test` rows whose line is not a
/// JSON text off that file's `captured` default (they now hold our answer,
/// with the reference's captured answer in the comment above each), and
/// added `b27_logfmt_token_scan.test` and `b28_reserved_names.test` under
/// their files' `captured` defaults: the logfmt rows were captured on the
/// pinned digest with the shared config, the reserved-name rows on the same
/// digest with `ci/logql/config-463.yaml`, both at the query text committed
/// in the file.
/// Issue #624 moved the `rate_counter` rows of `b3_metric_range.test`,
/// `b11_rate_divisor.test` and `b6_combinations.test` off their files'
/// `captured` default onto `divergence(rate-counter-window-anchored)`:
/// their values are derived from that ledger entry's arithmetic.
const CAPTURED: usize = 1_667;
/// Issue #343 added `b19_offset.test`: hand-derived from the semantics
/// measured on that issue, over a fixture authored here rather than taken
/// from the container, so they are `derived` and not `captured`. Its
/// boundary fix added the domain-edge rows (each off-axis row with its
/// on-axis control), same file default.
const DERIVED: usize = 32;
/// Issue #389's residual rows — the mid-line-malformed class, and its
/// bound where both sides answered the empty string — named
/// `json-nonvalidating-scan-residual` (issue #507 moved the bound row to
/// `json-targeted-line-that-does-not-parse`). Issue #507's other
/// `b23_json_raw_read.test` rows name `json-text-is-one-value` and
/// `json-targeted-line-that-does-not-parse`, and its
/// `b27_logfmt_token_scan.test` rows where the reference reads a label from
/// inside a quoted value or replaces a value holding U+FFFD name
/// `logfmt-quoted-value-ends-its-token` and
/// `logfmt-replacement-character-value`. Issue #397's wrapped-variant rows
/// on the reference's surviving-error surface name
/// `variants-surviving-error-status`. Issue #393's rows where several
/// logfmt extraction identifiers share a source key name
/// `logfmt-expression-duplicate-source-key-tiebreak`. Issue #406 moved
/// `differential_metric_reducers.test`'s `eval_ordered` rows off that
/// file's `ported(...)` default onto `sort-tie-order`: their expected
/// sequences are OUR tie-break rule (`post_agg::sort_instant`), not a
/// ported reference order — the reference specifies none.
/// Issue #624 added the `rate_counter` rows of `b3_metric_range.test`,
/// `b11_rate_divisor.test`, `b6_combinations.test` and
/// `differential_metric_reducers.test`, under
/// `rate-counter-window-anchored`, and the last file's duplicate-timestamp
/// row under `unwrap-same-nanosecond-value-order`.
const DIVERGENCE: usize = 104;
/// Issue #624 moved the `rate_counter` rows of
/// `differential_metric_reducers.test` off that file's `ported(...)`
/// default onto `divergence(...)`.
const PORTED: usize = 26;
/// Issue #249 grew this by `b25_structured_metadata.test`'s rows, issue
/// #277 by `b21_variant_series_cap.test`'s, issue #400's second stage by
/// `b25_re2_reject_parity.test`'s, and issue #388 by the rows of
/// `b25_pattern_expr_reject.test` and `b26_json_expr.test`, and issue #507
/// by `b27_logfmt_token_scan.test` and `b28_reserved_names.test`, and issue
/// #1116 by signed-number rows in `b1_parsers_filters.test`,
/// `b3_metric_range.test` and `b5_binops.test`.
const TOTAL: usize = 1_829;
// corpus-counts: end (provenance-corpus-constants)

// ---------------------------------------------------------------------
// Check G (issue #286) — the workspace `match(` render INVENTORY.
// ---------------------------------------------------------------------

/// Every `.rs` under `crates/*/src` (recursive) whose string literals spell
/// a ClickHouse `match(` call, with its count. Committed verbatim; every
/// other file must be `0`.
///
/// Pre-#286 this read `plan.rs 4`, `sql.rs 2` and no `predicate.rs`, for a
/// total of 53 in 9 files. #286 moved the four LogQL production renderings
/// into the leaf; `plan.rs`'s and `sql.rs`'s two each are now entirely in
/// their own `mod tests` (one surviving pre-#286 expectation plus one
/// `match(body, '(')` fixture proving `MetricShape`/`source_shape` refuse a
/// foreign column pair).
///
/// Issue #507: `predicate.rs` gains the JSON readers'
/// spelling guards (8 -> 15), and `sql.rs` loses the unwrapped statement's
/// two value-guard renderings and their byte-exact test (6 -> 2), so its
/// production code renders no `match(` again.
///
/// Issue #624, part 7: `plan.rs` (1 -> 2) and `predicate.rs` (21 -> 22) gain
/// one each, both in `mod tests`: the `match(` a planned line filter is
/// checked to carry once, and the fragment a pruned `or` group renders.
///
/// Issue #793: `predicate.rs` (22 -> 23) gains one, the failure branch
/// `index_re_failure_branch` renders for a `=~` whose pattern matches the
/// empty string.
const MATCH_RENDER_INVENTORY: &[(&str, usize)] = &[
    ("pulsus-clickhouse/src/error.rs", 1),
    // A cost query's filter, in the lines or on the accounts of a source, and that
    // its pattern compiles; the pattern is a parameter.
    ("pulsus-costql/src/query/lists.rs", 1),
    ("pulsus-costql/src/query/render.rs", 12),
    // The keys that can be a plain label; the pattern is ours.
    ("pulsus-costql/src/query/tags.rs", 1),
    ("pulsus-read/src/logql/exec/settings_errors.rs", 3),
    // Issue #873: whether a line has a number such as 12.0, and whether it is
    // regular `logfmt`; both patterns are ours, not a user's.
    ("pulsus-read/src/logql/pipeline/parser_sql.rs", 2),
    // Issue #839 adds twelve, all test text: the stage-1 goldens of the
    // matchers that keep their branches, captured before the change.
    ("pulsus-read/src/logql/plan.rs", 14),
    // Issue #624, part 3d-3 adds three: a targeted `| logfmt` filter's
    // control-separator test and its `!=` key-with-no-`=` test, and the
    // expected text of the test that pins them. Issue #757 adds one: the
    // expected text of the test that pins `|~` as `match(body, …)`; the
    // move to bloom-filter indexes adds two more to that test, a negated
    // case-insensitive `match(identity(body), …)` and a plain
    // `match(body, …)`.
    // Issue #839 adds one: the expected text of the test that pins a check
    // per alternative. Issue #873 adds two: `label_test`'s pattern and its
    // opposite.
    ("pulsus-read/src/logql/predicate.rs", 26),
    // Issue #624, part 3d adds three to `sql.rs`: the `| logfmt` line
    // grammar in its `decided` column, and the out-of-range integer test in
    // each of the two `| json` key readers. Issue #624, part 4 adds twelve:
    // the `| unwrap` conversions' grammar tests in
    // `reduced_conversion_columns`, two for numbers, six for durations and
    // four for bytes. Part 4b removes one: the two `| json` readers are one,
    // `json_value_reader`.
    ("pulsus-read/src/logql/sql.rs", 16),
    ("pulsus-read/src/metrics/dispatch.rs", 5),
    // Issue #623: the counts follow the test expectations of the lookup and
    // activity reads — a regex matcher on the lookup and its probe line on
    // the activity read, in both files. No production renderer is added:
    // the matchers still render in the sealed leaf. Issue #635 part 3 adds
    // four to `sql.rs`, all in the expectations of statement R and
    // statement 1: the probe line and the label-values regex in each.
    // Issue #820 adds one: the profiles series subquery's probe line, in
    // `profile_series`, rendered by the leaf like the others. Issue #913
    // adds four to `series_where.rs`, in U2's expectations of statement 1
    // whole: the probe line and the label-values regex in each.
    // Issue #989 step 6.1: 28 of them are T6-4's pinned statement texts.
    ("pulsus-read/src/metrics/render/series_where.rs", 59),
    ("pulsus-read/src/metrics/sql.rs", 24),
    // Issue #821: the catalogue reads' legacy label-name rule, in the label
    // names and series statements and their two test expectations. A fixed
    // pattern, never user text; a selector's regex still renders in the
    // leaf.
    ("pulsus-read/src/profiles/catalogue.rs", 4),
    // Issue #820: test expectations only — the series subquery's regex and
    // probe lines in S1 and S8, and S1's text again in T2. No renderer.
    ("pulsus-read/src/profiles/selector.rs", 4),
    ("pulsus-read/src/profiles/tenant_scope.rs", 2),
    // Issue #823: a test expectation only — T8's `service_name` regex line,
    // rendered by the leaf. No renderer.
    ("pulsus-read/src/profiles/tree.rs", 1),
    // Issue #602 part 3a removes `traces/filter.rs` and its twelve with the
    // previous metrics SQL; its regex renderer moved to `traces/sql_text.rs`,
    // which spells no `match(`.
    // Issue #602 part 2c-2b-2 removes `traces/search_plan.rs` and its two.
    // Issues #588, #589 and #493. The span-scope predicate compiler: the
    // attribute rule, once for its `:String` read and once for its string
    // array's element, each text carrying `!~`'s `NOT` itself; and four
    // renderers spelled once for `=~` and once for `!~` — the string
    // columns (`name`, `statusMessage`, `event:name`, `service`), the two
    // instrumentation columns, the three id columns' hex text and the
    // `link:` ids' hex text. Every one takes its pattern from
    // `anchored_regex_sql`, the leaf `sql_text.rs` holds.
    ("pulsus-read/src/traces/spans/predicate.rs", 10),
    // Issue #493 part 2 removes `traces/spans/search.rs`'s one, the
    // aggregate's number test: an aggregate reads the stored type.
];

/// The separately-asserted total, so "a file appeared" reads differently
/// from "a file grew".
const MATCH_RENDER_TOTAL: usize = 185;

/// Every string-literal CONTENT in a Rust source: ordinary `"…"`, raw
/// `r"…"`/`r#"…"#`, byte `b"…"` and byte-raw. Comments are dropped.
///
/// **File-level, not line-oriented, and that is load-bearing.** A
/// line-oriented extractor loses `\`-continued multi-line SQL literals and
/// measurably undercounts (`metrics/dispatch.rs` at 1 where the true figure
/// is 5, `metrics/sql.rs` at 11 where it is 14).
///
/// Char literals are lexed and skipped, because `'"'` is a char literal and
/// a scanner that treats its quote as a string opener swallows the code
/// after it — measured: doing so reported a phantom hit in `pipeline.rs` and
/// one in `template/eval.rs`, both from a Rust `match (a, b)` expression
/// inside the phantom "literal". A lifetime (`'a`) has no closing quote and
/// must not be lexed as a char.
fn string_literal_contents(src: &str) -> Vec<String> {
    let chars: Vec<char> = src.chars().collect();
    let char_count = chars.len();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < char_count {
        let current = chars[i];
        // `//` line comment
        if current == '/' && i + 1 < char_count && chars[i + 1] == '/' {
            while i < char_count && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        // `/* … */`, nesting
        if current == '/' && i + 1 < char_count && chars[i + 1] == '*' {
            let mut depth = 1usize;
            i += 2;
            while i < char_count && depth > 0 {
                if i + 1 < char_count && chars[i] == '/' && chars[i + 1] == '*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < char_count && chars[i] == '*' && chars[i + 1] == '/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // raw string: optional `b`, `r`, `#`*, `"`
        let raw_at = if current == 'b' { i + 1 } else { i };
        if raw_at < char_count
            && chars[raw_at] == 'r'
            && (i == 0 || !(chars[i - 1].is_alphanumeric() || chars[i - 1] == '_'))
        {
            let mut cursor = raw_at + 1;
            let hash_start = cursor;
            while cursor < char_count && chars[cursor] == '#' {
                cursor += 1;
            }
            if cursor < char_count && chars[cursor] == '"' {
                let hashes = cursor - hash_start;
                let start = cursor + 1;
                let mut j = start;
                let end = loop {
                    if j >= char_count {
                        break char_count;
                    }
                    if chars[j] == '"'
                        && (j + 1..=j + hashes).all(|h| h < char_count && chars[h] == '#')
                    {
                        break j;
                    }
                    j += 1;
                };
                out.push(chars[start..end.min(char_count)].iter().collect());
                i = end + 1 + hashes;
                continue;
            }
        }
        // char / byte-char literal
        let ch_at = if current == 'b' && i + 1 < char_count && chars[i + 1] == '\'' {
            i + 1
        } else if current == '\'' {
            i
        } else {
            usize::MAX
        };
        if ch_at != usize::MAX {
            let j = ch_at + 1;
            if j < char_count && chars[j] == '\\' {
                let mut cursor = j + 2;
                while cursor < char_count && chars[cursor] != '\'' {
                    cursor += 1;
                }
                if cursor < char_count {
                    i = cursor + 1;
                    continue;
                }
            } else if j + 1 < char_count && chars[j + 1] == '\'' {
                i = j + 2;
                continue;
            }
            // a lifetime — consume just the quote
            i += 1;
            continue;
        }
        // ordinary / byte string
        let str_at = if current == 'b' && i + 1 < char_count && chars[i + 1] == '"' {
            i + 1
        } else if current == '"' {
            i
        } else {
            usize::MAX
        };
        if str_at != usize::MAX {
            let mut j = str_at + 1;
            let mut buf = String::new();
            while j < char_count {
                if chars[j] == '\\' {
                    j += 2;
                    continue;
                }
                if chars[j] == '"' {
                    break;
                }
                buf.push(chars[j]);
                j += 1;
            }
            out.push(buf);
            i = j + 1;
            continue;
        }
        i += 1;
    }
    out
}

/// `(?<![A-Za-z0-9_])match\s*\(` over one literal's content — whitespace
/// normalised, so `match (` counts and `is_match(` does not.
fn count_match_renders(text: &str) -> usize {
    let chars: Vec<char> = text.chars().collect();
    let mut total = 0usize;
    let mut i = 0usize;
    while i + 5 <= chars.len() {
        if chars[i..i + 5].iter().collect::<String>() == "match" {
            let preceded = i > 0 && (chars[i - 1].is_alphanumeric() || chars[i - 1] == '_');
            if !preceded {
                let mut j = i + 5;
                while j < chars.len() && chars[j].is_whitespace() {
                    j += 1;
                }
                if j < chars.len() && chars[j] == '(' {
                    total += 1;
                }
            }
        }
        i += 1;
    }
    total
}

fn workspace_src_files() -> Vec<(String, String)> {
    let crates_dir = manifest_path("..");
    let mut out: Vec<(String, String)> = Vec::new();
    let mut crates: Vec<PathBuf> = std::fs::read_dir(&crates_dir)
        .expect("crates dir")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.is_dir())
        .collect();
    crates.sort();
    for crate_dir in crates {
        let src = crate_dir.join("src");
        if !src.is_dir() {
            continue;
        }
        let mut stack = vec![src];
        while let Some(dir) = stack.pop() {
            let mut entries: Vec<PathBuf> = std::fs::read_dir(&dir)
                .expect("src dir")
                .map(|e| e.expect("entry").path())
                .collect();
            entries.sort();
            for path in entries {
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().is_some_and(|x| x == "rs") {
                    let rel = path
                        .strip_prefix(&crates_dir)
                        .expect("under crates/")
                        .to_string_lossy()
                        .replace('\\', "/");
                    out.push((rel, std::fs::read_to_string(&path).expect("read")));
                }
            }
        }
    }
    out.sort();
    assert!(out.len() > 100, "workspace source walk found {}", out.len());
    out
}

/// **This is a location INVENTORY and drift detector, NOT a gate.** It
/// records where `match(` text is rendered today. It cannot establish
/// provenance: a lexical scan cannot see `format!("mat{}(", "ch")`, a
/// spelling produced by macro expansion, or a fragment assembled from
/// adjacent pieces. **The sealing mechanism is `CheckedFragment`'s type, not
/// this census.** A new `match(` renderer failing this check is a review
/// event, not a proof of anything; a new renderer that evades it is not
/// thereby validated.
///
/// It also spans the two sibling languages, whose position is a MEASUREMENT
/// with no mechanism behind it: TraceQL's renderings all route through
/// `anchored_regex_sql` → `ch_regex_anchored_checked` and PromQL's sit
/// inside #315's sealed leaf, but `ch_string` is `pub` and nothing keeps
/// that true. This check detects the drift for spellings it can see.
#[test]
fn check_g_match_render_inventory() {
    let pinned: BTreeMap<&str, usize> = MATCH_RENDER_INVENTORY.iter().copied().collect();
    assert_eq!(
        pinned.len(),
        MATCH_RENDER_INVENTORY.len(),
        "MATCH_RENDER_INVENTORY has a duplicate file"
    );
    let mut found: BTreeMap<String, usize> = BTreeMap::new();
    for (rel, src) in workspace_src_files() {
        let renders: usize = string_literal_contents(&src)
            .iter()
            .map(|l| count_match_renders(l))
            .sum();
        if renders > 0 {
            found.insert(rel, renders);
        }
    }
    let found_pairs: Vec<(&str, usize)> = found.iter().map(|(k, v)| (k.as_str(), *v)).collect();
    assert_eq!(
        found_pairs, MATCH_RENDER_INVENTORY,
        "the `match(` render inventory drifted. This is an INVENTORY, not a gate: a new \
         renderer here is a review event, and one that evades this scan is not thereby \
         validated. Re-derive and commit the table."
    );
    let total: usize = found.values().sum();
    assert_eq!(
        total, MATCH_RENDER_TOTAL,
        "the `match(` render inventory TOTAL drifted (asserted separately from the per-file \
         map, so 'a file appeared' reads differently from 'a file grew')"
    );
}

// ---------------------------------------------------------------------
// Check H (issue #286) — `predicate.rs`'s construction surface.
// ---------------------------------------------------------------------

/// `predicate.rs`'s full path-qualified skeleton, committed verbatim. A diff
/// to this array is the review event.
///
/// Every declaration that can name the private `sql` field is here, at every
/// brace depth — impl members, struct fields, attributes and items declared
/// inside function bodies included. A top-level-only census could not see a
/// mint added to an existing `impl` block, which is exactly where a future
/// contributor would reach first (issue #286 review round 1).
const PREDICATE_ITEMS: &[&str] = &[
    "use pulsus_logql::{CompareOp, LineFilter, LineFilterOp, LineMatch, MatchOp, ParserStage}",
    "use pulsus_model::FpLiteral",
    "use super::escape::ch_like_contains",
    "use super::escape::ch_regex_capture_checked",
    "use super::escape::{ch_regex_anchored_checked, ch_regex_unanchored_checked, ch_string}",
    "use super::ip::IpMatcher",
    "use super::pipeline::{JsonPathSeg, PipelineError}",
    "const UUID_RE: &str = r_",
    "#[derive(Debug, Clone, PartialEq, Eq)]",
    "pub struct CheckedFragment",
    "pub struct CheckedFragment :: sql: String,",
    "impl CheckedFragment",
    "impl CheckedFragment :: pub fn as_sql(&self) -> &str",
    "#[derive(Debug, Clone, PartialEq, Eq)]",
    "pub struct CheckedLiteral",
    "pub struct CheckedLiteral :: sql: String,",
    "impl CheckedLiteral",
    "impl CheckedLiteral :: pub fn as_sql(&self) -> &str",
    "#[derive(Debug, Clone, PartialEq, Eq)]",
    "pub struct MonthLiteral",
    "pub struct MonthLiteral :: sql: String,",
    "impl MonthLiteral",
    "impl MonthLiteral :: pub fn as_sql(&self) -> &str",
    "pub fn literal(value: &str) -> CheckedLiteral",
    "pub fn month_literal(year: i64, month: u32) -> MonthLiteral",
    "pub fn index_positive_branch(key: &str, eq_value: Option<&str>, anchored_regexes: &[String]) -> Result<CheckedFragment, PipelineError>",
    "pub fn index_neq_branch(key: &str, value: &str) -> CheckedFragment",
    "pub fn index_nre_branch(key: &str, pattern: &str) -> Result<CheckedFragment, PipelineError>",
    "pub fn line_filter(lf: &LineFilter) -> Result<CheckedFragment, PipelineError>",
    "pub(crate) fn comparison_sql(op: CompareOp) -> &'static str",
    "pub(crate) fn label_test(text: &str, op: MatchOp, value: &str) -> Result<CheckedFragment, PipelineError>",
    "pub(crate) fn address_test(text: &str, matcher: &IpMatcher) -> CheckedFragment",
    "fn address_in_line(matcher: &IpMatcher) -> String",
    "pub const LINE_FILTER_CHECK_BUDGET_BYTES: usize = 65_536",
    "pub(crate) fn line_filter_within(lf: &LineFilter, check_budget: &mut usize) -> Result<CheckedFragment, PipelineError>",
    "fn alternative_checks(lf: &LineFilter, check_budget: &mut usize) -> Vec<Option<String>>",
    "fn render_check(sets: &[Vec<String>]) -> String",
    "fn render_check(sets: &[Vec<String>]) -> String :: fn lit(text: &str) -> String",
    "fn render_check(sets: &[Vec<String>]) -> String :: fn any(lits: &[String]) -> String",
    "pub fn regexp_captures_column(patterns: &[super::pipeline::RxSource]) -> Result<CheckedFragment, PipelineError>",
    "pub fn regexp_captures_column_skipping(patterns: &[super::pipeline::RxSource], skipped: &[bool]) -> Result<CheckedFragment, PipelineError>",
    "pub fn pattern_captures(pattern: &str) -> Result<CheckedFragment, PipelineError>",
    "pub fn pattern_captures(pattern: &str) -> Result<CheckedFragment, PipelineError> :: use super::pipeline::PatternTok",
    "pub fn pattern_group_columns(pattern: &str, indexes: &[usize]) -> Result<RegexpGroupColumns, PipelineError>",
    "#[derive(Debug, Clone, PartialEq, Eq)]",
    "pub struct RegexpGroupColumns",
    "pub struct RegexpGroupColumns :: pub extract: CheckedFragment,",
    "pub struct RegexpGroupColumns :: pub caps: CheckedFragment,",
    "pub fn regexp_group_columns(pattern: &str, indexes: &[usize]) -> Result<RegexpGroupColumns, PipelineError>",
    "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
    "pub enum MetadataTerm",
    "pub enum MetadataTerm :: Project,",
    "pub enum MetadataTerm :: Group,",
    "const METADATA_COLUMN: &str = _",
    "impl MetadataTerm",
    "impl MetadataTerm :: pub fn as_sql(self) -> &'static str",
    "fn metadata_non_empty_guard() -> CheckedFragment",
    "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
    "pub enum ParsedFilterRefusal",
    "pub enum ParsedFilterRefusal :: OperatorNotServed,",
    "pub enum ParsedFilterRefusal :: AmbiguousName,",
    "pub enum ParsedFilterRefusal :: NoKeyExpression,",
    "pub enum ParsedFilterRefusal :: ThresholdNotFinite,",
    "pub enum ParsedFilterRefusal :: NameNotRenderable,",
    // Issue #624, part 3d-3: a filter after a targeted parser reads the
    // field the stage maps it from; `guard_streams` wraps an `_extracted`
    // name's fragment in its stream guard.
    "pub enum ParsedFilterRefusal :: ReservedName,",
    "pub enum ParsedFilterRefusal :: UndecidableSource,",
    "fn logfmt_other_separators() -> String",
    "fn logfmt_target_keys(name: &str, extractions: &[pulsus_logql::LabelExtraction]) -> Result<Vec<String>, ParsedFilterRefusal>",
    "fn json_target_paths(name: &str, extractions: &[pulsus_logql::LabelExtraction]) -> Result<Vec<String>, ParsedFilterRefusal>",
    "pub(crate) fn guard_streams(fps: &[FpLiteral], fragment: &CheckedFragment) -> CheckedFragment",
    "pub(in crate::logql) fn name_is_unambiguous(name: &str) -> bool",
    "fn name_is_renderable(name: &str) -> bool",
    "pub(in crate::logql) const LOGFMT_PAIRS: &str = _",
    "fn parsed_name_expr(name: &str, parser: &ParserStage) -> Option<String>",
    "pub fn parsed_string_filter(name: &str, op: MatchOp, value: &str, parser: &ParserStage) -> Result<CheckedFragment, ParsedFilterRefusal>",
    "pub fn parsed_numeric_filter(name: &str, op: CompareOp, threshold: f64, parser: &ParserStage) -> Result<CheckedFragment, ParsedFilterRefusal>",
    "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
    "pub enum BucketGridRefusal",
    "pub enum BucketGridRefusal :: StepNotPositive,",
    "pub enum BucketGridRefusal :: AnchorAboveScanStart,",
    "pub enum BucketGridRefusal :: WouldOverflow,",
    "pub enum BucketGridRefusal :: RangeNotPositive,",
    "pub enum BucketGridRefusal :: RollupSource,",
    "pub enum BucketGridRefusal :: OffTheRollupGrid,",
    "pub fn bucket_expr(bucket_col: &'static str, lo_ns: i64, step_ns: i64, scan_start_ns: i64, scan_end_ns: i64) -> Result<CheckedFragment, BucketGridRefusal>",
    "#[derive(Debug, Clone, PartialEq, Eq)]",
    "pub struct SlidingCover",
    "pub struct SlidingCover :: pub lo: CheckedFragment,",
    "pub struct SlidingCover :: pub hi: CheckedFragment,",
    "pub struct SlidingCover :: pub kmax: i64,",
    "pub struct SlidingCover :: pub kend: i64,",
    "pub fn sliding_cover(scan_start_ns: i64, grid_start_ns: i64, end_ns: i64, step_ns: i64, range_ns: i64) -> Result<SlidingCover, BucketGridRefusal>",
    "pub(super) fn non_id_values_expr() -> CheckedFragment",
    "pub fn case_key_sql(expr: &str) -> String",
    "fn checked_contains_predicate(phrase: &str) -> String",
    "fn contains_predicate(phrase: &str) -> String",
    "fn words_predicate(words: &[String]) -> String",
    "fn regex_predicate(pattern: &str) -> Result<String, PipelineError>",
    "const KEY_TRIM_CLASS: &str = r_",
    "const JSON_WS: &str = r_",
    "const KEY_SEP: &str = r#_\\\\]|\\\\.)+_ const INTEGER_TEXT: &str = _",
    "const MAX_JSON_NESTING: u32 = 127",
    "const JSON_FLATTEN_KEY_BUDGET: u64 = 64 * 1024 * 1024",
    "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
    "pub enum ReaderColumns",
    "pub enum ReaderColumns :: Key(usize),",
    "pub enum ReaderColumns :: X,",
    "impl ReaderColumns",
    "impl ReaderColumns :: pub(crate) fn prefix(self) -> String",
    "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
    "pub enum KeyReaderRefusal",
    "pub enum KeyReaderRefusal :: NameNotRenderable,",
    "pub enum KeyReaderRefusal :: PatternNotCompilable,",
    "fn key_regex(pattern: &str) -> Result<String, KeyReaderRefusal>",
    "fn parts_joined(name: &str) -> bool",
    "fn only_underscores(name: &str) -> bool",
    "fn parts_with_sep(parts: &[&str]) -> String",
    "fn spelled_pattern(name: &str) -> String",
    "fn prefix_parent_pattern(name: &str) -> String",
    "fn spelled_otherwise_pattern(name: &str) -> String",
    "fn unwrap_name_escaped(name: &str) -> Result<String, KeyReaderRefusal>",
    "fn unwrap_name_spelled_otherwise(name: &str) -> Result<String, KeyReaderRefusal>",
    "fn unwrap_transparent_parent() -> Result<String, KeyReaderRefusal>",
    "pub fn unwrap_name_ambiguity(name: &str) -> Result<CheckedFragment, KeyReaderRefusal>",
    "pub fn json_depth_bound() -> CheckedFragment",
    "pub fn json_flatten_key_budget_bound() -> CheckedFragment",
    "pub fn unwrap_name_absence(columns: ReaderColumns, name: &str, form: super::sql::UnwrapForm) -> Result<CheckedFragment, KeyReaderRefusal>",
    "pub fn unwrap_label_integer_text(columns: ReaderColumns) -> CheckedFragment",
    "pub fn metadata_holds_name(name: &str) -> CheckedFragment",
    "pub fn metadata_names_projection(values: &[String], presence: &[String]) -> CheckedFragment",
    "pub const MAX_METADATA_FRAGMENT_BYTES: usize = 2 * 1024 * 1024",
    "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
    "pub struct MetadataNameClasses<'a>",
    "pub struct MetadataNameClasses<'a> :: pub selected: &'a [FpLiteral],",
    "pub struct MetadataNameClasses<'a> :: pub stream_label: &'a [FpLiteral],",
    "pub struct MetadataNameClasses<'a> :: pub stream_label_true: &'a [FpLiteral],",
    "pub struct MetadataNameClasses<'a> :: pub unsuffixed: &'a [FpLiteral],",
    "pub struct MetadataNameClasses<'a> :: pub direct: &'a [FpLiteral],",
    "pub struct MetadataNameClasses<'a> :: pub base_name: Option<&'a str>,",
    "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
    "pub enum ComplementClass",
    "pub enum ComplementClass :: StreamLabel,",
    "pub enum ComplementClass :: Unsuffixed,",
    "pub enum ComplementClass :: Direct,",
    "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
    "pub enum MetadataFilterRefusal",
    "pub enum MetadataFilterRefusal :: OperatorNotServed,",
    "pub enum MetadataFilterRefusal :: ReservedName,",
    "pub enum MetadataFilterRefusal :: NameNotRenderable,",
    "pub enum MetadataFilterRefusal :: FragmentTooLarge,",
    "pub enum MetadataFilterRefusal :: ClassesDoNotPartition,",
    "pub fn metadata_leaf_is_servable(name: &str, op: MatchOp) -> Result<(), MetadataFilterRefusal>",
    "fn class_expression(class: ComplementClass, name: &str, cmp: &str, value: &str, base_name: Option<&str>) -> Option<String>",
    "fn fingerprint_test(fps: &[FpLiteral], negated: bool) -> String",
    "pub fn metadata_string_filter(name: &str, op: MatchOp, value: &str, classes: MetadataNameClasses<'_>, budget_remaining: usize) -> Result<(CheckedFragment, Option<ComplementClass>), MetadataFilterRefusal>",
    "fn class_list<'a>(classes: &MetadataNameClasses<'a>, which: ComplementClass) -> &'a [FpLiteral]",
    "fn render_encoding(name: &str, cmp: &str, value: &str, classes: &MetadataNameClasses<'_>, complement: Option<ComplementClass>, a_all: bool) -> String",
    "pub fn metadata_filter_and(left: &CheckedFragment, right: &CheckedFragment) -> CheckedFragment",
    "pub fn metadata_filter_or(left: &CheckedFragment, right: &CheckedFragment) -> CheckedFragment",
    "fn check_partition(classes: &MetadataNameClasses<'_>) -> Result<(), MetadataFilterRefusal>",
    "fn classified_line_filter(lf: &LineFilter, check_budget: &mut usize) -> Result<Option<CheckedFragment>, PipelineError>",
    "pub fn index_eq_empty_failure_branch(key: &str) -> CheckedFragment",
    "pub fn index_re_failure_branch(key: &str, pattern: &str) -> Result<CheckedFragment, PipelineError>",
    "#[cfg(test)]",
    "mod tests",
    "mod tests :: use pulsus_model::Fingerprint",
    "mod tests :: use super::*",
    "mod tests :: fn regex_filter(value: &str) -> LineFilter",
    "mod tests :: #[test]",
    "mod tests :: fn a_word_alternative_renders_has_token_and_a_case_insensitive_regex_keeps_the_index_out()",
    "mod tests :: fn a_word_alternative_renders_has_token_and_a_case_insensitive_regex_keeps_the_index_out() :: fn words(ws: &[&str]) -> LineMatch",
    "mod tests :: #[test]",
    "mod tests :: fn an_uncompilable_pattern_is_refused_at_the_line_filter_mint()",
    "mod tests :: #[test]",
    "mod tests :: fn an_uncompilable_pattern_is_refused_at_the_index_regex_mints()",
    "mod tests :: #[test]",
    "mod tests :: fn the_literal_mint_is_exactly_the_escaper()",
    "mod tests :: #[test]",
    "mod tests :: fn the_month_mint_renders_the_committed_date_literal_shape()",
    "mod tests :: #[test]",
    "mod tests :: fn the_newtypes_are_the_size_and_alignment_of_the_string_they_wrap()",
    "mod tests :: fn the_newtypes_are_the_size_and_alignment_of_the_string_they_wrap() :: use std::mem::{align_of, size_of}",
    "mod tests :: #[test]",
    "mod tests :: fn the_positive_branch_renders_key_then_value_then_regexes_in_order()",
    "mod tests :: #[test]",
    "mod tests :: fn the_negative_branches_render_the_committed_shapes()",
    "mod tests :: #[test]",
    "mod tests :: fn the_non_id_values_aggregate_takes_no_caller_input()",
    "mod tests :: #[test]",
    "mod tests :: fn each_alternative_carries_its_own_lowered_check()",
    "mod tests :: #[test]",
    "mod tests :: fn a_regex_line_filter_renders_the_bare_unanchored_match()",
    "mod tests :: #[test]",
    "mod tests :: fn no_line_filter_op_mints_a_token_prefilter_for_any_shaped_needle()",
    "mod tests :: fn no_line_filter_op_mints_a_token_prefilter_for_any_shaped_needle() :: const SHAPED: &[&str] = &[ _, _, _, _, _, _, _, _, _, _, _, ]",
    "mod tests :: #[test]",
    "mod tests :: fn a_contains_line_filter_renders_an_escaped_like_pattern()",
    "mod tests :: pub(crate) struct Witness",
    "mod tests :: pub(crate) struct Witness :: pub(crate) form: String,",
    "mod tests :: pub(crate) struct Witness :: pub(crate) parser: String,",
    "mod tests :: pub(crate) struct Witness :: pub(crate) arg: String,",
    "mod tests :: pub(crate) struct Witness :: pub(crate) name: String,",
    "mod tests :: pub(crate) struct Witness :: pub(crate) value: String,",
    "mod tests :: pub(crate) struct Witness :: pub(crate) body: String,",
    "mod tests :: pub(crate) struct Witness :: pub(crate) keeps: bool,",
    "mod tests :: pub(crate) fn witnesses() -> Vec<Witness>",
    "mod tests :: pub(crate) fn witness_query(witness: &Witness) -> String",
    "mod tests :: #[test]",
    "mod tests :: fn every_witness_row_states_the_answer_the_pipeline_gives()",
    "mod tests :: fn json_parser() -> ParserStage",
    "mod tests :: fn logfmt_parser() -> ParserStage",
    "mod tests :: fn targeted_logfmt(pairs: &[(&str, &str)]) -> ParserStage",
    "mod tests :: #[test]",
    "mod tests :: fn a_targeted_filter_reads_the_mapped_field()",
    "mod tests :: #[test]",
    "mod tests :: fn a_parsed_name_filter_renders_the_specified_fragment()",
    "mod tests :: #[test]",
    "mod tests :: fn a_numeric_threshold_renders_as_a_float_literal()",
    "mod tests :: #[test]",
    "mod tests :: fn a_parsed_name_filter_refuses_with_the_stated_reason()",
    "mod tests :: #[test]",
    "mod tests :: fn the_metadata_column_is_named_in_one_place()",
    "mod tests :: fn fps(count: usize) -> Vec<FpLiteral>",
    "mod tests :: fn classes<'a>(selected: &'a [FpLiteral], stream_label: &'a [FpLiteral], stream_label_true: &'a [FpLiteral], unsuffixed: &'a [FpLiteral], direct: &'a [FpLiteral], base_name: Option<&'a str>) -> MetadataNameClasses<'a>",
    "mod tests :: const TRACE_ID: &str = _",
    "mod tests :: #[test]",
    "mod tests :: fn the_collapsed_metadata_fragments_are_87_and_1_bytes()",
    "mod tests :: #[test]",
    "mod tests :: fn the_three_classes_partition_the_selected_fingerprints()",
    "mod tests :: #[test]",
    "mod tests :: fn the_encoding_is_the_shortest_admissible_render()",
    "mod tests :: fn the_encoding_is_the_shortest_admissible_render() :: type Case = (&'static str, &'static [usize], &'static [usize], &'static [usize], &'static [usize], Option<ComplementClass>)",
    "mod tests :: #[test]",
    "mod tests :: fn the_complement_excludes_every_other_class_not_only_the_rendered_arms()",
    "mod tests :: #[test]",
    "mod tests :: fn the_bare_metadata_fragment_matches_the_design_record()",
    "mod tests :: #[test]",
    "mod tests :: fn a_render_past_the_budget_is_refused_rather_than_truncated()",
    "mod tests :: #[test]",
    "mod tests :: fn the_metadata_cell_refuses_what_it_says_it_refuses()",
    "mod tests :: #[test]",
    "mod tests :: fn the_sliding_cover_is_its_symbols_and_refuses_what_it_cannot_render()",
    "mod tests :: fn the_sliding_cover_is_its_symbols_and_refuses_what_it_cannot_render() :: const START: i64 = 1_700_000_000_000_000_000",
    "mod tests :: fn the_sliding_cover_is_its_symbols_and_refuses_what_it_cannot_render() :: const STEP: i64 = 60_000_000_000",
    "mod tests :: fn the_sliding_cover_is_its_symbols_and_refuses_what_it_cannot_render() :: const RANGE: i64 = 150_000_000_000",
    "mod tests :: fn the_sliding_cover_is_its_symbols_and_refuses_what_it_cannot_render() :: const END: i64 = START + 3_600_000_000_000",
    "mod tests :: #[test]",
    "mod tests :: fn the_line_filter_mint_classifies_filters_that_cannot_exclude_a_line()",
    "mod tests :: #[test]",
    "mod tests :: fn an_ip_line_filter_renders_the_addresses_found_in_the_line()",
];

/// The number of MINT-shaped entries: an `fn` whose OWN signature (the last
/// path segment) names `CheckedFragment`, `CheckedLiteral` or `MonthLiteral`,
/// or names `Self` while its path names one of them.
///
/// Judging the own segment rather than the qualified string matters:
/// `impl CheckedFragment :: pub fn as_sql(&self) -> &str` must NOT count (it
/// is the unwrap point, not a mint), and `-> Self` inside the impl must.
/// **11 at issue #507**: `bucket_expr`, `metadata_non_empty_guard`,
/// `parsed_string_filter` and `parsed_numeric_filter` join the seven, each
/// a function outside an `impl` whose signature names [`CheckedFragment`]
/// and can therefore produce one. `metadata_non_empty_guard` is private
/// and still counts: the count is over what can MINT, not over what is
/// reachable. **18 at issue #507's group key read**: `unwrap_name_ambiguity`,
/// `json_depth_bound`, `json_flatten_key_budget_bound`, `unwrap_name_absence`,
/// `unwrap_label_integer_text`, `metadata_holds_name` and
/// `metadata_names_projection` join them. **21 at issue #544**:
/// `metadata_string_filter`, which renders the structured-metadata label
/// filter, and the two combiners `metadata_filter_and` and
/// `metadata_filter_or`, which join one stage's leaves — a fragment can
/// only be minted in this module, so an `and`/`or` tree has to be
/// combined here rather than at the caller. **22 at issue #624, part 3a**:
/// `regexp_captures_column`, the `rx` column a raw read sends for the
/// `regexp` stages the database runs. Its sibling `regexp_group_columns`
/// returns its two fragments inside `RegexpGroupColumns`, so its own
/// signature names none and the shape does not count it. **24 at issue
/// #624, part 3c**: `regexp_captures_column_skipping`, the same column with
/// an empty array for a `pattern` element no stage extracts from, and
/// `pattern_captures`, the reference's pattern matcher as one `arrayFold`.
/// `pattern_group_columns` returns `RegexpGroupColumns`, as
/// `regexp_group_columns` does, and is not counted. **25 at issue #624,
/// part 3d-3**: `guard_streams`, which keeps every row of the streams
/// carrying an `_extracted` name's stem label. **26 at issue #624, part 7**:
/// `classified_line_filter`, which renders `1` for a line filter that keeps
/// every line and `0` for one that drops every line, and a pruned `or` group
/// through `line_filter`. **28 at issue #793**: `index_eq_empty_failure_branch`
/// and `index_re_failure_branch`, the failure branches of a `=`/`=~` whose
/// key no matcher requires. **29 at issue #839**: `line_filter_within`,
/// `line_filter` drawing its lowered-literal checks from a budget the
/// query's filters share. **31 at issue #873**: `label_test`, a label
/// matcher over an expression of the caller's, and `address_test`, whether
/// such an expression is an address in a range.
const MINT_COUNT: usize = 31;

/// Attributes permitted anywhere in `predicate.rs`.
const PREDICATE_ATTRIBUTES: &[&str] = &[
    "#[derive(Debug, Clone, PartialEq, Eq)]",
    // Issue #507: `BucketGridRefusal` is a fieldless enum of three
    // reasons, so it is `Copy` where the three sealed newtypes are not.
    "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
    "#[cfg(test)]",
    "#[test]",
];

/// The `impl` headers permitted, in order.
const PREDICATE_IMPLS: &[&str] = &[
    "impl CheckedFragment",
    "impl CheckedLiteral",
    "impl MonthLiteral",
    // Issue #507 (W3): `MetadataTerm` is not a sealed newtype — it carries
    // no text at all. Its `impl` renders the column name from the one
    // private constant that holds it.
    "impl MetadataTerm",
    // Issue #507: `ReaderColumns` carries no text either — it names which
    // reader columns (`l<i>_` or, since issue #624 part 4b, `lx_`) a
    // fragment reads.
    "impl ReaderColumns",
];

const NEWTYPES: &[&str] = &["CheckedFragment", "CheckedLiteral", "MonthLiteral"];

const ITEM_KEYWORDS: &[&str] = &[
    "use",
    "fn",
    "mod",
    "struct",
    "enum",
    "trait",
    "impl",
    "type",
    "const",
    "static",
    "union",
    "extern",
    "macro_rules!",
];

/// One skeleton entry: the `" :: "`-joined path from the enclosing emitted
/// items, and the kind of its own last segment.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SkeletonEntry {
    path: String,
    own: String,
    kind: &'static str,
}

fn strip_item_modifiers(mut head: &str) -> &str {
    loop {
        if let Some(rest) = head.strip_prefix("pub(") {
            head = rest
                .split_once(')')
                .map(|(_, r)| r.trim_start())
                .unwrap_or("");
        } else if let Some(rest) = head.strip_prefix("pub ") {
            head = rest.trim_start();
        } else if let Some(rest) = head.strip_prefix("unsafe ") {
            head = rest.trim_start();
        } else if let Some(rest) = head.strip_prefix("async ") {
            head = rest.trim_start();
        } else if let Some(rest) = head.strip_prefix("default ") {
            head = rest.trim_start();
        } else {
            return head;
        }
    }
}

fn item_kind(head: &str) -> Option<&'static str> {
    for kw in ITEM_KEYWORDS {
        if *kw == "macro_rules!" {
            if head.starts_with("macro_rules!") {
                return Some("macro_rules!");
            }
            continue;
        }
        if head == *kw
            || head.starts_with(&format!("{kw} "))
            || head.starts_with(&format!("{kw}<"))
            || head.starts_with(&format!("{kw}!"))
        {
            return Some(kw);
        }
    }
    None
}

fn normalize_signature(sig: &str) -> String {
    let number = sig.trim_end_matches(['{', ';']).trim().to_string();
    let flattened = number.split_whitespace().collect::<Vec<_>>().join(" ");
    flattened
        .replace("( ", "(")
        .replace(", )", ")")
        .replace(" )", ")")
}

/// The skeleton census's scanner. Its domain, stated where the claim is:
///
/// > Over the comment/string-blanked text, at **every** brace depth, one
/// > normalized, path-qualified entry for (a) every line whose leading token
/// > — after stripping `pub`/`pub(...)`/`unsafe`/`async`/`default` — is an
/// > item keyword; (b) every attribute line; (c) every line inside a
/// > `struct`/`enum`/`union` body. Function bodies are NOT skipped: an item
/// > declared inside one is still emitted, because `fn f() { impl X { … } }`
/// > is legal Rust and adds a publicly callable method.
///
/// **Residual 1 — a sibling macro invoked here.** The census bans
/// `macro_rules!` and `include!` *declared in this file*. It does **not**
/// cover `foo!()`, an invocation of a macro defined elsewhere that expands to
/// a mint inside this module: Rust's privacy is per-module and a macro
/// invoked here expands here, so the expansion reaches the private field.
/// **Compiled and confirmed** (issue #286 plan review round 2). This is a
/// known limit of a text census, not an oversight, and it is the same
/// residual `metrics/render/series_where.rs:34-42` records from #315's round 9.
/// `check_h_self_test_detects_every_known_bypass_shape` holds that shape as a
/// fixture and asserts it is NOT caught, so the blind spot cannot quietly
/// change.
///
/// **Residual 2.** A mint whose signature spells none of the three newtype
/// names and no `Self` still fails the TABLE (the entry is new) but not the
/// count, so only the table half is load-bearing for that shape.
///
/// **Residual 3.** This is line/brace-oriented, not a Rust parser. A
/// signature it mis-joins produces a mismatch — a loud failure, never a
/// silent pass. `blank_comments_and_strings` already asserts on an
/// unterminated `/*`.
fn predicate_skeleton(file: &str, src: &str) -> Vec<SkeletonEntry> {
    let blanked = blank_comments_and_strings(file, src);
    let mut out: Vec<SkeletonEntry> = Vec::new();
    // (depth after the item's body opened, normalized signature, is a
    // field-bearing body)
    let mut open: Vec<(i64, String, bool)> = Vec::new();
    let mut depth: i64 = 0;
    // (scope depth, accumulated signature)
    let mut pending: Option<(i64, String)> = None;

    for raw in blanked.lines() {
        let trimmed = raw.trim();
        let depth_before = depth;
        for character in raw.chars() {
            match character {
                '{' | '(' | '[' => depth += 1,
                '}' | ')' | ']' => depth -= 1,
                _ => {}
            }
        }
        let path_of = |open: &[(i64, String, bool)]| -> String {
            open.iter()
                .map(|(_, s, _)| s.as_str())
                .collect::<Vec<_>>()
                .join(" :: ")
        };

        if let Some((scope, sig)) = &mut pending {
            if !sig.is_empty() {
                sig.push(' ');
            }
            sig.push_str(trimmed);
            let done = trimmed.ends_with('{')
                || trimmed.ends_with(';')
                || (trimmed.ends_with('}') && depth == *scope);
            if done {
                let scope = *scope;
                let own = normalize_signature(sig);
                let head = strip_item_modifiers(&own);
                let kind = item_kind(head).unwrap_or("other");
                out.push(SkeletonEntry {
                    path: path_of(&open),
                    own: own.clone(),
                    kind,
                });
                if trimmed.ends_with('{') && depth == scope + 1 {
                    let fielded = matches!(kind, "struct" | "enum" | "union");
                    open.push((depth, own, fielded));
                }
                pending = None;
            }
        } else if !trimmed.is_empty() && !trimmed.starts_with('}') && !trimmed.starts_with(')') {
            let inside_fielded = open.last().is_some_and(|(_, _, f)| *f);
            if inside_fielded {
                out.push(SkeletonEntry {
                    path: path_of(&open),
                    own: normalize_signature(trimmed),
                    kind: "field",
                });
            } else if trimmed.starts_with("#[") || trimmed.starts_with("#![") {
                out.push(SkeletonEntry {
                    path: path_of(&open),
                    own: normalize_signature(trimmed),
                    kind: "attr",
                });
            } else if item_kind(strip_item_modifiers(trimmed)).is_some() {
                pending = Some((depth_before, String::new()));
                // re-run the accumulation for THIS line
                if let Some((scope, sig)) = &mut pending {
                    sig.push_str(trimmed);
                    let done = trimmed.ends_with('{')
                        || trimmed.ends_with(';')
                        || (trimmed.ends_with('}') && depth == *scope);
                    if done {
                        let scope = *scope;
                        let own = normalize_signature(sig);
                        let head = strip_item_modifiers(&own);
                        let kind = item_kind(head).unwrap_or("other");
                        out.push(SkeletonEntry {
                            path: path_of(&open),
                            own: own.clone(),
                            kind,
                        });
                        if trimmed.ends_with('{') && depth == scope + 1 {
                            let fielded = matches!(kind, "struct" | "enum" | "union");
                            open.push((depth, own, fielded));
                        }
                        pending = None;
                    }
                }
            }
        }

        while open.last().is_some_and(|(d, _, _)| *d > depth) {
            open.pop();
        }
    }
    out
}

fn skeleton_lines(entries: &[SkeletonEntry]) -> Vec<String> {
    entries
        .iter()
        .map(|entry| {
            if entry.path.is_empty() {
                entry.own.clone()
            } else {
                format!("{} :: {}", entry.path, entry.own)
            }
        })
        .collect()
}

/// The mint-shape predicate of `MINT_COUNT`'s doc, applied to one entry.
fn is_mint(entry: &SkeletonEntry) -> bool {
    if entry.kind != "fn" {
        return false;
    }
    if NEWTYPES.iter().any(|t| entry.own.contains(t)) {
        return true;
    }
    entry.own.contains("Self") && NEWTYPES.iter().any(|t| entry.path.contains(t))
}

fn mint_count(entries: &[SkeletonEntry]) -> usize {
    entries.iter().filter(|e| is_mint(e)).count()
}

#[test]
fn check_h_predicate_rs_surface_is_allowlisted() {
    let file = "predicate.rs";
    let text = read("src/logql/predicate.rs");
    let mut errors = String::new();

    // (c) forbidden constructs, as delimited tokens over the blanked text.
    let blanked = blank_comments_and_strings(file, &text);
    for (i, line) in blanked.lines().enumerate() {
        for token in ["macro_rules!", "include!"] {
            if line.contains(token) {
                let _ = writeln!(errors, "H {file}:{}: `{token}` is forbidden here", i + 1);
            }
        }
        let head = strip_item_modifiers(line.trim());
        for kw in ["extern", "trait", "union"] {
            if head == kw || head.starts_with(&format!("{kw} ")) {
                let _ = writeln!(errors, "H {file}:{}: `{kw}` is forbidden here", i + 1);
            }
        }
        if line
            .split(|c: char| !(c.is_alphanumeric() || c == '_'))
            .any(|w| w == "unsafe")
        {
            let _ = writeln!(
                errors,
                "H {file}:{}: `unsafe` is forbidden here — privacy is not checked by \
                 unsafe conversions",
                i + 1
            );
        }
    }

    let entries = predicate_skeleton(file, &text);

    // (d) attribute allowlist.
    for entry in entries.iter().filter(|e| e.kind == "attr") {
        assert!(
            PREDICATE_ATTRIBUTES.contains(&entry.own.as_str()),
            "H {file}: attribute {:?} is not on PREDICATE_ATTRIBUTES",
            entry.own
        );
    }

    // (e) exactly three impl blocks, headers exact.
    let impls: Vec<&str> = entries
        .iter()
        .filter(|e| e.kind == "impl")
        .map(|e| e.own.as_str())
        .collect();
    assert_eq!(
        impls, PREDICATE_IMPLS,
        "H {file}: the permitted `impl` blocks are exactly PREDICATE_IMPLS"
    );

    // (b) the mint-shaped count.
    let mints = mint_count(&entries);
    if mints != MINT_COUNT {
        let named: Vec<&str> = entries
            .iter()
            .filter(|e| is_mint(e))
            .map(|e| e.own.as_str())
            .collect();
        let _ = writeln!(
            errors,
            "H {file}: {mints} mint-shaped items, pinned {MINT_COUNT} — found {named:?}"
        );
    }

    // (a) the table, both directions.
    let found = skeleton_lines(&entries);
    let pinned: Vec<String> = PREDICATE_ITEMS.iter().map(|s| s.to_string()).collect();
    if found != pinned {
        let _ = writeln!(
            errors,
            "H {file}: the path-qualified skeleton does not match PREDICATE_ITEMS.\n  \
             found:\n    {}\n  pinned:\n    {}",
            found.join("\n    "),
            pinned.join("\n    ")
        );
    }

    assert!(errors.is_empty(), "{errors}");
}

// ---------------------------------------------------------------------
// Check H self-test (issue #286 AC4b/AC23/AC26) — the finder is validated
// in CI, not in scratch.
// ---------------------------------------------------------------------

/// A miniature of `predicate.rs`'s shape: three sealed newtypes, one impl
/// each, one mint per type plus one more. Every mutation below is this
/// source plus one edit.
const FIXTURE_BASELINE: &str = r#"
use super::escape::ch_string;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedFragment {
    sql: String,
}

impl CheckedFragment {
    pub fn as_sql(&self) -> &str {
        &self.sql
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedLiteral {
    sql: String,
}

impl CheckedLiteral {
    pub fn as_sql(&self) -> &str {
        &self.sql
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MonthLiteral {
    sql: String,
}

impl MonthLiteral {
    pub fn as_sql(&self) -> &str {
        &self.sql
    }
}

pub fn literal(value: &str) -> CheckedLiteral {
    CheckedLiteral { sql: ch_string(value) }
}

pub fn month_literal(year: i64, month: u32) -> MonthLiteral {
    MonthLiteral { sql: format!("x") }
}

pub fn line_filter(v: &str) -> CheckedFragment {
    CheckedFragment { sql: v.to_string() }
}
"#;

/// Which pin a mutation must trip.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Signal {
    /// The path-qualified table only.
    Table,
    /// The table AND the mint-shaped count.
    TableAndMintCount,
    /// NEITHER — a disclosed blind spot, pinned so it cannot quietly change.
    NotDetected,
}

/// The bypass shapes, each as a whole source plus the pin it must trip.
///
/// M1–M3 and M6 are the four a top-level-only census misses (issue #286
/// review round 1 compiled M1 and confirmed a depth-0 scan stays green);
/// M7/M8 are the same shape on the two later newtypes; M9 is the disclosed
/// residual.
fn bypass_fixtures() -> Vec<(&'static str, String, Signal)> {
    let baseline = FIXTURE_BASELINE;
    vec![
        (
            "M1 — `from_unchecked_sql` added inside the permitted `impl CheckedFragment`",
            baseline.replacen(
                "impl CheckedFragment {\n    pub fn as_sql(&self) -> &str {\n        &self.sql\n    }\n}",
                "impl CheckedFragment {\n    pub fn as_sql(&self) -> &str {\n        &self.sql\n    }\n\n    pub fn from_unchecked_sql(sql: String) -> Self {\n        Self { sql }\n    }\n}",
                1,
            ),
            Signal::TableAndMintCount,
        ),
        (
            "M2 — the sealed field made `pub`",
            baseline.replacen(
                "pub struct CheckedFragment {\n    sql: String,\n}",
                "pub struct CheckedFragment {\n    pub sql: String,\n}",
                1,
            ),
            Signal::Table,
        ),
        (
            "M3 — `Default` added to the derive",
            baseline.replacen(
                "#[derive(Debug, Clone, PartialEq, Eq)]\npub struct CheckedFragment {",
                "#[derive(Debug, Clone, PartialEq, Eq, Default)]\npub struct CheckedFragment {",
                1,
            ),
            Signal::Table,
        ),
        (
            "M4 — a nested `pub mod` minting from inside the leaf",
            format!(
                "{baseline}\npub mod escape_hatch {{\n    use super::CheckedFragment;\n    pub fn mint(sql: String) -> CheckedFragment {{\n        CheckedFragment {{ sql }}\n    }}\n}}\n"
            ),
            Signal::TableAndMintCount,
        ),
        (
            "M5 — `impl From<String> for CheckedFragment`",
            format!(
                "{baseline}\nimpl From<String> for CheckedFragment {{\n    fn from(sql: String) -> Self {{\n        Self {{ sql }}\n    }}\n}}\n"
            ),
            Signal::TableAndMintCount,
        ),
        (
            // Inside an EXISTING function, deliberately: a mutation that
            // also adds a new top-level `fn` would be caught at depth 0 for
            // the wrong reason, and the point of this row is that it is not.
            "M6 — an `impl CheckedFragment` block nested inside an existing function body",
            baseline.replacen(
                "pub fn line_filter(v: &str) -> CheckedFragment {\n    CheckedFragment { sql: v.to_string() }\n}",
                "pub fn line_filter(v: &str) -> CheckedFragment {\n    impl CheckedFragment {\n        pub fn forge(sql: String) -> Self {\n            Self { sql }\n        }\n    }\n    CheckedFragment { sql: v.to_string() }\n}",
                1,
            ),
            Signal::TableAndMintCount,
        ),
        (
            "M7 — `from_unchecked_literal` added inside `impl CheckedLiteral` (AC23)",
            baseline.replacen(
                "impl CheckedLiteral {\n    pub fn as_sql(&self) -> &str {\n        &self.sql\n    }\n}",
                "impl CheckedLiteral {\n    pub fn as_sql(&self) -> &str {\n        &self.sql\n    }\n\n    pub fn from_unchecked_literal(sql: String) -> Self {\n        Self { sql }\n    }\n}",
                1,
            ),
            Signal::TableAndMintCount,
        ),
        (
            "M8 — `from_unchecked_month` added inside `impl MonthLiteral` (AC26)",
            baseline.replacen(
                "impl MonthLiteral {\n    pub fn as_sql(&self) -> &str {\n        &self.sql\n    }\n}",
                "impl MonthLiteral {\n    pub fn as_sql(&self) -> &str {\n        &self.sql\n    }\n\n    pub fn from_unchecked_month(sql: String) -> Self {\n        Self { sql }\n    }\n}",
                1,
            ),
            Signal::TableAndMintCount,
        ),
        (
            "M9 — a SIBLING macro invoked here, expanding to a mint (Residual 1, \
             DISCLOSED as not detected)",
            format!("{baseline}\nsuper::forge_mint!(CheckedFragment);\n"),
            Signal::NotDetected,
        ),
    ]
}

/// The pre-#286 census shape: top-level items only, exactly what check D's
/// scanner does for `escape.rs`. Kept HERE, in the test that replays the
/// mutations, so the "v1 would have passed" half is a committed measurement
/// rather than a claim in an issue comment.
fn top_level_only(entries: &[SkeletonEntry]) -> Vec<String> {
    entries
        .iter()
        .filter(|e| e.path.is_empty() && e.kind != "attr" && e.kind != "field")
        .map(|e| e.own.clone())
        .collect()
}

/// **[[validate-the-finder]]**: replay the finder against sources where the
/// defect still exists, in CI, forever. A census whose blind spots were
/// measured once, in scratch, decays the moment someone edits it.
///
/// Deleting the impl-descent from [`predicate_skeleton`] makes M1, M2, M3,
/// M6, M7 and M8 equal their baseline and this test fails.
#[test]
fn check_h_self_test_detects_every_known_bypass_shape() {
    let base = predicate_skeleton("fixture", FIXTURE_BASELINE);
    let base_table = skeleton_lines(&base);
    let base_mints = mint_count(&base);
    assert_eq!(
        base_mints, 3,
        "the fixture baseline has three mints (literal, month_literal, line_filter)"
    );
    let base_top = top_level_only(&base);

    let mut top_level_missed = 0usize;
    for (name, src, signal) in bypass_fixtures() {
        let got = predicate_skeleton("fixture", &src);
        let table = skeleton_lines(&got);
        let mints = mint_count(&got);
        match signal {
            Signal::Table => {
                assert_ne!(table, base_table, "{name}: the TABLE must reject it");
                assert_eq!(
                    mints, base_mints,
                    "{name}: the mint count is not the signal"
                );
            }
            Signal::TableAndMintCount => {
                assert_ne!(table, base_table, "{name}: the TABLE must reject it");
                assert_eq!(
                    mints,
                    base_mints + 1,
                    "{name}: the MINT COUNT must reject it too"
                );
            }
            Signal::NotDetected => {
                // Residual 1, and it is pinned rather than tolerated: the
                // scanner reads the invocation line, never the expansion.
                // The invocation itself IS a new line, so the table sees a
                // change only if the line parses as an item — it does not.
                assert_eq!(
                    table, base_table,
                    "{name}: this residual is DISCLOSED as undetected. If the census has \
                     grown to catch it, that is good news — update the fixture's expected \
                     signal and the residual note in `predicate.rs`'s module doc and check \
                     H's doc, so the claim and its limit stay in step."
                );
                assert_eq!(
                    mints, base_mints,
                    "{name}: the mint count cannot see it either"
                );
            }
        }
        // The pre-#286 half: how many of these a depth-0 census misses.
        if top_level_only(&got) == base_top {
            top_level_missed += 1;
        }
    }

    // Committed measurement, not prose: a top-level-only census misses M1,
    // M2, M3, M6, M7 and M8 — plus M9, which nothing here catches — and
    // sees only M4 (a new top-level `mod`) and M5 (a new top-level `impl`).
    assert_eq!(
        top_level_missed, 7,
        "a depth-0 census misses seven of the nine shapes; the skeleton census misses only \
         the disclosed sibling-macro residual"
    );
}

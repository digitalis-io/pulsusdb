//! Issue #989 step 6.4a: the contract check. Each statement is walked when
//! `render` builds it, and marked checked when every rule passes; nothing of
//! a phase is sent until every statement of it is marked (design part 7 §1).
//! Tests commit: stubs.

use pulsus_model::Tenant;

use super::super::compiled::CompiledQuery;
use super::Statement;
use crate::logql::error::ReadError;

/// The rule a breach breaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rule {
    /// Every alternative of every metrics read names the request tenant.
    Tenancy,
    /// The send contract: a statement sent as it was built and checked.
    Send,
}

/// A breach: its rule, the byte offset in the statement, and what broke.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Breach {
    pub rule: Rule,
    pub at: usize,
    pub detail: &'static str,
}

impl std::fmt::Display for Breach {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?} at byte {}: {}", self.rule, self.at, self.detail)
    }
}

/// An unmarked statement at a phase point or a send entry.
pub(crate) const UNCHECKED: Breach = Breach {
    rule: Rule::Send,
    at: 0,
    detail: "a statement not checked when built",
};

/// The tables a read may name. A stub on the tests commit.
pub(in crate::metrics) struct ContractTables<'a> {
    _cq: std::marker::PhantomData<&'a ()>,
}

impl<'a> ContractTables<'a> {
    pub(in crate::metrics) fn of(_cq: &'a CompiledQuery<'_>) -> Self {
        ContractTables {
            _cq: std::marker::PhantomData,
        }
    }
}

/// The structural walker. A stub on the tests commit.
pub(in crate::metrics) fn walk(
    _sql: &str,
    _tables: &ContractTables<'_>,
    _tenant: &Tenant,
) -> Result<(), Breach> {
    Ok(())
}

/// Walks `stmt` and marks it checked when every rule passes. A stub on the
/// tests commit: nothing is marked.
pub(in crate::metrics) fn at_build(_stmt: &mut Statement, _cq: &CompiledQuery<'_>) {}

/// Before a phase is sent. A stub on the tests commit.
pub(in crate::metrics) fn phase<'s>(
    _stmts: impl IntoIterator<Item = &'s Statement>,
    _cq: &CompiledQuery<'_>,
) -> Result<(), ReadError> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use pulsus_model::Tenant;

    use super::*;
    use crate::metrics::compiled::tests::{TEST_GRID, compiled_for};
    use crate::metrics::matcher::{DataWindow, LabelMatcher, MatchOp};
    use crate::metrics::render::series_where::SeriesTables;

    const C1: &str = include_str!("../../../tests/golden/promql_compiler/c1.txt");

    fn t2() -> Tenant {
        let header = http::HeaderValue::from_str("t2").expect("a header");
        Tenant::from_header(Some(&header), false).expect("a tenant")
    }

    /// C1 case `id`'s `i`-th statement in tenant `t2`.
    fn c1(id: &str, i: usize) -> String {
        let head = format!("=== case {id} tenant 't2':");
        let at = C1.find(&head).unwrap_or_else(|| panic!("no {head}"));
        let rest = &C1[at..];
        let rest = &rest[rest.find("-- statements ").expect("its statements")..];
        let rest = &rest[rest.find('\n').expect("a line") + 1..];
        rest.split("\n-- end\n")
            .nth(i)
            .expect("the statement")
            .to_string()
    }

    fn m(key: &str, op: MatchOp, value: &str) -> LabelMatcher {
        LabelMatcher {
            key: key.to_string(),
            op,
            value: value.to_string(),
        }
    }

    fn window() -> DataWindow {
        DataWindow {
            start_ms: 1_764_900_000_000,
            end_ms: 1_765_000_000_000,
        }
    }

    /// `{job="api",status=~"5.."}`'s index lookup, its arms joined by
    /// `INTERSECT`, in tenant `t2`.
    fn index_lookup(t: &Tenant) -> String {
        crate::metrics::render::series::nameless_ids_query(
            t,
            SeriesTables {
                series: "metric_series",
                labels: "metric_labels",
                label_index: Some("metric_label_index"),
                label_values: Some("metric_label_values"),
            },
            &[
                m("job", MatchOp::Eq, "api"),
                m("status", MatchOp::Re, "5.."),
            ],
            window(),
        )
    }

    /// `text` with its first `from` replaced by `to`.
    fn first(text: &str, from: &str, to: &str) -> String {
        assert!(text.contains(from), "no `{from}` in:\n{text}");
        text.replacen(from, to, 1)
    }

    /// **T64-1** (issue #989 step 6.4a): the tenancy rule on the walk. Each
    /// altered C1 `t2` statement is refused as `Tenancy` at the offending
    /// read's `FROM`, or at the table a `JOIN` or a non-`FROM` place names;
    /// each valid statement passes.
    #[test]
    fn t64_1_every_read_names_the_tenant() {
        let t = t2();
        let cq = compiled_for(&TEST_GRID, &t);
        let tables = ContractTables::of(&cq);
        let (s1, s3, s12, s13, s15, s16) = (
            c1("1", 0),
            c1("3", 0),
            c1("12", 0),
            c1("13", 0),
            c1("15", 0),
            c1("16", 0),
        );
        // Case 16's level filter, its list replaced by case 15's lookup.
        let look = regex::Regex::new(r"(?s)fingerprint GLOBAL IN \(\n.*?\n\)")
            .expect("a pattern")
            .find(&s15)
            .expect("case 15's lookup")
            .as_str()
            .to_string();
        let lvl = regex::Regex::new(
            r"(FROM metric_samples_720s\n\s+WHERE kind = 0 AND org_id = 't2' AND t_end > \d+ AND t_end <= \d+ AND )(fingerprint IN \([^)]*\))",
        )
        .expect("a pattern")
        .captures(&s16)
        .expect("case 16's level filter")
        .get(2)
        .expect("its list")
        .range();
        let looked = format!("{}{}{}", &s16[..lvl.start], look, &s16[lvl.end..]);
        let api = index_lookup(&t);
        assert!(api.contains("INTERSECT"), "the index lookup:\n{api}");
        let arm = " WHERE org_id = 't2' AND key = 'job' AND value = 'api'";
        let arm_from = |s: &str| {
            s[..s.find(arm).expect("the first arm")]
                .rfind("FROM ")
                .expect("its FROM")
        };
        let guard = crate::metrics::render::labelled(
            &cq,
            "metric_samples",
            "metric_hist_samples",
            &index_lookup(&t),
            "SELECT 1",
            "''",
            Some(300),
            1_764_999_700_000,
            1_765_000_000_000,
        )
        .into_sql();
        let after = guard.find(")) <= 300").expect("the guard's comparison") + ")) <= 300".len();
        let unguarded = format!(
            "{}\n  OR unix_milli > 1764999700000 AND unix_milli <= 1765000000000 AND fingerprint IN ('9100000'){}",
            &guard[..after],
            &guard[after..]
        );
        let split = crate::metrics::render::split_lookup(
            &cq,
            "metric_series",
            "metric_labels",
            "m_total",
            window(),
            &[m("job", MatchOp::Eq, "a FROM metric_samples WHERE b")],
            256,
        )
        .into_sql();
        // (name, statement, the expected breach's offset; `None` passes)
        let at = |s: &str, anchor: &str| s.find(anchor).unwrap_or_else(|| panic!("no `{anchor}`"));
        let swapped = first(&s1, "WHERE org_id = 't2'", "WHERE org_id = 't9'");
        let removed = first(
            &s1,
            "WHERE org_id = 't2' AND unix_milli",
            "WHERE unix_milli",
        );
        let lvl12 = first(
            &s12,
            "WHERE kind = 0 AND org_id = 't2' AND ",
            "WHERE kind = 0 AND ",
        );
        let m9 = first(
            &s13,
            "kind = 1 AND org_id = '' AND",
            "kind = 1 AND org_id = 't9' AND",
        );
        let partial = first(
            &s13,
            "kind = 1 AND org_id = '' AND fingerprint = 0 AND",
            "kind = 1 AND org_id = '' AND",
        );
        let m_gone = first(&s13, "kind = 1 AND org_id = '' AND ", "kind = 1 AND ");
        let count = first(
            &s3,
            "WHERE org_id = 't2' AND ((",
            "WHERE ((org_id = 't2' AND ",
        );
        let looked_gone = first(&looked, "kind = 1 AND org_id = '' AND ", "kind = 1 AND ");
        let api_gone = first(&api, arm, "");
        let except = first(&api.replace("INTERSECT", "EXCEPT"), arm, "");
        let joined = first(
            &s1,
            "FROM metric_hist_samples AS hs",
            "FROM (SELECT 1) AS z INNER JOIN metric_hist_samples AS hs ON 1",
        );
        let joined12 = first(
            &s12,
            "FROM metric_samples_720s",
            "FROM (SELECT 1) AS z INNER JOIN metric_samples_720s ON 1",
        );
        let comma = first(
            &s1,
            "FROM metric_samples\n",
            "FROM (SELECT 1) AS z, metric_samples\n",
        );
        let cases: Vec<(&str, &str, Option<usize>)> = vec![
            (
                "case 1, a literal swapped to 't9'",
                &swapped,
                Some(at(&swapped, "FROM metric_samples\nWHERE org_id = 't9'")),
            ),
            (
                "case 1, a tenant predicate removed",
                &removed,
                Some(at(&removed, "FROM metric_samples\nWHERE unix_milli")),
            ),
            (
                "case 12's level read without its tenant",
                &lvl12,
                Some(at(&lvl12, "FROM metric_samples_720s")),
            ),
            (
                "case 13's marker given 't9'",
                &m9,
                Some(at(&m9, "FROM metric_samples_720s")),
            ),
            (
                "a partial marker",
                &partial,
                Some(at(&partial, "FROM metric_samples_720s")),
            ),
            (
                "case 13's marker without its org_id",
                &m_gone,
                Some(at(&m_gone, "FROM metric_samples_720s")),
            ),
            (
                "case 3's count with its tenant in one alternative",
                &count,
                Some(at(&count, "FROM metric_hist_samples WHERE ((org_id")),
            ),
            (
                "case 16 with case 15's lookup, its marker's tenant deleted",
                &looked_gone,
                Some(at(&looked_gone, "FROM metric_samples_720s")),
            ),
            (
                "the index lookup, its first arm's WHERE deleted",
                &api_gone,
                Some(arm_from(&api)),
            ),
            (
                "the same with EXCEPT",
                &except,
                Some(arm_from(&api.replace("INTERSECT", "EXCEPT"))),
            ),
            (
                "case 1's histogram read behind INNER JOIN",
                &joined,
                Some(at(&joined, "metric_hist_samples AS hs ON 1")),
            ),
            (
                "case 12's level read behind INNER JOIN",
                &joined12,
                Some(at(&joined12, "metric_samples_720s ON 1")),
            ),
            (
                "case 1's float read in a comma list",
                &comma,
                Some(at(&comma, "metric_samples\nWHERE")),
            ),
            (
                "the guard's read, an untenanted alternative after the comparison",
                &unguarded,
                Some(at(&unguarded, "FROM metric_samples\nWHERE")),
            ),
            ("case 16 with case 15's lookup", &looked, None),
            ("the index lookup", &api, None),
            ("the guard's read", &guard, None),
            (
                "the split lookup whose label value holds a FROM",
                &split,
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (name, sql, want) in cases {
            let got = walk(sql, &tables, &t);
            let want = want.map(|at| Breach {
                rule: Rule::Tenancy,
                at,
                detail: "",
            });
            let same = match (&got, &want) {
                (Ok(()), None) => true,
                (Err(g), Some(w)) => g.rule == w.rule && g.at == w.at,
                _ => false,
            };
            if !same {
                failures.push(format!(
                    "{name}: {got:?}, want {:?}",
                    want.map(|w| (w.rule, w.at))
                ));
            }
        }
        assert!(failures.is_empty(), "T64-1:\n{}", failures.join("\n"));
    }

    /// **T64-12**: a phase refuses an unmarked statement as `UNCHECKED`,
    /// even when its walk passes; marked statements pass.
    #[test]
    fn t64_12_a_phase_refuses_an_unmarked_statement() {
        use crate::metrics::exec::ReadShape;
        use crate::metrics::render::names::{Form, LabelSource};
        let t = t2();
        let cq = compiled_for(&TEST_GRID, &t);
        let lits = [pulsus_model::Fingerprint::from_raw(1).sql_literal()];
        let paired = || {
            crate::metrics::render::paired(
                &cq,
                "metric_samples",
                "metric_hist_samples",
                &lits,
                0,
                100,
            )
        };
        let unmarked = Statement::unchecked_for_test(
            &c1("1", 0),
            ReadShape::Samples,
            None,
            crate::metrics::render::Forms::One(Form::Inline),
            LabelSource::List,
        );
        let got = phase([&paired(), &unmarked], &cq);
        assert!(
            matches!(got, Err(ReadError::Contract(b)) if b == UNCHECKED),
            "an unmarked statement: {got:?}"
        );
        let got = phase([&paired(), &paired()], &cq);
        assert!(got.is_ok(), "two marked statements: {got:?}");
    }
}

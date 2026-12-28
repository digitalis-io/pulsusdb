//! Issue #989 step 6.4a: the contract check. Each statement is walked when
//! `render` builds it, and marked checked when every rule passes; nothing of
//! a phase is sent until every statement of it is marked (design part 7 §1).
//!
//! The walk reads the text with quoted literals skipped in place, so a
//! keyword or bracket inside `'…'` is not a token, and allocates nothing.
//! A read is `FROM <identifier> [AS <alias>]` not followed by `(`; its
//! `WHERE` is parsed as `expr := conj (OR conj)*`, `conj := atom (AND
//! atom)*`, `atom := ( expr ) | predicate`, and each predicate is
//! classified by [`tenancy::atom`].

use pulsus_model::Tenant;

use super::super::compiled::CompiledQuery;
use super::Statement;
use super::tenancy::{self, MARKER_CONJUNCTS, SHARED_TENANT_MARKER, TenantAtom};
use crate::logql::error::ReadError;

/// The rule a breach breaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rule {
    /// Every alternative of every read names the request tenant.
    Tenancy,
    /// The send contract: a statement sent as it was built and checked.
    Send,
    /// Issue #989 step 6.4b: every alternative of every sample, histogram
    /// and level read carries a lower and an upper time bound.
    Window,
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

/// The tables a read may name: the config's samples, histogram samples,
/// series, labels, label index and label values tables, as the config
/// spells them. Any other `FROM` identifier is a level read. Built on the
/// stack; allocates nothing.
pub(in crate::metrics) struct ContractTables<'a> {
    names: [&'a str; 6],
    /// P3b: the external tables the statement is sent with, by its facts.
    external: [Option<&'static str>; 2],
}

impl<'a> ContractTables<'a> {
    pub(in crate::metrics) fn of(cq: &'a CompiledQuery<'_>) -> Self {
        let config = cq.config();
        ContractTables {
            names: [
                &config.samples_table,
                &config.hist_samples_table,
                &config.series_table,
                &config.labels_table,
                &config.label_index_table,
                &config.label_values_table,
            ],
            external: [None, None],
        }
    }

    /// P3b: [`ContractTables::of`] with the external tables `stmt`'s facts
    /// say it is sent with: a read of one carries no stored data, so it
    /// needs no tenant and no window.
    pub(in crate::metrics) fn for_statement(cq: &'a CompiledQuery<'_>, stmt: &Statement) -> Self {
        ContractTables {
            external: stmt.external_names(),
            ..ContractTables::of(cq)
        }
    }

    /// Whether `name` is one of the config's tables.
    fn holds(&self, name: &str) -> bool {
        self.names.contains(&name)
    }

    /// Issue #989 step 6.4b: what `table` holds, the one classification:
    /// the config's samples and histogram samples are raw, its other tables
    /// carry no window, and any table it does not name is a level.
    pub(in crate::metrics) fn kind(&self, table: &str) -> TableKind {
        let [samples, hist, ..] = self.names;
        if table == samples || table == hist {
            TableKind::Raw
        } else if self.external.contains(&Some(table)) {
            TableKind::External
        } else if self.holds(table) {
            TableKind::Other
        } else {
            TableKind::Level
        }
    }
}

/// Issue #989 step 6.4b: a read's table, as the window rule sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::metrics) enum TableKind {
    /// The config's samples and histogram samples tables.
    Raw,
    /// Any table the config does not name: a level.
    Level,
    /// The config's series, labels, label index and label values tables.
    Other,
    /// P3b: an external table sent with the statement.
    External,
}

/// Every clause that can follow `WHERE` in a `SELECT`, and every set
/// operator: a `WHERE`'s search and its parse stop at the first of these
/// at the read's depth.
const BOUNDARIES: [&str; 16] = [
    "GROUP BY",
    "WITH TOTALS",
    "WITH ROLLUP",
    "WITH CUBE",
    "HAVING",
    "WINDOW",
    "QUALIFY",
    "ORDER BY",
    "LIMIT",
    "OFFSET",
    "SETTINGS",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "INTO OUTFILE",
    "FORMAT",
];

const NO_WHERE: &str = "a read without a WHERE";
const UNCONSTRAINED: &str = "a read without the request tenant in every alternative";
const OTHER_TENANT: &str = "another tenant's literal";
const UNBOUNDED: &str = "a read without its window in every alternative";
const PARTIAL_MARKER: &str = "the shared tenant outside the whole shared marker";
const OUTSIDE_FROM: &str = "a metrics table named outside FROM";
const AFTER_JOIN: &str = "a table read after JOIN";

/// The statement text as bytes, read with quoted literals skipped.
struct Text<'s> {
    bytes: &'s [u8],
}

fn ident(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte >= 0x80
}

fn space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\n' | b'\t' | b'\r')
}

impl<'s> Text<'s> {
    fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Past the quoted literal that opens at `i`.
    fn skip_quote(&self, mut i: usize) -> usize {
        i += 1;
        while i < self.len() {
            match self.bytes[i] {
                b'\\' => i += 2,
                b'\'' => return i + 1,
                _ => i += 1,
            }
        }
        self.len()
    }

    /// Past the bracket that closes the one at `i`.
    fn skip_paren(&self, mut i: usize) -> usize {
        let mut depth = 0usize;
        while i < self.len() {
            match self.bytes[i] {
                b'\'' => {
                    i = self.skip_quote(i);
                    continue;
                }
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        return i + 1;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        self.len()
    }

    fn ws(&self, mut i: usize) -> usize {
        while i < self.len() && space(self.bytes[i]) {
            i += 1;
        }
        i
    }

    /// Whether the word `wanted` stands at `i`.
    fn word(&self, i: usize, wanted: &str) -> bool {
        let end = i + wanted.len();
        self.bytes[i.min(self.len())..].starts_with(wanted.as_bytes())
            && (i == 0 || !ident(self.bytes[i - 1]))
            && (end >= self.len() || !ident(self.bytes[end]))
    }

    /// Whether a boundary clause starts at `i`.
    fn boundary(&self, i: usize) -> bool {
        BOUNDARIES.iter().any(|k| {
            let first = k.split(' ').next().unwrap_or(k);
            self.bytes[i..].starts_with(k.as_bytes()) && self.word(i, first)
        })
    }

    /// The end of the identifier (`[A-Za-z0-9_.]`) that starts at `i`.
    fn ident_end(&self, mut i: usize) -> usize {
        while i < self.len() && (ident(self.bytes[i]) || self.bytes[i] == b'.') {
            i += 1;
        }
        i
    }

    /// Whether an identifier starts at `i`: a letter or `_`.
    fn ident_start(&self, i: usize) -> bool {
        i < self.len() && (self.bytes[i].is_ascii_alphabetic() || self.bytes[i] == b'_')
    }

    /// Whether `(` follows `i`, after any whitespace.
    fn called(&self, i: usize) -> bool {
        let j = self.ws(i);
        j < self.len() && self.bytes[j] == b'('
    }

    fn str(&self, from: usize, to: usize) -> &'s str {
        // Every cut falls on an ASCII byte, so on a character boundary.
        std::str::from_utf8(&self.bytes[from..to]).unwrap_or("")
    }
}

/// Rule state for one conjunction, filled by its atoms.
struct Conj {
    tenant: bool,
    marker: [bool; MARKER_CONJUNCTS],
    /// Issue #989 step 6.4b: the window's lower and upper bounds.
    lower: bool,
    upper: bool,
}

/// One read's `WHERE`, parsed for the tenancy and window rules.
struct Read<'s, 't> {
    text: &'s Text<'s>,
    alias: Option<&'s str>,
    kind: TableKind,
    tenant: &'t Tenant,
}

/// A tenancy breach of the read being parsed; its offset is the read's
/// `FROM`.
type Parse<T> = Result<T, &'static str>;

/// A node's state: constrained to the tenant, and bounded in time.
#[derive(Clone, Copy)]
struct Holds {
    constrained: bool,
    bounded: bool,
}

impl Read<'_, '_> {
    /// `expr := conj (OR conj)*`: constrained, and bounded, when every
    /// alternative is.
    fn or(&self, i: usize) -> Parse<(usize, Holds)> {
        let (mut i, mut holds) = self.and(i)?;
        loop {
            let j = self.text.ws(i);
            if !self.text.word(j, "OR") {
                return Ok((i, holds));
            }
            let (next, conjunct) = self.and(j + 2)?;
            i = next;
            holds.constrained &= conjunct.constrained;
            holds.bounded &= conjunct.bounded;
        }
    }

    /// `conj := atom (AND atom)*`: constrained when any conjunct is the
    /// tenant's predicate or a constrained bracket, or it holds the whole
    /// shared marker; bounded when it holds a lower and an upper bound, or
    /// a bounded bracket.
    fn and(&self, i: usize) -> Parse<(usize, Holds)> {
        let mut conj = Conj {
            tenant: false,
            marker: [false; MARKER_CONJUNCTS],
            lower: false,
            upper: false,
        };
        let mut i = self.atom(i, &mut conj)?;
        loop {
            let j = self.text.ws(i);
            if !self.text.word(j, "AND") {
                break;
            }
            i = self.atom(j + 3, &mut conj)?;
        }
        let marker = conj.marker.iter().all(|&m| m);
        if conj.marker[SHARED_TENANT_MARKER] && !marker {
            return Err(PARTIAL_MARKER);
        }
        Ok((
            i,
            Holds {
                constrained: conj.tenant || marker,
                bounded: conj.lower && conj.upper,
            },
        ))
    }

    /// Whether an atom ends at `j`: at `AND`, `OR`, a closing bracket, a
    /// boundary or the end.
    fn atom_ends(&self, j: usize) -> bool {
        let text = self.text;
        let j = text.ws(j);
        j >= text.len()
            || text.bytes[j] == b')'
            || text.word(j, "AND")
            || text.word(j, "OR")
            || text.boundary(j)
    }

    /// `atom := ( expr ) | predicate`. A bracket is a nested condition only
    /// when it is the whole atom and not a sub-select; otherwise the
    /// predicate is read to its end, its own brackets taken whole.
    fn atom(&self, i: usize, conj: &mut Conj) -> Parse<usize> {
        let text = self.text;
        let mut i = text.ws(i);
        if i < text.len()
            && text.bytes[i] == b'('
            && !text.word(text.ws(i + 1), "SELECT")
            && self.atom_ends(text.skip_paren(i))
        {
            let (j, holds) = self.or(i + 1)?;
            let mut j = text.ws(j);
            if j < text.len() && text.bytes[j] == b')' {
                j += 1;
            }
            conj.tenant |= holds.constrained;
            conj.lower |= holds.bounded;
            conj.upper |= holds.bounded;
            return Ok(j);
        }
        let start = i;
        while i < text.len() {
            match text.bytes[i] {
                b'(' => {
                    i = text.skip_paren(i);
                    continue;
                }
                b'\'' => {
                    i = text.skip_quote(i);
                    continue;
                }
                b')' => break,
                _ if text.word(i, "AND") || text.word(i, "OR") || text.boundary(i) => break,
                _ => i += 1,
            }
        }
        let pred = text
            .str(start, i)
            .trim_matches(|c: char| c.is_ascii_whitespace());
        match tenancy::atom(pred, self.alias, self.tenant) {
            TenantAtom::Tenant => conj.tenant = true,
            TenantAtom::Marker(m) => conj.marker[m] = true,
            TenantAtom::OtherTenant => return Err(OTHER_TENANT),
            TenantAtom::None => {}
        }
        self.bound(pred, conj);
        Ok(i)
    }

    /// The window bound `pred` is, if one: on a raw read, the read's own
    /// `unix_milli > _` or `unix_milli <= _`; on a level read, `t_end > _`,
    /// or `t_end <= _` (the data branch) or `t_last < _` (the marker
    /// branch). Presence only: the value is not read.
    fn bound(&self, pred: &str, conj: &mut Conj) {
        let (lower, uppers): (&str, &[&str]) = match self.kind {
            TableKind::Raw => ("unix_milli > ", &["unix_milli <= "]),
            TableKind::Level => ("t_end > ", &["t_end <= ", "t_last < "]),
            TableKind::Other | TableKind::External => return,
        };
        // A raw read's bounds are on its own alias.
        let pred = match (self.kind, self.alias) {
            (TableKind::Raw, Some(alias)) => {
                match pred.strip_prefix(alias).and_then(|p| p.strip_prefix('.')) {
                    Some(p) => p,
                    None => return,
                }
            }
            _ => pred,
        };
        let is_bound = |column: &str| pred.strip_prefix(column).is_some_and(integer);
        conj.lower |= is_bound(lower);
        conj.upper |= uppers.iter().any(|&u| is_bound(u));
    }
}

/// Whether `text` is an integer, `-?[0-9]+`.
fn integer(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|c| c.is_ascii_digit())
}

/// The structural walker: every read's `WHERE` constrained to the request
/// tenant in every alternative, and every raw and level read's bounded in
/// time (step 6.4b); no config table named but directly after `FROM`; no
/// table read after `JOIN`. The first breach in text order.
/// Allocates nothing.
pub(in crate::metrics) fn walk(
    sql: &str,
    tables: &ContractTables<'_>,
    tenant: &Tenant,
) -> Result<(), Breach> {
    let text = Text {
        bytes: sql.as_bytes(),
    };
    let tenancy = |at, detail| Breach {
        rule: Rule::Tenancy,
        at,
        detail,
    };
    let mut i = 0;
    while i < text.len() {
        let byte = text.bytes[i];
        if byte == b'\'' {
            i = text.skip_quote(i);
            continue;
        }
        if !ident(byte) || (i > 0 && (ident(text.bytes[i - 1]) || text.bytes[i - 1] == b'.')) {
            i += 1;
            continue;
        }
        let end = text.ident_end(i);
        let token = text.str(i, end);
        let name = token.rsplit('.').next().unwrap_or(token);
        if tables.holds(name) && !after_from(&text, i) {
            return Err(tenancy(i, OUTSIDE_FROM));
        }
        if token == "JOIN" {
            let j = text.ws(end);
            if j > end && text.ident_start(j) && !text.called(text.ident_end(j)) {
                return Err(tenancy(j, AFTER_JOIN));
            }
        }
        if token == "FROM" {
            read(&text, end, tables, tenant).map_err(|(rule, detail)| Breach {
                rule,
                at: i,
                detail,
            })?;
        }
        i = end;
    }
    Ok(())
}

/// Whether `FROM` and whitespace stand just before `i`.
fn after_from(text: &Text<'_>, i: usize) -> bool {
    let mut j = i;
    while j > 0 && space(text.bytes[j - 1]) {
        j -= 1;
    }
    j < i && j >= 4 && text.word(j - 4, "FROM")
}

/// The read whose `FROM` ends at `end`, if one: its `WHERE` constrained
/// to the tenant and, on a raw or level read, bounded in time.
fn read(
    text: &Text<'_>,
    end: usize,
    tables: &ContractTables<'_>,
    tenant: &Tenant,
) -> Result<(), (Rule, &'static str)> {
    let tenancy = |detail| (Rule::Tenancy, detail);
    let j = text.ws(end);
    if j == end || !text.ident_start(j) {
        return Ok(());
    }
    let mut name_end = text.ident_end(j);
    let name = text.str(j, name_end);
    let kind = tables.kind(name.rsplit('.').next().unwrap_or(name));
    let mut alias = None;
    let alias_from = text.ws(name_end);
    if alias_from > name_end && text.word(alias_from, "AS") {
        let alias_start = text.ws(alias_from + 2);
        if alias_start > alias_from + 2 && text.ident_start(alias_start) {
            let alias_end = text.ident_end(alias_start);
            alias = Some(text.str(alias_start, alias_end));
            name_end = alias_end;
        }
    }
    if text.called(name_end) || kind == TableKind::External {
        // A table function, or a table sent with the request: not a read
        // of stored data.
        return Ok(());
    }
    // Its WHERE: the next at the read's depth, before a boundary or the
    // bracket that closes that depth.
    let mut i = name_end;
    let condition = loop {
        if i >= text.len() {
            return Err(tenancy(NO_WHERE));
        }
        match text.bytes[i] {
            b'(' => {
                i = text.skip_paren(i);
                continue;
            }
            b'\'' => {
                i = text.skip_quote(i);
                continue;
            }
            b')' => return Err(tenancy(NO_WHERE)),
            _ if text.boundary(i) => return Err(tenancy(NO_WHERE)),
            _ if text.word(i, "WHERE") => break i + 5,
            _ => i += 1,
        }
    };
    let (_, holds) = Read {
        text,
        alias,
        kind,
        tenant,
    }
    .or(condition)
    .map_err(tenancy)?;
    if !holds.constrained {
        Err(tenancy(UNCONSTRAINED))
    } else if kind != TableKind::Other && !holds.bounded {
        Err((Rule::Window, UNBOUNDED))
    } else {
        Ok(())
    }
}

/// Walks `stmt` and marks it checked when every rule passes; a breaching
/// statement is left unmarked.
pub(in crate::metrics) fn at_build(stmt: &mut Statement, cq: &CompiledQuery<'_>) {
    if walk(
        stmt.sql(),
        &ContractTables::for_statement(cq, stmt),
        cq.tenant(),
    )
    .is_ok()
    {
        stmt.mark_checked();
    }
}

/// Before a phase is sent: the first unmarked statement is refused with
/// the breach its walk finds, else [`UNCHECKED`].
pub(in crate::metrics) fn phase<'s>(
    stmts: impl IntoIterator<Item = &'s Statement>,
    cq: &CompiledQuery<'_>,
) -> Result<(), ReadError> {
    for stmt in stmts {
        if !stmt.checked() {
            let breach = walk(
                stmt.sql(),
                &ContractTables::for_statement(cq, stmt),
                cq.tenant(),
            )
            .err()
            .unwrap_or(UNCHECKED);
            return Err(ReadError::Contract(breach));
        }
    }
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

    fn matching(key: &str, op: MatchOp, value: &str) -> LabelMatcher {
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
    fn index_lookup(tenant: &Tenant) -> String {
        crate::metrics::render::series::nameless_ids_query(
            tenant,
            SeriesTables {
                series: "metric_series",
                labels: "metric_labels",
                label_index: Some("metric_label_index"),
                label_values: Some("metric_label_values"),
            },
            &[
                matching("job", MatchOp::Eq, "api"),
                matching("status", MatchOp::Re, "5.."),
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
        let tenant = t2();
        let cq = compiled_for(&TEST_GRID, &tenant);
        // The table an aggregate over a range function is sent beside.
        let tables = ContractTables {
            external: [Some("ids_lhs"), None],
            ..ContractTables::of(&cq)
        };
        let (s1, s3, s12, s13, s16) = (
            c1("1", 0),
            c1("3", 0),
            c1("12", 0),
            c1("13", 0),
            c1("16", 0),
        );
        // Case 16's level filter, its list replaced by case 13's lookup.
        let look = regex::Regex::new(r"(?s)fingerprint GLOBAL IN \(\n.*?\n\)")
            .expect("a pattern")
            .find(&s13)
            .expect("case 13's lookup")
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
        let api = index_lookup(&tenant);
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
            &index_lookup(&tenant),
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
            &[matching(
                "job",
                MatchOp::Eq,
                "a FROM metric_samples WHERE b",
            )],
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
                "case 16 with case 13's lookup, its marker's tenant deleted",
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
            ("case 16 with case 13's lookup", &looked, None),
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
            let got = walk(sql, &tables, &tenant);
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
        let tenant = t2();
        let cq = compiled_for(&TEST_GRID, &tenant);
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

    /// **T64b-1** (issue #989 step 6.4b): the window rule on the walk. Each
    /// altered C1 `t2` statement whose read lost a bound is refused as
    /// `Window` at that read's `FROM`; the two-window merged read intact
    /// passes; join_aggregate_statements.txt:197's section reports no
    /// `Window` breach as written and passes with the tenant supplied on
    /// its hand-written lookups.
    #[test]
    fn t64b_1_every_read_carries_its_window() {
        let tenant = t2();
        let cq = compiled_for(&TEST_GRID, &tenant);
        // The table an aggregate over a range function is sent beside.
        let tables = ContractTables {
            external: [Some("ids_lhs"), None],
            ..ContractTables::of(&cq)
        };
        let (s1, s3, s11, s12, s13) = (
            c1("1", 0),
            c1("3", 0),
            c1("11", 0),
            c1("12", 0),
            c1("13", 0),
        );
        // The offset of the `FROM` that `anchor` starts at.
        let at = |s: &str, anchor: &str| s.find(anchor).unwrap_or_else(|| panic!("no `{anchor}`"));
        let w3 = "unix_milli > 1764992500000 AND unix_milli <= 1765000000000";
        let moved = first(
            &first(
                &s3,
                &format!(" AND {w3}) OR ("),
                &format!(" AND {w3} AND {w3}) OR ("),
            ),
            &format!(" AND {w3}))), 0)"),
            "))), 0)",
        );
        let sentinel = s11
            .find("toFloat64((SELECT count() ")
            .expect("case 11's sentinel");
        let side = format!(
            "{}{}",
            &s11[..sentinel],
            first(
                &s11[sentinel..],
                "unix_milli > 1764991860000 AND unix_milli <= 1765000000000 AND ",
                ""
            )
        );
        let guard = crate::metrics::render::labelled(
            &cq,
            "metric_samples",
            "metric_hist_samples",
            &index_lookup(&tenant),
            "SELECT 1",
            "''",
            Some(300),
            1_764_999_700_000,
            1_765_000_000_000,
        )
        .into_sql();
        let after = guard.find(")) <= 300").expect("the guard's comparison") + ")) <= 300".len();
        let unbounded = format!(
            "{}\n  OR org_id = 't2' AND fingerprint IN ('9100000'){}",
            &guard[..after],
            &guard[after..]
        );
        let lits =
            [1u128, 2].map(|v| pulsus_model::Fingerprint::from_raw(9_100_000 + v).sql_literal());
        let merged = crate::metrics::render::paired_merged(
            &cq,
            "metric_samples",
            "metric_hist_samples",
            &[
                crate::metrics::render::sample::PairedPart {
                    fps: &lits[..1],
                    lower_excl_ms: 1_764_999_700_000,
                    upper_incl_ms: 1_765_000_000_000,
                },
                crate::metrics::render::sample::PairedPart {
                    fps: &lits[1..],
                    lower_excl_ms: 1_764_996_100_000,
                    upper_incl_ms: 1_764_996_400_000,
                },
            ],
        )
        .into_sql();
        let second = first(
            &merged,
            "unix_milli > 1764996100000 AND unix_milli <= 1764996400000 AND ",
            "",
        );
        let read = |s: String, anchor: &str| {
            let at = at(&s, anchor);
            (s, Some(at))
        };
        let side_at = sentinel + side[sentinel..].find("FROM ").expect("its FROM");
        let cases: Vec<(&str, (String, Option<usize>))> = vec![
            (
                "case 1 without its unix_milli > _",
                read(
                    first(&s1, "unix_milli > 1764999700000 AND ", ""),
                    "FROM metric_samples\nWHERE",
                ),
            ),
            (
                "case 1 without its hs.unix_milli <= _",
                read(
                    first(&s1, " AND hs.unix_milli <= 1765000000000", ""),
                    "FROM metric_hist_samples AS hs",
                ),
            ),
            (
                "case 12's level read without t_end > _",
                read(
                    first(&s12, "t_end > 1764826260000 AND ", ""),
                    "FROM metric_samples_720s",
                ),
            ),
            (
                "case 13's data branch without t_end <= _",
                read(
                    first(&s13, "t_end <= 1765000000000 AND ", ""),
                    "FROM metric_samples_720s",
                ),
            ),
            (
                "case 13's marker branch without t_last < _",
                read(
                    first(&s13, "t_last < 1765000000000 AND ", ""),
                    "FROM metric_samples_720s",
                ),
            ),
            (
                "case 3's count, one alternative's window removed",
                read(
                    first(&s3, &format!(" AND {w3})"), ")"),
                    "FROM metric_hist_samples WHERE org_id = 't2' AND ((",
                ),
            ),
            (
                "case 3's count, its second window moved into the first alternative",
                read(moved, "FROM metric_hist_samples WHERE org_id = 't2' AND (("),
            ),
            (
                "case 13's marker branch without t_end > A AND t_last < B",
                read(
                    first(
                        &s13,
                        "t_end > 1764739140000 AND t_last < 1765000000000 AND ",
                        "",
                    ),
                    "FROM metric_samples_720s",
                ),
            ),
            (
                "case 11's sentinel, one side's window removed",
                (side, Some(side_at)),
            ),
            (
                "the guard's read, a same-tenant alternative without a window after the comparison",
                read(unbounded, "FROM metric_samples\nWHERE"),
            ),
            (
                "a two-window merged read, its second window removed",
                read(second, "FROM metric_samples\nWHERE"),
            ),
            ("a two-window merged read", (merged, None)),
        ];
        let mut failures = Vec::new();
        for (name, (sql, want)) in &cases {
            let got = walk(sql, &tables, &tenant);
            let same = match (&got, want) {
                (Ok(()), None) => true,
                (Err(b), Some(w)) => b.rule == Rule::Window && b.at == *w,
                _ => false,
            };
            if !same {
                failures.push(format!("{name}: {got:?}, want {want:?}"));
            }
        }
        // join_aggregate_statements.txt:197's section, tenant '': its
        // hand-written lookups carry no tenant, so the walk may refuse it
        // for tenancy, never for a window; with the tenant supplied where
        // production writes it, it passes.
        let golden = include_str!("../../../tests/golden/join_aggregate_statements.txt");
        let head = "-- golden[sum by (instance) (rate + rate)]\n";
        let from = golden.find(head).expect("the section") + head.len();
        let section = &golden[from..from + golden[from..].find("\n-- golden[").expect("its end")];
        let default = Tenant::from_header(None, false).expect("the default tenant");
        let dq = compiled_for(&TEST_GRID, &default);
        let dtables = ContractTables::of(&dq);
        let got = walk(section, &dtables, &default);
        if matches!(
            got,
            Err(Breach {
                rule: Rule::Window,
                ..
            })
        ) {
            failures.push(format!("the join section as written: {got:?}"));
        }
        let supplied = regex::Regex::new(r"FROM metric_series\nWHERE ")
            .expect("a pattern")
            .replace_all(section, "FROM metric_series\nWHERE org_id = '' AND ");
        let supplied = regex::Regex::new(r"FROM metric_series\n\)")
            .expect("a pattern")
            .replace_all(&supplied, "FROM metric_series WHERE org_id = ''\n)");
        let supplied = regex::Regex::new(r"FROM metric_labels\n(\s*)WHERE ")
            .expect("a pattern")
            .replace_all(&supplied, "FROM metric_labels\n${1}WHERE org_id = '' AND ")
            .replace(
                "WHERE org_id = '' AND org_id = '' AND ",
                "WHERE org_id = '' AND ",
            );
        let got = walk(&supplied, &dtables, &default);
        if got.is_err() {
            failures.push(format!("the join section, the tenant supplied: {got:?}"));
        }
        assert!(failures.is_empty(), "T64b-1:\n{}", failures.join("\n"));
    }
}

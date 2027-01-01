//! Issue #989 step 6.2a: the one writer of every series set a PromQL read
//! names. A renderer passes the set and its layout; it writes no `IN`
//! itself. The membership forms keep today's bytes (design part 2 §5.1).

use std::fmt;

use pulsus_model::FpLiteral;

use crate::metrics::grouped::MOST_INPUTS;
use crate::metrics::promql_compare::ARGUMENTS;

/// The statement's array of its side's IDs (issue #983): it gives the numbers
/// of the series, never their set.
pub const SERIES_IDS: &str = "series_ids";
/// The column a set is tested on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Col {
    /// `fingerprint`.
    Fp,
    /// `hs.fingerprint`, the paired read's histogram table.
    Hs,
    /// `s.fingerprint`, the mem push's samples.
    Series,
}

impl Col {
    fn name(self) -> &'static str {
        match self {
            Col::Fp => "fingerprint",
            Col::Hs => "hs.fingerprint",
            Col::Series => "s.fingerprint",
        }
    }
}

/// A series set, as a read names it.
#[derive(Debug, Clone, Copy)]
pub enum Set<'a> {
    /// A list already rendered (`FpSet`'s text), or the name of an array the
    /// statement binds (`fps`): `{col} IN ({list})`. An array is never named
    /// without the parentheses: `one_table_per_access` cannot tell a bare name
    /// from a table's, and the statement would lose the replica-lag settings.
    List(&'a str),
    /// The same, streamed through `FpSet`, never built as a string.
    Literals(&'a [FpLiteral]),
    /// An ID statement on its own lines: `{col} [GLOBAL ]IN (\n{q}\n{close})`.
    Lookup(&'a str),
    /// P3b: an external table sent beside the statement:
    /// `{col} IN (SELECT fp FROM {table})`.
    Table(TableName),
    /// Those of its series that one argument of a comparison has, told by a
    /// bit of their `side`: `{col} IN (SELECT fp FROM {table} WHERE
    /// bitTest(side, {argument}))`.
    SideOf(TableName, usize),
}

/// What keeps the series of each argument.
const OF_ARGUMENT: [&str; ARGUMENTS] = [" WHERE bitTest(side, 0))", " WHERE bitTest(side, 1))"];

/// P3b: the external tables a pushed node's listed sides are read from,
/// in written side order; a range node's one side is `Lhs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableName {
    Lhs,
    Rhs,
    /// Those after them, by their place from 0.
    Nth(u8),
    /// Of the aggregation that is an argument of a comparison (issue #873):
    /// the argument, and the side.
    OfArgument(u8, u8),
}

/// The names of a node's tables, in the written order of its sides.
const TABLES: [&str; MOST_INPUTS] = [
    "ids_lhs",
    "ids_rhs",
    "ids_third",
    "ids_fourth",
    "ids_fifth",
    "ids_sixth",
    "ids_seventh",
    "ids_eighth",
];

/// Those of each argument's.
const ARGUMENT_TABLES: [[&str; MOST_INPUTS]; ARGUMENTS] = [
    [
        "first_lhs",
        "first_rhs",
        "first_third",
        "first_fourth",
        "first_fifth",
        "first_sixth",
        "first_seventh",
        "first_eighth",
    ],
    [
        "second_lhs",
        "second_rhs",
        "second_third",
        "second_fourth",
        "second_fifth",
        "second_sixth",
        "second_seventh",
        "second_eighth",
    ],
];

/// How many tables a statement can be sent with.
pub const MOST_TABLES: usize = MOST_INPUTS * (1 + ARGUMENTS);

impl TableName {
    /// The table's name in the statement and in the request.
    pub fn as_str(self) -> &'static str {
        match self.argument() {
            None => TABLES[self.side()],
            Some(argument) => ARGUMENT_TABLES[argument][self.side()],
        }
    }

    /// The side it is of, in written order.
    pub fn side(self) -> usize {
        match self {
            TableName::Lhs => 0,
            TableName::Rhs => 1,
            TableName::Nth(side) | TableName::OfArgument(_, side) => usize::from(side),
        }
    }

    /// The argument whose aggregation it is of; `None` for the node's own.
    pub fn argument(self) -> Option<usize> {
        match self {
            TableName::Lhs | TableName::Rhs | TableName::Nth(_) => None,
            TableName::OfArgument(argument, _) => Some(usize::from(argument)),
        }
    }

    /// The table of side `side` in written order.
    pub fn of_side(side: usize) -> Self {
        match side {
            0 => TableName::Lhs,
            1 => TableName::Rhs,
            later => TableName::Nth(later as u8),
        }
    }

    /// The table of side `side` of the aggregation that is argument `argument`
    /// of a comparison.
    pub fn of_argument(argument: usize, side: usize) -> Self {
        TableName::OfArgument(argument as u8, side as u8)
    }
}

/// The tables a statement is sent with: a bit for each name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableSet(u32);

impl TableSet {
    /// How many bits it takes.
    pub const BITS: u32 = MOST_TABLES as u32;

    pub fn of(names: impl IntoIterator<Item = TableName>) -> Self {
        let bit = |name: TableName| {
            let before = name.argument().map_or(0, |argument| argument + 1);
            1 << (before * MOST_INPUTS + name.side())
        };
        TableSet(names.into_iter().map(bit).fold(0, std::ops::BitOr::bitor))
    }

    pub fn from_bits(bits: u32) -> Self {
        TableSet(bits)
    }

    pub fn bits(self) -> u32 {
        self.0
    }

    /// Its names: the node's own, then each argument's, in written order.
    pub fn names(self) -> impl Iterator<Item = TableName> {
        let there = move |at: &usize| self.0 >> at & 1 == 1;
        (0..MOST_TABLES).filter(there).map(|at| {
            let side = at % MOST_INPUTS;
            match (at / MOST_INPUTS).checked_sub(1) {
                None => TableName::of_side(side),
                Some(argument) => TableName::of_argument(argument, side),
            }
        })
    }
}

/// One membership test, `<col> [GLOBAL ]IN <set>`.
#[derive(Debug, Clone, Copy)]
pub struct Member<'a> {
    col: Col,
    set: Set<'a>,
    global: bool,
    close: &'static str,
}

/// What a membership test names its series by.
enum Body<'a> {
    Text(&'a str),
    Ids(&'a [FpLiteral]),
}

/// The membership test of `set` on `col`. Allocates nothing.
pub fn member(col: Col, set: Set<'_>) -> Member<'_> {
    Member {
        col,
        set,
        global: false,
        close: "",
    }
}

impl Member<'_> {
    /// `GLOBAL IN` for a lookup; a list names no `GLOBAL`, as today.
    pub fn global(self) -> Self {
        Member {
            global: true,
            ..self
        }
    }

    /// The indent a lookup's closing bracket sits at.
    pub fn close(self, indent: &'static str) -> Self {
        Member {
            close: indent,
            ..self
        }
    }

    /// Whether this test writes `GLOBAL`: a lookup only.
    fn is_global(&self) -> bool {
        self.global && matches!(self.set, Set::Lookup(_))
    }

    /// The text's exact length, without writing it.
    pub fn len(&self) -> usize {
        let (before, body, after) = self.pieces();
        let body = match body {
            Body::Text(t) => t.len(),
            Body::Ids(fps) => pulsus_model::FpSet(fps).rendered_len(),
        };
        let text = |t: [&str; 3]| t.iter().map(|t| t.len()).sum::<usize>();
        text(before) + body + text(after)
    }

    /// The text around the set's body, and the body: what [`Member::len`]
    /// counts and `Display` writes.
    fn pieces(&self) -> ([&'static str; 3], Body<'_>, [&'static str; 3]) {
        let op = if self.is_global() {
            " GLOBAL IN "
        } else {
            " IN "
        };
        let (open, body, after) = match self.set {
            Set::List(list) => ("(", Body::Text(list), [")", "", ""]),
            Set::Literals(fps) => ("(", Body::Ids(fps), [")", "", ""]),
            Set::Lookup(q) => ("(\n", Body::Text(q), ["\n", self.close, ")"]),
            Set::Table(t) => ("(SELECT fp FROM ", Body::Text(t.as_str()), [")", "", ""]),
            Set::SideOf(table, argument) => (
                "(SELECT fp FROM ",
                Body::Text(table.as_str()),
                [OF_ARGUMENT[argument], "", ""],
            ),
        };
        ([self.col.name(), op, open], body, after)
    }

    /// Whether the text is empty: never, for a set.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The text in one allocation of [`Member::len`].
    pub fn text(&self) -> String {
        use fmt::Write;
        let mut text = String::with_capacity(self.len());
        let _ = write!(text, "{self}");
        text
    }
}

impl fmt::Display for Member<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (before, body, after) = self.pieces();
        before.iter().try_for_each(|t| f.write_str(t))?;
        match body {
            Body::Text(t) => f.write_str(t)?,
            Body::Ids(fps) => write!(f, "{}", pulsus_model::FpSet(fps))?,
        }
        after.iter().try_for_each(|t| f.write_str(t))
    }
}

/// The member read's scope: `metric_name = {name}{sep}AND {member}`.
#[derive(Debug, Clone, Copy)]
pub struct Scope<'a> {
    name: Option<&'a str>,
    member: Member<'a>,
    indent: Option<&'static str>,
}

/// The member read's scope over `set`. `name` is already quoted.
/// `indent: Some(i)`: the separator is `\n{i}` and a lookup closes at `i`;
/// `None`: the separator is ` `.
pub fn scope<'a>(name: Option<&'a str>, set: Set<'a>, indent: Option<&'static str>) -> Scope<'a> {
    Scope {
        name,
        member: member(Col::Fp, set).close(indent.unwrap_or("")),
        indent,
    }
}

impl fmt::Display for Scope<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(name) = self.name {
            match self.indent {
                Some(i) => write!(f, "metric_name = {name}\n{i}AND ")?,
                None => write!(f, "metric_name = {name} AND ")?,
            }
        }
        write!(f, "{}", self.member)
    }
}

/// `has(ids{window}, {col})`, the merged read's test of that window.
pub fn has(window: usize, col: Col) -> impl fmt::Display {
    fmt::from_fn(move |f| write!(f, "has(ids{window}, {})", col.name()))
}

/// `{array} AS ids{window}`, the merged read's declaration of that window.
pub fn has_decl(window: usize, array: &str) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| write!(f, "{array} AS ids{window}"))
}

/// The series set a statement named, as it named it (issue #989 step
/// 6.2b).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Named {
    /// The cache's list, written into the statement.
    Inline { list: String },
    /// The selector's ID statement, nested in the statement.
    Lookup { ids: String },
}

/// How a statement named its series. Step 6.3 adds the array and legacy
/// forms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    Inline,
    Lookup,
    /// Issue #989 step 6.3a: an array declared once and read by name:
    /// the merged read's `ids<w>`, the grouped read's `fps`.
    Array,
    /// P3b: the external table `name`, sent beside the statement.
    Table {
        name: TableName,
    },
}

/// Where a statement's series labels come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LabelSource {
    /// The cache's list, held with the plan.
    List,
    /// The statement's labels arm (arm 2).
    Rows,
    /// Issue #989 step 6.3a: the cache's groups, names and labels.
    Groups,
    /// Issue #989 step 6.3a: the merged read: each read keeps its
    /// carrier's labels.
    PerRead,
}

/// A candidate form with its text, borrowed: what a routed statement
/// renders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamedRef<'a> {
    Inline(&'a str),
    Lookup(&'a str),
}

impl Named {
    /// The form the statement took.
    pub fn form(&self) -> Form {
        self.as_ref().form()
    }

    /// Issue #989 step 9b-2: named by the cache's list, already rendered.
    pub(in crate::metrics) fn by_list(list: String) -> Named {
        Named::Inline { list }
    }

    /// Issue #989 step 9b-2: named by its ID statement.
    pub(in crate::metrics) fn by_lookup(ids: String) -> Named {
        Named::Lookup { ids }
    }

    /// Issue #989 step 9b-3: its ID statement; itself when a list names it.
    pub(in crate::metrics) fn into_lookup(self) -> Result<String, Named> {
        match self {
            Named::Lookup { ids } => Ok(ids),
            list => Err(list),
        }
    }

    /// The form borrowed, as its renderer and decoders read it.
    pub fn as_ref(&self) -> NamedRef<'_> {
        match self {
            Named::Inline { list } => NamedRef::Inline(list),
            Named::Lookup { ids } => NamedRef::Lookup(ids),
        }
    }
}

impl NamedRef<'_> {
    /// The form.
    pub fn form(&self) -> Form {
        match self {
            NamedRef::Inline(_) => Form::Inline,
            NamedRef::Lookup(_) => Form::Lookup,
        }
    }

    /// The named text: the list, or the ID statement.
    pub fn text(&self) -> &str {
        match *self {
            NamedRef::Inline(text) | NamedRef::Lookup(text) => text,
        }
    }

    /// The set the statement's filters name.
    pub fn set(&self) -> Set<'_> {
        match *self {
            NamedRef::Inline(list) => Set::List(list),
            NamedRef::Lookup(ids) => Set::Lookup(ids),
        }
    }

    /// Where the statement's labels come from: the one owner of that
    /// decision. A statement naming the list has no labels arm, and its
    /// labels are the list's; one naming its lookup reads them in its
    /// labels arm.
    pub fn labels_from(&self) -> LabelSource {
        match self {
            NamedRef::Inline(_) => LabelSource::List,
            NamedRef::Lookup(_) => LabelSource::Rows,
        }
    }
}

/// Issue #989 step 9b-2: the one order of a listed selector's series, by
/// ID, in a list and in what stands beside it: a routed read's, its part of
/// another's histogram conditions, and a pushed side's.
pub fn ascending<K: Ord + Copy, L>(series: &mut [(K, L)]) {
    series.sort_unstable_by_key(|(id, _)| *id);
}

#[cfg(test)]
mod tests {
    use pulsus_model::Fingerprint;

    use super::*;
    use crate::metrics::series::tests::metrics_product;
    use crate::metrics::tests::{code, fn_spans, inside};

    fn lits() -> Vec<FpLiteral> {
        [1u128, 2]
            .map(|v| Fingerprint::from_raw(v).sql_literal())
            .to_vec()
    }

    /// **T62-1**: every (col, set, global, close) combination a step 6.2a
    /// site uses writes the bytes that site wrote; `scope` in its three
    /// layouts; both declarations; `has`; and each wrapper's text at its
    /// exact length.
    #[test]
    fn t62_1_every_form_writes_its_bytes() {
        let lits = lits();
        let rows: Vec<(&str, String, &str)> = vec![
            (
                "list",
                member(Col::Fp, Set::List("'1', '2'")).to_string(),
                "fingerprint IN ('1', '2')",
            ),
            (
                "list global",
                member(Col::Fp, Set::List("'1', '2'")).global().to_string(),
                "fingerprint IN ('1', '2')",
            ),
            (
                "literals",
                member(Col::Fp, Set::Literals(&lits)).to_string(),
                "fingerprint IN ('1', '2')",
            ),
            (
                "hs literals",
                member(Col::Hs, Set::Literals(&lits)).to_string(),
                "hs.fingerprint IN ('1', '2')",
            ),
            (
                "lookup",
                member(Col::Fp, Set::Lookup("SELECT 1")).to_string(),
                "fingerprint IN (\nSELECT 1\n)",
            ),
            (
                "lookup global",
                member(Col::Fp, Set::Lookup("SELECT 1"))
                    .global()
                    .to_string(),
                "fingerprint GLOBAL IN (\nSELECT 1\n)",
            ),
            (
                "lookup close 2",
                member(Col::Fp, Set::Lookup("SELECT 1"))
                    .close("  ")
                    .to_string(),
                "fingerprint IN (\nSELECT 1\n  )",
            ),
            (
                "lookup close 4",
                member(Col::Fp, Set::Lookup("SELECT 1"))
                    .close("    ")
                    .to_string(),
                "fingerprint IN (\nSELECT 1\n    )",
            ),
            (
                "hs lookup",
                member(Col::Hs, Set::Lookup("SELECT 1"))
                    .close("  ")
                    .to_string(),
                "hs.fingerprint IN (\nSELECT 1\n  )",
            ),
            (
                "array",
                member(Col::Fp, Set::List("fps")).to_string(),
                "fingerprint IN (fps)",
            ),
            (
                "s array",
                member(Col::Series, Set::List("fps")).to_string(),
                "s.fingerprint IN (fps)",
            ),
            (
                "scope lines",
                scope(Some("'m'"), Set::Lookup("IDS"), Some("            ")).to_string(),
                "metric_name = 'm'\n            AND fingerprint IN (\nIDS\n            )",
            ),
            (
                "scope lines, no name",
                scope(None, Set::Lookup("IDS"), Some("            ")).to_string(),
                "fingerprint IN (\nIDS\n            )",
            ),
            (
                "scope members",
                scope(Some("'m'"), Set::Lookup("IDS"), Some("    ")).to_string(),
                "metric_name = 'm'\n    AND fingerprint IN (\nIDS\n    )",
            ),
            (
                "scope inline",
                scope(Some("'m'"), Set::Table(TableName::Lhs), None).to_string(),
                "metric_name = 'm' AND fingerprint IN (SELECT fp FROM ids_lhs)",
            ),
            ("has", has(0, Col::Fp).to_string(), "has(ids0, fingerprint)"),
            (
                "hs has",
                has(1, Col::Hs).to_string(),
                "has(ids1, hs.fingerprint)",
            ),
            (
                "table",
                member(Col::Fp, Set::Table(TableName::Rhs))
                    .global()
                    .to_string(),
                "fingerprint IN (SELECT fp FROM ids_rhs)",
            ),
            (
                "has decl",
                has_decl(2, "['1']").to_string(),
                "['1'] AS ids2",
            ),
        ];
        let mut failures: Vec<String> = rows
            .iter()
            .filter(|(_, got, want)| got != want)
            .map(|(what, got, want)| format!("{what}: {got:?}, want {want:?}"))
            .collect();
        let members = [
            member(Col::Fp, Set::Literals(&lits)),
            member(Col::Fp, Set::Lookup("SELECT 1")).close("  "),
            member(Col::Hs, Set::List("'1'")),
            member(Col::Series, Set::List("fps")).global(),
            // P3b: the table set, both names, `global()` ignored, another column.
            member(Col::Fp, Set::Table(TableName::Lhs)),
            member(Col::Fp, Set::Table(TableName::Rhs)).global(),
            member(Col::Hs, Set::Table(TableName::Lhs)),
        ];
        for member_text in members {
            let (text, shown) = (member_text.text(), member_text.to_string());
            if text != shown || text.is_empty() {
                failures.push(format!("text {text:?}, display {shown:?}"));
            }
            if member_text.len() != shown.len() {
                failures.push(format!(
                    "{shown:?}: len {}, want {}",
                    member_text.len(),
                    shown.len()
                ));
            }
            if text.capacity() != text.len() {
                failures.push(format!(
                    "{shown:?}: capacity {} for length {}",
                    text.capacity(),
                    text.len()
                ));
            }
        }
        assert!(failures.is_empty(), "T62-1:\n{}", failures.join("\n"));
    }

    /// **T62b-7**: a routed read's form and its labels' source agree: a
    /// lookup's labels come with its rows, a list's from the list.
    #[test]
    fn t62b_7_a_naming_and_its_label_source_agree() {
        for (named, form, labels) in [
            (
                Named::Lookup { ids: "Q".into() },
                Form::Lookup,
                LabelSource::Rows,
            ),
            (
                Named::Inline { list: "L".into() },
                Form::Inline,
                LabelSource::List,
            ),
        ] {
            assert!(named.form() == form, "T62b-7: {named:?}");
            assert!(named.as_ref().labels_from() == labels, "T62b-7: {named:?}");
        }
    }

    /// The metrics product files' code, cut at `mod tests`, with comment
    /// lines out.
    fn product() -> Vec<(String, String)> {
        metrics_product()
            .into_iter()
            .map(|(name, lines)| (name, code(&lines)))
            .collect()
    }

    /// **T-P3b-5** (plan-P3b §2.1–§2.2): the texts that
    /// name a table's series, each one's exact length and capacity, and the
    /// table each side has.
    #[test]
    fn t_p3b_5_a_table_side_is_read_from_its_table() {
        let mut failures = Vec::new();
        let texts = [
            (
                "member lhs",
                member(Col::Fp, Set::Table(TableName::Lhs)).to_string(),
                "fingerprint IN (SELECT fp FROM ids_lhs)",
            ),
            (
                "member rhs, global",
                member(Col::Fp, Set::Table(TableName::Rhs))
                    .global()
                    .to_string(),
                "fingerprint IN (SELECT fp FROM ids_rhs)",
            ),
            (
                "hs member lhs",
                member(Col::Hs, Set::Table(TableName::Lhs)).to_string(),
                "hs.fingerprint IN (SELECT fp FROM ids_lhs)",
            ),
        ];
        for (what, got, want) in &texts {
            if got != want {
                failures.push(format!("{what}: {got:?}, want {want:?}"));
            }
        }
        // Each table member's computed length, its text's length and its
        // text's capacity.
        for (member_text, want) in [
            (member(Col::Fp, Set::Table(TableName::Lhs)), 39),
            (member(Col::Fp, Set::Table(TableName::Rhs)).global(), 39),
            (member(Col::Hs, Set::Table(TableName::Lhs)), 42),
        ] {
            let text = member_text.text();
            if (member_text.len(), text.len(), text.capacity()) != (want, want, want) {
                failures.push(format!(
                    "{text:?}: len {}, text {}, capacity {}, want {want}",
                    member_text.len(),
                    text.len(),
                    text.capacity()
                ));
            }
        }
        if (TableName::of_side(0), TableName::of_side(1)) != (TableName::Lhs, TableName::Rhs) {
            failures.push("of_side".to_string());
        }
        assert!(failures.is_empty(), "T-P3b-5:\n{}", failures.join("\n"));
    }

    /// **T62-2**: every series-set text a PromQL read writes is written in
    /// names.rs. The lookup and label-API texts (series_where.rs) and the
    /// exemplar statements (sql.rs's `exemplar_selection` and
    /// `exemplar_series_query`) are left to their own writers (plan §6), and
    /// [`SERIES_IDS`] is declared by the one statement that reads it, an
    /// aggregate's (step P8a).
    #[test]
    fn t62_2_every_series_set_is_written_in_names() {
        let tokens = [
            "fingerprint IN",
            "fingerprint GLOBAL IN",
            "fingerprint {global}IN",
            "has(ids",
            "AS ids{w}",
            "arrayJoin(series_ids)",
            "AS {SERIES_IDS}",
            "AS series_ids",
        ];
        let mut failures = Vec::new();
        for (name, text) in product() {
            if name == "render/names.rs" || name == "render/series_where.rs" {
                continue;
            }
            let exempt: Vec<(usize, usize)> = if name == "sql.rs" {
                fn_spans(&text, "exemplar_selection")
                    .into_iter()
                    .chain(fn_spans(&text, "exemplar_series_query"))
                    .collect()
            } else if name == "render/stages.rs" {
                text.match_indices("AS {SERIES_IDS}")
                    .take(1)
                    .map(|(at, declared)| (at - 1, at + declared.len()))
                    .collect()
            } else {
                Vec::new()
            };
            for token in tokens {
                for (at, _) in text.match_indices(token) {
                    if !inside(&exempt, at) {
                        let line = text[..at].matches('\n').count() + 1;
                        failures.push(format!("{name}:{line}: `{token}`"));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "T62-2:\n{}", failures.join("\n"));
    }

    /// **T62-4**: the side's form is read, never re-derived: exec.rs holds
    /// no `ids_once()`, `MemberForm`, `member_form` or `sql_series(`, and
    /// render/grouped.rs no `fn filter(`.
    #[test]
    fn t62_4_no_consumer_re_derives_the_form() {
        let files = product();
        let file = |file_name: &str| {
            files
                .iter()
                .find(|(name, _)| name == file_name)
                .map(|(_, t)| t.as_str())
                .unwrap_or_else(|| panic!("no {file_name}"))
        };
        let mut failures = Vec::new();
        for (name, token) in [
            ("exec.rs", "ids_once()"),
            ("exec.rs", "MemberForm"),
            ("exec.rs", "member_form"),
            ("exec.rs", "sql_series("),
            ("render/grouped.rs", "fn filter("),
            // Step 6.3b: exec.rs's statement items moved here.
            ("render/sample.rs", "ids_once()"),
            ("render/sample.rs", "MemberForm"),
            ("render/sample.rs", "member_form"),
            ("render/sample.rs", "sql_series("),
            ("render/series.rs", "ids_once()"),
            ("render/series.rs", "MemberForm"),
            ("render/series.rs", "member_form"),
            ("render/series.rs", "sql_series("),
        ] {
            let found = file(name).matches(token).count();
            if found != 0 {
                failures.push(format!("{name}: `{token}` {found}"));
            }
        }
        // Review r3 note 1: and exec.rs's `shard_expr`, now in
        // render/routed.rs.
        let routed = file("render/routed.rs");
        let shard: String = fn_spans(routed, "shard_expr")
            .into_iter()
            .map(|(a, b)| &routed[a..b])
            .collect();
        if shard.is_empty() {
            failures.push("render/routed.rs: no `fn shard_expr`".to_string());
        }
        for token in ["ids_once()", "MemberForm", "member_form", "sql_series("] {
            if shard.contains(token) {
                failures.push(format!("render/routed.rs: `{token}` in `shard_expr`"));
            }
        }
        assert!(failures.is_empty(), "T62-4:\n{}", failures.join("\n"));
    }
}

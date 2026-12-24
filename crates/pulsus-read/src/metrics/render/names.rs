//! Issue #989 step 6.2a: the one writer of every series set a PromQL read
//! names. A renderer passes the set and its layout; it writes no `IN`
//! itself. The membership forms keep today's bytes (design part 2 §5.1).

use std::fmt;

use pulsus_model::FpLiteral;

use super::grouped::SideSeries;

/// The statement's array of its side's IDs (issue #983).
pub const SERIES_IDS: &str = "series_ids";
/// The set over [`SERIES_IDS`] a statement's named side reads on its own
/// lines, as a lookup.
pub const SERIES_IDS_SELECT: &str = "SELECT arrayJoin(series_ids)";
/// Issue #983: above this many listed series a range side names its IDs
/// once, in [`SERIES_IDS`].
pub const SERIES_IDS_KNOWN_ABOVE: usize = 256;
/// Issue #989 step 7: above this many series a raw range side keeps its ID
/// statement even when the label cache lists its whole metric: the
/// database's work on the literal list then outweighs the lookups it saves.
pub const RAW_LISTED_AT_MOST: usize = 4_000;
/// Issue #989 step 8: above this many series a raw join side keeps its ID
/// statement: the join writes each side's list three times, and the
/// database's work on those literals then outweighs the lookups they save.
pub const RAW_JOIN_LISTED_AT_MOST: usize = 500;

/// The column a set is tested on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Col {
    /// `fingerprint`.
    Fp,
    /// `hs.fingerprint`, the paired read's histogram table.
    Hs,
    /// `s.fingerprint`, the mem push's samples.
    S,
}

impl Col {
    fn name(self) -> &'static str {
        match self {
            Col::Fp => "fingerprint",
            Col::Hs => "hs.fingerprint",
            Col::S => "s.fingerprint",
        }
    }
}

/// A series set, as a read names it.
#[derive(Debug, Clone, Copy)]
pub enum Set<'a> {
    /// A list already rendered (`FpSet`'s text): `{col} IN ({list})`.
    List(&'a str),
    /// The same, streamed through `FpSet`, never built as a string.
    Literals(&'a [FpLiteral]),
    /// An ID statement on its own lines: `{col} [GLOBAL ]IN (\n{q}\n{close})`.
    Lookup(&'a str),
    /// The statement's `series_ids` array: `{col} IN (SELECT arrayJoin(series_ids))`.
    SeriesIds,
    /// The statement's `fps` expression: `{col} IN {expr}`.
    Tuple(&'a str),
    /// P3b: an external table sent beside the statement:
    /// `{col} IN (SELECT fp FROM {table})`.
    Table(TableName),
}

/// P3b: the external tables a pushed node's listed sides are read from,
/// in written side order; a range node's one side is `Lhs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableName {
    Lhs,
    Rhs,
}

impl TableName {
    /// The table's name in the statement and in the request.
    pub fn as_str(self) -> &'static str {
        match self {
            TableName::Lhs => "ids_lhs",
            TableName::Rhs => "ids_rhs",
        }
    }

    /// The table of side `i` in written order.
    pub fn of_side(i: usize) -> Self {
        if i == 0 {
            TableName::Lhs
        } else {
            TableName::Rhs
        }
    }
}

/// P3b: a table side's members, read from its table.
pub fn members_from(t: TableName) -> String {
    format!(
        "SELECT fp AS fingerprint, rank, JSONExtractKeysAndValues(labels, 'String') AS kv\nFROM {}",
        t.as_str()
    )
}

/// P3b: the labels a listed member carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Projection<'a> {
    /// Every label but `__name__`.
    All,
    /// Only these (a `by` grouping's).
    Keep(&'a [String]),
    /// None: the statement reads no member label text.
    None,
}

/// P3b: the one rule for the labels a listed member carries. In a level
/// statement (`level`): a `Listed` side every label; a `ListedOnce` side
/// grouped `by` its labels; grouped `without` (the keyed form reads the
/// label table) or ungrouped, none. In a raw range statement (issue #989
/// step 7): ungrouped none (the statement has no join); `by` its labels;
/// `without` every label.
pub fn member_projection(
    kind: FormKind,
    grouping: Option<&pulsus_promql::Grouping>,
    level: bool,
) -> Projection<'_> {
    match (level, kind, grouping) {
        (true, FormKind::ListedOnce, Some(g)) if !g.without => {
            Projection::Keep(g.labels.as_slice())
        }
        (true, FormKind::ListedOnce, _) => Projection::None,
        (true, _, _) => Projection::All,
        (false, _, None) => Projection::None,
        (false, _, Some(g)) if !g.without => Projection::Keep(g.labels.as_slice()),
        (false, _, Some(_)) => Projection::All,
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
            Set::SeriesIds => ("(", Body::Text(SERIES_IDS_SELECT), [")", "", ""]),
            Set::Tuple(e) => ("", Body::Text(e), ["", "", ""]),
            Set::Table(t) => ("(SELECT fp FROM ", Body::Text(t.as_str()), [")", "", ""]),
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

/// Where a statement's [`SERIES_IDS`] come from.
#[derive(Debug, Clone, Copy)]
pub enum IdsFrom<'a> {
    /// A list already rendered.
    List(&'a str),
    /// An ID statement.
    Lookup(&'a str),
    /// P3b: an external table.
    Table(TableName),
}

/// The `AS series_ids` declaration.
pub fn series_ids_decl(from: IdsFrom<'_>) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| match from {
        IdsFrom::List(list) => {
            write!(f, "CAST([{list}], 'Array(UInt128)') AS {SERIES_IDS}")
        }
        IdsFrom::Lookup(q) => write!(
            f,
            "(SELECT groupUniqArray(fingerprint) FROM (\n{q}\n)) AS {SERIES_IDS}"
        ),
        IdsFrom::Table(t) => {
            write!(
                f,
                "(SELECT groupArray(fp) FROM {}) AS {SERIES_IDS}",
                t.as_str()
            )
        }
    })
}

/// `has(ids{w}, {col})`, the merged read's test of window `w`.
pub fn has(w: usize, col: Col) -> impl fmt::Display {
    fmt::from_fn(move |f| write!(f, "has(ids{w}, {})", col.name()))
}

/// `{array} AS ids{w}`, the merged read's declaration of window `w`.
pub fn has_decl(w: usize, array: &str) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| write!(f, "{array} AS ids{w}"))
}

/// What a pushed side's builder already knows about it (step 4.1's shape,
/// step 4.2's `raw_side`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SideRole {
    /// The one side of a range node read at a level.
    Range,
    /// The one side of a range node read raw (issue #989 step 7); `whole`:
    /// its list is every series the label cache holds for the metric
    /// (part W).
    RawRange { whole: bool },
    /// A raw side of a join node (issue #989 step 8): `whole`, part W's
    /// fact; `list_len`, the text length of its listed IDs (0 when not
    /// listed); `ids_len`, its ID statement's.
    RawJoin {
        whole: bool,
        list_len: usize,
        ids_len: usize,
    },
    /// A level side of a join node.
    LevelJoin,
    /// Issue #989 step P2: a side of a matching node's verdict, named by
    /// its fallback's series: its listed IDs where the ID statement was,
    /// at most [`RAW_JOIN_LISTED_AT_MOST`] of them, or its lookup.
    Verdict,
    /// A range node's side over a `__name__` regex: today's ID statement,
    /// whose members join ranks by name, then ID.
    NameRegex,
}

/// A side form's kind, before its builder writes the list and members.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FormKind {
    Lookup,
    LookupOnce,
    Listed,
    ListedOnce,
    /// Issue #989 step 8: the cache's IDs written where the ID statement
    /// was; the members still read from the label table.
    ListedIds,
}

/// A pushed side's form, decided once where the side is built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SideForm {
    /// Named by its ID statement.
    Lookup,
    /// Named by its ID statement, once, in [`SERIES_IDS`].
    LookupOnce,
    /// The cache's list and members, written out.
    Listed { list: String, members: String },
    /// The cache's list, named once in [`SERIES_IDS`], and compact members.
    ListedOnce { list: String, members: String },
    /// Issue #989 step 8: a raw join side's listed IDs, written in each
    /// place its ID statement was; its members read from the label table
    /// over them.
    ListedIds { list: String },
    /// P3b: a listed side whose list and members are read from the
    /// external table `name`; `once` as `ListedOnce`.
    Table { once: bool, name: TableName },
}

/// The one comparison against [`SERIES_IDS_KNOWN_ABOVE`] (issue #983),
/// [`RAW_LISTED_AT_MOST`] and [`RAW_JOIN_LISTED_AT_MOST`]: a level range
/// side names its IDs once, as a list above the threshold and always as a
/// lookup; a raw range side the same when its list is whole and at most
/// [`RAW_LISTED_AT_MOST`] series, else by its ID statement (issue #989 step
/// 7, part W); a level join side names them in place; a raw join side by
/// its IDs where its ID statement was when its list is whole, at most
/// [`RAW_JOIN_LISTED_AT_MOST`] series and its text no longer than the
/// statement's (step 8), else by the ID statement, as a `__name__` regex.
pub fn side_form(role: SideRole, listed: Option<usize>) -> FormKind {
    // Issue #989 part W: a raw side names a list only when it is the
    // metric's whole cached set; any other raw side keeps its ID statement,
    // which each shard evaluates over its own series.
    match (role, listed) {
        (SideRole::RawRange { whole: true }, Some(n)) if n > RAW_LISTED_AT_MOST => FormKind::Lookup,
        // Issue #989 step 8: a raw join side writes its IDs where its ID
        // statement was when they are few enough and their text is no
        // longer than the statement's.
        // Step P2: a verdict's side names its fallback's list whatever its
        // text, so the verdict reads the series the fallback reads.
        (role @ (SideRole::RawJoin { .. } | SideRole::Verdict), Some(n))
            if n <= RAW_JOIN_LISTED_AT_MOST
                && match role {
                    SideRole::RawJoin {
                        whole,
                        list_len,
                        ids_len,
                    } => whole && list_len <= ids_len,
                    _ => true,
                } =>
        {
            FormKind::ListedIds
        }
        (SideRole::Range | SideRole::RawRange { whole: true }, Some(n))
            if n > SERIES_IDS_KNOWN_ABOVE =>
        {
            FormKind::ListedOnce
        }
        (SideRole::Range | SideRole::RawRange { whole: true } | SideRole::LevelJoin, Some(_)) => {
            FormKind::Listed
        }
        (SideRole::Range, None) => FormKind::LookupOnce,
        (SideRole::LevelJoin, None)
        | (
            SideRole::RawRange { .. }
            | SideRole::RawJoin { .. }
            | SideRole::NameRegex
            | SideRole::Verdict,
            _,
        ) => FormKind::Lookup,
    }
}

impl FormKind {
    /// Whether the form writes the cache's list.
    pub fn is_listed(self) -> bool {
        matches!(
            self,
            FormKind::Listed | FormKind::ListedOnce | FormKind::ListedIds
        )
    }
}

/// What a side's builder wrote for a listed kind ([`FormKind::is_listed`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Written {
    /// The list and the members (`Listed`, `ListedOnce`).
    Known { list: String, members: String },
    /// Issue #989 step 8: the list alone (`ListedIds`).
    Ids { list: String },
}

impl SideForm {
    /// The form of `kind`, with what its builder wrote for a listed kind
    /// (`written`, `Some` exactly when the naming is a list).
    pub fn new(kind: FormKind, written: Option<Written>) -> Self {
        match (kind, written) {
            (FormKind::Listed, Some(Written::Known { list, members })) => {
                SideForm::Listed { list, members }
            }
            (FormKind::ListedOnce, Some(Written::Known { list, members })) => {
                SideForm::ListedOnce { list, members }
            }
            (FormKind::ListedIds, Some(Written::Ids { list })) => SideForm::ListedIds { list },
            (FormKind::ListedOnce | FormKind::LookupOnce, _) => SideForm::LookupOnce,
            (FormKind::Listed | FormKind::ListedIds | FormKind::Lookup, _) => SideForm::Lookup,
        }
    }

    /// Issue #989 step 6.3a: the form a pushed statement names this side
    /// in: the list written out, the IDs named once in `series_ids`, or the
    /// lookup.
    pub fn form(&self) -> Form {
        match self {
            SideForm::Listed { .. } | SideForm::ListedIds { .. } => Form::Inline,
            SideForm::ListedOnce { .. } | SideForm::LookupOnce => Form::Array,
            SideForm::Lookup => Form::Lookup,
            SideForm::Table { once, .. } => Form::Table { once: *once },
        }
    }

    /// The side as a routed read names it, by its ID statement `ids` or by
    /// its list.
    /// From [`SideForm::series`], so the side's variants are classified
    /// once.
    pub fn named(&self, ids: &str) -> Named {
        match self.series(ids) {
            SideSeries::Known { list, .. } => Named::Inline {
                list: list.to_string(),
            },
            // A table side holds no list; it is a level side, and only a
            // raw side is asked how a routed read names it. Issue #989 step
            // 8: a listed raw join side holds no members, so its re-read
            // keeps its ID statement and reads its labels from its rows.
            SideSeries::Ids { ids }
            | SideSeries::Table { ids, .. }
            | SideSeries::ListedIds { ids, .. } => Named::Lookup {
                ids: ids.to_string(),
            },
        }
    }

    /// How the side's statements name its series.
    pub fn series<'a>(&'a self, ids_sql: &'a str) -> SideSeries<'a> {
        match self {
            SideForm::Listed { list, members } | SideForm::ListedOnce { list, members } => {
                SideSeries::Known { list, members }
            }
            SideForm::ListedIds { list } => SideSeries::ListedIds { list, ids: ids_sql },
            SideForm::Lookup | SideForm::LookupOnce => SideSeries::Ids { ids: ids_sql },
            SideForm::Table { name, .. } => SideSeries::Table {
                name: *name,
                ids: ids_sql,
            },
        }
    }

    /// Whether a statement names the side's IDs once, in [`SERIES_IDS`].
    pub fn series_ids(&self) -> bool {
        matches!(
            self,
            SideForm::LookupOnce | SideForm::ListedOnce { .. } | SideForm::Table { once: true, .. }
        )
    }

    /// The set the statement's histogram count reads: `series_ids` exactly
    /// when [`SideForm::series_ids`] declares it (issue #989 step 7: the
    /// declaration and its readers follow one decision). Otherwise the set
    /// [`SideSeries::set`] names, the one source mapping (step 8).
    pub fn count_set<'a>(&'a self, ids_sql: &'a str) -> Set<'a> {
        if self.series_ids() {
            return Set::SeriesIds;
        }
        self.series(ids_sql).set()
    }

    /// P3b, the one eligibility check: this listed side read from table
    /// `name`, when its routed fallback took its first form
    /// (`fallback_first`); `None` otherwise, and for a lookup side.
    pub fn to_table(&self, fallback_first: bool, name: TableName) -> Option<SideForm> {
        match self {
            SideForm::Listed { .. } if fallback_first => {
                Some(SideForm::Table { once: false, name })
            }
            SideForm::ListedOnce { .. } if fallback_first => {
                Some(SideForm::Table { once: true, name })
            }
            _ => None,
        }
    }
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
    /// `series_ids`, the merged read's `ids<w>`, the grouped read's `fps`.
    Array,
    /// Issue #989 step 6.3a: statement R inside a scalar tuple.
    Tuple,
    /// P3b: an external table sent beside the statement; `once` when the
    /// statement names it once, in `series_ids`.
    Table {
        once: bool,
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

    /// Issue #989 step 9b-2: the text that names the series.
    pub(in crate::metrics) fn into_text(self) -> String {
        let (Named::Inline { list: text } | Named::Lookup { ids: text }) = self;
        text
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
                "level ids",
                member(Col::Fp, Set::SeriesIds).to_string(),
                "fingerprint IN (SELECT arrayJoin(series_ids))",
            ),
            (
                "tuple",
                member(Col::Fp, Set::Tuple("fps")).to_string(),
                "fingerprint IN fps",
            ),
            (
                "s tuple",
                member(Col::S, Set::Tuple("fps")).to_string(),
                "s.fingerprint IN fps",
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
                scope(Some("'m'"), Set::SeriesIds, None).to_string(),
                "metric_name = 'm' AND fingerprint IN (SELECT arrayJoin(series_ids))",
            ),
            (
                "series_ids from a list",
                series_ids_decl(IdsFrom::List("'1', '2'")).to_string(),
                "CAST(['1', '2'], 'Array(UInt128)') AS series_ids",
            ),
            (
                "series_ids from a lookup",
                series_ids_decl(IdsFrom::Lookup("SELECT 1")).to_string(),
                "(SELECT groupUniqArray(fingerprint) FROM (\nSELECT 1\n)) AS series_ids",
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
            member(Col::Fp, Set::SeriesIds),
            member(Col::S, Set::Tuple("fps")).global(),
            // P3b: the table set, both names, `global()` ignored, another column.
            member(Col::Fp, Set::Table(TableName::Lhs)),
            member(Col::Fp, Set::Table(TableName::Rhs)).global(),
            member(Col::Hs, Set::Table(TableName::Lhs)),
        ];
        for m in members {
            let (text, shown) = (m.text(), m.to_string());
            if text != shown || text.is_empty() {
                failures.push(format!("text {text:?}, display {shown:?}"));
            }
            if m.len() != shown.len() {
                failures.push(format!("{shown:?}: len {}, want {}", m.len(), shown.len()));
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

    /// **T-P3b-5** (plan-P3b §2.1–§2.2): a table side's texts, each table
    /// member's exact length and capacity, a table side's methods, the one
    /// eligibility check, and the one rule for the labels a listed member
    /// carries.
    #[test]
    fn t_p3b_5_a_table_side_is_read_from_its_table() {
        use pulsus_promql::Grouping;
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
            (
                "series_ids from a table",
                series_ids_decl(IdsFrom::Table(TableName::Lhs)).to_string(),
                "(SELECT groupArray(fp) FROM ids_lhs) AS series_ids",
            ),
            (
                "members from a table",
                members_from(TableName::Rhs),
                "SELECT fp AS fingerprint, rank, JSONExtractKeysAndValues(labels, 'String') AS kv\nFROM ids_rhs",
            ),
        ];
        for (what, got, want) in &texts {
            if got != want {
                failures.push(format!("{what}: {got:?}, want {want:?}"));
            }
        }
        // Each table member's computed length, its text's length and its
        // text's capacity.
        for (m, want) in [
            (member(Col::Fp, Set::Table(TableName::Lhs)), 39),
            (member(Col::Fp, Set::Table(TableName::Rhs)).global(), 39),
            (member(Col::Hs, Set::Table(TableName::Lhs)), 42),
        ] {
            let text = m.text();
            if (m.len(), text.len(), text.capacity()) != (want, want, want) {
                failures.push(format!(
                    "{text:?}: len {}, text {}, capacity {}, want {want}",
                    m.len(),
                    text.len(),
                    text.capacity()
                ));
            }
        }
        // A table side's methods.
        for once in [false, true] {
            for name in [TableName::Lhs, TableName::Rhs] {
                let side = SideForm::Table { once, name };
                let named = side.named("Q");
                if named
                    != (Named::Lookup {
                        ids: "Q".to_string(),
                    })
                {
                    failures.push(format!("{side:?}: named {named:?}"));
                }
                if side.series_ids() != once {
                    failures.push(format!("{side:?}: series_ids {}", side.series_ids()));
                }
                let set = format!("{:?}", side.count_set("Q"));
                let want = if once {
                    format!("{:?}", Set::SeriesIds)
                } else {
                    format!("{:?}", Set::Table(name))
                };
                if set != want {
                    failures.push(format!("{side:?}: count_set {set}, want {want}"));
                }
                if side.form() != (Form::Table { once }) {
                    failures.push(format!("{side:?}: form {:?}", side.form()));
                }
            }
        }
        // The one eligibility check.
        let (list, members) = ("L".to_string(), "M".to_string());
        let listed = SideForm::Listed {
            list: list.clone(),
            members: members.clone(),
        };
        let once = SideForm::ListedOnce { list, members };
        for (what, side, first, want) in [
            (
                "Listed, first form",
                &listed,
                true,
                Some(SideForm::Table {
                    once: false,
                    name: TableName::Rhs,
                }),
            ),
            (
                "ListedOnce, first form",
                &once,
                true,
                Some(SideForm::Table {
                    once: true,
                    name: TableName::Rhs,
                }),
            ),
            ("Listed, a later form", &listed, false, None),
            ("ListedOnce, a later form", &once, false, None),
            ("Lookup", &SideForm::Lookup, true, None),
            ("LookupOnce", &SideForm::LookupOnce, true, None),
        ] {
            let got = side.to_table(first, TableName::Rhs);
            if got != want {
                failures.push(format!("to_table {what}: {got:?}, want {want:?}"));
            }
        }
        if (TableName::of_side(0), TableName::of_side(1)) != (TableName::Lhs, TableName::Rhs) {
            failures.push("of_side".to_string());
        }
        // The one projection rule, and the literal members it chooses.
        let by = Grouping {
            without: false,
            labels: vec!["i".to_string()],
        };
        let without = Grouping {
            without: true,
            labels: vec!["i".to_string()],
        };
        let keep = by.labels.as_slice();
        let a = pulsus_model::LabelSet::from_verbatim([
            ("__name__".to_string(), "m".to_string()),
            ("i".to_string(), "a".to_string()),
            ("job".to_string(), "x".to_string()),
        ]);
        let lits = lits();
        let pairs: Vec<(FpLiteral, &pulsus_model::LabelSet)> = vec![(lits[0], &a), (lits[1], &a)];
        use crate::metrics::render::grouped::{listed_members, members_known, members_known_for};
        // `(kind, grouping, level)`: the projection and the members text.
        // Issue #989 step 7: a raw range statement (`level` false) carries
        // none ungrouped, the `by` labels, or every label for `without`.
        let ids = Some(SERIES_IDS);
        for (kind, gn, grouping, level, want, members) in [
            (
                FormKind::Listed,
                "by",
                Some(&by),
                true,
                Projection::All,
                members_known(&pairs),
            ),
            (
                FormKind::Listed,
                "without",
                Some(&without),
                true,
                Projection::All,
                members_known(&pairs),
            ),
            (
                FormKind::Listed,
                "none",
                None,
                true,
                Projection::All,
                members_known(&pairs),
            ),
            (
                FormKind::ListedOnce,
                "by",
                Some(&by),
                true,
                Projection::Keep(keep),
                members_known_for(&pairs, Some(keep), ids),
            ),
            (
                FormKind::ListedOnce,
                "without",
                Some(&without),
                true,
                Projection::None,
                String::new(),
            ),
            (
                FormKind::ListedOnce,
                "none",
                None,
                true,
                Projection::None,
                String::new(),
            ),
            (
                FormKind::Listed,
                "by",
                Some(&by),
                false,
                Projection::Keep(keep),
                members_known_for(&pairs, Some(keep), None),
            ),
            (
                FormKind::Listed,
                "without",
                Some(&without),
                false,
                Projection::All,
                members_known(&pairs),
            ),
            (
                FormKind::Listed,
                "none",
                None,
                false,
                Projection::None,
                String::new(),
            ),
            (
                FormKind::ListedOnce,
                "by",
                Some(&by),
                false,
                Projection::Keep(keep),
                members_known_for(&pairs, Some(keep), ids),
            ),
            (
                FormKind::ListedOnce,
                "without",
                Some(&without),
                false,
                Projection::All,
                members_known_for(&pairs, None, ids),
            ),
            (
                FormKind::ListedOnce,
                "none",
                None,
                false,
                Projection::None,
                String::new(),
            ),
        ] {
            let got = member_projection(kind, grouping, level);
            if got != want {
                failures.push(format!(
                    "member_projection {kind:?} {gn} level={level}: {got:?}, want {want:?}"
                ));
            }
            let text = listed_members(&pairs, kind, grouping, level);
            if text != members {
                failures.push(format!(
                    "listed_members {kind:?} {gn} level={level}: {text:?}, want {members:?}"
                ));
            }
        }
        assert!(failures.is_empty(), "T-P3b-5:\n{}", failures.join("\n"));
    }

    /// **T7-O** (issue #989 step 7): whether a statement declares
    /// `series_ids` has one owner, [`SideForm::series_ids`], and what it is
    /// declared from one, `SideSeries::ids_from`: outside names.rs every
    /// `series_ids_decl(` call passes `ids_from()`, in a function that asks
    /// `series_ids()` or takes its answer, and `range_aggregate_text` asks
    /// `form.series_ids()` and binds no `ListedOnce` list of its own.
    #[test]
    fn t7_o_one_owner_declares_the_ids_once() {
        use crate::metrics::tests::fn_spans;
        let mut failures = Vec::new();
        let mut calls = 0;
        for (name, text) in product() {
            if name == "render/names.rs" {
                continue;
            }
            for (at, _) in text.match_indices("series_ids_decl(") {
                calls += 1;
                let line_end = text[at..].find(";\n").map_or(text.len(), |e| at + e);
                if !text[at..line_end].contains(".ids_from()") {
                    failures.push(format!(
                        "{name}: `series_ids_decl(` without `ids_from()` at byte {at}"
                    ));
                }
            }
            if name == "render/grouped.rs" {
                for (a, b) in fn_spans(&text, "range_aggregate_text") {
                    let body = &text[a..b];
                    if body.contains("ListedOnce { list") || !body.contains("form.series_ids()") {
                        failures.push(
                            "range_aggregate_text decides the declaration itself".to_string(),
                        );
                    }
                }
            }
        }
        if calls != 2 {
            failures.push(format!(
                "{calls} `series_ids_decl(` calls outside names.rs, want 2"
            ));
        }
        assert!(failures.is_empty(), "T7-O:\n{}", failures.join("\n"));
    }

    /// **T-P3b-5** (B5): the labels a listed member carries are chosen in
    /// one place: outside names.rs `member_projection(` is called only in
    /// `listed_members` and `node_tables`, and `level_side` and
    /// `concrete_raw_side` write their members through `listed_side`
    /// (issue #989 step 7).
    #[test]
    fn t_p3b_5_one_place_chooses_a_members_labels() {
        use crate::metrics::tests::{fn_spans, inside};
        let files = product();
        let mut failures = Vec::new();
        let mut callers = 0;
        for (name, text) in &files {
            if name == "render/names.rs" {
                continue;
            }
            let spans: Vec<(usize, usize)> = ["listed_members", "node_tables"]
                .iter()
                .flat_map(|f| fn_spans(text, f))
                .collect();
            for (at, _) in text.match_indices("member_projection(") {
                if inside(&spans, at) {
                    callers += 1;
                } else {
                    failures.push(format!("{name}: `member_projection(` at byte {at}"));
                }
            }
        }
        if callers != 2 {
            failures.push(format!(
                "{callers} calls in listed_members and node_tables, want 2"
            ));
        }
        let exec = &files
            .iter()
            .find(|(name, _)| name == "exec.rs")
            .expect("exec.rs")
            .1;
        // Issue #989 step 7: a level side and a raw range side write their
        // list and members through `listed_side`, the one caller of
        // `listed_members` outside the tests.
        for owner in ["level_side", "concrete_raw_side"] {
            let spans = fn_spans(exec, owner);
            let calls = exec
                .match_indices("listed_side(")
                .filter(|(at, _)| inside(&spans, *at))
                .count();
            if spans.len() != 1 || calls != 1 {
                failures.push(format!(
                    "{owner}: {} spans, {calls} calls of listed_side",
                    spans.len()
                ));
            }
        }
        if exec.contains("listed_members(") {
            failures.push("exec.rs calls listed_members".to_string());
        }
        let sides = fn_spans(exec, "level_side");
        for (at, _) in exec.match_indices("level_members(") {
            if inside(&sides, at) {
                failures.push("level_side calls level_members".to_string());
            }
        }
        assert!(
            failures.is_empty(),
            "T-P3b-5 (B5):\n{}",
            failures.join("\n")
        );
    }

    /// **U8-5** (issue #989 step 8): every mapping of the `ListedIds` form
    /// in this module, each asserted directly: what its builder wrote,
    /// whether it writes a list, its recorded form, its table form, its
    /// ID declaration and its count set.
    #[test]
    fn u8_5_every_listed_ids_mapping() {
        let ids = |list: &str| Written::Ids {
            list: list.to_string(),
        };
        let known = || Written::Known {
            list: "L".to_string(),
            members: "M".to_string(),
        };
        let mut failures = Vec::new();
        for (kind, written, want) in [
            (
                FormKind::ListedIds,
                Some(ids("L")),
                SideForm::ListedIds {
                    list: "L".to_string(),
                },
            ),
            (FormKind::ListedIds, None, SideForm::Lookup),
            (FormKind::ListedIds, Some(known()), SideForm::Lookup),
            (FormKind::Listed, Some(ids("L")), SideForm::Lookup),
            (FormKind::ListedOnce, Some(ids("L")), SideForm::LookupOnce),
        ] {
            let got = SideForm::new(kind, written.clone());
            if got != want {
                failures.push(format!(
                    "new({kind:?}, {written:?}): {got:?}, want {want:?}"
                ));
            }
        }
        if !FormKind::ListedIds.is_listed() {
            failures.push("ListedIds: is_listed false".to_string());
        }
        let form = SideForm::ListedIds {
            list: "L".to_string(),
        };
        if form.form() != Form::Inline {
            failures.push(format!("form {:?}", form.form()));
        }
        if form.series_ids() {
            failures.push("series_ids true".to_string());
        }
        for first in [false, true] {
            if let Some(t) = form.to_table(first, TableName::Lhs) {
                failures.push(format!("to_table({first}): {t:?}"));
            }
        }
        let set = member(Col::Fp, form.count_set("Q")).to_string();
        if set != "fingerprint IN (L)" {
            failures.push(format!("count set {set:?}"));
        }
        assert!(failures.is_empty(), "U8-5:\n{}", failures.join("\n"));
    }

    /// **T62b-7**: a pushed side's routed form follows its side form: the
    /// lookup forms name the ID statement, the listed forms the list, and
    /// the form and label source agree.
    #[test]
    fn t62b_7_a_side_names_its_series_as_its_form_says() {
        let listed = |once: bool| {
            let (list, members) = ("L".to_string(), "M".to_string());
            if once {
                SideForm::ListedOnce { list, members }
            } else {
                SideForm::Listed { list, members }
            }
        };
        let mut failures = Vec::new();
        for (form, want) in [
            (
                SideForm::Lookup,
                Named::Lookup {
                    ids: "Q".to_string(),
                },
            ),
            (
                SideForm::LookupOnce,
                Named::Lookup {
                    ids: "Q".to_string(),
                },
            ),
            (
                listed(false),
                Named::Inline {
                    list: "L".to_string(),
                },
            ),
            (
                listed(true),
                Named::Inline {
                    list: "L".to_string(),
                },
            ),
            // Issue #989 step 8 (U8-3): a listed raw join side holds no
            // members, so its re-read keeps the ID statement.
            (
                SideForm::ListedIds {
                    list: "L".to_string(),
                },
                Named::Lookup {
                    ids: "Q".to_string(),
                },
            ),
        ] {
            let got = form.named("Q");
            if got != want {
                failures.push(format!("{form:?}: {got:?}, want {want:?}"));
            }
            let agree = match (got.form(), got.as_ref().labels_from()) {
                (Form::Lookup, LabelSource::Rows) => matches!(got, Named::Lookup { .. }),
                (Form::Inline, LabelSource::List) => matches!(got, Named::Inline { .. }),
                _ => false,
            };
            if !agree {
                failures.push(format!(
                    "{got:?}: form {:?}, labels {:?}",
                    got.form(),
                    got.as_ref().labels_from()
                ));
            }
        }
        assert!(failures.is_empty(), "T62b-7:\n{}", failures.join("\n"));
    }

    /// The metrics product files' code, cut at `mod tests`, with comment
    /// lines out.
    fn product() -> Vec<(String, String)> {
        metrics_product()
            .into_iter()
            .map(|(name, lines)| (name, code(&lines)))
            .collect()
    }

    /// **T62-2**: every series-set text a PromQL read writes is written in
    /// names.rs. The lookup and label-API texts (series_where.rs) and the
    /// exemplar statements (sql.rs's `exemplar_selection` and
    /// `exemplar_series_query`) are left to their own writers (plan §6).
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

    /// **T62-3**: the side form's decision table, its 256 boundary, and
    /// what each form names.
    #[test]
    fn t62_3_the_side_form_is_decided_once() {
        let join = |whole, list_len, ids_len| SideRole::RawJoin {
            whole,
            list_len,
            ids_len,
        };
        let mut failures = Vec::new();
        for (role, listed, want) in [
            (SideRole::Range, Some(256), FormKind::Listed),
            (SideRole::Range, Some(257), FormKind::ListedOnce),
            (SideRole::Range, None, FormKind::LookupOnce),
            (SideRole::LevelJoin, Some(300), FormKind::Listed),
            (SideRole::LevelJoin, None, FormKind::Lookup),
            // Issue #989 step 7: a raw range side's list when whole (part W).
            (
                SideRole::RawRange { whole: true },
                Some(256),
                FormKind::Listed,
            ),
            (
                SideRole::RawRange { whole: true },
                Some(257),
                FormKind::ListedOnce,
            ),
            (
                SideRole::RawRange { whole: true },
                Some(4_000),
                FormKind::ListedOnce,
            ),
            (
                SideRole::RawRange { whole: true },
                Some(4_001),
                FormKind::Lookup,
            ),
            (
                SideRole::RawRange { whole: false },
                Some(3),
                FormKind::Lookup,
            ),
            (
                SideRole::RawRange { whole: false },
                Some(257),
                FormKind::Lookup,
            ),
            (SideRole::RawRange { whole: false }, None, FormKind::Lookup),
            // Issue #989 step 8: a raw join side's IDs when whole, no
            // longer than its ID statement and at most 500.
            (join(true, 8, 9), Some(3), FormKind::ListedIds),
            (join(true, 9, 9), Some(3), FormKind::ListedIds),
            (join(true, 10, 9), Some(3), FormKind::Lookup),
            (join(true, 0, 9), Some(0), FormKind::ListedIds),
            (join(true, 0, 9), None, FormKind::Lookup),
            (join(false, 9, 9), Some(3), FormKind::Lookup),
            (join(true, 9, 9), Some(500), FormKind::ListedIds),
            (join(true, 9, 9), Some(501), FormKind::Lookup),
            // Issue #989 step P2 (U-P2-4): a verdict's side names its
            // fallback's list, of at most 500 series, whatever its text.
            (SideRole::Verdict, Some(0), FormKind::ListedIds),
            (SideRole::Verdict, Some(500), FormKind::ListedIds),
            (SideRole::Verdict, Some(501), FormKind::Lookup),
            (SideRole::Verdict, None, FormKind::Lookup),
            (SideRole::NameRegex, Some(3), FormKind::Lookup),
        ] {
            let got = side_form(role, listed);
            if got != want {
                failures.push(format!("{role:?} {listed:?}: {got:?}, want {want:?}"));
            }
        }
        let strings = || ("'1'".to_string(), "M".to_string());
        let forms = [
            SideForm::Lookup,
            SideForm::LookupOnce,
            {
                let (list, members) = strings();
                SideForm::Listed { list, members }
            },
            {
                let (list, members) = strings();
                SideForm::ListedOnce { list, members }
            },
            SideForm::ListedIds {
                list: "'1'".to_string(),
            },
        ];
        let wants = [
            (false, "fingerprint IN (\nIDS\n)", "Ids"),
            (true, "fingerprint IN (SELECT arrayJoin(series_ids))", "Ids"),
            (false, "fingerprint IN ('1')", "Known"),
            (
                true,
                "fingerprint IN (SELECT arrayJoin(series_ids))",
                "Known",
            ),
            (false, "fingerprint IN ('1')", "ListedIds"),
        ];
        for (form, (once, count, series)) in forms.iter().zip(wants) {
            if form.series_ids() != once {
                failures.push(format!("{form:?}: series_ids {}", form.series_ids()));
            }
            let set = member(Col::Fp, form.count_set("IDS")).to_string();
            if set != count {
                failures.push(format!("{form:?}: count set {set:?}, want {count:?}"));
            }
            let got = match form.series("IDS") {
                SideSeries::Ids { ids: "IDS" } => "Ids",
                SideSeries::Known { list, members } if list == "'1'" && members == "M" => "Known",
                SideSeries::ListedIds {
                    list: "'1'",
                    ids: "IDS",
                } => "ListedIds",
                _ => "other",
            };
            if got != series {
                failures.push(format!("{form:?}: series {got}, want {series}"));
            }
        }
        assert!(failures.is_empty(), "T62-3:\n{}", failures.join("\n"));
    }

    /// **T62-4**: the side's form is read, never re-derived: exec.rs holds
    /// no `ids_once()`, `MemberForm`, `member_form`, `sql_series(` or
    /// `SERIES_IDS_KNOWN_ABOVE`, and render/grouped.rs no `fn filter(`.
    #[test]
    fn t62_4_no_consumer_re_derives_the_form() {
        let files = product();
        let file = |n: &str| {
            files
                .iter()
                .find(|(name, _)| name == n)
                .map(|(_, t)| t.as_str())
                .unwrap_or_else(|| panic!("no {n}"))
        };
        let mut failures = Vec::new();
        for (name, token) in [
            ("exec.rs", "ids_once()"),
            ("exec.rs", "MemberForm"),
            ("exec.rs", "member_form"),
            ("exec.rs", "sql_series("),
            ("exec.rs", "SERIES_IDS_KNOWN_ABOVE"),
            ("render/grouped.rs", "fn filter("),
            // Step 6.3b: exec.rs's statement items moved here.
            ("render/sample.rs", "ids_once()"),
            ("render/sample.rs", "MemberForm"),
            ("render/sample.rs", "member_form"),
            ("render/sample.rs", "sql_series("),
            ("render/sample.rs", "SERIES_IDS_KNOWN_ABOVE"),
            ("render/series.rs", "ids_once()"),
            ("render/series.rs", "MemberForm"),
            ("render/series.rs", "member_form"),
            ("render/series.rs", "sql_series("),
            ("render/series.rs", "SERIES_IDS_KNOWN_ABOVE"),
        ] {
            let n = file(name).matches(token).count();
            if n != 0 {
                failures.push(format!("{name}: `{token}` {n}"));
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
        for token in [
            "ids_once()",
            "MemberForm",
            "member_form",
            "sql_series(",
            "SERIES_IDS_KNOWN_ABOVE",
        ] {
            if shard.contains(token) {
                failures.push(format!("render/routed.rs: `{token}` in `shard_expr`"));
            }
        }
        assert!(failures.is_empty(), "T62-4:\n{}", failures.join("\n"));
    }
}

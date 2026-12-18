//! Issue #989 step 6.2a: the one writer of every series set a PromQL read
//! names. A renderer passes the set and its layout; it writes no `IN`
//! itself. The membership forms keep today's bytes (design part 2 §5.1).

use std::fmt;

use pulsus_model::FpLiteral;

use super::grouped::SideSeries;

/// The statement's array of its side's IDs (issue #983).
pub const LEVEL_IDS: &str = "level_ids";
/// The set over [`LEVEL_IDS`] a level statement's named side reads on its
/// own lines, as a lookup.
pub const LEVEL_IDS_SELECT: &str = "SELECT arrayJoin(level_ids)";
/// Issue #983: above this many listed series a level range side names its
/// IDs once, in [`LEVEL_IDS`].
pub const LEVEL_IDS_KNOWN_ABOVE: usize = 256;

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
    /// The statement's `level_ids` array: `{col} IN (SELECT arrayJoin(level_ids))`.
    LevelIds,
    /// The statement's `fps` expression: `{col} IN {expr}`.
    Tuple(&'a str),
}

/// One membership test, `<col> [GLOBAL ]IN <set>`.
#[derive(Debug, Clone, Copy)]
pub struct Member<'a> {
    col: Col,
    set: Set<'a>,
    global: bool,
    close: &'static str,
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
        let head = self.col.name().len()
            + if self.is_global() {
                " GLOBAL IN ".len()
            } else {
                " IN ".len()
            };
        head + match self.set {
            Set::List(list) => list.len() + 2,
            Set::Literals(fps) => pulsus_model::FpSet(fps).rendered_len() + 2,
            Set::Lookup(q) => q.len() + "(\n\n)".len() + self.close.len(),
            Set::LevelIds => LEVEL_IDS_SELECT.len() + 2,
            Set::Tuple(e) => e.len(),
        }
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
        let col = self.col.name();
        let op = if self.is_global() { "GLOBAL IN" } else { "IN" };
        match self.set {
            Set::List(list) => write!(f, "{col} {op} ({list})"),
            Set::Literals(fps) => write!(f, "{col} {op} ({})", pulsus_model::FpSet(fps)),
            Set::Lookup(q) => write!(f, "{col} {op} (\n{q}\n{})", self.close),
            Set::LevelIds => write!(f, "{col} {op} ({LEVEL_IDS_SELECT})"),
            Set::Tuple(e) => write!(f, "{col} {op} {e}"),
        }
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

/// Where a statement's [`LEVEL_IDS`] come from.
#[derive(Debug, Clone, Copy)]
pub enum LevelIdsFrom<'a> {
    /// A list already rendered.
    List(&'a str),
    /// An ID statement.
    Lookup(&'a str),
}

/// The `AS level_ids` declaration.
pub fn level_ids_decl(from: LevelIdsFrom<'_>) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| match from {
        LevelIdsFrom::List(list) => {
            write!(f, "CAST([{list}], 'Array(UInt128)') AS {LEVEL_IDS}")
        }
        LevelIdsFrom::Lookup(q) => write!(
            f,
            "(SELECT groupUniqArray(fingerprint) FROM (\n{q}\n)) AS {LEVEL_IDS}"
        ),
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
    /// A side read raw.
    Raw,
    /// A level side of a range node.
    LevelRange,
    /// A level side of a join node.
    LevelJoin,
}

/// A side form's kind, before its builder writes the list and members.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FormKind {
    Lookup,
    LookupOnce,
    Listed,
    ListedOnce,
}

/// A pushed side's form, decided once where the side is built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SideForm {
    /// Named by its ID statement.
    Lookup,
    /// Named by its ID statement, once, in [`LEVEL_IDS`].
    LookupOnce,
    /// The cache's list and members, written out.
    Listed { list: String, members: String },
    /// The cache's list, named once in [`LEVEL_IDS`], and compact members.
    ListedOnce { list: String, members: String },
}

/// The one comparison against [`LEVEL_IDS_KNOWN_ABOVE`] (issue #983): a
/// level range side names its IDs once, as a list above the threshold
/// and always as a lookup; a join side names them in place; a raw side
/// by its ID statement.
pub fn side_form(role: SideRole, listed: Option<usize>) -> FormKind {
    match (role, listed) {
        (SideRole::LevelRange, Some(n)) if n > LEVEL_IDS_KNOWN_ABOVE => FormKind::ListedOnce,
        (SideRole::LevelRange, Some(_)) | (SideRole::LevelJoin, Some(_)) => FormKind::Listed,
        (SideRole::LevelRange, None) => FormKind::LookupOnce,
        (SideRole::LevelJoin, None) | (SideRole::Raw, _) => FormKind::Lookup,
    }
}

impl SideForm {
    /// The form of `kind`, with the list and members its builder wrote for
    /// a listed kind (`listed`, `Some` exactly when the naming is a list).
    pub fn new(kind: FormKind, listed: Option<(String, String)>) -> Self {
        match (kind, listed) {
            (FormKind::Listed, Some((list, members))) => SideForm::Listed { list, members },
            (FormKind::ListedOnce, Some((list, members))) => SideForm::ListedOnce { list, members },
            (FormKind::ListedOnce | FormKind::LookupOnce, _) => SideForm::LookupOnce,
            (FormKind::Listed | FormKind::Lookup, _) => SideForm::Lookup,
        }
    }

    /// Issue #989 step 6.3a: the form a pushed statement names this side
    /// in: the list written out, the IDs named once in `level_ids`, or the
    /// lookup.
    pub fn form(&self) -> Form {
        match self {
            SideForm::Listed { .. } => Form::Inline,
            SideForm::ListedOnce { .. } | SideForm::LookupOnce => Form::Array,
            SideForm::Lookup => Form::Lookup,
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
            SideSeries::Ids { ids } => Named::Lookup {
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
            SideForm::Lookup | SideForm::LookupOnce => SideSeries::Ids { ids: ids_sql },
        }
    }

    /// Whether a level statement names the side's IDs once.
    pub fn level_ids(&self) -> bool {
        matches!(self, SideForm::LookupOnce | SideForm::ListedOnce { .. })
    }

    /// The set the statement's histogram count reads.
    pub fn count_set<'a>(&'a self, ids_sql: &'a str) -> Set<'a> {
        match self {
            SideForm::LookupOnce | SideForm::ListedOnce { .. } => Set::LevelIds,
            SideForm::Listed { list, .. } => Set::List(list),
            SideForm::Lookup => Set::Lookup(ids_sql),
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
    /// `level_ids`, the merged read's `ids<w>`, the grouped read's `fps`.
    Array,
    /// Issue #989 step 6.3a: statement R inside a scalar tuple.
    Tuple,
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
                member(Col::Fp, Set::LevelIds).to_string(),
                "fingerprint IN (SELECT arrayJoin(level_ids))",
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
                scope(Some("'m'"), Set::LevelIds, None).to_string(),
                "metric_name = 'm' AND fingerprint IN (SELECT arrayJoin(level_ids))",
            ),
            (
                "level_ids from a list",
                level_ids_decl(LevelIdsFrom::List("'1', '2'")).to_string(),
                "CAST(['1', '2'], 'Array(UInt128)') AS level_ids",
            ),
            (
                "level_ids from a lookup",
                level_ids_decl(LevelIdsFrom::Lookup("SELECT 1")).to_string(),
                "(SELECT groupUniqArray(fingerprint) FROM (\nSELECT 1\n)) AS level_ids",
            ),
            ("has", has(0, Col::Fp).to_string(), "has(ids0, fingerprint)"),
            (
                "hs has",
                has(1, Col::Hs).to_string(),
                "has(ids1, hs.fingerprint)",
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
            member(Col::Fp, Set::LevelIds),
            member(Col::S, Set::Tuple("fps")).global(),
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
            "arrayJoin(level_ids)",
            "AS {LEVEL_IDS}",
            "AS level_ids",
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
        let mut failures = Vec::new();
        for (role, listed, want) in [
            (SideRole::LevelRange, Some(256), FormKind::Listed),
            (SideRole::LevelRange, Some(257), FormKind::ListedOnce),
            (SideRole::LevelRange, None, FormKind::LookupOnce),
            (SideRole::LevelJoin, Some(300), FormKind::Listed),
            (SideRole::LevelJoin, None, FormKind::Lookup),
            (SideRole::Raw, None, FormKind::Lookup),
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
        ];
        let wants = [
            (false, "fingerprint IN (\nIDS\n)", "Ids"),
            (true, "fingerprint IN (SELECT arrayJoin(level_ids))", "Ids"),
            (false, "fingerprint IN ('1')", "Known"),
            (
                true,
                "fingerprint IN (SELECT arrayJoin(level_ids))",
                "Known",
            ),
        ];
        for (form, (once, count, series)) in forms.iter().zip(wants) {
            if form.level_ids() != once {
                failures.push(format!("{form:?}: level_ids {}", form.level_ids()));
            }
            let set = member(Col::Fp, form.count_set("IDS")).to_string();
            if set != count {
                failures.push(format!("{form:?}: count set {set:?}, want {count:?}"));
            }
            let got = match form.series("IDS") {
                SideSeries::Ids { ids: "IDS" } => "Ids",
                SideSeries::Known { list, members } if list == "'1'" && members == "M" => "Known",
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
    /// `LEVEL_IDS_KNOWN_ABOVE`, and render/grouped.rs no `fn filter(`.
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
            ("exec.rs", "LEVEL_IDS_KNOWN_ABOVE"),
            ("render/grouped.rs", "fn filter("),
            // Step 6.3b: exec.rs's statement items moved here.
            ("render/sample.rs", "ids_once()"),
            ("render/sample.rs", "MemberForm"),
            ("render/sample.rs", "member_form"),
            ("render/sample.rs", "sql_series("),
            ("render/sample.rs", "LEVEL_IDS_KNOWN_ABOVE"),
            ("render/series.rs", "ids_once()"),
            ("render/series.rs", "MemberForm"),
            ("render/series.rs", "member_form"),
            ("render/series.rs", "sql_series("),
            ("render/series.rs", "LEVEL_IDS_KNOWN_ABOVE"),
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
            "LEVEL_IDS_KNOWN_ABOVE",
        ] {
            if shard.contains(token) {
                failures.push(format!("render/routed.rs: `{token}` in `shard_expr`"));
            }
        }
        assert!(failures.is_empty(), "T62-4:\n{}", failures.join("\n"));
    }
}

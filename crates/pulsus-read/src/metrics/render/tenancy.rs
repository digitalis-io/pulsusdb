//! Issue #989 step 6.3b: the tenant's SQL literal and the table reads
//! that carry it, the only producers of a table read inside `render`.

use super::routed::NONE_COUNTED;

/// Issue #635 part 4: a [`pulsus_model::Tenant`] as SQL. The tenant
/// reaches a statement only through [`TenantSql::sql_literal`].
pub trait TenantSql {
    /// The tenant as a ClickHouse string literal: the crate's one string
    /// escaper, [`crate::logql::escape::ch_string`], over the validated
    /// text. The character set needs no escaping; the escaper is applied
    /// anyway, so a later widening of the set cannot open an injection.
    fn sql_literal(&self) -> String;
}

impl TenantSql for pulsus_model::Tenant {
    fn sql_literal(&self) -> String {
        crate::logql::escape::ch_string(self.as_str())
    }
}

/// Issue #989 step 6.1: the tenant's SQL literal (`'t2'`), made once per
/// renderer and borrowed by its reads.
#[derive(Debug)]
pub(crate) struct TenantLit(String);

impl TenantLit {
    /// The only product caller of [`TenantSql::sql_literal`].
    pub(crate) fn of(tenant: &pulsus_model::Tenant) -> Self {
        TenantLit(tenant.sql_literal())
    }

    /// Issue #989 step 6.4a: whether `text` is the literal [`TenantLit::of`]
    /// writes for `tenant`, compared in place, allocating nothing. The
    /// tenant's characters (`[A-Za-z0-9_.-]`) are never escaped, so the
    /// literal is `'` + tenant + `'`; a literal that would need escaping
    /// never matches.
    pub(crate) fn is_of(text: &str, tenant: &pulsus_model::Tenant) -> bool {
        let name = tenant.as_str();
        text.len() == name.len() + 2
            && text.starts_with('\'')
            && text.ends_with('\'')
            && &text[1..text.len() - 1] == name
    }
}

/// Issue #989 step 6.4a: what a predicate says about the tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TenantAtom {
    /// The request tenant's `org_id`, on the read's own alias.
    Tenant,
    /// [`SHARED_MARKERS`]' `i`-th conjunct.
    Marker(usize),
    /// Another tenant's `org_id` literal.
    OtherTenant,
    /// Nothing about the tenant.
    None,
}

/// Issue #989 step 6.4a: `pred` classified for the tenancy rule, on a read
/// aliased `alias`: the tenant predicate [`TableRead::org`] writes, with
/// the request tenant's literal on the read's own alias; one of
/// [`SHARED_MARKERS`]' conjuncts; another tenant's literal; or nothing.
/// Allocates nothing.
pub(crate) fn atom(pred: &str, alias: Option<&str>, tenant: &pulsus_model::Tenant) -> TenantAtom {
    if let Some((qualifier, lit)) = pred.split_once("org_id = ") {
        let qualifier = match qualifier {
            "" => Some(None),
            q => q.strip_suffix('.').filter(|a| is_name(a)).map(Some),
        };
        if let Some(qualifier) = qualifier
            && is_literal(lit)
        {
            return if qualifier == alias && TenantLit::is_of(lit, tenant) {
                TenantAtom::Tenant
            } else if lit == "''" {
                TenantAtom::Marker(SHARED_TENANT_MARKER)
            } else {
                TenantAtom::OtherTenant
            };
        }
    }
    match SHARED_MARKERS.split(" AND ").position(|c| c == pred) {
        Some(i) => TenantAtom::Marker(i),
        None => TenantAtom::None,
    }
}

/// An alias: `[A-Za-z0-9_]+`.
fn is_name(alias: &str) -> bool {
    !alias.is_empty()
        && alias
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

/// Whether `text` is one whole string literal, `'…'`, its escapes taken.
fn is_literal(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() < 2 || bytes[0] != b'\'' {
        return false;
    }
    let mut i = 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'\'' => return i == bytes.len() - 1,
            _ => i += 1,
        }
    }
    false
}

/// Issue #989 step 6.1 (design part 1 §4.5): one table read, its table,
/// alias and tenant bound together. It allocates nothing.
pub(crate) struct TableRead<'a> {
    table: &'a str,
    alias: Option<&'static str>,
    lit: &'a TenantLit,
}

/// The one constructor of a metrics table read.
pub(crate) fn table_read<'a>(
    table: &'a str,
    alias: Option<&'static str>,
    lit: &'a TenantLit,
) -> TableRead<'a> {
    TableRead { table, alias, lit }
}

impl TableRead<'_> {
    /// The read's `FROM` target: `metric_samples`, `metric_hist_samples AS hs`.
    pub(crate) fn from(&self) -> impl std::fmt::Display + '_ {
        std::fmt::from_fn(move |f| match self.alias {
            Some(alias) => write!(f, "{} AS {alias}", self.table),
            None => f.write_str(self.table),
        })
    }

    /// The read's tenant predicate: `org_id = 't2'`, `hs.org_id = 't2'`.
    pub(crate) fn org(&self) -> impl std::fmt::Display + '_ {
        std::fmt::from_fn(move |f| match self.alias {
            Some(alias) => write!(f, "{alias}.org_id = {}", self.lit.0),
            None => write!(f, "org_id = {}", self.lit.0),
        })
    }
}

/// A statement text at its exact length: one counting pass over `args`,
/// then one allocation.
pub(crate) fn sql_text(args: std::fmt::Arguments<'_>) -> String {
    struct Count(usize);
    impl std::fmt::Write for Count {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            self.0 += text.len();
            Ok(())
        }
    }
    let mut count = Count(0);
    let _ = std::fmt::write(&mut count, args);
    let mut text = String::with_capacity(count.0);
    let _ = std::fmt::write(&mut text, args);
    text
}

/// Shared build markers (design part 1 §4.5): stored once for every
/// tenant, carrying no tenant data.
pub(crate) const SHARED_MARKERS: &str = "kind = 1 AND org_id = '' AND fingerprint = 0";

/// P4b: a level read's data rows, the one text of their bounds for the
/// routed read and every level node: the read's tenant `org` (its
/// [`TableRead::org`]), `(lo, hi]` by bucket end, the members `set`, and
/// nothing once `hist_n` counts a native histogram. Allocates nothing.
pub(crate) fn level_rows(
    org: impl std::fmt::Display,
    (lo, hi): (i64, i64),
    set: impl std::fmt::Display,
) -> impl std::fmt::Display {
    std::fmt::from_fn(move |f| {
        write!(
            f,
            "kind = 0 AND {org} AND t_end > {lo} AND t_end <= {hi} AND {set} AND {NONE_COUNTED}"
        )
    })
}

/// P4b: the level's shared run rows a level read returns beside its data
/// rows ([`level_rows`]): those ending after `lo` whose last
/// reading is before `markers_hi`, the one text of that window. Allocates
/// nothing.
pub(crate) fn level_markers(lo: i64, markers_hi: i64) -> impl std::fmt::Display {
    std::fmt::from_fn(move |f| {
        write!(
            f,
            "{SHARED_MARKERS} AND t_end > {lo} AND t_last < {markers_hi} AND {NONE_COUNTED}"
        )
    })
}

/// Issue #989 step P8d: a read of those run rows alone, from the table
/// `level`: they are no tenant's, so it names none.
pub(crate) fn shared_run_rows(
    level: &str,
    lo: i64,
    markers_hi: i64,
) -> impl std::fmt::Display + '_ {
    let markers = level_markers(lo, markers_hi);
    std::fmt::from_fn(move |formatter| write!(formatter, "FROM {level}\n  WHERE {markers}"))
}

/// Issue #989 step 6.4a: the number of [`SHARED_MARKERS`]' conjuncts.
pub(crate) const MARKER_CONJUNCTS: usize = conjuncts(SHARED_MARKERS).0;

/// Issue #989 step 6.4a: the index of the [`SHARED_MARKERS`] conjunct that
/// holds the shared tenant's literal, the one quoted conjunct.
pub(crate) const SHARED_TENANT_MARKER: usize = conjuncts(SHARED_MARKERS).1;

/// `markers`' conjunct count, and the index of its first quoted conjunct.
const fn conjuncts(markers: &str) -> (usize, usize) {
    let bytes = markers.as_bytes();
    let (mut i, mut count, mut quoted) = (0, 0, usize::MAX);
    while i < bytes.len() {
        if i + 5 <= bytes.len()
            && bytes[i] == b' '
            && bytes[i + 1] == b'A'
            && bytes[i + 2] == b'N'
            && bytes[i + 3] == b'D'
            && bytes[i + 4] == b' '
        {
            count += 1;
            i += 5;
            continue;
        }
        if bytes[i] == b'\'' && quoted == usize::MAX {
            quoted = count;
        }
        i += 1;
    }
    (count + 1, quoted)
}

#[cfg(test)]
mod tests {
    use pulsus_model::Tenant;

    use super::*;

    fn tenant(org: &str) -> Tenant {
        let header = (!org.is_empty()).then(|| http::HeaderValue::from_str(org).expect("a header"));
        Tenant::from_header(header.as_ref(), false).expect("a tenant")
    }

    /// **T64-10** (issue #989 step 6.4a): `is_of` is `of`'s literal tested in
    /// place, for the default tenant, a plain one, every character the
    /// tenant set allows, and the longest tenant; another tenant's literal
    /// is not its; `atom` classifies the six predicate forms, aliased and
    /// not.
    #[test]
    fn t64_10_the_tenant_literal_is_tested_in_place() {
        let long = "a".repeat(pulsus_model::MAX_TENANT_BYTES);
        let mut failures = Vec::new();
        for org in ["", "t2", "a.b-c_9", long.as_str()] {
            let named = tenant(org);
            if !TenantLit::is_of(&TenantLit::of(&named).0, &named) {
                failures.push(format!("`{org}`: its own literal is not its"));
            }
        }
        let (t2, t9) = (tenant("t2"), tenant("t9"));
        if TenantLit::is_of("'t2'", &t9) {
            failures.push("'t2' is t9's".to_string());
        }
        if TenantLit::is_of("'t3'", &t2) {
            failures.push("'t3', of t2's length, is t2's".to_string());
        }
        for (pred, alias, want) in [
            ("org_id = 't2'", None, TenantAtom::Tenant),
            ("hs.org_id = 't2'", Some("hs"), TenantAtom::Tenant),
            ("org_id = 't9'", None, TenantAtom::OtherTenant),
            ("hs.org_id = 't9'", Some("hs"), TenantAtom::OtherTenant),
            ("kind = 1", None, TenantAtom::Marker(0)),
            ("org_id = ''", None, TenantAtom::Marker(1)),
            ("fingerprint = 0", None, TenantAtom::Marker(2)),
            ("unix_milli > 1", None, TenantAtom::None),
            ("hs.unix_milli > 1", Some("hs"), TenantAtom::None),
        ] {
            let got = atom(pred, alias, &t2);
            if got != want {
                failures.push(format!("`{pred}` on {alias:?}: {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "T64-10:\n{}", failures.join("\n"));
    }
}

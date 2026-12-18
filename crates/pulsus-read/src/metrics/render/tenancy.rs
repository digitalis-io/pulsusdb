//! Issue #989 step 6.3b: the tenant's SQL literal and the table reads
//! that carry it, the only producers of a table read inside `render`.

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

    /// Issue #989 step 6.4a: whether `text` is `tenant`'s literal, tested
    /// in place. A stub on the tests commit.
    pub(crate) fn is_of(_text: &str, _tenant: &pulsus_model::Tenant) -> bool {
        false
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
/// aliased `alias`. A stub on the tests commit.
pub(crate) fn atom(
    _pred: &str,
    _alias: Option<&str>,
    _tenant: &pulsus_model::Tenant,
) -> TenantAtom {
    TenantAtom::None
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
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            self.0 += s.len();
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
            let t = tenant(org);
            if !TenantLit::is_of(&TenantLit::of(&t).0, &t) {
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

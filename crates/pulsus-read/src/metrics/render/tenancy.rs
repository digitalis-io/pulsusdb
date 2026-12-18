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

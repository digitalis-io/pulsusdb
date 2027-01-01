//! What a cost name and a label of one is. Both are rows here, and no other
//! code compares a name, a label or a provider with a text.

/// What every cost name begins with.
pub const PREFIX: &str = "costql:";

/// An amount that can be asked for by its name.
#[derive(Debug, PartialEq, Eq)]
pub struct CostName {
    pub name: &'static str,
    pub column: &'static str,
    /// What its `cost_basis` says.
    pub basis: &'static str,
}

pub static NAMES: &[CostName] = &[];

/// What follows [`PREFIX`] in the names that are not answered yet.
static LATER: &[&str] = &[];

/// What follows [`PREFIX`] at the beginning of more of them.
static LATER_BEGINNINGS: &[&str] = &[];

/// Where a label's value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// A column of the lines. One without a value is the empty text.
    Column(&'static str),
    /// The `basis` of the name that is asked.
    Basis,
    Fixed(&'static str),
    /// A date, which the time range picks.
    Date,
}

/// When a series has a label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shown {
    /// Without a grouping.
    Default,
    /// When a filter or a grouping names it.
    Named,
    Always,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Label {
    pub name: &'static str,
    pub source: Source,
    pub shown: Shown,
}

pub static LABELS: &[Label] = &[];

/// What a name that begins with [`PREFIX`] is.
#[derive(Debug, PartialEq, Eq)]
pub enum Named {
    Cost(&'static CostName),
    /// The design has it, and this server cannot answer it yet.
    Later,
    Unknown,
}

pub fn named(_name: &str) -> Named {
    Named::Unknown
}

pub fn label(_name: &str) -> Option<&'static Label> {
    None
}

impl Label {
    /// Amounts that differ in it are in different currencies.
    pub fn is_currency(&self) -> bool {
        false
    }

    /// Its value when every line of a statement has the same: a text of this
    /// program.
    pub fn fixed(&self, _amount: &CostName) -> Option<&'static str> {
        None
    }
}

/// The names, as a refusal lists them.
pub fn name_list() -> String {
    String::new()
}

/// The labels, as a refusal lists them.
pub fn label_list() -> String {
    String::new()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::focus::{Dataset, Kind, Version, column};

    /// T1.
    #[test]
    fn names_and_labels() {
        let names: Vec<_> = NAMES
            .iter()
            .map(|name| (name.name, name.column, name.basis))
            .collect();
        assert_eq!(
            names,
            [
                ("costql:billed", "BilledCost", "billed"),
                ("costql:effective", "EffectiveCost", "effective"),
            ]
        );
        assert_eq!(
            LATER,
            [
                "list",
                "contracted",
                "pricing_currency_effective",
                "consumed_quantity",
                "pricing_quantity",
                "invoice",
                "invoice_effective",
                "invoice_list",
                "invoice_contracted",
                "invoice_consumed_quantity",
                "invoice_pricing_quantity",
                "list_unit_price",
                "contracted_unit_price",
                "pricing_currency_list_unit_price",
                "pricing_currency_contracted_unit_price",
                "allocated_billed",
                "allocated_effective",
                "allocated_list",
                "allocated_contracted",
                "estimated",
                "reconciled_effective",
                "reconciled_billed",
                "commitment_utilisation",
                "commitment_coverage",
                "commitment_amount",
                "source_observed",
            ]
        );
        assert_eq!(LATER_BEGINNINGS, ["demand:", "capacity:", "utilisation:"]);

        let of_column = |name, column, shown| (name, Source::Column(column), shown);
        let (default, when_named, always) = (Shown::Default, Shown::Named, Shown::Always);
        let labels: Vec<_> = LABELS
            .iter()
            .map(|label| (label.name, label.source, label.shown))
            .collect();
        assert_eq!(
            labels,
            [
                of_column("provider", "ServiceProviderName", default),
                of_column("billing_account", "BillingAccountId", default),
                of_column("sub_account", "SubAccountId", default),
                of_column("region", "RegionId", default),
                of_column("service_category", "ServiceCategory", default),
                of_column("cloud_service", "ServiceName", default),
                of_column("charge_category", "ChargeCategory", default),
                of_column("resource_id", "ResourceId", default),
                of_column("zone", "AvailabilityZone", when_named),
                of_column("resource_type", "ResourceType", when_named),
                of_column("charge_class", "ChargeClass", when_named),
                of_column("service_subcategory", "ServiceSubcategory", when_named),
                of_column("host_provider", "HostProviderName", when_named),
                of_column("invoice_issuer", "InvoiceIssuerName", when_named),
                of_column("sku_id", "SkuId", when_named),
                of_column("sku_price_id", "SkuPriceId", when_named),
                of_column("commitment_discount_id", "CommitmentDiscountId", when_named),
                of_column(
                    "commitment_discount_status",
                    "CommitmentDiscountStatus",
                    when_named
                ),
                of_column(
                    "commitment_discount_type",
                    "CommitmentDiscountType",
                    when_named
                ),
                of_column("currency", "BillingCurrency", always),
                of_column("billing_currency", "BillingCurrency", always),
                ("cost_basis", Source::Basis, always),
                ("cost_origin", Source::Fixed("provider"), always),
                ("cost_kind", Source::Fixed("money"), always),
                ("billing_month", Source::Date, when_named),
                ("billing_period_start", Source::Date, when_named),
                ("charge_month", Source::Date, when_named),
                ("charge_period_start", Source::Date, when_named),
                ("charge_period_end", Source::Date, when_named),
            ]
        );

        let kind = |name: &str| {
            column(Version::V1_5, Dataset::CostAndUsage, name).map(|column| column.kind)
        };
        for name in NAMES {
            assert_eq!(kind(name.column), Some(Kind::Decimal), "{}", name.name);
        }
        for label in LABELS {
            if let Source::Column(column) = label.source {
                assert_eq!(kind(column), Some(Kind::String), "{}", label.name);
            }
        }
    }
}

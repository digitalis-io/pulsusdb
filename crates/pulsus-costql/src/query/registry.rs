//! What a cost name and a label of one is. Both are rows here, and no other
//! code compares a name, a label or a provider with a text.

use crate::catalogue::DateBasis;
use crate::coverage::Tells;

/// What every cost name begins with.
pub const PREFIX: &str = "costql:";

/// An amount that can be asked for by its name.
#[derive(Debug, PartialEq, Eq)]
pub struct CostName {
    pub name: &'static str,
    pub column: &'static str,
    /// What its `cost_basis` says.
    pub basis: &'static str,
    /// What a time range picks of it.
    pub dates: DateBasis,
}

pub static NAMES: &[CostName] = &[
    CostName {
        name: "costql:billed",
        column: "BilledCost",
        basis: "billed",
        dates: DateBasis::Charges,
    },
    CostName {
        name: "costql:effective",
        column: "EffectiveCost",
        basis: "effective",
        dates: DateBasis::Charges,
    },
    CostName {
        name: "costql:list",
        column: "ListCost",
        basis: "list",
        dates: DateBasis::Charges,
    },
    CostName {
        name: "costql:contracted",
        column: "ContractedCost",
        basis: "contracted",
        dates: DateBasis::Charges,
    },
    CostName {
        name: "costql:invoice",
        column: "BilledCost",
        basis: "billed",
        dates: DateBasis::Bills,
    },
];

/// What follows [`PREFIX`] in the names that are not answered yet.
static LATER: &[&str] = &[
    "pricing_currency_effective",
    "consumed_quantity",
    "pricing_quantity",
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
];

/// What follows [`PREFIX`] at the beginning of more of them.
static LATER_BEGINNINGS: &[&str] = &["demand:", "capacity:", "utilisation:"];

/// Where a label's value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// A column of the lines. One without a value is the empty text.
    Column(&'static str),
    /// The `basis` of the name that is asked.
    Basis,
    Fixed(&'static str),
    /// The month of a line's bill.
    BillMonth,
    /// Another date, which the time range picks.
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
    /// What its value tells of the sources that can have such a line.
    pub tells: Option<Tells>,
}

const fn of_column(name: &'static str, column: &'static str, shown: Shown) -> Label {
    Label {
        name,
        source: Source::Column(column),
        shown,
        tells: None,
    }
}

const fn of_sources(name: &'static str, column: &'static str, tells: Tells) -> Label {
    Label {
        tells: Some(tells),
        ..of_column(name, column, Shown::Default)
    }
}

const fn of_all_lines(name: &'static str, source: Source) -> Label {
    Label {
        name,
        source,
        shown: Shown::Always,
        tells: None,
    }
}

const fn date(name: &'static str, source: Source) -> Label {
    Label {
        name,
        source,
        shown: Shown::Named,
        tells: None,
    }
}

pub static LABELS: &[Label] = &[
    of_sources("provider", "ServiceProviderName", Tells::Providers),
    of_sources("billing_account", "BillingAccountId", Tells::Accounts),
    of_column("sub_account", "SubAccountId", Shown::Default),
    of_column("region", "RegionId", Shown::Default),
    of_column("service_category", "ServiceCategory", Shown::Default),
    of_column("cloud_service", "ServiceName", Shown::Default),
    of_column("charge_category", "ChargeCategory", Shown::Default),
    of_column("resource_id", "ResourceId", Shown::Default),
    of_column("zone", "AvailabilityZone", Shown::Named),
    of_column("resource_type", "ResourceType", Shown::Named),
    of_column("charge_class", "ChargeClass", Shown::Named),
    of_column("service_subcategory", "ServiceSubcategory", Shown::Named),
    of_column("host_provider", "HostProviderName", Shown::Named),
    of_column("invoice_issuer", "InvoiceIssuerName", Shown::Named),
    of_column("sku_id", "SkuId", Shown::Named),
    of_column("sku_price_id", "SkuPriceId", Shown::Named),
    of_column(
        "commitment_discount_id",
        "CommitmentDiscountId",
        Shown::Named,
    ),
    of_column(
        "commitment_discount_status",
        "CommitmentDiscountStatus",
        Shown::Named,
    ),
    of_column(
        "commitment_discount_type",
        "CommitmentDiscountType",
        Shown::Named,
    ),
    of_column("currency", "BillingCurrency", Shown::Always),
    of_column("billing_currency", "BillingCurrency", Shown::Always),
    of_all_lines("cost_basis", Source::Basis),
    of_all_lines("cost_origin", Source::Fixed("provider")),
    of_all_lines("cost_kind", Source::Fixed("money")),
    date("billing_month", Source::BillMonth),
    date("billing_period_start", Source::Date),
    date("charge_month", Source::Date),
    date("charge_period_start", Source::Date),
    date("charge_period_end", Source::Date),
];

/// What a name that begins with [`PREFIX`] is.
#[derive(Debug, PartialEq, Eq)]
pub enum Named {
    Cost(&'static CostName),
    /// The design has it, and this server cannot answer it yet.
    Later,
    Unknown,
}

pub fn named(name: &str) -> Named {
    if let Some(cost) = NAMES.iter().find(|cost| cost.name == name) {
        return Named::Cost(cost);
    }
    let is_later = name.strip_prefix(PREFIX).is_some_and(|rest| {
        LATER.contains(&rest)
            || LATER_BEGINNINGS
                .iter()
                .any(|beginning| rest.starts_with(beginning))
    });
    if is_later {
        Named::Later
    } else {
        Named::Unknown
    }
}

pub fn label(name: &str) -> Option<&'static Label> {
    LABELS.iter().find(|label| label.name == name)
}

impl Label {
    /// The time range picks the dates, so that none can stand in a filter.
    pub fn is_date(&self) -> bool {
        matches!(self.source, Source::BillMonth | Source::Date)
    }

    /// Whether the costs of a name can be told apart by it.
    pub fn can_group(&self, amount: &CostName) -> bool {
        match self.source {
            Source::BillMonth => amount.dates == DateBasis::Bills,
            Source::Date => false,
            _ => true,
        }
    }

    /// Amounts that differ in it are in different currencies.
    pub fn is_currency(&self) -> bool {
        self.shown == Shown::Always && matches!(self.source, Source::Column(_))
    }

    /// Its value when every line of a statement has the same: a text of this
    /// program.
    pub fn fixed(&self, amount: &CostName) -> Option<&'static str> {
        match self.source {
            Source::Basis => Some(amount.basis),
            Source::Fixed(text) => Some(text),
            Source::Column(_) | Source::BillMonth | Source::Date => None,
        }
    }
}

/// The names, as a refusal lists them.
pub fn name_list() -> String {
    let names: Vec<&str> = NAMES.iter().map(|cost| cost.name).collect();
    names.join(", ")
}

/// The label whose value tells this of a source.
pub fn telling(tells: Tells) -> &'static Label {
    let label = LABELS.iter().find(|label| label.tells == Some(tells));
    label.expect("LABELS has a row for each")
}

/// The labels, as a refusal lists them.
pub fn label_list() -> String {
    let labels = LABELS.iter().filter(|label| !label.is_date());
    labels
        .map(|label| label.name)
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::focus::{Dataset, Kind, Version, column};

    /// The labels whose values tell of a source.
    #[test]
    fn what_tells_of_a_source() {
        let telling: Vec<_> = LABELS
            .iter()
            .filter_map(|label| Some((label.name, label.tells?)))
            .collect();
        assert_eq!(
            telling,
            [
                ("provider", Tells::Providers),
                ("billing_account", Tells::Accounts)
            ]
        );
        for (name, tells) in telling {
            assert_eq!(super::telling(tells).name, name);
        }
    }

    /// T1.
    #[test]
    fn names_and_labels() {
        let names: Vec<_> = NAMES
            .iter()
            .map(|name| (name.name, name.column, name.basis, name.dates))
            .collect();
        let charges = DateBasis::Charges;
        assert_eq!(
            names,
            [
                ("costql:billed", "BilledCost", "billed", charges),
                ("costql:effective", "EffectiveCost", "effective", charges),
                ("costql:list", "ListCost", "list", charges),
                ("costql:contracted", "ContractedCost", "contracted", charges),
                ("costql:invoice", "BilledCost", "billed", DateBasis::Bills),
            ]
        );
        assert_eq!(
            LATER,
            [
                "pricing_currency_effective",
                "consumed_quantity",
                "pricing_quantity",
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
                ("billing_month", Source::BillMonth, when_named),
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

//! What a cost name and a label of one is. Both are rows here, and no other
//! code compares a name, a label or a provider with a text.

use pulsus_language::error::Code;
use pulsus_language::registry::{self, Registry, Shown, Use, is_plain, label};
use pulsus_model::Namespace;

use crate::catalogue::DateBasis;
use crate::coverage::Tells;
use crate::query::tags::TagPart;

/// What is read for a cost name.
#[derive(Debug, PartialEq, Eq)]
pub struct Amount {
    pub column: &'static str,
    /// What its `cost_basis` says.
    pub basis: &'static str,
    /// What a time range picks of it.
    pub dates: DateBasis,
}

/// Where a label's value comes from, and what it says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Value {
    pub source: Source,
    /// What it tells of the sources that can have such a line.
    pub tells: Option<Tells>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// A column of the lines. One without a value is the empty text.
    Column(&'static str),
    /// This of the tag whose key the label names.
    Tag(TagPart),
    /// The `basis` of the name that is asked.
    Basis,
    Fixed(&'static str),
    /// The month of a line's bill.
    BillMonth,
    /// Another date, which the time range picks.
    Date,
}

pub type Name = registry::Name<Amount, Value>;
pub type Label = registry::Label<Value>;
pub type NamedLabel = registry::NamedLabel<Value>;

/// The names and labels that can be asked for.
pub static COST: Registry<Amount, Value> = Registry {
    prefix: Namespace::Cost.prefix(),
    noun: "cost name",
    unknown: Code::UnknownCostName,
    names: NAMES,
};

const fn name(name: &'static str, here: Option<Amount>) -> Name {
    Name {
        name,
        here,
        chart: None,
        moved: None,
        picked: "charges",
        help: "",
        labels: LABELS,
    }
}

const fn of_lines(
    asked: &'static str,
    column: &'static str,
    basis: &'static str,
    help: &'static str,
) -> Name {
    let dates = DateBasis::Charges;
    let amount = Amount {
        column,
        basis,
        dates,
    };
    Name {
        help,
        ..name(asked, Some(amount))
    }
}

const fn of_bills(
    asked: &'static str,
    column: &'static str,
    basis: &'static str,
    help: &'static str,
) -> Name {
    let dates = DateBasis::Bills;
    let amount = Amount {
        column,
        basis,
        dates,
    };
    Name {
        chart: Some("ask for one figure, or sum by (billing_month)"),
        moved: Some("the time range picks the bills"),
        picked: "bills",
        help,
        labels: LABELS_OF_BILLS,
        ..name(asked, Some(amount))
    }
}

/// One that this server does not answer yet.
const fn later(asked: &'static str) -> Name {
    name(asked, None)
}

static NAMES: &[Name] = &[
    of_lines(
        "costql:billed",
        "BilledCost",
        "billed",
        "Cost as it is billed, by charge date.",
    ),
    of_lines(
        "costql:effective",
        "EffectiveCost",
        "effective",
        "Cost with commitments and prepayments spread over the charges they cover, by charge date.",
    ),
    of_lines(
        "costql:list",
        "ListCost",
        "list",
        "Cost at list prices, by charge date.",
    ),
    of_lines(
        "costql:contracted",
        "ContractedCost",
        "contracted",
        "Cost at the prices agreed with the provider, by charge date.",
    ),
    of_bills(
        "costql:invoice",
        "BilledCost",
        "billed",
        "Cost of whole bills; the time range picks the bills; ask for one figure (an instant query).",
    ),
    later("costql:pricing_currency_effective"),
    later("costql:consumed_quantity"),
    later("costql:pricing_quantity"),
    later("costql:invoice_effective"),
    later("costql:invoice_list"),
    later("costql:invoice_contracted"),
    later("costql:invoice_consumed_quantity"),
    later("costql:invoice_pricing_quantity"),
    later("costql:list_unit_price"),
    later("costql:contracted_unit_price"),
    later("costql:pricing_currency_list_unit_price"),
    later("costql:pricing_currency_contracted_unit_price"),
    later("costql:allocated_billed"),
    later("costql:allocated_effective"),
    later("costql:allocated_list"),
    later("costql:allocated_contracted"),
    later("costql:estimated"),
    later("costql:reconciled_effective"),
    later("costql:reconciled_billed"),
    later("costql:commitment_utilisation"),
    later("costql:commitment_coverage"),
    later("costql:commitment_amount"),
    later("costql:source_observed"),
    later("costql:demand:"),
    later("costql:capacity:"),
    later("costql:utilisation:"),
];

const fn value(source: Source) -> Value {
    Value {
        source,
        tells: None,
    }
}

const fn of_column(name: &'static str, column: &'static str, shown: Shown) -> Label {
    label(name, value(Source::Column(column)), shown)
}

/// What a tag is, whose key follows the name.
const fn of_tag(name: &'static str, part: TagPart) -> Label {
    label(name, value(Source::Tag(part)), Shown::Named)
}

const fn of_sources(name: &'static str, column: &'static str, tells: Tells) -> Label {
    let value = Value {
        source: Source::Column(column),
        tells: Some(tells),
    };
    label(name, value, Shown::Default)
}

const fn of_currency(name: &'static str, column: &'static str) -> Label {
    Label {
        without: Use::Never(Code::CurrencyMismatch, "would add different currencies"),
        ..of_column(name, column, Shown::Always)
    }
}

const fn of_all_lines(name: &'static str, source: Source) -> Label {
    Label {
        without: Use::Never(Code::UnitMismatch, "would add amounts of different kinds"),
        ..label(name, value(source), Shown::Always)
    }
}

const fn date(name: &'static str, source: Source) -> Label {
    Label {
        filter: Use::Never(Code::InvalidContext, "cannot stand in a filter"),
        by: Use::Later,
        without: Use::Later,
        ..label(name, value(source), Shown::Named)
    }
}

/// The labels of a name that goes by the charges' dates.
pub static LABELS: &[Label] = &labels(BILLING_MONTH);

/// Those of whole bills, which can be told apart by their month.
static LABELS_OF_BILLS: &[Label] = &labels(Label {
    by: Use::Yes,
    ..BILLING_MONTH
});

const BILLING_MONTH: Label = date("billing_month", Source::BillMonth);

const fn labels(billing_month: Label) -> [Label; 38] {
    [
        of_sources("provider", "ServiceProviderName", Tells::Providers),
        of_sources("billing_account", "BillingAccountId", Tells::Accounts),
        of_column("sub_account", "SubAccountId", Shown::Default),
        of_column("sub_account_name", "SubAccountName", Shown::Named),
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
        Label {
            beside: &["tag_type:", "tag_state:"],
            ..of_tag("tag:", TagPart::Value)
        },
        of_tag("tag_type:", TagPart::Type),
        of_tag("tag_state:", TagPart::State),
        of_column(
            "focus:BillingAccountName",
            "BillingAccountName",
            Shown::Named,
        ),
        of_column("focus:ResourceName", "ResourceName", Shown::Named),
        of_column(
            "focus:CommitmentDiscountName",
            "CommitmentDiscountName",
            Shown::Named,
        ),
        of_column("focus:ChargeDescription", "ChargeDescription", Shown::Named),
        Label {
            told: Some("each tag by its key in small letters, such as team or cost_center"),
            ..of_tag("", TagPart::Plain)
        },
        of_currency("currency", "BillingCurrency"),
        of_currency("billing_currency", "BillingCurrency"),
        of_all_lines("cost_basis", Source::Basis),
        of_all_lines("cost_origin", Source::Fixed("provider")),
        of_all_lines("cost_kind", Source::Fixed("money")),
        billing_month,
        date("billing_period_start", Source::Date),
        date("charge_month", Source::Date),
        date("charge_period_start", Source::Date),
        date("charge_period_end", Source::Date),
    ]
}

/// What a picker says of the time of a name's lists.
const fn listed_time(dates: DateBasis) -> &'static str {
    match dates {
        DateBasis::Charges => {
            "Its lists go back at least 31 days from the end of the time range, so what you pick \
             there can have no cost in the time shown."
        }
        DateBasis::Bills => {
            "Its lists go back at least 31 days from the end of the time range and show the \
             charges of every bill whose period overlaps that time; the range can count fewer \
             bills or none, so what you pick there can give nothing."
        }
    }
}

/// The names that are answered, each with its description, in their order.
pub fn described() -> Vec<(&'static str, String)> {
    let described = COST.answered().filter_map(|row| {
        let (name, help) = (row.name, row.help);
        let time = listed_time(row.here.as_ref()?.dates);
        let text = format!("{help} Ask sum_over_time({name}[$__range]). {time}");
        Some((name, text))
    });
    described.collect()
}

/// The plain labels that are a name's own: a tag with such a key keeps its
/// key.
pub fn taken() -> impl Iterator<Item = &'static str> {
    let own = LABELS.iter().map(|label| label.name);
    own.filter(|name| is_plain(name))
}

/// Amounts that differ in `label` are in different currencies.
pub fn is_currency(label: &Label) -> bool {
    matches!(label.without, Use::Never(Code::CurrencyMismatch, _))
}

impl Value {
    /// Its text when every line of a statement has the same: one of this
    /// program.
    pub fn fixed(&self, amount: &Amount) -> Option<&'static str> {
        match self.source {
            Source::Basis => Some(amount.basis),
            Source::Fixed(text) => Some(text),
            Source::Column(_) | Source::Tag(_) | Source::BillMonth | Source::Date => None,
        }
    }
}

/// The label whose value tells this of a source.
pub fn telling(tells: Tells) -> NamedLabel {
    let label = LABELS.iter().find(|label| label.value.tells == Some(tells));
    label.expect("LABELS has a row for each").named()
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
            .filter_map(|label| Some((label.name, label.value.tells?)))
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
            .filter_map(|name| Some((name.name, name.here.as_ref()?)))
            .map(|(name, amount)| (name, amount.column, amount.basis, amount.dates))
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
        let later = NAMES.iter().filter(|name| name.here.is_none());
        let later: Vec<_> = later
            .filter_map(|name| name.name.strip_prefix(COST.prefix))
            .collect();
        assert_eq!(
            later,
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
                "demand:",
                "capacity:",
                "utilisation:",
            ]
        );

        let of_column = |name, column, shown| (name, Source::Column(column), shown);
        let (default, when_named, always) = (Shown::Default, Shown::Named, Shown::Always);
        let labels: Vec<_> = LABELS
            .iter()
            .map(|label| (label.name, label.value.source, label.shown))
            .collect();
        assert_eq!(
            labels,
            [
                of_column("provider", "ServiceProviderName", default),
                of_column("billing_account", "BillingAccountId", default),
                of_column("sub_account", "SubAccountId", default),
                of_column("sub_account_name", "SubAccountName", when_named),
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
                ("tag:", Source::Tag(TagPart::Value), when_named),
                ("tag_type:", Source::Tag(TagPart::Type), when_named),
                ("tag_state:", Source::Tag(TagPart::State), when_named),
                of_column("focus:BillingAccountName", "BillingAccountName", when_named),
                of_column("focus:ResourceName", "ResourceName", when_named),
                of_column(
                    "focus:CommitmentDiscountName",
                    "CommitmentDiscountName",
                    when_named
                ),
                of_column("focus:ChargeDescription", "ChargeDescription", when_named),
                ("", Source::Tag(TagPart::Plain), when_named),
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
        for amount in NAMES.iter().filter_map(|name| name.here.as_ref()) {
            assert_eq!(kind(amount.column), Some(Kind::Decimal), "{amount:?}");
        }
        for label in LABELS {
            if let Source::Column(column) = label.value.source {
                assert_eq!(kind(column), Some(Kind::String), "{}", label.name);
            }
        }

        let beside: Vec<_> = LABELS
            .iter()
            .filter(|label| !label.beside.is_empty())
            .map(|label| (label.name, label.beside))
            .collect();
        assert_eq!(beside, [("tag:", &["tag_type:", "tag_state:"][..])]);
        let effective = COST.name("costql:effective").expect("it is a name");
        let found = |name: &str| {
            let named = effective.label(name)?;
            Some((named.label.name, named.key().to_owned(), named.name))
        };
        for (name, row, key) in [
            ("tag:a:b", "tag:", "a:b"),
            ("tag:Team", "tag:", "Team"),
            ("tag_state:team", "tag_state:", "team"),
            ("focus:ResourceName", "focus:ResourceName", ""),
            ("region", "region", ""),
            ("cost_basis", "cost_basis", ""),
            ("billing_month", "billing_month", ""),
            ("team", "", "team"),
            ("a1", "", "a1"),
            ("cost_center", "", "cost_center"),
            ("job", "", "job"),
            ("tag", "", "tag"),
        ] {
            assert_eq!(found(name), Some((row, key.to_owned(), name.to_owned())));
        }
        for name in [
            "tag:",
            "tag_state:",
            "focus:SubAccountName",
            "focus:",
            "Team",
            "_x",
            "1a",
            "a-b",
            "é",
            "",
        ] {
            assert_eq!(found(name), None, "{name}");
        }

        for name in ["costql:effective", "costql:invoice"] {
            for label in LABELS {
                let asked = match label.value.source {
                    Source::Tag(_) => format!("{}team", label.name),
                    _ => label.name.to_owned(),
                };
                let is_date = matches!(label.value.source, Source::Date | Source::BillMonth);
                assert_eq!(COST.has(name, &asked), !is_date, "{name}, {asked}");
            }
            for label in ["tag:", "billing_month", "Job", ""] {
                assert!(!COST.has(name, label), "{name}, {label}");
            }
        }
        assert!(!COST.has("costql:invoice_list", "provider"));
        assert_eq!(
            taken().collect::<Vec<_>>(),
            [
                "provider",
                "billing_account",
                "sub_account",
                "sub_account_name",
                "region",
                "service_category",
                "cloud_service",
                "charge_category",
                "resource_id",
                "zone",
                "resource_type",
                "charge_class",
                "service_subcategory",
                "host_provider",
                "invoice_issuer",
                "sku_id",
                "sku_price_id",
                "commitment_discount_id",
                "commitment_discount_status",
                "commitment_discount_type",
                "currency",
                "billing_currency",
                "cost_basis",
                "cost_origin",
                "cost_kind",
                "billing_month",
                "billing_period_start",
                "charge_month",
                "charge_period_start",
                "charge_period_end",
            ]
        );
    }

    /// T4 of query plan 5.
    #[test]
    fn what_a_name_is() {
        const OF_CHARGES: &str = "Its lists go back at least 31 days from the end of the time \
                                  range, so what you pick there can have no cost in the time shown.";
        const OF_BILLS: &str = "Its lists go back at least 31 days from the end of the time range \
                                and show the charges of every bill whose period overlaps that \
                                time; the range can count fewer bills or none, so what you pick \
                                there can give nothing.";
        let expected = [
            (
                "costql:billed",
                "Cost as it is billed, by charge date. Ask sum_over_time(costql:billed[$__range]).",
                OF_CHARGES,
            ),
            (
                "costql:contracted",
                "Cost at the prices agreed with the provider, by charge date. \
                 Ask sum_over_time(costql:contracted[$__range]).",
                OF_CHARGES,
            ),
            (
                "costql:effective",
                "Cost with commitments and prepayments spread over the charges they cover, by \
                 charge date. Ask sum_over_time(costql:effective[$__range]).",
                OF_CHARGES,
            ),
            (
                "costql:invoice",
                "Cost of whole bills; the time range picks the bills; ask for one figure (an \
                 instant query). Ask sum_over_time(costql:invoice[$__range]).",
                OF_BILLS,
            ),
            (
                "costql:list",
                "Cost at list prices, by charge date. Ask sum_over_time(costql:list[$__range]).",
                OF_CHARGES,
            ),
        ];
        let expected = expected.map(|(name, first, last)| (name, format!("{first} {last}")));
        assert_eq!(described(), expected);
    }
}

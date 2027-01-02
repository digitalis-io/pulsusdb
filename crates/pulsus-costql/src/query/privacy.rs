//! Which columns of a bill can hold personal data.

use super::registry::{COST, Source, Value};
use super::tags::{self, TagPart};

/// Each text of these is masked, whatever reads it; those that no label
/// reads yet stand here too.
pub const MASKED: &[&str] = &[
    "AllocatedMethodId",
    "AllocatedResourceName",
    "AllocatedTags",
    "BillingAccountName",
    "CapacityReservationId",
    "ChargeDescription",
    "CommitmentDiscountName",
    "CredentialId",
    "InvoiceDetailId",
    "InvoiceId",
    "PrincipalId",
    "PublisherName",
    "RequesterDetails",
    "ResourceName",
    "SubAccountName",
    "Tags",
];

pub fn is_masked(column: &str) -> bool {
    MASKED.contains(&column)
}

/// Whether the values of `label` are left out of a log.
pub fn hides(label: &str) -> bool {
    COST.hides(label, |value: &Value| match value.source {
        Source::Column(column) => is_masked(column),
        Source::Tag(TagPart::Value) => is_masked(tags::COLUMN),
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::focus::{Dataset, Version, column};
    use crate::query::registry::LABELS;

    /// T1.
    #[test]
    fn what_is_masked() {
        assert_eq!(
            MASKED,
            [
                "AllocatedMethodId",
                "AllocatedResourceName",
                "AllocatedTags",
                "BillingAccountName",
                "CapacityReservationId",
                "ChargeDescription",
                "CommitmentDiscountName",
                "CredentialId",
                "InvoiceDetailId",
                "InvoiceId",
                "PrincipalId",
                "PublisherName",
                "RequesterDetails",
                "ResourceName",
                "SubAccountName",
                "Tags",
            ]
        );
        // Each is a column of a bill, in the one version or the other.
        for name in MASKED {
            let found = [Version::V1_2, Version::V1_5]
                .into_iter()
                .find_map(|version| column(version, Dataset::CostAndUsage, name));
            assert!(found.is_some(), "{name}");
        }

        let of_columns = LABELS.iter().filter_map(|label| match label.value.source {
            Source::Column(column) => Some((label.name, is_masked(column))),
            _ => None,
        });
        let masked: Vec<&str> = of_columns
            .clone()
            .filter_map(|(name, is_masked)| is_masked.then_some(name))
            .collect();
        assert_eq!(
            masked,
            [
                "sub_account_name",
                "focus:BillingAccountName",
                "focus:ResourceName",
                "focus:CommitmentDiscountName",
                "focus:ChargeDescription",
            ]
        );
        let others: Vec<&str> = of_columns
            .filter_map(|(name, is_masked)| (!is_masked).then_some(name))
            .collect();
        assert_eq!(
            others,
            [
                "provider",
                "billing_account",
                "sub_account",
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
            ]
        );
    }
}

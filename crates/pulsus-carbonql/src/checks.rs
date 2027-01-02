//! What can be wrong with a part, by the names the sender reads.

/// How a fault is named in an import's answer.
pub type Check = &'static str;

pub(crate) const FORMAT: Check = "format";
pub(crate) const TOO_LARGE: Check = "too_large";
pub(crate) const ROW_COUNT: Check = "row_count";
pub(crate) const UNKNOWN_FIELD: Check = "unknown_field";
pub(crate) const NOT_NULL: Check = "not_null";
pub(crate) const VALUE: Check = "value";
pub(crate) const NOT_IN_DELIVERY: Check = "not_in_delivery";
pub(crate) const VERSION_DIFFERS: Check = "version_differs";
pub(crate) const AMOUNT_TWICE: Check = "amount_twice";
pub(crate) const ONE_GAS: Check = "one_gas";
pub(crate) const ONE_SCOPE: Check = "one_scope";
pub(crate) const ROW_ORDER: Check = "row_order";
pub(crate) const ROW_REPEATED: Check = "row_repeated";

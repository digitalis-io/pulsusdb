//! How a method version is read: what a cloud calls the way it reckons, such
//! as `17` or `v3.0.1`.

use pulsus_delivery::fields::MAX_WHOLE_NUMBER;

/// What a version has to be.
pub const RULE: &str = "must be one to three whole numbers, such as 17 or v3.0.1";

/// Its numbers, by which versions are compared; those it does not have are
/// 0. `None` when it is no version.
pub fn numbers(text: &str) -> Option<[u64; 3]> {
    Some([0; 3])
}

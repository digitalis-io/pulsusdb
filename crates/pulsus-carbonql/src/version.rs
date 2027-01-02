//! How a method version is read: what a cloud calls the way it reckons, such
//! as `17` or `v3.0.1`.

use pulsus_delivery::fields::MAX_WHOLE_NUMBER;

/// What a version has to be.
pub const RULE: &str = "must be one to three whole numbers, such as 17 or v3.0.1";

/// Its numbers, by which versions are compared; those it does not have are
/// 0. `None` when it is no version.
pub fn numbers(text: &str) -> Option<[u64; 3]> {
    let mut numbers = [0; 3];
    let mut places = numbers.iter_mut();
    for part in text.strip_prefix('v').unwrap_or(text).split('.') {
        let are_digits = part.bytes().all(|byte| byte.is_ascii_digit());
        let number = part.parse().ok().filter(|_| are_digits)?;
        *places.next()? = Some(number).filter(|number| *number <= MAX_WHOLE_NUMBER)?;
    }
    Some(numbers)
}

//! What in a text can name a person, and the token that stands in its place.
//! Which columns hold such texts each language says itself.

use crate::error::{Code, LanguageError};

/// ClickHouse's error of `throwIf`, which the part [`mask`] raises for a
/// tenant without a secret.
pub const NO_SECRET: i32 = 395;

/// The tenants whose personal data is shown as it was delivered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShownTenants(pub Vec<String>);

impl ShownTenants {
    pub fn has(&self, _tenant: &str) -> bool {
        false
    }
}

/// The part of a statement that gives it the function `mask`.
pub fn mask(_database: &str) -> String {
    String::new()
}

/// The server that is asked does not have the tenant's secret.
pub fn no_secret() -> LanguageError {
    LanguageError::new(Code::SourceUnavailable, "")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T1 of query plan 4.
    #[test]
    fn what_is_masked() {
        let planned = include_str!("../tests/files/mask.sql").trim_end();
        assert_eq!(mask("pulsus"), planned);
        assert_eq!(
            no_secret().to_string(),
            "SOURCE_UNAVAILABLE: the masking secret cannot be read now; send it again"
        );
    }

    #[test]
    fn whose_data_is_shown() {
        let shown = |listed: &[&str], tenant: &str| {
            let listed = listed.iter().map(|tenant| (*tenant).to_owned());
            ShownTenants(listed.collect()).has(tenant)
        };
        for (listed, tenant, expected) in [
            (&[][..], "t1", false),
            (&[], "", false),
            (&["t1", "t2"], "t2", true),
            (&["t1"], "t2", false),
            (&["t1"], "", false),
            (&["*"], "t1", true),
            (&["*"], "", true),
        ] {
            assert_eq!(shown(listed, tenant), expected, "{listed:?}, {tenant}");
        }
    }
}

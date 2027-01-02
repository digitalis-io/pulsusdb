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
    /// Whether `tenant` is one. `*` is every tenant.
    pub fn has(&self, tenant: &str) -> bool {
        self.0.iter().any(|shown| shown == "*" || shown == tenant)
    }
}

/// A mail address, or a phone number with its `+`, as a text of SQL.
const PERSONAL: &str = concat!(
    r"'(?:[A-Za-z0-9._%+\'-]+@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+)",
    r"|(?:\\+[0-9](?:[ .()-]{0,2}[0-9]){7,14}(?:@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+)?)'"
);

/// A text without `@` and `+` has nothing that matches. No row is an error:
/// without a secret a token could be made by anyone.
const MASK: &str = "\
(SELECT substring(any(secret), 1 + throwIf(count() = 0, 'no masking secret')) FROM {database}.masking_secrets WHERE tenant_id = {tenant:String}) AS masking_secret,
                 text -> if(position(text, '@') = 0 AND position(text, '+') = 0, text, arrayStringConcat(arrayMap(
                     (before, found) -> concat(before, if(found = '', '', concat('[masked:', substring(hex(SHA256(concat(masking_secret, found))), 1, 16), ']'))),
                     splitByRegexp({personal}, text), arrayPushBack(extractAll(text, concat('(', {personal}, ')')), '')))) AS mask";

/// The part of a statement over `database` that gives it the function
/// `mask`: of a text, with a token in place of each thing that is personal.
/// The statement has the parameter `tenant`.
pub fn mask(database: &str) -> String {
    MASK.replace("{database}", database)
        .replace("{personal}", PERSONAL)
}

/// The server that is asked does not have the tenant's secret.
pub fn no_secret() -> LanguageError {
    let text = "the masking secret cannot be read now; send it again";
    LanguageError::new(Code::SourceUnavailable, text)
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

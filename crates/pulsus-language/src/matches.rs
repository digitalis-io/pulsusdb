//! PromQL's four operators, held against a value in PulsusDB.

use pulsus_model::MatchOp;
use pulsus_re2::{RegexCompileError, compile_user_regex_anchored, re2_pattern_to_rust};

/// Whether a value passes a filter.
pub struct ValueTest {
    passes: Box<dyn Fn(&str) -> bool + Send + Sync>,
}

impl ValueTest {
    /// An error when `wanted` is a pattern that cannot be read.
    pub fn new(operator: MatchOp, wanted: &str) -> Result<ValueTest, RegexCompileError> {
        let text = wanted.to_owned();
        let passes: Box<dyn Fn(&str) -> bool + Send + Sync> = match operator {
            MatchOp::Eq => Box::new(move |value| value == text),
            MatchOp::Neq => Box::new(move |value| value != text),
            MatchOp::Re | MatchOp::Nre => {
                let pattern = compile_user_regex_anchored(&re2_pattern_to_rust(wanted))?;
                let has_to_match = operator == MatchOp::Re;
                Box::new(move |value| pattern.is_match(value) == has_to_match)
            }
        };
        Ok(ValueTest { passes })
    }

    /// A label that is not there is the empty text.
    pub fn passes(&self, value: Option<&str>) -> bool {
        (self.passes)(value.unwrap_or_default())
    }
}

impl std::fmt::Debug for ValueTest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ValueTest")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A-T2.
    #[test]
    fn as_promql_does() {
        for (operator, wanted, gcp, empty) in [
            (MatchOp::Eq, "gcp", true, false),
            (MatchOp::Eq, "", false, true),
            (MatchOp::Neq, "gcp", false, true),
            (MatchOp::Neq, "", true, false),
            (MatchOp::Re, "gcp|aws", true, false),
            // A pattern covers the whole value.
            (MatchOp::Re, "gc", false, false),
            (MatchOp::Re, "cp", false, false),
            (MatchOp::Re, "a|gc", false, false),
            (MatchOp::Re, ".*", true, true),
            (MatchOp::Re, ".+", true, false),
            (MatchOp::Nre, "gcp", false, true),
            (MatchOp::Nre, "gc", true, true),
            (MatchOp::Nre, ".+", false, true),
        ] {
            let test = ValueTest::new(operator, wanted).expect("it is read");
            let found = [Some("gcp"), Some(""), None].map(|value| test.passes(value));
            assert_eq!(found, [gcp, empty, empty], "{operator:?} {wanted:?}");
        }
        for operator in [MatchOp::Re, MatchOp::Nre] {
            assert!(ValueTest::new(operator, "(").is_err(), "{operator:?}");
        }
        // For the other two it is a text.
        let test = ValueTest::new(MatchOp::Eq, "(").expect("a text");
        assert!(test.passes(Some("(")));
    }
}

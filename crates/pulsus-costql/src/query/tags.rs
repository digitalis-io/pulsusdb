//! What a tag of a line is: its text, its type and its state.

/// What a label says of a tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagPart {
    Value,
    Type,
    State,
}

/// The column that has the tags, a JSON object.
pub const COLUMN: &str = "Tags";

/// What the three say of a tag's JSON text `raw`, which is empty for a key
/// that is not there. The text of a value is taken out of the JSON first and
/// masked then, or the mask could break the JSON.
const SAID_OF_RAW: &str = "\
raw -> multiIf(startsWith(raw, '\"'), {mask}(JSONExtractString(concat('[', raw, ']'), 1)), raw = 'null' OR substring(raw, 1, 1) IN ('{', '['), '', raw) AS tag_value,
                 raw -> multiIf(raw IN ('', 'null', '\"\"'), '', startsWith(raw, '\"'), 'string', raw IN ('true', 'false'), 'bool', startsWith(raw, '{'), 'object', startsWith(raw, '['), 'array', 'number') AS tag_type,
                 raw -> multiIf(isNull(Tags), 'unknown', raw = '', 'absent', raw = 'null', 'null', raw = '\"\"', 'empty', 'value') AS tag_state";

/// The state of a tag that has a value.
const VALUE: &str = "value";

/// What an answer says for the text of a tag that has none.
const UNTAGGED: &str = "(untagged)";

/// The parts of a statement that read the tags of so many keys, the first of
/// which is the parameter `tag_0`. `mask` is the function that masks a text.
pub fn parts(keys: usize, mask: Option<&str>) -> impl Iterator<Item = String> {
    let said = SAID_OF_RAW.replace("{mask}", mask.unwrap_or_default());
    let read = |number: usize| {
        format!("JSONExtractRaw(ifNull(Tags, ''), {{tag_{number}:String}}) AS tag_{number}")
    };
    let said = (keys > 0).then_some(said);
    said.into_iter().chain((0..keys).map(read))
}

impl TagPart {
    /// What it says of the key of this number.
    pub fn expression(self, number: usize) -> String {
        let says = match self {
            TagPart::Value => "tag_value",
            TagPart::Type => "tag_type",
            TagPart::State => "tag_state",
        };
        format!("{says}(tag_{number})")
    }

    /// What stands before a filter's comparison of `value`: a filter on the
    /// text of a tag holds only where it has one.
    pub fn before_comparison(self, value: &str) -> String {
        match self {
            TagPart::Value => format!("{value} != '' AND "),
            TagPart::Type | TagPart::State => String::new(),
        }
    }
}

/// The text of a tag in an answer. An object or a list has a value and no
/// text.
pub fn shown<'a>(value: &'a str, state: &str) -> &'a str {
    match value {
        "" if state != VALUE => UNTAGGED,
        value => value,
    }
}

#[cfg(test)]
mod tests {
    use crate::query::testing::{DECEMBER, Times, as_they_came, planned, single, to_ask};
    use crate::query::{Compiled, Next, compile};

    fn compiled(query: &str) -> Compiled {
        let (expr, plan) = planned(query, Times::instant(DECEMBER));
        let asked = compile(&to_ask(&expr, &plan, &[]), &single()).expect("it is accepted");
        match asked.after_sources(as_they_came()) {
            Ok(Next::Ready(compiled)) => compiled,
            other => panic!("{other:?}"),
        }
    }

    /// A row: the value, the type and the state of the tag, the currency, and
    /// the amount, `None` for a line that lacks it.
    type Row = (
        &'static str,
        &'static str,
        &'static str,
        &'static str,
        Option<&'static str>,
    );

    fn take(compiled: &mut Compiled, (value, kind, state, currency, amount): Row) {
        let labels = [value, kind, state, currency, currency].map(str::to_owned);
        let points = amount.map(|amount| (0, amount.to_owned()));
        let first_lacking = amount.is_none().then_some(0);
        let taken = compiled.take(labels.into(), points.into_iter().collect(), first_lacking);
        taken.expect("it is taken");
    }

    /// T5.
    #[test]
    fn untagged() {
        let by_team = r#"sum by ("tag:team") (sum_over_time(costql:effective[30d]))"#;
        let mut rows = compiled(by_team);
        for row in [
            ("pay", "string", "value", "GBP", Some("180")),
            ("data", "string", "value", "GBP", Some("120")),
            ("data", "string", "value", "USD", Some("30.5")),
            ("", "", "absent", "GBP", Some("20")),
            ("", "", "empty", "GBP", Some("5")),
            ("", "", "unknown", "GBP", Some("60")),
            ("", "", "null", "GBP", Some("1")),
            ("", "object", "value", "GBP", Some("2")),
            ("(untagged)", "string", "value", "GBP", Some("3")),
            ("true", "bool", "value", "GBP", Some("4")),
            ("", "", "absent", "USD", None),
        ] {
            take(&mut rows, row);
        }
        let answer = rows.answer(None);
        let shown: Vec<_> = answer
            .series
            .iter()
            .map(|series| {
                let of = |name: &str| {
                    let found = series.labels.iter().find(|(label, _)| label == name);
                    found.map_or("-", |(_, value)| value)
                };
                let labels = ["tag:team", "tag_type:team", "tag_state:team", "currency"];
                (labels.map(of), &series.points[0].1[..])
            })
            .collect();
        assert_eq!(
            shown,
            [
                (["(untagged)", "-", "absent", "GBP"], "20.00"),
                (["(untagged)", "-", "empty", "GBP"], "5.00"),
                (["(untagged)", "-", "null", "GBP"], "1.00"),
                (["(untagged)", "-", "unknown", "GBP"], "60.00"),
                (["(untagged)", "string", "value", "GBP"], "3.00"),
                (["data", "string", "value", "GBP"], "120.00"),
                (["pay", "string", "value", "GBP"], "180.00"),
                (["true", "bool", "value", "GBP"], "4.00"),
                (["-", "object", "value", "GBP"], "2.00"),
                (["data", "string", "value", "USD"], "30.50"),
            ]
        );
        let facts: serde_json::Value = serde_json::from_str(&answer.facts).expect("JSON");
        let unknown = &facts["unknown"][0]["labels"];
        assert_eq!(unknown["tag:team"], "(untagged)", "{facts}");
        assert_eq!(unknown["tag_state:team"], "absent", "{facts}");
    }
}

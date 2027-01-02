//! What a tag of a line is: its text, its type and its state; and which
//! plain label reaches it.

use pulsus_language::registry::PLAIN;

use super::registry::taken;

/// What a label says of a tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagPart {
    Value,
    Type,
    State,
    /// The text, or that there is none, of every key that has this plain
    /// label.
    Plain,
}

/// A row for each key of a line: the label that reaches it.
pub const EACH_KEY: &str = "arrayJoin(arrayMap(key -> label_of(key), \
     arrayFilter(key -> key != '', JSONExtractKeys(ifNull(Tags, '')))))";

/// The plain label of a key: small letters, and `_` for every other
/// character that is no digit.
const FOLD: &str = r##"key -> translate(key, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ !"#$%&\'()*+,-./:;<=>?@[\\]^`{|}~', 'abcdefghijklmnopqrstuvwxyz________________________________') AS fold"##;

/// The text of the first key, by its bytes, that has the plain label and a
/// text.
const PLAIN_TEXT: &str = "\
arrayFirst(text -> text != '', arrayMap(tag -> tag_value(tag.2), arraySort(arrayFilter(tag -> fold(tag.1) = {plain_n:String}, JSONExtractKeysAndValuesRaw(ifNull(Tags, '')))))) AS plain_text_n,
                 if(plain_text_n = '', '{untagged}', plain_text_n) AS plain_n";

/// A key's plain label, or its own where that has another meaning.
const LABEL_OF: &str = "\
key -> if(match(fold(key), '{plain}') AND fold(key) NOT IN ({taken}), fold(key), concat('tag:', key)) AS label_of";

/// What the three say of a tag's JSON text `raw`, which is empty for a key
/// that is not there.
const SAID_OF_RAW: &str = "\
raw -> multiIf(startsWith(raw, '\"'), JSONExtractString(concat('[', raw, ']'), 1), raw = 'null' OR substring(raw, 1, 1) IN ('{', '['), '', raw) AS tag_value,
                 raw -> multiIf(raw IN ('', 'null', '\"\"'), '', startsWith(raw, '\"'), 'string', raw IN ('true', 'false'), 'bool', startsWith(raw, '{'), 'object', startsWith(raw, '['), 'array', 'number') AS tag_type,
                 raw -> multiIf(isNull(Tags), 'unknown', raw = '', 'absent', raw = 'null', 'null', raw = '\"\"', 'empty', 'value') AS tag_state";

/// The state of a tag that has a value.
const VALUE: &str = "value";

/// What an answer says for the text of a tag that has none.
pub const UNTAGGED: &str = "(untagged)";

/// What a statement reads of the tags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Read {
    /// So many keys, the first of which is the parameter `tag_0`.
    pub keys: usize,
    /// So many plain labels, the first of which is `plain_0`.
    pub plain: usize,
    /// The label of each key.
    pub labels: bool,
}

impl Read {
    /// The parts of the statement, each once.
    pub fn parts(self) -> Vec<String> {
        let Read {
            keys,
            plain,
            labels,
        } = self;
        let of_key = |number: usize| {
            format!("JSONExtractRaw(ifNull(Tags, ''), {{tag_{number}:String}}) AS tag_{number}")
        };
        let of_plain = |number: usize| {
            let numbered = |name: &str| format!("{name}_{number}");
            let text = PLAIN_TEXT.replace("{untagged}", UNTAGGED);
            let text = text.replace("plain_text_n", &numbered("plain_text"));
            text.replace("plain_n", &numbered("plain"))
        };
        let label_of = || {
            let taken = taken().map(|label| format!("'{label}'"));
            let taken = taken.collect::<Vec<_>>().join(", ");
            let label_of = LABEL_OF.replace("{plain}", PLAIN);
            label_of.replace("{taken}", &taken)
        };
        let said = (keys + plain > 0).then_some(SAID_OF_RAW.to_owned());
        let fold = (plain > 0 || labels).then_some(FOLD.to_owned());
        said.into_iter()
            .chain((0..keys).map(of_key))
            .chain(fold)
            .chain((0..plain).map(of_plain))
            .chain(labels.then(label_of))
            .collect()
    }
}

impl TagPart {
    /// What it says of the key of this number.
    pub fn expression(self, number: usize) -> String {
        let says = match self {
            TagPart::Value => "tag_value",
            TagPart::Type => "tag_type",
            TagPart::State => "tag_state",
            TagPart::Plain => return format!("plain_{number}"),
        };
        format!("{says}(tag_{number})")
    }

    /// What stands before a filter's comparison of `value`: a filter on the
    /// text of a tag holds only where it has one. A plain label has a value
    /// for every line.
    pub fn before_comparison(self, value: &str) -> String {
        match self {
            TagPart::Value => format!("{value} != '' AND "),
            TagPart::Type | TagPart::State | TagPart::Plain => String::new(),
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

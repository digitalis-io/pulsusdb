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

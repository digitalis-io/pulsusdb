//! What the tests of a question share: sources as `deliveries_found` gives
//! them, and rows as `kilograms` does.

use chrono::NaiveDateTime;
use pulsus_language::period::Range;
use pulsus_model::{LabelMatcher, MatchOp};
use serde_json::json;

use super::figures::{FigureRow, Figures};
use super::question::{Filters, Question, SourceRow, Times};
use crate::testing::{MANIFEST_1, with};

pub const BOTH_BASES: &[&str] = &["location", "market"];

/// Of a time such as `2026-12-28 12:00:00`, or of a day.
pub fn ms(time: &str) -> i64 {
    let whole = match time.contains(' ') {
        true => time.to_owned(),
        false => format!("{time} 00:00:00"),
    };
    let time = NaiveDateTime::parse_from_str(&whole, "%Y-%m-%d %H:%M:%S").expect("a time");
    time.and_utc().timestamp_millis()
}

pub fn times(from: &str, until: &str, now: &str) -> Times {
    let range = Range {
        from_ms: ms(from),
        until_ms: ms(until),
    };
    Times::of(range, ms(now)).expect("the range picks something")
}

fn texts(texts: &[&str]) -> Vec<String> {
    texts.iter().map(|text| (*text).to_owned()).collect()
}

/// A source that has begun nothing.
pub fn source(provider: &str, bases: &[&str], published_by_day: u32) -> SourceRow {
    let manifest = json!({"provider": provider, "published_by_day": published_by_day,
        "publishes": {"bases": bases, "scopes_in": "one_row"}});
    SourceRow {
        source_id: format!("{provider}-main"),
        manifest: with(MANIFEST_1, manifest).to_string(),
        published: Vec::new(),
        begun: Vec::new(),
    }
}

impl SourceRow {
    /// The same with `account`'s deliveries of `months`, all on `bases`. The
    /// epoch of each is its month's number.
    pub fn with(mut self, account: &str, months: &[u32], bases: &[&str]) -> SourceRow {
        let manifest: serde_json::Value = serde_json::from_str(&self.manifest).expect("JSON");
        let provider = manifest["provider"].as_str().expect("a text").to_owned();
        let place = self
            .published
            .iter()
            .position(|published| published.1 == account);
        let place = place.unwrap_or_else(|| {
            let first = *months.iter().min().expect("a month");
            let new = (provider, account.to_owned(), first, Vec::new(), Vec::new());
            self.published.push(new);
            self.published.len() - 1
        });
        let published = &mut self.published[place];
        published.3.extend(texts(bases));
        let of_month = |month: &u32| (*month, u64::from(*month), texts(bases));
        published.4.extend(months.iter().map(of_month));
        self
    }

    pub fn beginning(mut self, account: &str, month: u32) -> SourceRow {
        self.begun.push((account.to_owned(), month));
        self
    }
}

pub fn filters(filters: &[(&str, MatchOp, &str)]) -> Filters {
    let matchers: Vec<LabelMatcher> = filters
        .iter()
        .map(|(key, op, value)| LabelMatcher {
            key: (*key).to_owned(),
            op: *op,
            value: (*value).to_owned(),
        })
        .collect();
    Filters::new(&matchers).expect("the filters are read")
}

pub fn question(times: &Times, rows: &[SourceRow]) -> Question {
    Question::new(times, &Filters::default(), rows).expect("the manifests are read")
}

/// All of a basis: so many kilograms in `months`.
pub fn whole(basis: &str, kilograms: &str, months: &[u32]) -> FigureRow {
    let zero = || "0".to_owned();
    FigureRow {
        whole: 1,
        basis: basis.to_owned(),
        total_kg: kilograms.to_owned(),
        months: months.to_vec(),
        by_label_kg: zero(),
        over_20_years_kg: zero(),
        labelled_co2_kg: zero(),
        ..FigureRow::default()
    }
}

pub fn part(labels: &[&str], basis: &str, kilograms: &str, months: &[u32]) -> FigureRow {
    FigureRow {
        whole: 0,
        labels: texts(labels),
        ..whole(basis, kilograms, months)
    }
}

pub fn figures(rows: Vec<FigureRow>) -> Figures {
    let (wholes, parts): (Vec<FigureRow>, Vec<FigureRow>) =
        rows.into_iter().partition(|row| row.whole == 1);
    Figures {
        wholes: wholes
            .into_iter()
            .map(|row| (row.basis.clone(), row))
            .collect(),
        parts,
        ..Figures::default()
    }
}

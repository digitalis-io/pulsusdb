//! What the tests of a question share: sources as `deliveries_found` gives
//! them, and rows as `kilograms` does.

use chrono::NaiveDateTime;
use pulsus_language::answer::{Answer, Series};
use pulsus_language::error::LanguageError;
use pulsus_language::form;
use pulsus_language::period::Range;
use pulsus_model::{LabelMatcher, MatchOp};
use pulsus_promql::plan::{DEFAULT_LOOKBACK_MS, PlanParams};
use serde_json::json;

use super::figures::{FigureRow, Figures};
use super::question::{Filters, Question, SourceRow, Times};
use super::render::{Asking, CarbonTables};
use super::{Asked, read};
use crate::reader::Project;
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
        reported: Vec::new(),
        reads: Vec::new(),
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
            let account = account.to_owned();
            let new = (provider, account, first, Vec::new(), Vec::new(), Vec::new());
            self.published.push(new);
            self.published.len() - 1
        });
        let published = &mut self.published[place];
        published.3.extend(texts(bases));
        let of_month = |month: &u32| (*month, u64::from(*month), texts(bases), Vec::new());
        published.4.extend(months.iter().map(of_month));
        self
    }

    /// The same with a row of each of `projects` in every delivery of
    /// `account`'s `months`.
    pub fn naming(mut self, account: &str, months: &[u32], projects: &[Project]) -> SourceRow {
        let published = self.published.iter_mut().find(|one| one.1 == account);
        let published = published.expect("the account is published");
        published.5.extend(projects.iter().cloned());
        for (month, _, _, named) in &mut published.4 {
            if months.contains(month) {
                named.extend(projects.iter().cloned());
            }
        }
        self
    }

    /// The same with an import that was begun, and read on 1 December.
    pub fn beginning(self, account: &str, month: u32) -> SourceRow {
        self.beginning_at(account, month, "2026-12-01")
    }

    pub fn beginning_at(mut self, account: &str, month: u32, read_at: &str) -> SourceRow {
        self.begun.push((account.to_owned(), month, ms(read_at)));
        self
    }

    /// The same, where the last read of `account`'s `month` came to `outcome`
    /// at `read_at`, and first did so at `since`.
    pub fn reading(
        mut self,
        account: &str,
        month: u32,
        outcome: &str,
        [read_at, since]: [&str; 2],
    ) -> SourceRow {
        let manifest: serde_json::Value = serde_json::from_str(&self.manifest).expect("JSON");
        let provider = manifest["provider"].as_str().expect("a text").to_owned();
        let whose = (provider.clone(), account.to_owned());
        self.reported.push(whose.clone());
        let (outcome, reason) = outcome.split_once(": ").unwrap_or((outcome, ""));
        let (outcome, reason) = (outcome.to_owned(), reason.to_owned());
        let (read_at, since) = (ms(read_at), ms(since));
        let read = (whose.0, whose.1, month, outcome, reason, read_at, since);
        self.reads.push(read);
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

/// The answer to `query`, asked at `now` for a range that ends at `until`, of
/// `rows`; no statement for figures is sent.
pub fn asked(
    query: &str,
    [until, now]: [&str; 2],
    most_series: u64,
    rows: &[SourceRow],
) -> Result<Answer, LanguageError> {
    let expr = pulsus_promql::parse(query).expect("it parses");
    let params = PlanParams {
        start_ms: ms(until),
        end_ms: ms(until),
        step_ms: 0,
        lookback_ms: DEFAULT_LOOKBACK_MS,
        experimental_functions: false,
    };
    let plan = pulsus_promql::plan(&expr, params).expect("it is planned");
    let asked = form::Asked {
        expr: &expr,
        plan: &plan,
        parameters: &[],
        tenant: "t1",
        now_ms: ms(now),
        most_series: None,
    };
    let form = read(&asked)?;
    let filters = Filters::new(&form.selector.matchers).expect("the filters are read");
    let tables = CarbonTables {
        database: "d".to_owned(),
        cluster: None,
        rows: "carbon_rows".to_owned(),
        most_series,
        are_missing: false,
    };
    let asking = Asking {
        tenant: "t1",
        tables: &tables,
    };
    match Asked::new(&asked, &form, filters, asking) {
        Ok(question) => question.compiled(rows)?.answer(None, None),
        Err(answer) => Ok(answer),
    }
}

/// Each series as its labels and its value.
pub fn series_of(answer: &Answer) -> Vec<String> {
    let text = |one: &Series| {
        let labels = one.labels.iter();
        let labels: Vec<String> = labels
            .map(|(name, value)| format!("{name}={value}"))
            .collect();
        format!("{}: {}", labels.join(", "), one.points[0].1)
    };
    answer.series.iter().map(text).collect()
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

//! What a create has to say of an account's month, and the sequence that
//! PulsusDB makes of it: a sender never counts its deliveries.

use chrono::{DateTime, Datelike, Days, Months, NaiveDate, NaiveDateTime};
use pulsus_delivery::create::{
    Delivery, Terms, content_hash, delivery_id, manifest, part_count, rows_per_part,
};
use pulsus_delivery::fields::{
    Field, NOT_YET, Object, Place, Refusal, optional, refused, required, text_of, texts_of,
    true_or_false, whole_number,
};
use serde_json::Value;

use crate::kind::CarbonQl;
use crate::version;

pub(crate) const FIELDS: &[Field] = &[
    required("delivery_id", delivery_id),
    required("scope", scope),
    required("cloud_time", cloud_time),
    required("read_at", utc_time),
    optional("method_version", method_version),
    required("mapping_version", whole_number),
    required("format", format_name),
    required("rows_per_part", rows_per_part::<CarbonQl>),
    required("row_count", whole_number),
    required("part_count", part_count),
    required("content_hash", content_hash),
    optional("validate_only", true_or_false),
    optional("manifest", manifest),
    refused("accounts", NOT_YET),
];

/// What a create says of emissions alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmissionTerms {
    pub month: Month,
    /// When the cloud made these figures, in Unix milliseconds.
    pub cloud_time: i64,
    /// As it was sent; `None` when the cloud names none.
    pub method_version: Option<String>,
    /// When the sender began to read the month, in Unix milliseconds.
    pub read_at: i64,
}

/// A create's body.
pub fn delivery(body: &[u8]) -> Result<Delivery<CarbonQl>, Refusal> {
    Delivery::parse(body)
}

/// The account whose month `delivery` is.
pub fn account(delivery: &Delivery<CarbonQl>) -> &str {
    delivery.scope.first().map_or("", String::as_str)
}

/// The month as it was sent.
pub fn month_name(delivery: &Delivery<CarbonQl>) -> &str {
    delivery.scope.get(1).map_or("", String::as_str)
}

pub(crate) fn terms(body: &Object) -> Terms<EmissionTerms> {
    let scope = texts_of(body, "scope");
    let method_version = body.get("method_version").and_then(Value::as_str);
    let own = EmissionTerms {
        month: month_of(&scope),
        cloud_time: time_of(body, "cloud_time"),
        method_version: method_version.map(str::to_owned),
        read_at: time_of(body, "read_at"),
    };
    let mapping_version = body["mapping_version"].as_u64().unwrap_or_default();
    Terms {
        scope,
        sequence: sequence(&own, mapping_version),
        own,
    }
}

/// The month of a scope that has passed its check.
pub(crate) fn month_of(scope: &[String]) -> Month {
    let month = scope.get(1).and_then(|month| Month::parse(month));
    month.unwrap_or_default()
}

/// A time that has passed its check.
pub(crate) fn time_of(body: &Object, name: &str) -> i64 {
    time(&text_of(body, name)).unwrap_or_default()
}

/// Method version, the cloud's time, mapping version: the later delivery is
/// the one whose sequence is higher, compared from the left.
fn sequence(terms: &EmissionTerms, mapping_version: u64) -> Vec<u64> {
    let of_method = terms.method_version.as_deref().and_then(version::numbers);
    let mut sequence = of_method.unwrap_or_default().to_vec();
    sequence.extend([terms.cloud_time.unsigned_abs(), mapping_version]);
    sequence
}

/// How far a time that is sent may be ahead of PulsusDB's clock.
const AHEAD_MS: i64 = 5 * 60 * 1000;

/// What a new delivery has to satisfy; `now` is in Unix milliseconds.
pub(crate) fn against(delivery: &Delivery<CarbonQl>, now: i64) -> Result<(), Refusal> {
    is_past("cloud_time", delivery.own.cloud_time, now)?;
    is_past("read_at", delivery.own.read_at, now)
}

/// Whether the field `name` may say this time. One that is far ahead would
/// keep out what comes later.
pub(crate) fn is_past(name: &str, time: i64, now: i64) -> Result<(), Refusal> {
    match time > now + AHEAD_MS {
        true => Err(Refusal::new(name, "is in the future")),
        false => Ok(()),
    }
}

// --- Days and times ---

/// A month, by its first day and that of the next, as days since 1970.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Month {
    pub first: u16,
    pub next: u16,
}

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

impl Month {
    /// From `2026-11`.
    pub fn parse(text: &str) -> Option<Month> {
        let first = date(&format!("{text}-01"))?;
        Some(Month {
            first: days(first)?,
            next: days(first.checked_add_months(Months::new(1))?)?,
        })
    }

    /// Its first day, as a statement's parameter has it.
    pub(crate) fn first_day(self) -> String {
        date_of(self.first).to_string()
    }

    /// The month of that first day, such as `2026-11`.
    pub fn name_of(first: u16) -> String {
        date_of(first).format("%Y-%m").to_string()
    }

    /// How many months it is after `earlier`; below 0 if it is before it.
    pub(crate) fn after(self, earlier: Month) -> i32 {
        let number = |month: Month| {
            let first = date_of(month.first);
            first.year() * 12 + first.month0() as i32
        };
        number(self) - number(earlier)
    }

    /// When it begins, in Unix milliseconds.
    pub(crate) fn begin(self) -> i64 {
        i64::from(self.first) * DAY_MS
    }

    /// When it is over, in Unix milliseconds.
    fn end(self) -> i64 {
        i64::from(self.next) * DAY_MS
    }
}

/// Whether `text` has a digit wherever `shape` has a `0`, and is the same
/// elsewhere.
fn has_shape(text: &str, shape: &str) -> bool {
    let fits = |(byte, shape): (u8, u8)| match shape {
        b'0' => byte.is_ascii_digit(),
        _ => byte == shape,
    };
    text.len() == shape.len() && text.bytes().zip(shape.bytes()).all(fits)
}

fn date(text: &str) -> Option<NaiveDate> {
    has_shape(text, "0000-00-00").then(|| text.parse().ok())?
}

/// The day so many days after the beginning of 1970.
fn date_of(days: u16) -> NaiveDate {
    NaiveDate::default() + Days::new(days.into())
}

/// Since 1970.
fn days(date: NaiveDate) -> Option<u16> {
    let since = date.signed_duration_since(NaiveDate::default());
    since.num_days().try_into().ok()
}

/// A day such as `2026-11-01`, as days since 1970.
pub(crate) fn day(text: &str) -> Option<u16> {
    days(date(text)?)
}

/// A UTC time with at most three places after the second, in Unix
/// milliseconds.
fn time(text: &str) -> Option<i64> {
    let text = text.strip_suffix('Z')?;
    let (second, places) = text.split_once('.').unwrap_or((text, "0"));
    let has_places =
        (1..=3).contains(&places.len()) && places.bytes().all(|byte| byte.is_ascii_digit());
    if !has_places || !has_shape(second, "0000-00-00T00:00:00") {
        return None;
    }
    let time: NaiveDateTime = second.parse().ok()?;
    let milliseconds: i64 = format!("{places:0<3}").parse().ok()?;
    Some(time.and_utc().timestamp_millis() + milliseconds)
}

// --- The checks ---

pub(crate) fn scope(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    if let Some([Value::String(account), Value::String(month)]) =
        value.as_array().map(Vec::as_slice)
        && !account.is_empty()
        && Month::parse(month).is_some()
    {
        return Ok(());
    }
    place.refuse(r#"must be the account and the month, such as ["GB-1","2026-11"]"#)
}

pub(crate) fn utc_time(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str().and_then(time) {
        Some(_) => Ok(()),
        None => place.refuse("must be a UTC time such as 2026-12-16T06:00:00Z"),
    }
}

/// The scope stands before it in the list, and has passed.
pub(crate) fn cloud_time(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    utc_time(value, place)?;
    let sent = value.as_str().and_then(time).unwrap_or_default();
    let name = place.body["scope"][1].as_str().unwrap_or_default();
    let end = Month::parse(name).unwrap_or_default().end();
    if sent >= end {
        return Ok(());
    }
    let end = DateTime::from_timestamp_millis(end).unwrap_or_default();
    let end = end.format("%Y-%m-%dT%H:%M:%SZ");
    place.refuse(format!("must not be before {end}, the end of {name}"))
}

pub(crate) fn method_version(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str().and_then(version::numbers) {
        Some(_) => Ok(()),
        None => place.refuse(version::RULE),
    }
}

fn format_name(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some("ndjson") => Ok(()),
        _ => place.refuse("must be ndjson"),
    }
}

#[cfg(test)]
mod tests {
    use pulsus_delivery::answer::{CreateImport, Sent, create_import};
    use pulsus_delivery::catalogue::{Attempt, ImportRow};
    use serde_json::json;

    use super::*;
    use crate::testing::{CREATE_1, MANIFEST_1, with};

    fn refusal(others: Value) -> String {
        match delivery(with(CREATE_1, others).to_string().as_bytes()) {
            Ok(delivery) => format!("accepted: {delivery:?}"),
            Err(refusal) => refusal.to_string(),
        }
    }

    fn accepted(others: Value) -> Delivery<CarbonQl> {
        let sent = with(CREATE_1, others);
        delivery(sent.to_string().as_bytes()).unwrap_or_else(|why| panic!("{sent}: {why}"))
    }

    const DECEMBER_1: i64 = 1_796_083_200_000;

    /// T1.
    #[test]
    fn every_create_field() {
        let sent = accepted(json!({}));
        assert_eq!((account(&sent), month_name(&sent)), ("GB-1", "2026-11"));
        // 1 November 2026 and 1 December 2026.
        let month = Month {
            first: 20_758,
            next: 20_788,
        };
        assert_eq!(sent.own.month, month);
        assert_eq!(sent.own.cloud_time, 1_797_400_800_000);
        assert_eq!(sent.own.method_version.as_deref(), Some("17"));
        assert_eq!((sent.rows_per_part, sent.row_count), (100_000, 3));

        let scope = r#"scope: must be the account and the month, such as ["GB-1","2026-11"]"#;
        for sent in [
            json!(["GB-1"]),
            json!("GB-1"),
            json!(["", "2026-11"]),
            json!(["GB-1", "2026-11", "x"]),
            json!(["GB-1", "2026-13"]),
            json!(["GB-1", "2026-1"]),
            json!(["GB-1", "202611"]),
            json!(["GB-1", 202_611]),
        ] {
            assert_eq!(refusal(json!({"scope": sent})), scope, "{sent}");
        }
        let form = "cloud_time: must be a UTC time such as 2026-12-16T06:00:00Z";
        for sent in [
            json!("2026-12-16"),
            json!("2026-12-16T06:00:00"),
            json!("2026-12-16T06:00:00+00:00"),
            json!("2026-12-16T06:00:00.1234Z"),
            json!("2026-12-16T06:00:00.Z"),
            json!("2026-13-16T06:00:00Z"),
            json!(DECEMBER_1),
        ] {
            assert_eq!(refusal(json!({"cloud_time": sent})), form, "{sent}");
        }
        let early = "cloud_time: must not be before 2026-12-01T00:00:00Z, the end of 2026-11";
        let before = json!({"cloud_time": "2026-11-30T23:59:59Z"});
        assert_eq!(refusal(before), early);
        let at_end = accepted(json!({
            "cloud_time": "2026-12-01T00:00:00Z", "read_at": "2026-12-01T00:00:00Z",
        }));
        assert_eq!(at_end.own.cloud_time, DECEMBER_1);
        let in_places = accepted(json!({"cloud_time": "2026-12-01T00:00:00.25Z"}));
        assert_eq!(in_places.own.cloud_time, DECEMBER_1 + 250);

        let five_minutes = 300_000;
        assert_eq!(against(&at_end, DECEMBER_1 - five_minutes), Ok(()));
        let ahead = against(&at_end, DECEMBER_1 - five_minutes - 1);
        let ahead = ahead.map_err(|refusal| refusal.to_string());
        assert_eq!(ahead, Err("cloud_time: is in the future".to_owned()));
        let read_at = json!({
            "cloud_time": "2026-12-01T00:00:00Z", "read_at": "2026-12-01T00:05:00.001Z",
        });
        let read = accepted(read_at);
        assert_eq!(against(&read, DECEMBER_1 + 1), Ok(()));
        let ahead = against(&read, DECEMBER_1).map_err(|refusal| refusal.to_string());
        assert_eq!(ahead, Err("read_at: is in the future".to_owned()));

        let version = "method_version: must be one to three whole numbers, such as 17 or v3.0.1";
        for sent in [
            json!("1.2.3.4"),
            json!(""),
            json!("v"),
            json!("1."),
            json!("+1"),
            json!("3.0-beta"),
            json!(17),
            json!(null),
        ] {
            let told = refusal(json!({"method_version": sent}));
            assert_eq!(told, version, "{sent}");
        }
        for (others, text) in [
            (json!({"delivery_id": null}), "delivery_id: is required"),
            (json!({"scope": null}), "scope: is required"),
            (json!({"cloud_time": null}), "cloud_time: is required"),
            (
                json!({"mapping_version": null}),
                "mapping_version: is required",
            ),
            (json!({"format": "parquet"}), "format: must be ndjson"),
            (
                json!({"rows_per_part": 100_001}),
                "rows_per_part: must be a whole number from 1 to 100000",
            ),
            (
                json!({"part_count": 2}),
                "part_count: must be 1, for row_count 3 at rows_per_part 100000",
            ),
            (
                json!({"content_hash": "A"}),
                "content_hash: must be 64 lowercase hex digits",
            ),
            (json!({"validate_only": true}), "manifest: is required"),
            (json!({"manifest": {}}), "manifest: only with validate_only"),
            (json!({"read_at": null}), "read_at: is required"),
            (
                json!({"read_at": "2026-12-16"}),
                "read_at: must be a UTC time such as 2026-12-16T06:00:00Z",
            ),
            (json!({"accounts": []}), "accounts: not accepted yet"),
            (json!({"sequence": [1]}), "sequence: unknown field"),
            (json!({"dataset": "x"}), "dataset: unknown field"),
            (
                json!({"correction_style": "replacement"}),
                "correction_style: unknown field",
            ),
            (
                json!({"focus_version": "1.5"}),
                "focus_version: unknown field",
            ),
            (
                json!({"control_totals": {}}),
                "control_totals: unknown field",
            ),
            (json!({"top": 10}), "top: unknown field"),
        ] {
            assert_eq!(refusal(others), text);
        }
    }

    /// T2.
    #[test]
    fn the_sequence() {
        let of = |version: Option<&str>| {
            let mut sent = with(CREATE_1, json!({}));
            let object = sent.as_object_mut().expect("an object");
            object.remove("method_version");
            if let Some(version) = version {
                object.insert("method_version".to_owned(), json!(version));
            }
            let sent = delivery(sent.to_string().as_bytes());
            sent.expect("a delivery").sequence
        };
        let time = 1_797_400_800_000;
        assert_eq!(of(Some("v3.0.1")), [3, 0, 1, time, 1]);
        assert_eq!(of(Some("17")), [17, 0, 0, time, 1]);
        assert_eq!(of(None), [0, 0, 0, time, 1]);
        for (later, earlier) in [("10", "9"), ("v3.0.10", "v3.0.9"), ("3.1", "v3.0.9")] {
            let is_above = of(Some(later)) > of(Some(earlier));
            assert!(is_above, "{later} is above {earlier}");
        }
    }

    /// E2, E7 and E17: the text of the method version is part of what makes
    /// two creates the same, though `17` and `v17` are one in the sequence.
    #[test]
    fn what_makes_two_creates_the_same() {
        let of = |version: Option<&str>, others: &Value| {
            let mut sent = with(CREATE_1, others.clone());
            let object = sent.as_object_mut().expect("an object");
            object.remove("method_version");
            if let Some(version) = version {
                object.insert("method_version".to_owned(), json!(version));
            }
            sent.to_string()
        };
        let parsed = |content: &str| delivery(content.as_bytes()).expect("a delivery");
        let versions = [None, Some("0"), Some("17"), Some("v17"), Some("17.0")];

        let manifest: Value = serde_json::from_str(MANIFEST_1).expect("JSON");
        let trial = |name: &str, version| {
            let others = json!({"delivery_id": name, "validate_only": true, "manifest": manifest});
            parsed(&of(version, &others)).identity("t1", "gcp-main")
        };
        let mut trials = versions.map(|version| trial("a", version));
        assert_eq!(versions.map(|version| trial("b", version)), trials);
        trials.sort();
        let different = trials.windows(2).filter(|pair| pair[0] != pair[1]).count();
        assert_eq!(different, 4, "{trials:?}");

        let answered = |held: Option<&str>, sent: Option<&str>| {
            let content = of(held, &json!({}));
            let held = parsed(&content);
            let identity = held.identity("t1", "gcp-main");
            let held = Attempt::created(ImportRow {
                tenant_id: "t1".to_owned(),
                identity: identity.clone(),
                attempt: 1,
                source_id: "gcp-main".to_owned(),
                content_hash: held.content_hash,
                content,
                quarantine_reason: String::new(),
                validate_only: false,
                registered: Vec::new(),
                created_at: DECEMBER_1,
                claim_id: 1,
            });
            let sent = parsed(&of(sent, &json!({})));
            let sent = Sent {
                delivery: &sent,
                source_id: "gcp-main",
                identity: &identity,
                created_at: DECEMBER_1,
            };
            match create_import(&sent, Some(&held), None, None).expect("an answer") {
                CreateImport::Again(_) => "again",
                CreateImport::Conflict => "conflict",
                other => panic!("{other:?}"),
            }
        };
        for held in versions {
            for sent in versions {
                let expected = if held == sent { "again" } else { "conflict" };
                assert_eq!(answered(held, sent), expected, "{held:?}, {sent:?}");
            }
        }
    }
}

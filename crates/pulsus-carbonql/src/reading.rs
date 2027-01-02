//! What a sender says of a read that made no delivery: the fields of a
//! record, and whether it may be stored.

use pulsus_catalogue::claim::ClaimError;
use pulsus_delivery::answer::stored_manifest;
use pulsus_delivery::create::content_hash;
use pulsus_delivery::errors::DeliveryError;
use pulsus_delivery::fields::{
    Check, Field, Object, Place, Refusal, checked_body, optional, required, text_of, texts_of,
    whole_number,
};
use pulsus_delivery::import::Quarantine;
use pulsus_delivery::publish::{Candidate, Epoch, may_follow};
use pulsus_delivery::sources::NewestManifest;
use serde::Serialize;
use serde_json::Value;

use crate::kind::CarbonQl;
use crate::manifest::Manifest;
use crate::outcomes::{OUTCOMES, Outcome, UNCHANGED};
use crate::publication::{
    OTHER_SOURCE, Publication, PublicationRow, Sought, newest_in_order, owner, scope_key_of,
};
use crate::terms::{self, EmissionTerms, Month};

/// The month's content is not held: it has to be delivered.
pub const NOT_HELD: &str = "not_held";

const FIELDS: &[Field] = &[
    required("scope", terms::scope),
    required("outcome", outcome),
    required("read_at", terms::utc_time),
    optional("reason", reason),
    optional("method_version", |value, place| {
        of_unchanged(terms::method_version, value, place)
    }),
    optional("cloud_time", |value, place| {
        of_unchanged(terms::cloud_time, value, place)
    }),
    optional("mapping_version", |value, place| {
        of_unchanged(whole_number, value, place)
    }),
    optional("content_hash", |value, place| {
        of_unchanged(content_hash, value, place)
    }),
];

/// What `unchanged` has to have of these.
const NEEDED_BY_UNCHANGED: [&str; 3] = ["cloud_time", "mapping_version", "content_hash"];

/// The most characters of a sender's own reason.
const LONGEST_REASON: usize = 200;

fn outcome(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str().and_then(Outcome::named) {
        Some(_) => Ok(()),
        None => {
            let names = OUTCOMES.each_ref().map(|outcome| outcome.name);
            place.refuse(format!("must be one of {}", names.join(", ")))
        }
    }
}

fn reason(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    let sent = Outcome::named(&text_of(place.body, "outcome"));
    if !sent.is_some_and(|outcome| outcome.takes_reason) {
        let taking = OUTCOMES.iter().filter(|outcome| outcome.takes_reason);
        let names: Vec<&str> = taking.map(|outcome| outcome.name).collect();
        return place.refuse(format!("only with {}", names.join(", ")));
    }
    match value.as_str() {
        Some(text)
            if (1..=LONGEST_REASON).contains(&text.chars().count())
                && !text.chars().any(char::is_control) =>
        {
            Ok(())
        }
        _ => place.refuse(format!(
            "must be 1 to {LONGEST_REASON} characters, none of them a control character"
        )),
    }
}

/// `check`, for a field that belongs to `unchanged` alone.
fn of_unchanged(check: Check, value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match text_of(place.body, "outcome") == UNCHANGED {
        true => check(value, place),
        false => place.refuse("only with unchanged"),
    }
}

/// The content that an `unchanged` confirms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Confirmed {
    pub own: EmissionTerms,
    pub sequence: Vec<u64>,
    pub mapping_version: u64,
    pub content_hash: String,
}

/// One read of an account's month.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadRecord {
    /// The account and the month.
    pub scope: Vec<String>,
    pub month: Month,
    pub outcome: &'static Outcome,
    /// When the read began, in Unix milliseconds.
    pub read_at: i64,
    /// The sender's own; empty when it gave none.
    pub reason: String,
    /// Of an `unchanged` alone.
    pub confirmed: Option<Confirmed>,
}

impl ReadRecord {
    pub fn parse(body: &[u8]) -> Result<ReadRecord, Refusal> {
        let (object, _) = checked_body(FIELDS, body)?;
        let outcome = Outcome::named(&text_of(&object, "outcome")).unwrap_or(&OUTCOMES[0]);
        if outcome.is_good() {
            let missing = NEEDED_BY_UNCHANGED
                .into_iter()
                .find(|name| !object.contains_key(*name));
            if let Some(name) = missing {
                return Err(Refusal::new(name, "is required"));
            }
        }
        let scope = texts_of(&object, "scope");
        Ok(ReadRecord {
            month: terms::month_of(&scope),
            scope,
            outcome,
            read_at: terms::time_of(&object, "read_at"),
            reason: text_of(&object, "reason"),
            confirmed: outcome.is_good().then(|| confirmed(&object)),
        })
    }

    /// What a new record has to satisfy; `now` is in Unix milliseconds.
    pub fn against(&self, now: i64) -> Result<(), Refusal> {
        if self.month.begin() > now {
            let must = format!("{} has not begun", self.scope[1]);
            return Err(Refusal::new("scope[1]", must));
        }
        terms::is_past("read_at", self.read_at, now)?;
        match &self.confirmed {
            Some(confirmed) => terms::is_past("cloud_time", confirmed.own.cloud_time, now),
            None => Ok(()),
        }
    }

    /// The manifest version it names; 0 when it names none.
    pub fn mapping_version(&self) -> u64 {
        let confirmed = self.confirmed.as_ref();
        confirmed.map_or(0, |confirmed| confirmed.mapping_version)
    }

    /// What is looked for among the rows of its account.
    pub fn sought(&self) -> Sought {
        Sought {
            outcome: self.outcome.name,
            read_at: self.read_at,
        }
    }

    fn sequence(&self) -> &[u64] {
        let confirmed = self.confirmed.as_ref();
        confirmed.map_or(&[], |confirmed| confirmed.sequence.as_slice())
    }

    fn content_hash(&self) -> &str {
        let confirmed = self.confirmed.as_ref();
        confirmed.map_or("", |confirmed| confirmed.content_hash.as_str())
    }

    /// Whether `stored` is this record of `source_id`.
    fn is(&self, source_id: &str, stored: &Publication) -> bool {
        stored.is_of(source_id, &self.scope)
            && stored.outcome == self.outcome.name
            && stored.read_at == self.read_at
            && stored.reason == self.reason
            && stored.sequence == self.sequence()
            && stored.content_hash == self.content_hash()
    }

    /// The row that holds it from `epoch` on.
    pub fn row(
        &self,
        tenant: &str,
        source: &Source,
        arrived_at: i64,
        epoch: Epoch,
    ) -> PublicationRow {
        let own = self.confirmed.as_ref().map(|confirmed| &confirmed.own);
        PublicationRow {
            tenant_id: tenant.to_owned(),
            epoch: epoch.number,
            source_id: source.source_id.clone(),
            scope: self.scope.clone(),
            scope_key: self.scope_key(source),
            sequence: self.sequence().to_vec(),
            mapping_version: self.mapping_version(),
            identity: String::new(),
            attempt: 0,
            batches: Vec::new(),
            row_count: 0,
            provider: source.provider.clone(),
            billing_account_id: self.scope[0].clone(),
            usage_month: self.month.first,
            bases: Vec::new(),
            method_version: own
                .and_then(|own| own.method_version.clone())
                .unwrap_or_default(),
            cloud_time: own.map_or(0, |own| own.cloud_time),
            outcome: self.outcome.name.to_owned(),
            read_at: self.read_at,
            reason: self.reason.clone(),
            content_hash: self.content_hash().to_owned(),
            sub_accounts: Vec::new(),
            arrived_at,
            published_at: epoch.published_at,
            claim_id: epoch.claim_id,
        }
    }

    pub fn scope_key(&self, source: &Source) -> u128 {
        scope_key_of(Some(&source.provider), &self.scope[0])
    }
}

fn confirmed(object: &Object) -> Confirmed {
    let terms = terms::terms(object);
    Confirmed {
        own: terms.own,
        sequence: terms.sequence,
        mapping_version: object["mapping_version"].as_u64().unwrap_or_default(),
        content_hash: text_of(object, "content_hash"),
    }
}

/// What a record needs to know of the source that sent it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub source_id: String,
    /// That of every manifest of it.
    pub provider: String,
    /// Its newest mapping version.
    pub newest: u64,
}

impl Source {
    /// From what is registered of `source_id` and of the version that
    /// `record` names.
    pub fn of(
        source_id: &str,
        found: &NewestManifest,
        record: &ReadRecord,
    ) -> Result<Source, DeliveryError> {
        if found.registration().is_none() {
            return Err(DeliveryError::NoSource(source_id.to_owned()));
        }
        let Some(newest) = found.newest_version() else {
            return Err(DeliveryError::NoManifest(source_id.to_owned()));
        };
        if record.confirmed.is_some() && found.named_manifest().is_none() {
            let must = format!("version {} is not registered", record.mapping_version());
            return Err(Refusal::new("mapping_version", must).into());
        }
        let manifest: Result<Manifest, ClaimError> =
            stored_manifest::<CarbonQl>(&found.newest_content);
        Ok(Source {
            source_id: source_id.to_owned(),
            provider: manifest?.provider,
            newest,
        })
    }
}

/// What becomes of a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MayRecord {
    /// It is stored already.
    Again,
    Refused(Quarantine),
    /// It gets a row of its own.
    New,
}

/// Whether `record` is stored. `of_account` are the rows of its account, the
/// newest first.
pub fn may_record(source: &Source, of_account: &[Publication], record: &ReadRecord) -> MayRecord {
    let source_id = source.source_id.as_str();
    let mut stored = of_account.iter();
    if stored.any(|stored| record.is(source_id, stored)) {
        return MayRecord::Again;
    }
    if owner(of_account).is_some_and(|owner| owner != source_id) {
        return MayRecord::Refused(Quarantine::Own(OTHER_SOURCE));
    }
    match &record.confirmed {
        Some(confirmed) => confirms(source, of_account, record, confirmed),
        None => MayRecord::New,
    }
}

/// Whether what an `unchanged` names is what the month has.
fn confirms(
    source: &Source,
    of_account: &[Publication],
    record: &ReadRecord,
    confirmed: &Confirmed,
) -> MayRecord {
    let newest = newest_in_order(of_account, &source.source_id, &record.scope);
    let candidate = Candidate {
        mapping_version: confirmed.mapping_version,
        sequence: &confirmed.sequence,
        created_at: 0,
        identity: "",
        attempt: 0,
    };
    let active = newest.map(Publication::candidate);
    let has_this_content = |row: &Publication| row.content_hash == confirmed.content_hash;
    match may_follow(Some(source.newest), active.as_ref(), &candidate) {
        // The revision that is in force may be read again.
        Err(Quarantine::SequenceConflict) if newest.is_some_and(has_this_content) => {}
        Err(why) => return MayRecord::Refused(why),
        Ok(()) => {}
    }
    let held = of_account
        .iter()
        .find(|row| row.is_delivery() && row.is_of(&source.source_id, &record.scope));
    let is_held = held.is_some_and(|held| {
        has_this_content(held) && versions(&held.sequence) == versions(&confirmed.sequence)
    });
    match is_held {
        true => MayRecord::New,
        false => MayRecord::Refused(Quarantine::Own(NOT_HELD)),
    }
}

/// A sequence without the cloud's time: of the method and of the mapping.
fn versions(sequence: &[u64]) -> (&[u64], Option<&u64>) {
    (&sequence[..sequence.len().min(3)], sequence.last())
}

/// What a record is answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Recorded {
    state: &'static str,
    reason: Option<&'static str>,
    /// That of the month once this is answered; `None` too where the account
    /// is another source's.
    active_sequence: Option<Vec<u64>>,
}

impl Recorded {
    pub fn of(
        decided: MayRecord,
        source: &Source,
        of_account: &[Publication],
        record: &ReadRecord,
    ) -> Recorded {
        let newest = newest_in_order(of_account, &source.source_id, &record.scope);
        let before = newest.map(|newest| newest.sequence.clone());
        let confirmed = record.confirmed.as_ref();
        let (reason, active_sequence) = match decided {
            MayRecord::Again => (None, before),
            MayRecord::New => {
                let own = confirmed.map(|confirmed| confirmed.sequence.clone());
                (None, own.or(before))
            }
            MayRecord::Refused(Quarantine::Own(OTHER_SOURCE)) => (Some(OTHER_SOURCE), None),
            MayRecord::Refused(why) => (Some(why.reason()), before),
        };
        Recorded {
            state: match reason {
                None => "recorded",
                Some(_) => "refused",
            },
            reason,
            active_sequence,
        }
    }
}

impl MayRecord {
    pub fn status(self) -> u16 {
        match self {
            MayRecord::Again => 200,
            MayRecord::New => 201,
            MayRecord::Refused(_) => 409,
        }
    }
}

// --- What is asked of what is held ---

/// The most months that one question may be about.
const MOST_MONTHS: i32 = 36;

/// The first and the last month of a question about what is held, from the
/// fields of its address.
pub fn months_asked(asked: &[(String, String)]) -> Result<[Month; 2], Refusal> {
    let month = |name: &str| {
        let Some((_, text)) = asked.iter().find(|(sent, _)| sent == name) else {
            return Err(Refusal::new(name, "is required"));
        };
        let must = || Refusal::new(name, "must be a month such as 2026-11");
        Month::parse(text).ok_or_else(must)
    };
    let (from, to) = (month("from")?, month("to")?);
    match to.after(from) {
        ..0 => Err(Refusal::new("to", "must not be before from")),
        MOST_MONTHS.. => Err(Refusal::new(
            "to",
            format!("at most {MOST_MONTHS} months from from"),
        )),
        _ => Ok([from, to]),
    }
}

#[cfg(test)]
mod tests {
    use pulsus_delivery::publish::Contender;
    use serde_json::json;

    use super::*;
    use crate::outcomes::DELIVERED;
    use crate::publication::may_publish;
    use crate::testing::{CREATE_1, HASH_1, MANIFEST_1, UNCHANGED_1, with};

    /// 28 December 2026, 06:00 UTC.
    const READ_AT: i64 = 1_798_437_600_000;
    const MINUTE: i64 = 60_000;
    /// The cloud's time of the example.
    const TIME: u64 = 1_797_400_800_000;
    const OTHER_HASH: &str = "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e";

    fn refusal(sent: &Value) -> String {
        match ReadRecord::parse(sent.to_string().as_bytes()) {
            Ok(record) => format!("accepted: {record:?}"),
            Err(refusal) => refusal.to_string(),
        }
    }

    fn accepted(sent: &Value) -> ReadRecord {
        let parsed = ReadRecord::parse(sent.to_string().as_bytes());
        parsed.unwrap_or_else(|why| panic!("{sent}: {why}"))
    }

    fn unchanged(others: Value) -> Value {
        with(UNCHANGED_1, others)
    }

    fn of_outcome(outcome: &str) -> Value {
        json!({
            "scope": ["GB-1", "2026-11"], "outcome": outcome, "read_at": "2026-12-28T06:00:00Z",
        })
    }

    fn of_outcome_with(outcome: &str, name: &str, value: Value) -> Value {
        let mut sent = of_outcome(outcome);
        sent[name] = value;
        sent
    }

    fn without(name: &str) -> Value {
        let mut sent = unchanged(json!({}));
        sent.as_object_mut().expect("an object").remove(name);
        sent
    }

    /// T1.
    #[test]
    fn every_field_of_a_record() {
        let bad = [
            "denied",
            "read_failed",
            "not_whole",
            "not_listed",
            "not_in_export",
            "gone",
            "empty_answer",
            "not_yet_published",
        ];
        for name in bad {
            let record = accepted(&of_outcome(name));
            assert_eq!(record.outcome.name, name);
            assert_eq!(record.scope, ["GB-1", "2026-11"]);
            assert_eq!((record.read_at, record.reason.as_str()), (READ_AT, ""));
            assert_eq!(record.confirmed, None, "{name}");
        }
        let record = accepted(&unchanged(json!({})));
        let confirmed = record.confirmed.expect("what it confirms");
        assert_eq!(confirmed.sequence, [17, 0, 0, TIME, 1]);
        assert_eq!(confirmed.content_hash, HASH_1);
        let record = accepted(&without("method_version"));
        let confirmed = record.confirmed.expect("what it confirms");
        assert_eq!(confirmed.sequence, [0, 0, 0, TIME, 1]);
        assert_eq!(confirmed.own.method_version, None);

        let outcomes = "outcome: must be one of unchanged, denied, read_failed, not_whole, \
                        not_listed, not_in_export, gone, empty_answer, not_yet_published";
        let scope = r#"scope: must be the account and the month, such as ["GB-1","2026-11"]"#;
        let reason = "reason: must be 1 to 200 characters, none of them a control character";
        let time = "must be a UTC time such as 2026-12-16T06:00:00Z";
        let why = |reason: &str| of_outcome_with("read_failed", "reason", json!(reason));
        for (sent, text) in [
            (without("scope"), "scope: is required"),
            (unchanged(json!({"scope": ["GB-1"]})), scope),
            (without("outcome"), "outcome: is required"),
            (of_outcome("delivered"), outcomes),
            (of_outcome("lost"), outcomes),
            (without("read_at"), "read_at: is required"),
            (
                of_outcome_with("denied", "read_at", json!("yesterday")),
                &format!("read_at: {time}"),
            ),
            (
                of_outcome_with("denied", "reason", json!("x")),
                "reason: only with read_failed",
            ),
            (
                unchanged(json!({"reason": "x"})),
                "reason: only with read_failed",
            ),
            (why(""), reason),
            (why(&"é".repeat(201)), reason),
            (why("one\ntwo"), reason),
            (without("cloud_time"), "cloud_time: is required"),
            (without("mapping_version"), "mapping_version: is required"),
            (without("content_hash"), "content_hash: is required"),
            (
                unchanged(json!({"cloud_time": "x"})),
                &format!("cloud_time: {time}"),
            ),
            (
                unchanged(json!({"cloud_time": "2026-11-30T00:00:00Z"})),
                "cloud_time: must not be before 2026-12-01T00:00:00Z, the end of 2026-11",
            ),
            (
                unchanged(json!({"method_version": "v"})),
                "method_version: must be one to three whole numbers, such as 17 or v3.0.1",
            ),
            (
                unchanged(json!({"content_hash": "A"})),
                "content_hash: must be 64 lowercase hex digits",
            ),
            (
                of_outcome_with("denied", "sequence", json!([1])),
                "sequence: unknown field",
            ),
        ] {
            assert_eq!(refusal(&sent), text, "{sent}");
        }
        let all = unchanged(json!({}));
        for name in [
            "method_version",
            "cloud_time",
            "mapping_version",
            "content_hash",
        ] {
            let sent = of_outcome_with("denied", name, all[name].clone());
            assert_eq!(refusal(&sent), format!("{name}: only with unchanged"));
        }
        for reason in ["é".repeat(200), "file 2 of 3 could not be read".to_owned()] {
            assert_eq!(accepted(&why(&reason)).reason, reason);
        }

        let told = |sent: &Value, now: i64| {
            let told = accepted(sent).against(now);
            told.err().map(|refusal| refusal.to_string())
        };
        let denied = of_outcome("denied");
        assert_eq!(told(&denied, READ_AT - 5 * MINUTE), None);
        let ahead = Some("read_at: is in the future".to_owned());
        assert_eq!(told(&denied, READ_AT - 5 * MINUTE - 1), ahead);
        let of_month = |month: &str| with(&denied.to_string(), json!({"scope": ["GB-1", month]}));
        assert_eq!(told(&of_month("2026-12"), READ_AT), None);
        let next = Some("scope[1]: 2027-01 has not begun".to_owned());
        assert_eq!(told(&of_month("2027-01"), READ_AT), next);
        let of_later = unchanged(json!({"cloud_time": "2026-12-28T06:05:00.001Z"}));
        let ahead = Some("cloud_time: is in the future".to_owned());
        assert_eq!(told(&of_later, READ_AT), ahead);
    }

    /// A row of `source_id`, as its account has it.
    fn stored(source_id: &str, month: &str, outcome: &str, read_at: i64) -> Publication {
        Publication {
            epoch: 1,
            identity: String::new(),
            attempt: 0,
            sequence: Vec::new(),
            arrived_at: 0,
            source_id: source_id.to_owned(),
            scope: vec!["GB-1".to_owned(), month.to_owned()],
            outcome: outcome.to_owned(),
            read_at,
            content_hash: String::new(),
            reason: String::new(),
        }
    }

    /// The same with a sequence and a content.
    fn with_content(row: Publication, sequence: [u64; 5], content_hash: &str) -> Publication {
        Publication {
            sequence: sequence.to_vec(),
            content_hash: content_hash.to_owned(),
            ..row
        }
    }

    const MAIN: &str = "gcp-main";

    fn delivered(sequence: [u64; 5], content_hash: &str) -> Publication {
        let row = stored(MAIN, "2026-11", DELIVERED, 0);
        Publication {
            identity: "one".to_owned(),
            attempt: 1,
            ..with_content(row, sequence, content_hash)
        }
    }

    fn source(newest: u64) -> Source {
        Source {
            source_id: MAIN.to_owned(),
            provider: "gcp".to_owned(),
            newest,
        }
    }

    /// What a record comes to: its state or reason, and the sequence in force.
    fn outcome_of(newest: u64, of_account: &[Publication], sent: &Value) -> String {
        let record = accepted(sent);
        let source = source(newest);
        let decided = may_record(&source, of_account, &record);
        let answer = Recorded::of(decided, &source, of_account, &record);
        let answer = serde_json::to_value(answer).expect("JSON");
        let word = match &answer["reason"] {
            Value::Null => &answer["state"],
            reason => reason,
        };
        let word = word.as_str().expect("a text");
        format!("{} {word} {}", decided.status(), answer["active_sequence"])
    }

    /// Whether a delivery with the example's sequence is let through.
    fn may_deliver(newest: u64, of_account: &[Publication]) -> Option<&'static str> {
        let delivery = terms::delivery(CREATE_1.as_bytes()).expect("a create");
        let import = Contender {
            source_id: MAIN,
            delivery: &delivery,
            created_at: 1,
            identity: "this",
            attempt: 1,
        };
        let kept_out = may_publish(Some(newest), of_account, &import).err();
        kept_out.map(|kept_out| kept_out.why.reason())
    }

    /// T2.
    #[test]
    fn what_may_be_recorded() {
        let own = [17, 0, 0, TIME, 1];
        let earlier = [17, 0, 0, TIME - 1, 1];
        let later = [17, 0, 0, TIME + 1, 1];
        let sent = unchanged(json!({}));
        let denied = of_outcome("denied");
        let of_two = |outcome: &str| stored("gcp-two", "2026-10", outcome, 0);
        let confirmed =
            |sequence, hash| with_content(stored(MAIN, "2026-11", UNCHANGED, 5), sequence, hash);
        let (at_own, at_earlier, at_later) = (
            format!("[17,0,0,{TIME},1]"),
            format!("[17,0,0,{},1]", TIME - 1),
            format!("[17,0,0,{},1]", TIME + 1),
        );
        // The same record, which another source's delivery has come after.
        let repeated = [
            of_two(DELIVERED),
            stored(MAIN, "2026-11", "denied", READ_AT),
        ];
        for (ctx, newest, of_account, sent, expected) in [
            (
                "nothing held",
                1,
                vec![],
                &denied,
                "201 recorded null".to_owned(),
            ),
            (
                "row 3, before row 4",
                1,
                repeated.to_vec(),
                &denied,
                "200 recorded null".to_owned(),
            ),
            (
                "row 3, an unchanged",
                1,
                vec![
                    with_content(stored(MAIN, "2026-11", UNCHANGED, READ_AT), own, HASH_1),
                    delivered(earlier, HASH_1),
                ],
                &sent,
                format!("200 recorded {at_own}"),
            ),
            (
                "the same but for its time",
                1,
                vec![stored(MAIN, "2026-11", "denied", READ_AT - 1)],
                &denied,
                "201 recorded null".to_owned(),
            ),
            (
                "the same of another source",
                1,
                vec![stored("gcp-two", "2026-11", "denied", READ_AT)],
                &denied,
                "201 recorded null".to_owned(),
            ),
            (
                "row 4, a failure",
                1,
                vec![of_two(DELIVERED)],
                &denied,
                "409 other_source null".to_owned(),
            ),
            (
                "row 4, before row 5",
                2,
                vec![of_two(DELIVERED), delivered(later, HASH_1)],
                &sent,
                "409 other_source null".to_owned(),
            ),
            (
                "row 5, an older manifest, before row 6",
                2,
                vec![delivered(own, OTHER_HASH)],
                &sent,
                format!("409 stale_sequence {at_own}"),
            ),
            (
                "row 5, a lower sequence, before row 7",
                1,
                vec![delivered(later, OTHER_HASH)],
                &sent,
                format!("409 stale_sequence {at_later}"),
            ),
            (
                "row 5, lower than an unchanged",
                1,
                vec![confirmed(later, HASH_1), delivered(earlier, HASH_1)],
                &sent,
                format!("409 stale_sequence {at_later}"),
            ),
            (
                "row 6, before row 7",
                1,
                vec![delivered(own, OTHER_HASH)],
                &sent,
                format!("409 sequence_conflict {at_own}"),
            ),
            (
                "row 7, nothing",
                1,
                vec![],
                &sent,
                "409 not_held null".to_owned(),
            ),
            (
                "row 7, a failure alone",
                1,
                vec![stored(MAIN, "2026-11", "denied", 1)],
                &sent,
                "409 not_held null".to_owned(),
            ),
            (
                "row 7, another content",
                1,
                vec![delivered(earlier, OTHER_HASH)],
                &sent,
                format!("409 not_held {at_earlier}"),
            ),
            (
                "row 7, another method",
                1,
                vec![delivered([16, 0, 0, TIME, 1], HASH_1)],
                &sent,
                format!("409 not_held [16,0,0,{TIME},1]"),
            ),
            (
                "row 8, equal",
                1,
                vec![delivered(own, HASH_1)],
                &sent,
                format!("201 recorded {at_own}"),
            ),
            (
                "row 8, higher",
                1,
                vec![delivered(earlier, HASH_1)],
                &sent,
                format!("201 recorded {at_own}"),
            ),
            (
                "row 8, after another unchanged",
                1,
                vec![confirmed(earlier, HASH_1), delivered(earlier, HASH_1)],
                &sent,
                format!("201 recorded {at_own}"),
            ),
            (
                "row 8, a failure beside a figure, older than its read",
                1,
                vec![Publication {
                    read_at: READ_AT + 1,
                    ..delivered(own, HASH_1)
                }],
                &denied,
                format!("201 recorded {at_own}"),
            ),
        ] {
            assert_eq!(outcome_of(newest, &of_account, sent), expected, "{ctx}");
        }

        // What is not held can be delivered with this sequence.
        let empty = [delivered([17, 0, 0, TIME - 1, 1], HASH_1)];
        let raised = unchanged(json!({"mapping_version": 2}));
        let told = outcome_of(2, &empty, &raised);
        assert_eq!(told, format!("409 not_held {at_earlier}"), "a new basis");
        for of_account in [
            vec![],
            vec![delivered(earlier, OTHER_HASH)],
            vec![delivered([16, 0, 0, TIME, 1], HASH_1)],
        ] {
            assert_eq!(may_deliver(1, &of_account), None, "{of_account:?}");
        }

        // Who has the account, asked by a record and by a delivery.
        for (ctx, of_account, is_others) in [
            ("a record alone", vec![of_two("denied")], false),
            ("a delivery", vec![of_two(DELIVERED)], true),
            (
                "a record after it",
                vec![of_two("denied"), of_two(DELIVERED)],
                true,
            ),
            (
                "our record after it",
                vec![stored(MAIN, "2026-10", "denied", 3), of_two(DELIVERED)],
                true,
            ),
        ] {
            let told = outcome_of(1, &of_account, &denied);
            assert_eq!(told.contains(OTHER_SOURCE), is_others, "{ctx}: {told}");
            let kept_out = may_deliver(1, &of_account);
            assert_eq!(kept_out == Some(OTHER_SOURCE), is_others, "{ctx}");
        }
    }

    /// Rows 1 and 2 of the decision.
    #[test]
    fn a_source_has_to_be_registered() {
        let found = |manifests: u64, named: &str| NewestManifest {
            registration: "{}".to_owned(),
            source_claims: 1,
            versions: manifests,
            newest: manifests,
            newest_content: MANIFEST_1.to_owned(),
            registered: u8::from(!named.is_empty()),
            manifest: named.to_owned(),
            ..NewestManifest::default()
        };
        let told = |found: &NewestManifest, sent: &Value| {
            let source = Source::of(MAIN, found, &accepted(sent));
            source.map_err(|refused| (refused.answer().status, refused.text()))
        };
        let (sent, denied) = (unchanged(json!({})), of_outcome("denied"));
        let none = NewestManifest::default();
        let no_source = Err((404, "no source gcp-main".to_owned()));
        assert_eq!(told(&none, &denied), no_source);
        let no_manifest = Err((400, "gcp-main has no manifest".to_owned()));
        assert_eq!(told(&found(0, ""), &sent), no_manifest);
        let not_registered = "mapping_version: version 1 is not registered".to_owned();
        assert_eq!(told(&found(2, ""), &sent), Err((400, not_registered)));
        assert_eq!(told(&found(2, ""), &denied), Ok(source(2)));
        assert_eq!(told(&found(2, MANIFEST_1), &sent), Ok(source(2)));
    }

    #[test]
    fn the_months_that_are_asked_for() {
        let told = |from: &str, to: &str| {
            let asked = [("from", from), ("to", to)];
            let asked = asked.map(|(name, value)| (name.to_owned(), value.to_owned()));
            match months_asked(&asked) {
                Ok(months) => months.map(Month::first_day).join(" "),
                Err(refusal) => refusal.to_string(),
            }
        };
        for (from, to, expected) in [
            ("2026-10", "2026-11", "2026-10-01 2026-11-01"),
            ("2024-01", "2026-12", "2024-01-01 2026-12-01"),
            ("2024-01", "2027-01", "to: at most 36 months from from"),
            ("2026-11", "2026-10", "to: must not be before from"),
            ("2026", "2026-10", "from: must be a month such as 2026-11"),
        ] {
            assert_eq!(told(from, to), expected);
        }
        let missing = months_asked(&[("from".to_owned(), "2026-10".to_owned())]);
        let missing = missing.map_err(|refusal| refusal.to_string());
        assert_eq!(missing, Err("to: is required".to_owned()));
    }
}

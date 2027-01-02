//! What one kind of data decides of its deliveries. Everything else is the
//! same for all of them, and nothing of it asks which kind it has.

use std::fmt::Debug;
use std::fs::File;
use std::time::Duration;

use pulsus_catalogue::claim::{CatalogueRow, CatalogueTables, StandingValues, Statement};
use pulsus_clickhouse::ChRow;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::answer::Registered;
use crate::catalogue::{StoredFault, Uuid};
use crate::create::{Delivery, Terms};
use crate::fields::{Field, Object, Refusal, SentFields};
use crate::log::Event;
use crate::part::{LineSink, PartRead, SinkError};
use crate::publications;
use crate::publish::{Contender, Epoch, KeptOut, Ready};

/// What every value that a kind defines can do.
pub trait Plain: Debug + Clone + PartialEq + Send + Sync + 'static {}

impl<Value: Debug + Clone + PartialEq + Send + Sync + 'static> Plain for Value {}

/// What a source's registration says.
pub trait SourceRegistration: Plain {
    fn source_id(&self) -> &str;
    /// Of the body's canonical form.
    fn sha256(&self) -> &str;
    /// Those that were sent.
    fn fields(&self) -> &SentFields;
}

/// What one version of a source's manifest says.
pub trait SourceManifest: Plain {
    fn mapping_version(&self) -> u64;
    /// Of the body's canonical form.
    fn sha256(&self) -> &str;
    /// Those that were sent.
    fn fields(&self) -> &SentFields;
}

/// How many lines of a delivery the servers of one shard hold.
pub trait LinesOfShard: ChRow {
    /// What a publication says of where its lines lie, such as their dates.
    type Extent: Plain;

    /// On the server that has the fewest.
    fn fewest(&self) -> u64;
    /// On the one that has the most.
    fn most(&self) -> u64;
    fn extent(shards: &[Self]) -> Self::Extent;
}

/// One publication of a scope, as a later delivery is compared with it.
pub trait EarlierPublication: Plain + Eq {
    /// Of a publication's row, the values of [`Self::COLUMNS`].
    type Read: StandingValues + Debug + Default;

    /// What is read of each publication of a scope.
    const COLUMNS: &'static str;

    /// The statement that reads the rows under one scope key, the newest
    /// first; `{columns}` stands for [`Self::COLUMNS`]. Every publication of a
    /// delivery is among them.
    const OF_SCOPE: &'static str = publications::OF_SCOPE;

    /// What a request looks for under the scope key beside those that
    /// [`Self::OF_SCOPE`] always answers.
    type Sought: Default + Send + Sync;

    /// Its parameters in [`Self::OF_SCOPE`].
    fn parameters(sought: &Self::Sought) -> Vec<(&'static str, String)>;

    fn of(epoch: u64, read: Self::Read) -> Self;
    fn identity(&self) -> &str;
    fn attempt(&self) -> u32;
    fn sequence(&self) -> &[u64];
}

/// What a row under an import's scope key is to the import.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SameScope {
    /// A delivery of the scope that the import would become the newest of.
    Delivery,
    /// No delivery: a later one is compared with its sequence alone.
    OrderOnly,
    /// Of another scope, or nothing that a delivery is compared with.
    No,
}

/// The lines of one part, and where they are stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedPart {
    pub tenant: String,
    pub source_id: String,
    /// The batch its lines are stored under.
    pub batch_id: Uuid,
    /// What the import's row has of the source ([`DataKind::registered`]).
    pub registered: Vec<String>,
    /// The ordinal of its first line, and how many lines it has to have.
    pub first_row: u64,
    pub row_count: u64,
    /// Whether the lines are stored, or their digests alone.
    pub stores_lines: bool,
}

/// One kind of data that is delivered.
pub trait DataKind: Plain + Copy + Eq {
    /// What the names of its tables and its routes begin with.
    const LANGUAGE: &'static str;
    /// Its query language's, as it is written.
    const NAME: &'static str;

    /// The table its lines go to, a whole name, without what its distributed
    /// form adds.
    const ROWS_TABLE: &'static str;
    /// The columns of a line, in the order in which a part's reader writes
    /// them.
    fn row_columns() -> Vec<&'static str>;

    /// The most lines a part may hold.
    const MOST_ROWS_PER_PART: u64;
    /// The most bytes of a part as it is sent.
    const MOST_PART_BYTES: u64;
    /// How long an import may wait for its commit.
    const OPEN_FOR: Duration;

    // --- The source ---

    type Registration: SourceRegistration;
    type Manifest: SourceManifest;

    fn registration(body: &[u8]) -> Result<Self::Registration, Refusal>;
    fn manifest(body: &[u8]) -> Result<Self::Manifest, Refusal>;

    /// Whether `manifest` may follow `newest`, which is the source's newest
    /// and of a lower version.
    fn keeps_meaning_of(manifest: &Self::Manifest, newest: &Self::Manifest) -> Result<(), Refusal>;

    // --- The create ---

    /// What it keeps of a create beside the fields that every kind has.
    type Own: Plain;

    /// Every field of a create, in the order in which they are checked.
    fn fields() -> &'static [Field];

    /// What a create says whose fields have passed their checks.
    fn terms(body: &Object) -> Terms<Self::Own>;

    /// What a new delivery has to satisfy; `now` is in Unix milliseconds.
    fn against(
        delivery: &Delivery<Self>,
        registration: &Self::Registration,
        manifest: &Self::Manifest,
        now: i64,
    ) -> Result<(), Refusal>;

    /// Whether two production deliveries with one ID and one content hash are
    /// the same one.
    fn same_delivery(held: &Delivery<Self>, sent: &Delivery<Self>) -> bool;

    /// What is delivered, in the identity of a validation.
    fn identifies(own: &Self::Own) -> Value;

    /// The texts that an import's row keeps of its source, so that no later
    /// request has to read the source again.
    fn registered(registration: &Self::Registration, manifest: &Self::Manifest) -> Vec<String>;

    // --- A part ---

    /// What a part is read by.
    type Plan: Send + 'static;
    /// What a part's row keeps of its lines.
    type Summary: Plain + Eq + Serialize + DeserializeOwned;

    /// `part` is one of `delivery`.
    fn plan(part: ExpectedPart, delivery: &Delivery<Self>, manifest: Self::Manifest) -> Self::Plan;

    /// Reads a part to its end, or to where it can be read no further.
    fn read_part(
        file: File,
        plan: &Self::Plan,
        sink: &mut impl LineSink,
    ) -> Result<PartRead<Self::Summary>, SinkError>;

    // --- The delivery as a whole ---

    /// What is wrong with it beside its content hash. No part has a fault.
    /// `registered` is what its import's row has of the source.
    fn verdict(
        delivery: &Delivery<Self>,
        registered: &[String],
        summaries: &[&Self::Summary],
    ) -> Vec<StoredFault>;

    /// The fields of its own at the end of an import's answer, as one struct;
    /// `()` for none.
    type Shown: Plain + Eq + Serialize;

    /// `summaries` are given once the delivery has been checked and no part
    /// has a fault.
    fn shown(summaries: Option<&[&Self::Summary]>) -> Self::Shown;

    // --- Its publication ---

    /// Among which of the tenant's publications it may find another of its
    /// scope.
    fn scope_key(source_id: &str, delivery: &Delivery<Self>, registered: &[String]) -> u128;

    type Held: LinesOfShard;
    /// Reads how many lines of these batches, which are `delivery`'s, each
    /// server holds.
    fn held(
        tables: &CatalogueTables,
        tenant: &str,
        source_id: &str,
        delivery: &Delivery<Self>,
        batches: &[Uuid],
    ) -> Statement;

    type PublicationRow: CatalogueRow + Plain + Eq;
    type Publication: EarlierPublication;

    /// The row by which `import` counts from `epoch` on. `earlier` are the
    /// publications of its scope, the newest first.
    fn publication(
        import: &Ready<'_, Self>,
        source: &Registered<Self>,
        earlier: &[Self::Publication],
        epoch: Epoch,
    ) -> Self::PublicationRow;

    /// What `publication`, found under the scope key of `delivery`, is to it.
    fn same_scope(
        publication: &Self::Publication,
        source_id: &str,
        delivery: &Delivery<Self>,
    ) -> SameScope;

    /// The reasons of its own for which [`Self::may_publish`] refuses.
    const OWN_REFUSALS: &'static [&'static str];

    /// Whether `import` may become its scope's. `newest_version` is the
    /// source's newest manifest, and `earlier` are all publications under
    /// the import's scope key, the newest first.
    fn may_publish(
        newest_version: Option<u64>,
        earlier: &[Self::Publication],
        import: &Contender<'_, Self>,
    ) -> Result<(), KeptOut>;

    // --- The log ---

    fn log(event: Event<'_>);
}

#[cfg(test)]
pub(crate) mod tests {
    use std::io::Read;

    use clickhouse::Row;
    use pulsus_catalogue::claim::{ClaimError, KeyColumn, standing_statement};
    use pulsus_clickhouse::ChError;
    use serde::Deserialize;
    use serde_json::json;

    use super::*;
    use crate::answer::{CreateImport, Sent, create_import};
    use crate::catalogue::{Attempt, DigestRow, HeldPart, ImportRow, attempts_statement};
    use crate::create::{
        ImportId, content_hash, delivery_id, key_of, manifest, part_count, rows_per_part,
    };
    use crate::errors::DeliveryError;
    use crate::fields::{
        Place, checked_body, in_order, optional, required, text_of, true_or_false, whole_number,
    };
    use crate::import::{EXPIRED, ImportState, ImportView, Quarantine, due_to_expire, ends};
    use crate::part::{Faults, LinesTable};
    use crate::publications::NewestEpoch;
    use crate::publish::{Next, may_follow, next, of_scope};
    use crate::register::keeps_meaning;
    use crate::sources::NewestManifest;
    use crate::verdict::Verdict;

    /// Notes: a part is lines of text, of which its row keeps the longest. A
    /// source sends them in its colour and, as its manifest says, in one form;
    /// each delivery is of one topic, which all its lines name.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct Note;

    const HOUR_MS: i64 = 60 * 60 * 1000;

    #[derive(Debug, Clone, PartialEq)]
    pub(crate) struct Registered {
        source_id: String,
        colour: String,
        /// What its notes may be of.
        topics: String,
        sha256: String,
        fields: SentFields,
    }

    impl SourceRegistration for Registered {
        fn source_id(&self) -> &str {
            &self.source_id
        }

        fn sha256(&self) -> &str {
            &self.sha256
        }

        fn fields(&self) -> &SentFields {
            &self.fields
        }
    }

    #[derive(Debug, Clone, PartialEq)]
    pub(crate) struct Mapping {
        version: u64,
        /// What a line of its notes is, such as a verse.
        form: String,
        sha256: String,
        fields: SentFields,
    }

    impl SourceManifest for Mapping {
        fn mapping_version(&self) -> u64 {
            self.version
        }

        fn sha256(&self) -> &str {
            &self.sha256
        }

        fn fields(&self) -> &SentFields {
            &self.fields
        }
    }

    fn some_text(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
        match value.as_str() {
            Some(text) if !text.is_empty() => Ok(()),
            _ => place.refuse("must be a text"),
        }
    }

    const REGISTRATION: &[Field] = &[
        required("source_id", some_text),
        required("colour", some_text),
        required("topics", some_text),
    ];
    const MAPPING: &[Field] = &[
        required("mapping_version", whole_number),
        required("form", some_text),
    ];
    const CREATE: &[Field] = &[
        required("delivery_id", delivery_id),
        required("topic", some_text),
        required("mapping_version", whole_number),
        required("rows_per_part", rows_per_part::<Note>),
        required("row_count", whole_number),
        required("part_count", part_count),
        required("content_hash", content_hash),
        optional("validate_only", true_or_false),
        optional("manifest", manifest),
    ];

    #[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
    pub(crate) struct Lines {
        fewest: u64,
        most: u64,
    }

    impl LinesOfShard for Lines {
        type Extent = ();

        fn fewest(&self) -> u64 {
            self.fewest
        }

        fn most(&self) -> u64 {
            self.most
        }

        fn extent(_: &[Lines]) {}
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) struct Published {
        epoch: u64,
        identity: String,
        attempt: u32,
        topic: String,
        source_id: String,
    }

    impl EarlierPublication for Published {
        type Read = (String, u32, String, String);

        const COLUMNS: &'static str = "identity, attempt, topic, source_id";

        type Sought = ();

        fn parameters((): &()) -> Vec<(&'static str, String)> {
            Vec::new()
        }

        fn of(epoch: u64, (identity, attempt, topic, source_id): Self::Read) -> Published {
            Published {
                epoch,
                identity,
                attempt,
                topic,
                source_id,
            }
        }

        fn identity(&self) -> &str {
            &self.identity
        }

        fn attempt(&self) -> u32 {
            self.attempt
        }

        fn sequence(&self) -> &[u64] {
            &[]
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
    pub(crate) struct PublishedRow {
        tenant_id: String,
        epoch: u64,
        scope_key: u128,
        identity: String,
        attempt: u32,
        topic: String,
        source_id: String,
        form: String,
        claim_id: u128,
    }

    impl CatalogueRow for PublishedRow {
        type Standing = (String, u32);

        const TABLE: &'static str = publications::TABLE;
        const KEY: &'static [KeyColumn] = publications::KEY;
        const STANDING: &'static str = "identity, attempt";

        fn key_values(&self) -> Vec<String> {
            vec![self.tenant_id.clone(), self.epoch.to_string()]
        }

        fn claim_id(&self) -> u128 {
            self.claim_id
        }

        fn with_standing(self, (identity, attempt): Self::Standing, claim_id: u128) -> Self {
            PublishedRow {
                identity,
                attempt,
                claim_id,
                ..self
            }
        }
    }

    impl DataKind for Note {
        const LANGUAGE: &'static str = "note";
        const NAME: &'static str = "NoteQL";

        const ROWS_TABLE: &'static str = "note_rows";

        fn row_columns() -> Vec<&'static str> {
            vec!["topic", "line"]
        }

        const MOST_ROWS_PER_PART: u64 = 10;
        const MOST_PART_BYTES: u64 = 1 << 10;
        const OPEN_FOR: Duration = Duration::from_secs(60 * 60);

        type Registration = Registered;
        type Manifest = Mapping;

        fn registration(body: &[u8]) -> Result<Registered, Refusal> {
            let (object, sha256) = checked_body(REGISTRATION, body)?;
            Ok(Registered {
                source_id: text_of(&object, "source_id"),
                colour: text_of(&object, "colour"),
                topics: text_of(&object, "topics"),
                sha256,
                fields: in_order(REGISTRATION, &object),
            })
        }

        fn manifest(body: &[u8]) -> Result<Mapping, Refusal> {
            let (object, sha256) = checked_body(MAPPING, body)?;
            Ok(Mapping {
                version: object["mapping_version"].as_u64().unwrap_or_default(),
                form: text_of(&object, "form"),
                sha256,
                fields: in_order(MAPPING, &object),
            })
        }

        fn keeps_meaning_of(manifest: &Mapping, newest: &Mapping) -> Result<(), Refusal> {
            match manifest.form == newest.form {
                true => Ok(()),
                false => {
                    let Mapping { version, form, .. } = newest;
                    let must = format!("must stay {form}, as in manifest {version}");
                    Err(Refusal::new("form", must))
                }
            }
        }

        /// The topic.
        type Own = String;

        fn fields() -> &'static [Field] {
            CREATE
        }

        fn terms(body: &Object) -> Terms<String> {
            Terms {
                scope: Vec::new(),
                sequence: Vec::new(),
                own: text_of(body, "topic"),
            }
        }

        fn against(
            delivery: &Delivery<Note>,
            registration: &Registered,
            _: &Mapping,
            _: i64,
        ) -> Result<(), Refusal> {
            match registration.topics.contains(&delivery.own) {
                true => Ok(()),
                false => Err(Refusal::new(
                    "topic",
                    format!("must be of {}", registration.topics),
                )),
            }
        }

        fn same_delivery(held: &Delivery<Note>, sent: &Delivery<Note>) -> bool {
            held.own == sent.own
        }

        fn identifies(_: &String) -> Value {
            json!("notes")
        }

        /// The colour, and the form.
        fn registered(registration: &Registered, manifest: &Mapping) -> Vec<String> {
            vec![registration.colour.clone(), manifest.form.clone()]
        }

        /// The part, and the topic of its delivery.
        type Plan = (ExpectedPart, String);
        /// The longest line.
        type Summary = String;

        fn plan(part: ExpectedPart, delivery: &Delivery<Note>, _: Mapping) -> Self::Plan {
            (part, delivery.own.clone())
        }

        fn read_part(
            mut file: File,
            (part, topic): &Self::Plan,
            _: &mut impl LineSink,
        ) -> Result<PartRead<String>, SinkError> {
            let mut text = String::new();
            file.read_to_string(&mut text).map_err(|_| SinkError)?;
            let longest = text.lines().max_by_key(|line| line.len());
            let mut faults = Faults::default();
            for (row_ordinal, line) in (part.first_row..).zip(text.lines()) {
                if !line.contains(topic.as_str()) {
                    faults.of_line(row_ordinal, "line", "of_another_topic");
                }
            }
            Ok(PartRead {
                row_count: text.lines().count() as u64,
                summary: longest.unwrap_or_default().to_owned(),
                faults,
            })
        }

        /// Its parts have to have one longest line, which goes by the name of
        /// the form.
        fn verdict(
            _: &Delivery<Note>,
            registered: &[String],
            summaries: &[&String],
        ) -> Vec<StoredFault> {
            let differ = summaries.windows(2).any(|pair| pair[0] != pair[1]);
            let fault = || (0, registered[1].clone(), "longest_line".to_owned());
            differ.then(fault).into_iter().collect()
        }

        type Shown = ();

        fn shown(_: Option<&[&String]>) {}

        fn scope_key(_: &str, _: &Delivery<Note>, registered: &[String]) -> u128 {
            key_of(&json!(registered[..1]))
        }

        type Held = Lines;

        fn held(
            tables: &CatalogueTables,
            _: &str,
            _: &str,
            delivery: &Delivery<Note>,
            _: &[Uuid],
        ) -> Statement {
            Statement {
                tables: Note::ROWS_TABLE.to_owned(),
                sql: tables.render("SELECT {topic:String}"),
                parameters: vec![("topic", delivery.own.clone())],
            }
        }

        type PublicationRow = PublishedRow;
        type Publication = Published;

        fn publication(
            import: &Ready<'_, Note>,
            source: &crate::answer::Registered<Note>,
            _: &[Published],
            epoch: Epoch,
        ) -> PublishedRow {
            PublishedRow {
                tenant_id: import.tenant.to_owned(),
                epoch: epoch.number,
                scope_key: Note::scope_key(import.source_id, import.delivery, import.registered),
                identity: import.id.identity.clone(),
                attempt: import.id.attempt,
                topic: import.delivery.own.clone(),
                source_id: import.source_id.to_owned(),
                form: source.named.as_ref().expect("its manifest").form.clone(),
                claim_id: epoch.claim_id,
            }
        }

        fn same_scope(publication: &Published, _: &str, delivery: &Delivery<Note>) -> SameScope {
            match publication.topic == delivery.own {
                true => SameScope::Delivery,
                false => SameScope::No,
            }
        }

        const OWN_REFUSALS: &'static [&'static str] = &["already_said"];

        fn may_publish(
            newest_version: Option<u64>,
            earlier: &[Published],
            import: &Contender<'_, Note>,
        ) -> Result<(), KeptOut> {
            may_follow(newest_version, None, &import.candidate())?;
            let of_topic = of_scope(earlier, import.source_id, import.delivery);
            match of_topic.deliveries.first() {
                None => Ok(()),
                Some(held) => Err(KeptOut {
                    why: Quarantine::Own("already_said"),
                    by_source: Some(held.source_id.clone()),
                }),
            }
        }

        fn log(_: Event<'_>) {}
    }

    const HASH: &str = "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e";
    const CREATED: i64 = 1_794_819_600_000;

    /// A create of two parts, with these fields as given.
    fn create(changes: &Value) -> String {
        let mut body = json!({
            "delivery_id": "n1",
            "topic": "cats",
            "mapping_version": 1,
            "rows_per_part": 10,
            "row_count": 11,
            "part_count": 2,
            "content_hash": HASH,
        });
        for (name, value) in changes.as_object().expect("an object") {
            body[name] = value.clone();
        }
        body.to_string()
    }

    fn delivery(changes: &Value) -> Delivery<Note> {
        Delivery::parse(create(changes).as_bytes()).expect("accepted")
    }

    fn refused(changes: &Value) -> String {
        let parsed = Delivery::<Note>::parse(create(changes).as_bytes());
        parsed.expect_err("refused").to_string()
    }

    fn mapping(version: u64, form: &str) -> Mapping {
        Note::manifest(stored(version, form).as_bytes()).expect("accepted")
    }

    /// The body of that manifest.
    fn stored(version: u64, form: &str) -> String {
        json!({"mapping_version": version, "form": form}).to_string()
    }

    /// What the catalogue says of a blue source, whose notes are verses.
    fn blue() -> crate::answer::Registered<Note> {
        let registration = br#"{"source_id":"desk","colour":"blue","topics":"cats, dogs"}"#;
        crate::answer::Registered {
            registration: Some(Note::registration(registration).expect("accepted")),
            newest: Some(1),
            named: Some(mapping(1, "verse")),
        }
    }

    fn sent<'a>(delivery: &'a Delivery<Note>, identity: &'a str) -> Sent<'a, Note> {
        Sent {
            delivery,
            source_id: "desk",
            identity,
            created_at: CREATED,
        }
    }

    /// The row that the create of `delivery` claims, with what it keeps of
    /// the blue source and of `earlier`.
    fn claimed(delivery: &Delivery<Note>, content: String, earlier: &[Published]) -> ImportRow {
        let identity = delivery.identity("t1", "desk");
        let source = blue();
        let answered = create_import(
            &sent(delivery, &identity),
            None,
            Some(&source),
            Some(earlier),
        );
        let CreateImport::Claim {
            attempt,
            quarantine,
            registered,
        } = answered.expect("accepted")
        else {
            panic!("an import of its own");
        };
        ImportRow {
            tenant_id: "t1".to_owned(),
            identity,
            attempt,
            source_id: "desk".to_owned(),
            content_hash: delivery.content_hash.clone(),
            content,
            quarantine_reason: quarantine
                .map_or("", |kept_out| kept_out.why.reason())
                .to_owned(),
            validate_only: false,
            registered,
            created_at: CREATED,
            claim_id: 1,
        }
    }

    /// The import of cats that stands, and its create.
    fn standing() -> (Delivery<Note>, Attempt<Note>) {
        let cats = delivery(&json!({}));
        let row = claimed(&cats, create(&json!({})), &[]);
        (cats, Attempt::created(row))
    }

    fn shown(attempt: &Attempt<Note>, delivery: &Delivery<Note>) -> Value {
        let id = ImportId {
            identity: attempt.identity.clone(),
            attempt: attempt.attempt,
        };
        let view = ImportView::of(&id, delivery, attempt, &[]);
        serde_json::to_value(&view).expect("JSON")
    }

    fn tables() -> CatalogueTables {
        CatalogueTables {
            database: "pulsus".to_owned(),
            language: Note::LANGUAGE,
            cluster: None,
            insert_quorum: 0,
            log_comment: None,
        }
    }

    struct Nowhere;

    impl LineSink for Nowhere {
        fn chunk(&mut self, _: bytes::Bytes) -> Result<(), SinkError> {
            Ok(())
        }

        fn insert_ends(&mut self, _: u64, _: Vec<u8>) -> Result<(), SinkError> {
            Ok(())
        }

        fn break_off(&mut self) -> Result<(), SinkError> {
            Ok(())
        }

        fn is_wanted(&self) -> Result<(), SinkError> {
            Ok(())
        }
    }

    /// `text` as an open file without a name.
    fn file_of(text: &str) -> File {
        let path = std::env::temp_dir().join(format!("pulsus-note-{}", std::process::id()));
        std::fs::write(&path, text).expect("the file is written");
        let file = File::open(&path).expect("the file");
        std::fs::remove_file(&path).expect("the file loses its name");
        file
    }

    /// A kind that differs from every other one in all that a kind decides.
    mod a_second_kind {
        use super::*;

        #[test]
        fn has_limits_and_fields_of_its_own() {
            assert_eq!(
                refused(&json!({"rows_per_part": 11, "part_count": 1})),
                "rows_per_part: must be a whole number from 1 to 10"
            );
            assert_eq!(
                refused(&json!({"dataset": "CostAndUsage"})),
                "dataset: unknown field"
            );
            let due = |waited| {
                let now = CREATED + waited;
                due_to_expire::<Note>(ImportState::Receiving, CREATED, now)
            };
            assert_eq!([HOUR_MS - 1, HOUR_MS].map(due), [false, true]);
        }

        #[test]
        fn keeps_its_meaning_by_its_own_rules() {
            let newest = |version, form: &str| NewestManifest {
                versions: version,
                newest: version,
                newest_content: stored(version, form),
                ..NewestManifest::default()
            };
            let told = |sent: &Mapping, newest: &NewestManifest| {
                let refused = keeps_meaning::<Note>(sent, newest).err();
                refused.map(|refused| (refused.answer().status, refused.text()))
            };
            let verse = newest(2, "verse");
            assert_eq!(told(&mapping(3, "verse"), &verse), None);
            assert_eq!(told(&mapping(1, "essay"), &NewestManifest::default()), None);
            // The newest sent again: its claim compares the two.
            assert_eq!(told(&mapping(2, "essay"), &verse), None);
            let text = "VERSION_CONFLICT: form: must stay verse, as in manifest 2";
            let refused = Some((409, text.to_owned()));
            assert_eq!(told(&mapping(3, "essay"), &verse), refused);
        }

        #[test]
        fn has_tables_of_its_own() {
            let (_, import) = standing();
            let tables = tables();
            let attempts = attempts_statement(&tables, "t1", &import.identity);
            assert_eq!(attempts.tables, "note_imports, note_import_steps");
            let key = ["t1", "n", "1"].map(str::to_owned);
            for sql in [
                attempts.sql,
                standing_statement::<ImportRow>(&tables, &key).sql,
            ] {
                let mut words = sql.split_whitespace();
                assert!(words.any(|word| word == "pulsus.note_imports"), "{sql}");
                assert!(!sql.contains("cost"), "{sql}");
            }
            assert_eq!(
                LinesTable::of::<Note>(Some("_all")),
                LinesTable {
                    name: "note_rows_all".to_owned(),
                    columns: vec!["topic", "line"],
                }
            );
            assert_eq!(tables.table(DigestRow::TABLE), "note_import_digests");
            let held = Note::held(&tables, "t1", "desk", &delivery(&json!({})), &[]);
            assert_eq!(held.parameters, [("topic", "cats".to_owned())]);
            let missing = ClaimError::Server(ChError::Server {
                code: 60,
                message: String::new(),
            });
            assert_eq!(
                DeliveryError::from(missing).of_kind::<Note>().text(),
                "SOURCE_UNAVAILABLE: this database was built without NoteQL"
            );
        }

        #[test]
        fn is_created_by_its_own_rules() {
            let (cats, mut import) = standing();
            let identity = import.identity.clone();
            assert_eq!(import.import.registered, ["blue", "verse"]);
            // As a request for its state finds it.
            let stored = import.delivery().expect("it was accepted");
            assert_eq!(
                Note::scope_key("desk", &stored, &import.import.registered),
                key_of(&json!(["blue"]))
            );

            let source = blue();
            let answer = |delivery: &Delivery<Note>, held: Option<&Attempt<Note>>| {
                let sent = sent(delivery, &identity);
                match create_import(&sent, held, Some(&source), Some(&[])) {
                    Ok(CreateImport::Again(_)) => "again".to_owned(),
                    Ok(CreateImport::Conflict) => "conflict".to_owned(),
                    Ok(other) => format!("{other:?}"),
                    Err(refused) => refused.text(),
                }
            };
            let birds = delivery(&json!({"topic": "birds"}));
            assert_eq!(answer(&birds, None), "topic: must be of cats, dogs");

            // Of one content hash, and another delivery.
            let dogs = delivery(&json!({"topic": "dogs"}));
            assert_eq!(answer(&cats, Some(&import)), "again");
            assert_eq!(answer(&dogs, Some(&import)), "conflict");
            import.steps = vec![crate::catalogue::Step {
                number: 1,
                outcome: EXPIRED.to_owned(),
                faults: Vec::new(),
                taken_at: CREATED,
            }];
            assert_eq!(answer(&dogs, Some(&import)), "conflict");
            assert_eq!(
                answer(&cats, Some(&import)),
                r#"Claim { attempt: 2, quarantine: None, registered: ["blue", "verse"] }"#
            );
        }

        #[test]
        fn is_checked_and_shown_by_its_own_rules() {
            let (cats, import) = standing();
            let part = |number, longest: &str| {
                HeldPart::<Note>::confirmed(number, longest.to_owned(), Vec::new(), 0)
            };
            let registered = &import.import.registered;
            let verdict = |second: &str| {
                let parts = [part(1, "the cat sat"), part(2, second)];
                Verdict::of(&cats, registered, &parts, Some(HASH)).expect("the hash is given")
            };
            assert_eq!(verdict("the cat sat"), Verdict::Validated);
            assert_eq!(
                verdict("a cat"),
                Verdict::Failed(vec![(0, "verse".to_owned(), "longest_line".to_owned())])
            );

            let second = ExpectedPart {
                tenant: "t1".to_owned(),
                source_id: "desk".to_owned(),
                batch_id: (1, 2),
                registered: registered.clone(),
                first_row: 11,
                row_count: 2,
                stores_lines: true,
            };
            let plan = Note::plan(second, &cats, mapping(1, "verse"));
            let file = file_of("two cats\na dog\n");
            let read = Note::read_part(file, &plan, &mut Nowhere).expect("read");
            let of_a_dog = (12, "line".to_owned(), "of_another_topic".to_owned());
            assert_eq!(read.faults.rows(), [of_a_dog]);

            let view = shown(&import, &cats);
            assert_eq!(view["state"], "receiving");
            assert_eq!(view.get("control_totals"), None);
        }

        /// T1.
        #[test]
        fn has_an_end_of_its_own() {
            let of_every_kind = ["expired", "failed", "stale_sequence", "sequence_conflict"];
            let expected = of_every_kind.into_iter().chain(["already_said"]);
            assert_eq!(ends::<Note>(), expected.collect::<Vec<_>>());
        }

        #[test]
        fn is_published_by_its_own_rules() {
            let (cats, mut import) = standing();
            let published = |epoch, identity: &str, topic: &str| Published {
                epoch,
                identity: identity.to_owned(),
                attempt: 1,
                topic: topic.to_owned(),
                source_id: "shelf".to_owned(),
            };
            // The newer one has the same scope key, and is of another scope.
            let of_cats = published(3, &import.identity, "cats");
            let under_key = [published(4, "another", "dogs"), of_cats];
            import.place_among(&cats, &under_key);
            assert_eq!(shown(&import, &cats)["state"], "published");

            let again = delivery(&json!({"delivery_id": "n2"}));
            let row = claimed(&again, create(&json!({"delivery_id": "n2"})), &under_key);
            let late = Attempt::created(row);
            let view = shown(&late, &again);
            assert_eq!(view["state"], "quarantined");
            assert_eq!(view["reason"], "already_said");

            // And once more before its publication.
            let id = ImportId {
                identity: late.identity.clone(),
                attempt: late.attempt,
            };
            let ready = Ready {
                tenant: "t1",
                source_id: "desk",
                id: &id,
                created_at: CREATED,
                delivery: &again,
                registered: &late.import.registered,
                parts: &[],
                extent: &(),
            };
            let four = NewestEpoch::confirmed(4, CREATED);
            let next_to =
                |under_key: &[Published]| next(&four, under_key, &blue(), &ready, CREATED, 7);
            let kept_out = KeptOut {
                why: Quarantine::Own("already_said"),
                by_source: Some("shelf".to_owned()),
            };
            assert_eq!(next_to(&under_key), Next::Refused(kept_out));
            let Next::Claim(row) = next_to(&under_key[..1]) else {
                panic!("only dogs are published");
            };
            assert_eq!((row.epoch, row.topic.as_str()), (5, "cats"));
            assert_eq!(
                (row.source_id.as_str(), row.form.as_str()),
                ("desk", "verse")
            );
        }
    }
}

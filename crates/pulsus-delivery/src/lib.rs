//! Deliveries: a source of data is registered, and what it has is sent in
//! parts, checked as a whole and published. So far only what the tests of
//! [`kind`] name is here, and nothing of it does anything.

pub mod kind;
pub mod log;

pub mod fields {
    use serde::Serialize;
    use serde_json::{Map, Value};

    #[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
    #[error("{field}: {must}")]
    pub struct Refusal {
        pub field: String,
        pub must: String,
    }

    impl Refusal {
        pub fn new(field: impl Into<String>, must: impl Into<String>) -> Self {
            let (field, must) = (field.into(), must.into());
            Refusal { field, must }
        }
    }

    pub type Object = Map<String, Value>;

    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct SentFields(pub Vec<(&'static str, Value)>);

    pub struct Place<'a>(std::marker::PhantomData<&'a ()>);

    impl Place<'_> {
        pub fn refuse(&self, _: &str) -> Result<(), Refusal> {
            todo!()
        }
    }

    pub type Check = fn(&Value, &Place<'_>) -> Result<(), Refusal>;

    pub struct Field;

    pub const fn required(_: &'static str, _: Check) -> Field {
        Field
    }

    pub const fn optional(_: &'static str, _: Check) -> Field {
        Field
    }

    pub fn checked_body(_: &[Field], _: &[u8]) -> Result<(Object, String), Refusal> {
        todo!()
    }

    pub fn in_order(_: &[Field], _: &Object) -> SentFields {
        todo!()
    }

    pub fn text_of(_: &Object, _: &str) -> String {
        todo!()
    }

    pub fn true_or_false(_: &Value, _: &Place<'_>) -> Result<(), Refusal> {
        todo!()
    }

    pub fn whole_number(_: &Value, _: &Place<'_>) -> Result<(), Refusal> {
        todo!()
    }
}

pub mod create {
    use serde_json::Value;

    use crate::fields::{Place, Refusal};
    use crate::kind::DataKind;

    pub struct Terms<Own> {
        pub scope: Vec<String>,
        pub sequence: Vec<u64>,
        pub own: Own,
    }

    #[derive(Debug, Clone, PartialEq)]
    pub struct Delivery<Kind: DataKind> {
        pub content_hash: String,
        pub own: Kind::Own,
    }

    impl<Kind: DataKind> Delivery<Kind> {
        pub fn parse(_: &[u8]) -> Result<Self, Refusal> {
            Err(Refusal::new("", ""))
        }

        pub fn identity(&self, _: &str, _: &str) -> String {
            todo!()
        }
    }

    #[derive(Debug)]
    pub struct ImportId {
        pub identity: String,
        pub attempt: u32,
    }

    pub fn key_of(_: &Value) -> u128 {
        todo!()
    }

    pub fn delivery_id(_: &Value, _: &Place<'_>) -> Result<(), Refusal> {
        todo!()
    }

    pub fn rows_per_part<Kind>(_: &Value, _: &Place<'_>) -> Result<(), Refusal> {
        todo!()
    }

    pub fn part_count(_: &Value, _: &Place<'_>) -> Result<(), Refusal> {
        todo!()
    }

    pub fn content_hash(_: &Value, _: &Place<'_>) -> Result<(), Refusal> {
        todo!()
    }

    pub fn manifest(_: &Value, _: &Place<'_>) -> Result<(), Refusal> {
        todo!()
    }
}

pub mod errors {
    use pulsus_catalogue::claim::ClaimError;

    use crate::fields::Refusal;

    #[derive(Debug)]
    pub struct DeliveryError;

    impl From<ClaimError> for DeliveryError {
        fn from(_: ClaimError) -> Self {
            DeliveryError
        }
    }

    impl From<Refusal> for DeliveryError {
        fn from(_: Refusal) -> Self {
            DeliveryError
        }
    }

    impl DeliveryError {
        #[must_use]
        pub fn of_kind<Kind>(self) -> Self {
            self
        }

        pub fn text(&self) -> String {
            todo!()
        }
    }
}

pub mod answer {
    use crate::catalogue::Attempt;
    use crate::create::Delivery;
    use crate::errors::DeliveryError;
    use crate::import::Quarantine;
    use crate::kind::DataKind;

    pub struct Registered<Kind: DataKind> {
        pub registration: Option<Kind::Registration>,
        pub newest: Option<u64>,
        pub named: Option<Kind::Manifest>,
    }

    pub struct Sent<'a, Kind: DataKind> {
        pub delivery: &'a Delivery<Kind>,
        pub source_id: &'a str,
        pub identity: &'a str,
        pub created_at: i64,
    }

    #[derive(Debug)]
    pub enum CreateImport<'a, Kind: DataKind> {
        Again(&'a Attempt<Kind>),
        Conflict,
        Claim {
            attempt: u32,
            quarantine: Option<Quarantine>,
            registered: Vec<String>,
        },
    }

    pub fn create_import<'a, Kind: DataKind>(
        _: &Sent<'_, Kind>,
        _: Option<&'a Attempt<Kind>>,
        _: Option<&Registered<Kind>>,
        _: Option<&[Kind::Publication]>,
    ) -> Result<CreateImport<'a, Kind>, DeliveryError> {
        todo!()
    }
}

pub mod catalogue {
    use clickhouse::Row;
    use pulsus_catalogue::claim::{CatalogueRow, CatalogueTables, KeyColumn, Statement, TENANT};
    use serde::{Deserialize, Serialize};

    use crate::create::Delivery;
    use crate::errors::DeliveryError;
    use crate::kind::DataKind;

    pub type Uuid = (u64, u64);
    pub type StoredFault = (u64, String, String);

    #[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
    pub struct ImportRow {
        pub tenant_id: String,
        pub identity: String,
        pub attempt: u32,
        pub source_id: String,
        pub content_hash: String,
        pub content: String,
        pub quarantine_reason: String,
        pub validate_only: bool,
        pub registered: Vec<String>,
        pub created_at: i64,
        pub claim_id: u128,
    }

    impl CatalogueRow for ImportRow {
        type Standing = (String,);

        const TABLE: &'static str = "imports";
        const KEY: &'static [KeyColumn] = &[TENANT];
        const STANDING: &'static str = "tenant_id";

        fn key_values(&self) -> Vec<String> {
            todo!()
        }

        fn claim_id(&self) -> u128 {
            todo!()
        }

        fn with_standing(self, _: Self::Standing, _: u128) -> Self {
            todo!()
        }
    }

    pub struct DigestRow;

    impl DigestRow {
        pub const TABLE: &'static str = "import_digests";
    }

    #[derive(Debug)]
    pub struct Import {
        pub registered: Vec<String>,
    }

    #[derive(Debug)]
    pub struct Step {
        pub number: u32,
        pub outcome: String,
        pub faults: Vec<StoredFault>,
        pub taken_at: i64,
    }

    #[derive(Debug)]
    pub struct Attempt<Kind: DataKind> {
        pub identity: String,
        pub attempt: u32,
        pub import: Import,
        pub steps: Vec<Step>,
        pub publications: Option<Vec<Kind::Publication>>,
    }

    impl<Kind: DataKind> Attempt<Kind> {
        pub fn created(_: ImportRow) -> Self {
            todo!()
        }

        pub fn delivery(&self) -> Result<Delivery<Kind>, DeliveryError> {
            todo!()
        }

        pub fn place_among(&mut self, _: &Delivery<Kind>, _: &[Kind::Publication]) {
            todo!()
        }
    }

    #[derive(Debug)]
    pub struct HeldPart<Kind: DataKind> {
        pub summary: Kind::Summary,
    }

    impl<Kind: DataKind> HeldPart<Kind> {
        pub fn confirmed(_: u64, _: Kind::Summary, _: Vec<StoredFault>, _: u64) -> Self {
            todo!()
        }
    }

    pub fn attempts_statement(_: &CatalogueTables, _: &str, _: &str) -> Statement {
        todo!()
    }
}

pub mod import {
    use serde::Serialize;

    use crate::catalogue::{Attempt, HeldPart};
    use crate::create::{Delivery, ImportId};
    use crate::kind::DataKind;

    pub const EXPIRED: &str = "expired";

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Quarantine {
        Own(&'static str),
    }

    impl Quarantine {
        pub const fn reason(self) -> &'static str {
            ""
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum ImportState {
        Receiving,
    }

    pub fn due_to_expire<Kind>(_: ImportState, _: i64, _: i64) -> bool {
        false
    }

    #[derive(Serialize)]
    #[serde(bound = "")]
    pub struct ImportView<Kind: DataKind> {
        own: Kind::Shown,
    }

    impl<Kind: DataKind> ImportView<Kind> {
        pub fn of(
            _: &ImportId,
            _: &Delivery<Kind>,
            _: &Attempt<Kind>,
            _: &[HeldPart<Kind>],
        ) -> Self {
            todo!()
        }
    }
}

pub mod part {
    use crate::kind::DataKind;

    #[derive(Debug, Default)]
    pub struct Faults(pub Vec<(u64, String, String)>);

    #[derive(Debug)]
    pub struct PartRead<Summary> {
        pub row_count: u64,
        pub summary: Summary,
        pub faults: Faults,
    }

    #[derive(Debug)]
    pub struct SinkError;

    pub trait LineSink {}

    #[derive(Debug, PartialEq, Eq)]
    pub struct LinesTable {
        pub name: String,
        pub columns: Vec<&'static str>,
    }

    impl LinesTable {
        pub fn of<Kind: DataKind>(_: Option<&str>) -> LinesTable {
            todo!()
        }
    }
}

pub mod publications {
    use pulsus_catalogue::claim::{KeyColumn, TENANT};

    pub const TABLE: &str = "publications";
    pub const KEY: &[KeyColumn] = &[TENANT];
}

pub mod publish {
    use crate::create::{Delivery, ImportId};
    use crate::import::Quarantine;
    use crate::kind::DataKind;

    pub struct Candidate;

    pub fn may_follow(
        _: Option<u64>,
        _: Option<&Candidate>,
        _: &Candidate,
    ) -> Result<(), Quarantine> {
        todo!()
    }

    pub struct Contender<'a, Kind: DataKind> {
        pub source_id: &'a str,
        pub delivery: &'a Delivery<Kind>,
    }

    impl<Kind: DataKind> Contender<'_, Kind> {
        pub fn candidate(&self) -> Candidate {
            todo!()
        }
    }

    pub fn of_scope<Kind: DataKind>(
        _: &[Kind::Publication],
        _: &str,
        _: &Delivery<Kind>,
    ) -> Vec<Kind::Publication> {
        todo!()
    }

    pub struct Ready<'a, Kind: DataKind> {
        pub tenant: &'a str,
        pub source_id: &'a str,
        pub id: &'a ImportId,
        pub delivery: &'a Delivery<Kind>,
        pub registered: &'a [String],
    }

    pub struct Epoch {
        pub number: u64,
        pub claim_id: u128,
    }
}

pub mod sources {
    pub struct NewestManifest;
}

pub mod verdict {
    use crate::catalogue::{HeldPart, StoredFault};
    use crate::create::Delivery;
    use crate::kind::DataKind;

    #[derive(Debug, PartialEq, Eq)]
    pub enum Verdict {
        Validated,
        Failed(Vec<StoredFault>),
    }

    impl Verdict {
        pub fn of<Kind: DataKind>(
            _: &Delivery<Kind>,
            _: &[HeldPart<Kind>],
            _: Option<&str>,
        ) -> Option<Verdict> {
            todo!()
        }
    }
}

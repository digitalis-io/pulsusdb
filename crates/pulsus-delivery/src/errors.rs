//! Why a request is refused, and how that is answered.

use std::fmt::Display;

use pulsus_catalogue::claim::ClaimError;
use pulsus_clickhouse::ChError;

use crate::fields::Refusal;
use crate::kind::DataKind;

/// Every refusal of a route behind the login.
#[derive(Debug, thiserror::Error)]
pub enum DeliveryError {
    #[error("{0}")]
    Tenant(#[from] pulsus_model::TenantError),
    #[error("the body is over 1 MiB")]
    BodyTooLarge,
    #[error("{0}")]
    Refused(#[from] Refusal),
    #[error("no source {0}")]
    NoSource(String),
    #[error("{0} has no manifest")]
    NoManifest(String),
    /// The ID is registered with other content: `source <id>`, `manifest <n>`.
    #[error("{0} is registered with other content")]
    OtherContent(String),
    #[error("manifest {asked} is below the newest, {newest}")]
    BelowNewest { asked: u64, newest: u64 },
    /// What the newest manifest says has to stay, in the kind's own words.
    #[error("{0}")]
    OtherMeaning(Refusal),
    #[error("no import {0}")]
    NoImport(String),
    #[error("import {import} is quarantined")]
    Quarantined { import: String },
    #[error("import {import} has expired; create it again")]
    Expired { import: String },
    /// A replay of an import whose load has not failed.
    #[error("import {import} is {state}; only a failed load can be replayed")]
    NotReplayable { import: String, state: &'static str },
    #[error("part {0} is held with another SHA-256")]
    OtherPart(u64),
    /// Of the parts that a commit misses, `numbers` are the first ones.
    #[error("{count} of {of} parts are missing")]
    PartsMissing {
        numbers: Vec<u64>,
        count: u64,
        of: u64,
    },
    #[error("the part is over {0} bytes; send fewer rows per part")]
    PartTooLarge(u64),
    /// By the name of the kind whose tables are not there.
    #[error("this database was built without {0}")]
    NotBuilt(&'static str),
    #[error("the storage connection is not ready; send it again")]
    NotReady,
    /// A part that cannot be taken just now.
    #[error("{0}; send it again")]
    NotNow(String),
    #[error("{0}; send it again")]
    Unavailable(ClaimError),
}

/// The name ClickHouse gives a table that does not exist (`UNKNOWN_TABLE`).
pub const UNKNOWN_TABLE: i32 = 60;

impl From<ClaimError> for DeliveryError {
    fn from(failure: ClaimError) -> Self {
        DeliveryError::Unavailable(failure)
    }
}

/// A stored body that no longer reads: only a body that passed is stored.
pub fn not_readable(refusal: Refusal) -> ClaimError {
    ClaimError::Server(ChError::Decode(format!(
        "a stored registration does not read: {refusal}"
    )))
}

/// How an error is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorAnswer {
    /// The design's own code, which begins the text.
    pub code: Option<&'static str>,
    pub status: u16,
    pub error_type: &'static str,
}

impl ErrorAnswer {
    /// The text a client reads for `refusal`, which is answered like this.
    pub fn text(self, refusal: &impl Display) -> String {
        match self.code {
            Some(code) => format!("{code}: {refusal}"),
            None => refusal.to_string(),
        }
    }
}

impl DeliveryError {
    /// As a route of `Kind` answers it: a table that is missing is one of its
    /// own, for its statements read no others.
    #[must_use]
    pub fn of_kind<Kind: DataKind>(self) -> Self {
        match self {
            DeliveryError::Unavailable(ClaimError::Server(ChError::Server {
                code: UNKNOWN_TABLE,
                ..
            })) => DeliveryError::NotBuilt(Kind::NAME),
            other => other,
        }
    }

    pub fn answer(&self) -> ErrorAnswer {
        let (code, status, error_type) = match self {
            DeliveryError::Tenant(_) | DeliveryError::Refused(_) | DeliveryError::NoManifest(_) => {
                (None, 400, "bad_data")
            }
            DeliveryError::BodyTooLarge | DeliveryError::PartTooLarge(_) => (None, 413, "bad_data"),
            DeliveryError::NoSource(_) | DeliveryError::NoImport(_) => (None, 404, "not_found"),
            DeliveryError::OtherContent(_) | DeliveryError::OtherPart(_) => {
                (Some("IDEMPOTENCY_CONFLICT"), 409, "conflict")
            }
            DeliveryError::PartsMissing { .. } => (None, 409, "conflict"),
            DeliveryError::BelowNewest { .. }
            | DeliveryError::OtherMeaning(_)
            | DeliveryError::Quarantined { .. }
            | DeliveryError::Expired { .. }
            | DeliveryError::NotReplayable { .. } => (Some("VERSION_CONFLICT"), 409, "conflict"),
            DeliveryError::NotBuilt(_)
            | DeliveryError::NotReady
            | DeliveryError::NotNow(_)
            | DeliveryError::Unavailable(_) => (Some("SOURCE_UNAVAILABLE"), 503, "unavailable"),
        };
        ErrorAnswer {
            code,
            status,
            error_type,
        }
    }

    /// The missing parts that the answer lists beside its text.
    pub fn missing_parts(&self) -> Option<&[u64]> {
        match self {
            DeliveryError::PartsMissing { numbers, .. } => Some(numbers),
            _ => None,
        }
    }

    /// The text a client reads.
    pub fn text(&self) -> String {
        self.answer().text(self)
    }
}

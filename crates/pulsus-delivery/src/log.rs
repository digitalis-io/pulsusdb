//! What happens to a delivery and is logged. A kind writes each line in its
//! own words: a log line's target is fixed when it is compiled.

use std::io;

use crate::create::ImportId;
use crate::publish::KeptOut;

/// What an import held when something was done with it.
#[derive(Debug, Clone, Copy)]
pub struct Work<'a> {
    pub tenant: &'a str,
    pub source_id: &'a str,
    pub import: &'a ImportId,
    pub parts: usize,
    /// How many lines they hold.
    pub lines: u64,
    pub took_ms: u64,
}

#[derive(Debug, Clone, Copy)]
pub enum Event<'a> {
    /// A part was read to its end; its row is claimed next.
    PartArrived {
        import: &'a ImportId,
        part: u64,
        /// As text.
        batch: &'a str,
        lines: u64,
        bytes: u64,
        took_ms: u64,
        faults: u64,
    },
    PartNotWritten(&'a io::Error),
    /// Two rows stand under one key, of this table.
    TwoRows {
        table: &'a str,
        key: &'a str,
    },
    Checked {
        work: Work<'a>,
        /// It can never be published.
        validate_only: bool,
        outcome: &'a str,
        faults: usize,
    },
    /// The check came to no verdict.
    NotChecked {
        work: Work<'a>,
        reason: &'a str,
    },
    /// A try to publish has ended, well or not.
    PublishTried {
        work: Work<'a>,
        /// The last one it claimed.
        epoch: Option<u64>,
        /// How many epochs another took first.
        lost_epochs: u64,
        /// `None`: the tenant's other publications took too long.
        outcome: Option<&'a str>,
    },
    /// It may not count: found at its create, or before its publication.
    KeptOut {
        import: &'a ImportId,
        source_id: &'a str,
        kept_out: &'a KeptOut,
    },
    /// No server that answers has all epochs up to the tenant's newest.
    EpochsMissing {
        tenant: &'a str,
    },
    /// The epoch is taken, and no server shows its row.
    EpochLost {
        tenant: &'a str,
        epoch: u64,
    },
}

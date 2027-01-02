//! What is wrong with a delivery as a whole, once it is committed: its hash
//! against what its create said, and what its kind finds.

use sha2::{Digest, Sha256};

use crate::catalogue::{HeldPart, StoredFault, Uuid, summaries};
use crate::create::Delivery;
use crate::import::{FAILED, VALIDATED};
use crate::kind::DataKind;

/// What the check of a delivery found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Validated,
    /// With the faults of the delivery as a whole; none when a part has one.
    Failed(Vec<StoredFault>),
}

impl Verdict {
    /// `registered` is what the import's row has of its source, and `hash`
    /// that of all digests; `None` is answered when it is needed
    /// and not given.
    pub fn of<Kind: DataKind>(
        delivery: &Delivery<Kind>,
        registered: &[String],
        parts: &[HeldPart<Kind>],
        hash: Option<&str>,
    ) -> Option<Verdict> {
        if parts.iter().any(HeldPart::is_faulty) {
            return Some(Verdict::Failed(Vec::new()));
        }
        let mut faults = Vec::new();
        if hash? != delivery.content_hash {
            faults.push((0, String::new(), "content_hash".to_owned()));
        }
        faults.extend(Kind::verdict(
            delivery,
            &vec![String::new(); registered.len()],
            &summaries(parts),
        ));
        Some(match faults.is_empty() {
            true => Verdict::Validated,
            false => Verdict::Failed(faults),
        })
    }

    /// As the step that records it has it: its outcome and its faults.
    pub fn into_step(self) -> (&'static str, Vec<StoredFault>) {
        match self {
            Verdict::Validated => (VALIDATED, Vec::new()),
            Verdict::Failed(faults) => (FAILED, faults),
        }
    }
}

/// The digests of one part, to be read in the order of its lines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WantedDigests {
    pub batch_id: Uuid,
    first_row: u64,
    row_count: u64,
}

/// The running SHA-256 over the digests of a delivery, part by part.
pub struct HashOfParts {
    /// The parts that are not in it yet, the next one last.
    left: Vec<WantedDigests>,
    hasher: Sha256,
}

/// One reading of the next part's digests.
pub struct Reading {
    hasher: Sha256,
    next_row: u64,
    /// Whether every row began where the one before it ended.
    is_unbroken: bool,
}

impl HashOfParts {
    /// `parts` are all parts of `delivery`, none with a fault.
    pub fn new<Kind: DataKind>(delivery: &Delivery<Kind>, parts: &[HeldPart<Kind>]) -> HashOfParts {
        let mut left: Vec<WantedDigests> = parts
            .iter()
            .filter_map(|held| {
                let rows = delivery.rows_of(held.part)?;
                Some(WantedDigests {
                    batch_id: held.batch_id(),
                    first_row: rows.first,
                    row_count: rows.count,
                })
            })
            .collect();
        left.sort_by_key(|wanted| std::cmp::Reverse(wanted.first_row));
        HashOfParts {
            left,
            hasher: Sha256::new(),
        }
    }

    /// The part whose digests come next.
    pub fn wanted(&self) -> Option<WantedDigests> {
        self.left.last().copied()
    }

    /// Begins to read `wanted`.
    pub fn read(&self, wanted: &WantedDigests) -> Reading {
        Reading {
            hasher: self.hasher.clone(),
            next_row: wanted.first_row,
            is_unbroken: true,
        }
    }

    /// Whether `reading` had all digests of `wanted`. Only then is it kept,
    /// and the next part wanted.
    pub fn keep(&mut self, wanted: &WantedDigests, reading: Reading) -> bool {
        let is_whole =
            reading.is_unbroken && reading.next_row == wanted.first_row + wanted.row_count;
        if is_whole {
            self.hasher = reading.hasher;
            self.left.pop();
        }
        is_whole
    }

    /// The hash of all that was kept.
    pub fn finish(self) -> String {
        format!("{:x}", self.hasher.finalize())
    }
}

impl Reading {
    /// Takes the digests of the lines from `first_row` on, 32 bytes each.
    pub fn take(&mut self, first_row: u64, digests: &[u8]) {
        self.is_unbroken &= first_row == self.next_row && digests.len().is_multiple_of(32);
        self.next_row += digests.len() as u64 / 32;
        self.hasher.update(digests);
    }
}

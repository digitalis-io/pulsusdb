//! Which bill of a scope counts: whether one may follow another, when its
//! lines are all there, and what its publication holds.

use std::cmp::Ordering;

use clickhouse::Row;
use serde::{Deserialize, Serialize};

use super::catalogue::HeldPart;
use super::import::Quarantine;
use super::publications::{NewestEpoch, Publication, PublicationRow};
use super::{Delivery, ImportId};

/// What the order of a scope's bills is decided by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate<'a> {
    pub mapping_version: u64,
    /// Empty when its manifest has no `sequence_elements`.
    pub sequence: &'a [u64],
    /// Unix milliseconds.
    pub created_at: i64,
    pub identity: &'a str,
    pub attempt: u32,
}

/// Whether a bill may take the place of `active`, the newest that its scope
/// has. `newest_version` is the source's newest manifest as far as the read
/// shows, and that of `active` is known to be there too.
pub fn may_publish(
    newest_version: Option<u64>,
    active: Option<&Publication>,
    import: &Candidate<'_>,
) -> Result<(), Quarantine> {
    let newest_version = newest_version.max(active.map(|active| active.mapping_version));
    if newest_version.is_some_and(|newest| import.mapping_version < newest) {
        return Err(Quarantine::StaleSequence);
    }
    let Some(active) = active else {
        return Ok(());
    };
    let order = match (import.sequence, active.sequence.as_slice()) {
        // No sequence is declared: the order in which the creates came.
        ([], []) => (import.created_at, import.identity, import.attempt).cmp(&(
            active.arrived_at,
            &active.identity,
            active.attempt,
        )),
        (sent, active) if sent.len() == active.len() => sent.cmp(active),
        // Only a newer manifest gives a sequence another length.
        _ => Ordering::Greater,
    };
    match order {
        Ordering::Less => Err(Quarantine::StaleSequence),
        Ordering::Equal => Err(Quarantine::SequenceConflict),
        Ordering::Greater => Ok(()),
    }
}

/// The first and the last time of a bill's charges, and of its billing
/// periods, in Unix seconds. An end is not part of its period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dates {
    pub charged_from: u32,
    pub charged_until: u32,
    pub billed_from: u32,
    pub billed_until: u32,
}

impl Dates {
    /// Those of no line: they widen nothing, and no range meets them.
    pub const NONE: Dates = Dates {
        charged_from: u32::MAX,
        charged_until: 0,
        billed_from: u32::MAX,
        billed_until: 0,
    };

    /// The narrowest that cover both.
    #[must_use]
    pub fn widened(self, other: Dates) -> Dates {
        Dates {
            charged_from: self.charged_from.min(other.charged_from),
            charged_until: self.charged_until.max(other.charged_until),
            billed_from: self.billed_from.min(other.billed_from),
            billed_until: self.billed_until.max(other.billed_until),
        }
    }
}

/// How many lines of a bill the servers of one shard hold, and their dates.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct LinesHeld {
    pub shard: String,
    /// On the server that has the fewest, and the most.
    pub fewest: u64,
    pub most: u64,
    pub charged_from: u32,
    pub charged_until: u32,
    pub billed_from: u32,
    pub billed_until: u32,
}

impl LinesHeld {
    fn dates(&self) -> Dates {
        Dates {
            charged_from: self.charged_from,
            charged_until: self.charged_until,
            billed_from: self.billed_from,
            billed_until: self.billed_until,
        }
    }
}

/// The dates of a bill of `row_count` lines, once every server that answered
/// has all of them that its shard should have.
pub fn ready(shards: &[LinesHeld], row_count: u64) -> Option<Dates> {
    let are_even = shards.iter().all(|shard| shard.fewest == shard.most);
    let held: u64 = shards.iter().map(|shard| shard.most).sum();
    let dates = shards.iter().map(LinesHeld::dates);
    (are_even && held == row_count).then(|| dates.fold(Dates::NONE, Dates::widened))
}

/// A checked bill whose lines are all there.
#[derive(Debug, Clone, Copy)]
pub struct ReadyBill<'a> {
    pub tenant: &'a str,
    pub source_id: &'a str,
    pub id: &'a ImportId,
    /// Unix milliseconds.
    pub created_at: i64,
    pub delivery: &'a Delivery,
    /// All of them, by number.
    pub parts: &'a [HeldPart],
    /// Those of its own lines.
    pub dates: Dates,
}

/// What a try to publish does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next {
    /// The import has its publication already.
    Done,
    Refused(Quarantine),
    /// This row is to be claimed.
    Claim(Box<PublicationRow>),
}

/// `newest` is the tenant's newest epoch, read before the other two: `scope`,
/// every publication of the bill's scope, the newest first, and the source's
/// newest manifest. `now` is in Unix milliseconds.
pub fn next(
    newest: &NewestEpoch,
    scope: &[Publication],
    newest_version: Option<u64>,
    bill: &ReadyBill<'_>,
    now: i64,
    claim_id: u128,
) -> Next {
    let ReadyBill { id, delivery, .. } = *bill;
    let (identity, attempt) = (&id.identity, id.attempt);
    if scope.iter().any(|one| one.is_of(identity, attempt)) {
        return Next::Done;
    }
    let active = scope.first();
    let candidate = Candidate {
        mapping_version: delivery.mapping_version,
        sequence: &delivery.sequence,
        created_at: bill.created_at,
        identity,
        attempt,
    };
    if let Err(why) = may_publish(newest_version, active, &candidate) {
        return Next::Refused(why);
    }
    let before = scope.iter().map(|publication| publication.dates);
    let dates = before.fold(bill.dates, Dates::widened);
    Next::Claim(Box::new(PublicationRow {
        tenant_id: bill.tenant.to_owned(),
        epoch: newest.epoch + 1,
        source_id: bill.source_id.to_owned(),
        dataset: delivery.dataset.clone(),
        scope: delivery.scope.clone(),
        scope_key: delivery.scope_key(bill.source_id),
        sequence: delivery.sequence.clone(),
        mapping_version: delivery.mapping_version,
        identity: identity.clone(),
        attempt,
        batches: bill.parts.iter().map(HeldPart::batch_id).collect(),
        row_count: bill.parts.iter().map(HeldPart::row_count).sum(),
        charged_from: dates.charged_from,
        charged_until: dates.charged_until,
        billed_from: dates.billed_from,
        billed_until: dates.billed_until,
        arrived_at: bill.created_at,
        published_at: now.max(newest.newest_published_at),
        claim_id,
    }))
}

#[cfg(test)]
mod tests {
    use super::super::catalogue::Uuid;
    use super::*;

    const ACTIVE: &str = "40c89f1246805bcf90c313cc3fb2e958";
    const LATER: &str = "887ff0a44532cd7d975aaec567820c35";
    const EARLIER: &str = "1123581321345589144233377610987a";

    /// 1 November, 1 December 2026 and 1 January 2027.
    const NOVEMBER: u32 = 1_793_491_200;
    const DECEMBER: u32 = 1_796_083_200;
    const JANUARY: u32 = 1_798_761_600;
    const DAY: u32 = 86_400;

    fn publication(epoch: u64, identity: &str, sequence: &[u64], dates: Dates) -> Publication {
        Publication {
            epoch,
            identity: identity.to_owned(),
            attempt: 1,
            mapping_version: 1,
            sequence: sequence.to_vec(),
            arrived_at: 1_000,
            dates,
        }
    }

    /// T1.
    #[test]
    fn which_bill_may_follow() {
        use Quarantine::{SequenceConflict, StaleSequence};
        let active = publication(11, ACTIVE, &[1, 5, 9], Dates::NONE);
        let may = |newest, active: Option<&Publication>, version, sequence: &[u64], created, by| {
            let import = Candidate {
                mapping_version: version,
                sequence,
                created_at: created,
                identity: by,
                attempt: 1,
            };
            may_publish(Some(newest), active, &import)
        };
        for (newest, version, sequence, answer) in [
            (1, 1, &[1, 5, 8][..], Err(StaleSequence)),
            (1, 1, &[1, 5, 9], Err(SequenceConflict)),
            (1, 1, &[1, 5, 10], Ok(())),
            (1, 1, &[1, 6, 1], Ok(())),
            (1, 1, &[2, 0, 0], Ok(())),
            // Two elements fewer, as the second manifest has it.
            (2, 2, &[2], Ok(())),
            (2, 1, &[1, 5, 8], Err(StaleSequence)),
            (2, 1, &[9, 9, 9], Err(StaleSequence)),
        ] {
            let found = may(newest, Some(&active), version, sequence, 2_000, LATER);
            assert_eq!(found, answer, "{sequence:?} of {version}, newest {newest}");
        }
        // A bill under manifest 2 counts, and the read of the manifests does
        // not show that one yet.
        let under_two = Publication {
            mapping_version: 2,
            ..publication(11, ACTIVE, &[2], Dates::NONE)
        };
        for (version, sequence, answer) in
            [(1, &[9, 9, 9][..], Err(StaleSequence)), (2, &[3], Ok(()))]
        {
            let found = may(1, Some(&under_two), version, sequence, 2_000, LATER);
            assert_eq!(found, answer, "{sequence:?} of {version} after one of 2");
        }
        assert_eq!(may(1, None, 1, &[0, 0, 0], 2_000, LATER), Ok(()));
        assert_eq!(
            may(2, None, 1, &[9, 9, 9], 2_000, LATER),
            Err(StaleSequence)
        );

        // No `sequence_elements`: the order in which they were created.
        let active = publication(11, ACTIVE, &[], Dates::NONE);
        for (created, by, answer) in [
            (999, LATER, Err(StaleSequence)),
            (1_001, EARLIER, Ok(())),
            (1_000, EARLIER, Err(StaleSequence)),
            (1_000, LATER, Ok(())),
        ] {
            let found = may(1, Some(&active), 1, &[], created, by);
            assert_eq!(found, answer, "{by} at {created}");
        }
        assert_eq!(may(1, None, 1, &[], 999, EARLIER), Ok(()));
    }

    fn dates(charged: [u32; 2], billed: [u32; 2]) -> Dates {
        Dates {
            charged_from: charged[0],
            charged_until: charged[1],
            billed_from: billed[0],
            billed_until: billed[1],
        }
    }

    fn of_november() -> Dates {
        dates([NOVEMBER + 14 * DAY, DECEMBER], [NOVEMBER, DECEMBER])
    }

    /// The row that `next` would claim.
    fn claimed(found: Next) -> PublicationRow {
        match found {
            Next::Claim(row) => *row,
            other => panic!("{other:?}"),
        }
    }

    /// T2.
    #[test]
    fn what_comes_next() {
        const NOW: i64 = 1_794_819_600_000;
        let body = r#"{"delivery_id":"d1","dataset":"CostAndUsage","scope":["A","202611"],"correction_style":"replacement","sequence":[1,6],"mapping_version":1,"focus_version":"1.5","format":"parquet","rows_per_part":2,"part_count":3,"row_count":5,"content_hash":"d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e","control_totals":{}}"#;
        let delivery = crate::bill::delivery(body.as_bytes()).expect("accepted");
        let id = ImportId {
            identity: LATER.to_owned(),
            attempt: 2,
        };
        let batches: [Uuid; 3] = [(9, 1), (3, 2), (5, 3)];
        let parts: Vec<HeldPart> = (1..)
            .zip([2, 2, 1])
            .zip(batches)
            .map(|((part, row_count), batch_id)| HeldPart::with_lines(part, row_count, batch_id))
            .collect();
        let bill = |dates| ReadyBill {
            tenant: "t1",
            source_id: "gcp-main",
            id: &id,
            created_at: 1_794_819_000_000,
            delivery: &delivery,
            parts: &parts,
            dates,
        };
        let eleven = NewestEpoch::confirmed(11, NOW - 1);
        let next_to =
            |scope: &[Publication], dates| next(&eleven, scope, Some(1), &bill(dates), NOW, 77);

        let row = claimed(next_to(&[], of_november()));
        assert_eq!(
            row,
            PublicationRow {
                tenant_id: "t1".to_owned(),
                epoch: 12,
                source_id: "gcp-main".to_owned(),
                dataset: "CostAndUsage".to_owned(),
                scope: vec!["A".to_owned(), "202611".to_owned()],
                scope_key: delivery.scope_key("gcp-main"),
                sequence: vec![1, 6],
                mapping_version: 1,
                identity: LATER.to_owned(),
                attempt: 2,
                batches: batches.to_vec(),
                row_count: 5,
                charged_from: NOVEMBER + 14 * DAY,
                charged_until: DECEMBER,
                billed_from: NOVEMBER,
                billed_until: DECEMBER,
                arrived_at: 1_794_819_000_000,
                published_at: NOW,
                claim_id: 77,
            }
        );

        // The tenant's first; and after one whose server's clock is ahead.
        let none = NewestEpoch::confirmed(0, 0);
        let first = claimed(next(&none, &[], Some(1), &bill(of_november()), NOW, 77));
        assert_eq!((first.epoch, first.published_at), (1, NOW));
        let ahead = NewestEpoch::confirmed(11, NOW + 5);
        let after = next(&ahead, &[], Some(1), &bill(of_november()), NOW, 77);
        assert_eq!(claimed(after).published_at, NOW + 5);

        // Its own publication, the newest of the scope and not.
        let mut own = publication(9, LATER, &[1, 6], of_november());
        own.attempt = 2;
        let newer = publication(11, ACTIVE, &[1, 7], of_november());
        for scope in [vec![own.clone()], vec![newer, own.clone()]] {
            assert_eq!(next_to(&scope, of_november()), Next::Done);
        }
        // Another attempt of its identity is another import.
        own.attempt = 1;
        own.sequence = vec![1, 7];
        assert_eq!(
            next_to(&[own], of_november()),
            Next::Refused(Quarantine::StaleSequence)
        );
        assert_eq!(
            next(&eleven, &[], Some(2), &bill(of_november()), NOW, 77),
            Next::Refused(Quarantine::StaleSequence)
        );

        // The dates: November's, then those of December's first days.
        let first_days = dates([DECEMBER, DECEMBER + 3 * DAY], [DECEMBER, JANUARY]);
        let held = |row: PublicationRow| {
            dates(
                [row.charged_from, row.charged_until],
                [row.billed_from, row.billed_until],
            )
        };
        let after = |before: Dates, own: Dates| {
            let scope = [publication(11, ACTIVE, &[1, 5], before)];
            held(claimed(next_to(&scope, own)))
        };
        let both = after(of_november(), first_days);
        let expected = dates(
            [NOVEMBER + 14 * DAY, DECEMBER + 3 * DAY],
            [NOVEMBER, JANUARY],
        );
        assert_eq!(both, expected);
        assert_eq!(after(both, Dates::NONE), expected);
        assert_eq!(after(Dates::NONE, of_november()), of_november());
        // The newest does not cover the one before it, which it did not know.
        let scope = [
            publication(14, ACTIVE, &[1, 5], first_days),
            publication(12, EARLIER, &[1, 4], of_november()),
        ];
        assert_eq!(held(claimed(next_to(&scope, first_days))), expected);
    }

    /// T3.
    #[test]
    fn when_every_line_is_there() {
        let shard = |name: &str, [fewest, most]: [u64; 2], dates: Dates| LinesHeld {
            shard: name.to_owned(),
            fewest,
            most,
            charged_from: dates.charged_from,
            charged_until: dates.charged_until,
            billed_from: dates.billed_from,
            billed_until: dates.billed_until,
        };
        let on = |counts: &[[u64; 2]]| -> Vec<LinesHeld> {
            let counts = ["1", "2"].into_iter().zip(counts);
            counts
                .map(|(name, held)| shard(name, *held, of_november()))
                .collect()
        };
        for (counts, row_count, is_ready) in [
            (&[[60, 60], [40, 40]][..], 100, true),
            (&[[59, 60], [40, 40]], 100, false),
            (&[[60, 60], [39, 39]], 100, false),
            (&[[60, 60]], 100, false),
            (&[[100, 100]], 100, true),
            (&[], 0, true),
        ] {
            let found = ready(&on(counts), row_count);
            assert_eq!(found.is_some(), is_ready, "{counts:?} of {row_count}");
        }
        assert_eq!(ready(&[], 0), Some(Dates::NONE));

        let without = shard("1", [0, 0], Dates::NONE);
        let with = shard("2", [3, 3], of_november());
        assert_eq!(ready(&[without, with], 3), Some(of_november()));
        let later = dates([DECEMBER, DECEMBER + DAY], [DECEMBER, JANUARY]);
        let on_both = [shard("1", [1, 1], later), shard("2", [2, 2], of_november())];
        let expected = dates([NOVEMBER + 14 * DAY, DECEMBER + DAY], [NOVEMBER, JANUARY]);
        assert_eq!(ready(&on_both, 3), Some(expected));
    }
}

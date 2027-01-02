//! The publication of a bill: what its row holds, whether it may follow
//! another, and the dates by which the reports find it.

use std::collections::BTreeSet;

use clickhouse::Row;
use pulsus_catalogue::claim::{CatalogueRow, KeyColumn};
use pulsus_delivery::answer::Registered;
use pulsus_delivery::catalogue::{HeldPart, Uuid};
use pulsus_delivery::import::Quarantine;
use pulsus_delivery::kind::{DataKind, EarlierPublication, LinesOfShard};
use pulsus_delivery::publications;
use pulsus_delivery::publish::{Candidate, Epoch, Ready, may_follow};
use serde::{Deserialize, Serialize};

use crate::coverage::{Reported, reported, scope_of};
use crate::kind::CostQl;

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

    /// The first and the last time of the billing periods, if there are any.
    pub fn bills(self) -> Option<(u32, u32)> {
        (self.billed_from <= self.billed_until).then_some((self.billed_from, self.billed_until))
    }
}

/// A billing account, and the start and the end of a billing period, in Unix
/// seconds.
pub type NamedBill = (String, u32, u32);

/// What a delivery's lines say: their dates, and the bills that they are on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Extent {
    pub dates: Dates,
    /// Each once, in order.
    pub bills: Vec<NamedBill>,
}

/// How many lines of a bill the servers of one shard hold, and what they say.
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
    pub bills: Vec<NamedBill>,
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

impl LinesOfShard for LinesHeld {
    type Extent = Extent;

    fn fewest(&self) -> u64 {
        self.fewest
    }

    fn most(&self) -> u64 {
        self.most
    }

    fn extent(shards: &[LinesHeld]) -> Extent {
        let dates = shards.iter().map(LinesHeld::dates);
        let bills = shards.iter().flat_map(|shard| shard.bills.iter().cloned());
        Extent {
            dates: dates.fold(Dates::NONE, Dates::widened),
            bills: bills.collect::<BTreeSet<_>>().into_iter().collect(),
        }
    }
}

/// One publication, as `cost_publications` holds it: the whole bill of a
/// scope from its epoch on.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct PublicationRow {
    pub tenant_id: String,
    pub epoch: u64,
    pub source_id: String,
    pub dataset: String,
    pub scope: Vec<String>,
    pub scope_key: u128,
    pub sequence: Vec<u64>,
    pub mapping_version: u64,
    /// The import's.
    pub identity: String,
    pub attempt: u32,
    /// Those of all its parts, in their order.
    pub batches: Vec<Uuid>,
    pub row_count: u64,
    /// The four dates of [`Dates`], widened by those of the scope's
    /// publications before it.
    pub charged_from: u32,
    pub charged_until: u32,
    pub billed_from: u32,
    pub billed_until: u32,
    /// The five of [`Reported`].
    pub reported_account: String,
    pub day_begun: u32,
    pub day_ended: u32,
    pub known_until: u32,
    pub caught_up: u8,
    /// Those of its own lines ([`Extent::bills`]).
    pub bills: Vec<NamedBill>,
    /// When the import was created, in Unix milliseconds.
    pub arrived_at: i64,
    /// Unix milliseconds; never before that of an earlier epoch.
    pub published_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for PublicationRow {
    type Standing = (String, u32, Vec<u64>, i64);

    const TABLE: &'static str = publications::TABLE;
    const KEY: &'static [KeyColumn] = publications::KEY;
    const STANDING: &'static str = "identity, attempt, sequence, published_at";

    fn key_values(&self) -> Vec<String> {
        vec![self.tenant_id.clone(), self.epoch.to_string()]
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: Self::Standing, claim_id: u128) -> Self {
        let (identity, attempt, sequence, published_at) = standing;
        PublicationRow {
            identity,
            attempt,
            sequence,
            published_at,
            claim_id,
            ..self
        }
    }

    fn token(&self) -> String {
        publications::token(&self.tenant_id, self.epoch)
    }
}

/// One publication of a scope: what the next one is compared with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publication {
    pub epoch: u64,
    pub identity: String,
    pub attempt: u32,
    pub mapping_version: u64,
    pub sequence: Vec<u64>,
    /// When its import was created, in Unix milliseconds.
    pub arrived_at: i64,
    pub dates: Dates,
}

impl EarlierPublication for Publication {
    /// Its import's identity and attempt, its manifest's version, its
    /// sequence, its arrival and its four dates.
    type Read = (String, u32, u64, Vec<u64>, i64, u32, u32, u32, u32);

    const COLUMNS: &'static str = "identity, attempt, mapping_version, sequence, arrived_at, \
                                   charged_from, charged_until, billed_from, billed_until";

    type Sought = ();

    fn parameters((): &()) -> Vec<(&'static str, String)> {
        Vec::new()
    }

    fn of(epoch: u64, read: Self::Read) -> Publication {
        let (identity, attempt, mapping_version, sequence, arrived_at, ..) = read;
        let (.., charged_from, charged_until, billed_from, billed_until) = read;
        Publication {
            epoch,
            identity,
            attempt,
            mapping_version,
            sequence,
            arrived_at,
            dates: Dates {
                charged_from,
                charged_until,
                billed_from,
                billed_until,
            },
        }
    }

    fn identity(&self) -> &str {
        &self.identity
    }

    fn attempt(&self) -> u32 {
        self.attempt
    }

    fn sequence(&self) -> &[u64] {
        &self.sequence
    }
}

/// Whether a bill may take the place of `active`, the newest that its scope
/// has.
pub(crate) fn may_publish(
    newest_version: Option<u64>,
    active: Option<&Publication>,
    import: &Candidate<'_>,
) -> Result<(), Quarantine> {
    let active = active.map(|active| Candidate {
        mapping_version: active.mapping_version,
        sequence: &active.sequence,
        created_at: active.arrived_at,
        identity: &active.identity,
        attempt: active.attempt,
    });
    may_follow(newest_version, active.as_ref(), import)
}

/// What `bill` says by the manifest that it names.
fn says(bill: &Ready<'_, CostQl>, source: &Registered<CostQl>, dates: Dates) -> Option<Reported> {
    let registration = source.registration.as_ref()?;
    let manifest = source.named.as_ref()?;
    let delivery = bill.delivery;
    let scope = scope_of(&delivery.scope, manifest, registration).ok()?;
    Some(reported(
        &scope,
        dates.bills(),
        manifest,
        registration,
        delivery.own.source_read_at,
        bill.created_at,
    ))
}

/// The row of `bill`, whose dates are widened by those of `earlier`, the
/// publications of its scope.
pub(crate) fn row(
    bill: &Ready<'_, CostQl>,
    source: &Registered<CostQl>,
    earlier: &[Publication],
    epoch: Epoch,
) -> PublicationRow {
    let delivery = bill.delivery;
    let before = earlier.iter().map(|publication| publication.dates);
    let dates = before.fold(bill.extent.dates, Dates::widened);
    let says = says(bill, source, dates).unwrap_or_default();
    PublicationRow {
        tenant_id: bill.tenant.to_owned(),
        epoch: epoch.number,
        source_id: bill.source_id.to_owned(),
        dataset: delivery.own.dataset.clone(),
        scope: delivery.scope.clone(),
        scope_key: CostQl::scope_key(bill.source_id, delivery, bill.registered),
        sequence: delivery.sequence.clone(),
        mapping_version: delivery.mapping_version,
        identity: bill.id.identity.clone(),
        attempt: bill.id.attempt,
        batches: bill.parts.iter().map(HeldPart::batch_id).collect(),
        row_count: bill.parts.iter().map(HeldPart::row_count).sum(),
        charged_from: dates.charged_from,
        charged_until: dates.charged_until,
        billed_from: dates.billed_from,
        billed_until: dates.billed_until,
        reported_account: says.account,
        day_begun: says.day_begun,
        day_ended: says.day_ended,
        known_until: says.known_until,
        caught_up: u8::from(says.caught_up),
        bills: bill.extent.bills.clone(),
        arrived_at: bill.created_at,
        published_at: epoch.published_at,
        claim_id: epoch.claim_id,
    }
}

#[cfg(test)]
mod tests {
    use pulsus_delivery::create::{Delivery, ImportId};
    use pulsus_delivery::publications::NewestEpoch;
    use pulsus_delivery::publish::{Next, next, ready};

    use crate::source::{Manifest, Registration};

    use super::*;

    type HeldPart = pulsus_delivery::catalogue::HeldPart<CostQl>;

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

    /// The extent of lines with these dates, all on account A's one bill.
    fn on_a(dates: Dates) -> Extent {
        let bills = dates.bills().into_iter();
        Extent {
            dates,
            bills: bills
                .map(|(from, until)| ("A".to_owned(), from, until))
                .collect(),
        }
    }

    /// The row that `next` would claim.
    fn claimed(found: Next<CostQl>) -> PublicationRow {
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
            .map(|((part, row_count), batch_id)| {
                let held = HeldPart::confirmed(part, Vec::new(), Vec::new(), 0);
                held.with_lines(row_count, batch_id)
            })
            .collect();
        let source = |newest| Registered {
            registration: None,
            newest: Some(newest),
            named: None,
        };
        let (at_first, at_second) = (source(1), source(2));
        /// What does not differ between the bills.
        struct Same<'a> {
            id: &'a ImportId,
            delivery: &'a Delivery<CostQl>,
            parts: &'a [HeldPart],
        }
        impl<'a> Same<'a> {
            fn with(&self, extent: &'a Extent) -> Ready<'a, CostQl> {
                Ready {
                    tenant: "t1",
                    source_id: "gcp-main",
                    id: self.id,
                    created_at: 1_794_819_000_000,
                    delivery: self.delivery,
                    registered: &[],
                    parts: self.parts,
                    extent,
                }
            }
        }
        let same = Same {
            id: &id,
            delivery: &delivery,
            parts: &parts,
        };
        let eleven = NewestEpoch::confirmed(11, NOW - 1);
        let next_to = |scope: &[Publication], dates: Dates| {
            next(&eleven, scope, &at_first, &same.with(&on_a(dates)), NOW, 77)
        };

        let row = claimed(next_to(&[], of_november()));
        assert_eq!(
            row,
            PublicationRow {
                tenant_id: "t1".to_owned(),
                epoch: 12,
                source_id: "gcp-main".to_owned(),
                dataset: "CostAndUsage".to_owned(),
                scope: vec!["A".to_owned(), "202611".to_owned()],
                scope_key: CostQl::scope_key("gcp-main", &delivery, &[]),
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
                reported_account: String::new(),
                day_begun: 0,
                day_ended: 0,
                known_until: 0,
                caught_up: 0,
                bills: vec![("A".to_owned(), NOVEMBER, DECEMBER)],
                arrived_at: 1_794_819_000_000,
                published_at: NOW,
                claim_id: 77,
            }
        );

        // The tenant's first; and after one whose server's clock is ahead.
        let none = NewestEpoch::confirmed(0, 0);
        let first = claimed(next(
            &none,
            &[],
            &at_first,
            &same.with(&on_a(of_november())),
            NOW,
            77,
        ));
        assert_eq!((first.epoch, first.published_at), (1, NOW));
        let ahead = NewestEpoch::confirmed(11, NOW + 5);
        let after = next(
            &ahead,
            &[],
            &at_first,
            &same.with(&on_a(of_november())),
            NOW,
            77,
        );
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
            Next::Refused(Quarantine::StaleSequence.into())
        );
        assert_eq!(
            next(
                &eleven,
                &[],
                &at_second,
                &same.with(&on_a(of_november())),
                NOW,
                77
            ),
            Next::Refused(Quarantine::StaleSequence.into())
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
        // Of the earlier bill nothing is named.
        let scope = [publication(11, ACTIVE, &[1, 5], of_november())];
        for (own, bills) in [
            (first_days, vec![("A".to_owned(), DECEMBER, JANUARY)]),
            (Dates::NONE, Vec::new()),
        ] {
            assert_eq!(claimed(next_to(&scope, own)).bills, bills);
        }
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

    /// T4, the day of a bill.
    #[test]
    fn what_a_bill_says_of_its_day() {
        const HOUR: u32 = 3_600;
        /// Google's bills begin and end at 08:00 on the first of a month.
        const TURN: u32 = DECEMBER + 8 * HOUR;
        let registration = r#"{"source_id":"gcp-main","account_scope":["A"],"expected_coverage":{"datasets":["CostAndUsage"],"within_hours":24}}"#;
        let registration = Registration::parse(registration.as_bytes()).expect("accepted");
        let says = |scope: [&str; 3], delay: u32, arrived: u32, before: &[Dates], own: Dates| {
            let manifest = serde_json::json!({
                "mapping_version": 1,
                "focus_version": "1.5",
                "datasets": ["CostAndUsage"],
                "sequence_elements": [],
                "scope_keys": ["BillingAccountId", "invoice_month", "ChargePeriodStart"],
                "time": {"granularity": "hour", "export_delay_hours": delay},
            });
            let manifest = Manifest::parse(manifest.to_string().as_bytes()).expect("accepted");
            let body = serde_json::json!({
                "delivery_id": "d1",
                "dataset": "CostAndUsage",
                "scope": scope,
                "correction_style": "replacement",
                "sequence": [],
                "mapping_version": 1,
                "focus_version": "1.5",
                "format": "parquet",
                "rows_per_part": 1,
                "part_count": 0,
                "row_count": 0,
                "content_hash": "0".repeat(64),
                "control_totals": {},
                "source_read_at": "2026-12-05T02:00:00Z",
            });
            let delivery = crate::bill::delivery(body.to_string().as_bytes()).expect("accepted");
            let source = Registered {
                registration: Some(registration.clone()),
                newest: Some(1),
                named: Some(manifest),
            };
            let id = ImportId {
                identity: LATER.to_owned(),
                attempt: 1,
            };
            let bill = Ready {
                tenant: "t1",
                source_id: "gcp-main",
                id: &id,
                created_at: i64::from(arrived) * 1_000,
                delivery: &delivery,
                registered: &[],
                parts: &[],
                extent: &on_a(own),
            };
            let before = before
                .iter()
                .map(|dates| publication(1, ACTIVE, &[], *dates));
            let before: Vec<Publication> = before.collect();
            let newest = NewestEpoch::confirmed(1, 0);
            let row = claimed(next(&newest, &before, &source, &bill, 0, 77));
            assert_eq!(row.reported_account, "A");
            (row.day_begun, row.day_ended, row.known_until, row.caught_up)
        };
        let of_november = dates([DECEMBER, TURN], [NOVEMBER + 7 * HOUR, TURN]);
        let of_december = dates([TURN, TURN + HOUR], [TURN, JANUARY + 8 * HOUR]);
        let fifth = DECEMBER + 4 * DAY + 2 * HOUR;

        // A late charge of 28 November on December's bill, and then without
        // lines: the day is not one that either speaks for.
        let late = ["A", "202612", "2026-11-28"];
        let twenty_eighth = DECEMBER - 3 * DAY;
        let expected = (0, 0, twenty_eighth, 0);
        assert_eq!(says(late, 24, fifth, &[], of_december), expected);
        assert_eq!(says(late, 24, fifth, &[of_december], Dates::NONE), expected);

        // 1 December under November's bill, and then without lines.
        let first = ["A", "202611", "2026-12-01"];
        let expected = (DECEMBER, 0, DECEMBER, 0);
        assert_eq!(says(first, 24, fifth, &[], of_november), expected);
        assert_eq!(
            says(first, 24, fifth, &[of_november], Dates::NONE),
            expected
        );
        // Never with a line: under each bill.
        let expected = (DECEMBER, DECEMBER, DECEMBER, 0);
        assert_eq!(says(first, 24, fifth, &[], Dates::NONE), expected);

        // The delay is its own manifest's, and the arrival says whether it
        // came in time.
        let fourth = ["A", "202612", "2026-12-04"];
        let day = DECEMBER + 3 * DAY;
        for (delay, known_until, caught_up) in [
            (2, day, 0),
            (3, day, 1),
            (24, day, 1),
            (30, fifth - 30 * HOUR, 1),
        ] {
            let found = says(fourth, delay, fifth, &[], of_december);
            assert_eq!(found, (day, day, known_until, caught_up), "{delay}");
        }
        let found = says(fourth, 2, fifth + DAY, &[], of_december);
        assert_eq!(found, (day, day, day, 0));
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
            bills: on_a(dates).bills,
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
        assert_eq!(ready::<LinesHeld>(&[], 0), Some(on_a(Dates::NONE)));

        let without = shard("1", [0, 0], Dates::NONE);
        let with = shard("2", [3, 3], of_november());
        assert_eq!(ready(&[without, with], 3), Some(on_a(of_november())));
        let later = dates([DECEMBER, DECEMBER + DAY], [DECEMBER, JANUARY]);
        let on_both = [shard("1", [1, 1], later), shard("2", [2, 2], of_november())];
        let expected = dates([NOVEMBER + 14 * DAY, DECEMBER + DAY], [NOVEMBER, JANUARY]);
        let found = ready(&on_both, 3).expect("every line is there");
        assert_eq!(found.dates, expected);
        // Those of all shards, each once.
        let november = ("A".to_owned(), NOVEMBER, DECEMBER);
        let december = ("A".to_owned(), DECEMBER, JANUARY);
        assert_eq!(found.bills, [november.clone(), december]);
        let twice = [
            shard("1", [1, 1], of_november()),
            shard("2", [2, 2], of_november()),
        ];
        assert_eq!(ready(&twice, 3).expect("the same").bills, [november]);
    }
}

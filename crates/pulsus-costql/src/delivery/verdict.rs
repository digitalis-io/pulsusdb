//! What is wrong with a delivery as a whole, once it is committed: its hash
//! and its sums against what its create said.

use sha2::{Digest, Sha256};

use super::Delivery;
use super::catalogue::{HeldPart, StoredFault, Uuid};
use super::import::{FAILED, VALIDATED};
use super::totals::Totals;

/// What the check of a delivery found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Validated,
    /// With the faults of the delivery as a whole; none when a part has one.
    Failed(Vec<StoredFault>),
}

impl Verdict {
    /// `hash` is that of all digests; `None` is answered when it is needed
    /// and not given.
    pub fn of(delivery: &Delivery, parts: &[HeldPart], hash: Option<&str>) -> Option<Verdict> {
        if parts.iter().any(HeldPart::is_faulty) {
            return Some(Verdict::Failed(Vec::new()));
        }
        let of_the_whole = |column: &str, check: &str| (0, column.to_owned(), check.to_owned());
        let mut faults = Vec::new();
        if hash? != delivery.content_hash {
            faults.push(of_the_whole("", "content_hash"));
        }
        let sums = sums_of(parts);
        for (i, sum) in delivery.sums.iter().enumerate() {
            // A currency on one side alone is a difference, also at 0.
            let of_each = |totals: &Totals| -> Vec<_> {
                let currencies = totals.0.iter();
                currencies
                    .map(|(currency, sums)| (currency.clone(), sums[i]))
                    .collect()
            };
            if of_each(&sums) != of_each(&delivery.control_totals) {
                faults.push(of_the_whole(sum.column, "control_totals"));
            }
        }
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

/// The sums of a whole delivery.
pub fn sums_of(parts: &[HeldPart]) -> Totals {
    let mut sums = Totals::default();
    for part in parts {
        sums.add_rows(part.totals());
    }
    sums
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
    pub fn new(delivery: &Delivery, parts: &[HeldPart]) -> HashOfParts {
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

#[cfg(test)]
mod tests {
    use arrow_buffer::i256;

    use super::*;

    /// The digests of the two lines of the design's example; their hash was
    /// computed outside this code.
    const LINES: [&str; 2] = [
        "bd1f196c2f895c91f7e5532b3d7720418d0141199eb64fb46d399022244cac59",
        "3c05b4886401db11085a015b211699324f50e5f95edd250c6a151ae1896dbdf0",
    ];
    const HASH: &str = "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2";
    const HASH_OF_NONE: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    fn digest(hex: &str) -> Vec<u8> {
        let byte = |i: usize| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex");
        (0..hex.len()).step_by(2).map(byte).collect()
    }

    /// Of sums by currency: billed and effective in units of the 12th place.
    type Sums<'a> = &'a [(&'a str, i128, i128)];

    fn delivery(rows_per_part: u64, row_count: u64, sums: Sums<'_>) -> Delivery {
        let part_count = row_count.div_ceil(rows_per_part);
        let create = format!(
            r#"{{"delivery_id":"d1","dataset":"CostAndUsage","scope":["A"],"correction_style":"replacement","sequence":[1],"mapping_version":1,"focus_version":"1.5","format":"parquet","rows_per_part":{rows_per_part},"part_count":{part_count},"row_count":{row_count},"content_hash":"{HASH}","control_totals":{{}}}}"#
        );
        let mut delivery = crate::bill::delivery(create.as_bytes()).expect("accepted");
        delivery.control_totals = totals(sums);
        delivery
    }

    fn totals(sums: Sums<'_>) -> Totals {
        let mut totals = Totals::default();
        for (currency, billed, effective) in sums {
            totals.add(currency, [*billed, *effective].map(i256::from_i128));
        }
        totals
    }

    fn part(number: u64, sums: Sums<'_>) -> HeldPart {
        HeldPart::confirmed(number, totals(sums).rows(), Vec::new(), 0)
    }

    /// The hash of `delivery`, whose part `n` has the `n`th of `digests`.
    fn hash_of(delivery: &Delivery, parts: &[HeldPart], digests: &[Vec<u8>]) -> String {
        let mut hash = HashOfParts::new(delivery, parts);
        for (i, digests) in digests.iter().enumerate() {
            let wanted = hash.wanted().expect("a part is left");
            let first_row = delivery.rows_of(i as u64 + 1).expect("the part").first;
            let mut reading = hash.read(&wanted);
            reading.take(first_row, digests);
            assert!(hash.keep(&wanted, reading), "part {}", i + 1);
        }
        assert_eq!(hash.wanted(), None);
        hash.finish()
    }

    /// T3 of the third part.
    #[test]
    fn what_a_delivery_lacks() {
        let [first, second] = LINES.map(digest);
        let both = [first.clone(), second.clone()].concat();
        let in_two = [part(1, &[]), part(2, &[])];
        let backwards = [part(2, &[]), part(1, &[])];
        let apart = [first.clone(), second.clone()];
        assert_eq!(hash_of(&delivery(1, 2, &[]), &in_two, &apart), HASH);
        assert_eq!(hash_of(&delivery(1, 2, &[]), &backwards, &apart), HASH);
        let whole = [both];
        assert_eq!(hash_of(&delivery(2, 2, &[]), &[part(1, &[])], &whole), HASH);
        assert_eq!(hash_of(&delivery(2, 0, &[]), &[], &[]), HASH_OF_NONE);
        let mut changed = apart;
        changed[1][31] ^= 1;
        let changed = hash_of(&delivery(1, 2, &[]), &in_two, &changed);
        assert_ne!(changed, HASH);

        let text = |verdict: Option<Verdict>| match verdict {
            None => "needs the hash".to_owned(),
            Some(Verdict::Validated) => "validated".to_owned(),
            Some(Verdict::Failed(faults)) => {
                let faults: Vec<String> = faults
                    .iter()
                    .map(|(row, column, check)| format!("{row} {column} {check}"))
                    .collect();
                format!("failed: {}", faults.join(", "))
            }
        };
        let billed = "failed: 0 BilledCost control_totals";
        let effective = "failed: 0 EffectiveCost control_totals";
        let of_both = "failed: 0 BilledCost control_totals, 0 EffectiveCost control_totals";
        let most = 10_i128.pow(38) - 1;
        let good: Sums<'_> = &[("EUR", 5, 6), ("GBP", 90, 80)];
        for (case, parts, declared, answer) in [
            ("equal", &[good][..], good, "validated"),
            (
                "equal, from two parts",
                &[&[("GBP", 100, 80)], &[("EUR", 5, 6), ("GBP", -10, 0)]],
                good,
                "validated",
            ),
            ("no lines", &[], &[], "validated"),
            (
                "one off in billed",
                &[&[("EUR", 5, 6), ("GBP", 91, 80)]],
                good,
                billed,
            ),
            (
                "one off in effective",
                &[&[("EUR", 5, 6), ("GBP", 90, 79)]],
                good,
                effective,
            ),
            (
                "one off in both",
                &[&[("EUR", 5, 6), ("GBP", 91, 81)]],
                good,
                of_both,
            ),
            (
                "one moved between currencies",
                &[&[("EUR", 6, 7), ("GBP", 89, 79)]],
                good,
                of_both,
            ),
            ("EUR not declared", &[good], &[("GBP", 90, 80)], of_both),
            ("EUR in no line", &[&[("GBP", 90, 80)]], good, of_both),
            (
                "EUR not declared, at 0",
                &[&[("EUR", 0, 0), ("GBP", 90, 80)]],
                &[("GBP", 90, 80)],
                of_both,
            ),
            (
                "EUR in no line, at 0",
                &[&[("GBP", 90, 80)]],
                &[("EUR", 0, 0), ("GBP", 90, 80)],
                of_both,
            ),
            (
                "more than one line can have",
                &[&[("GBP", most, most)], &[("GBP", most, most)]],
                &[("GBP", most, most)],
                of_both,
            ),
        ] {
            let held: Vec<HeldPart> = (1..)
                .zip(parts)
                .map(|(number, sums)| part(number, sums))
                .collect();
            let delivery = delivery(1, parts.len() as u64, declared);
            let verdict = |hash| text(Verdict::of(&delivery, &held, hash));
            assert_eq!(verdict(Some(HASH)), answer, "{case}");
            assert_eq!(verdict(None), "needs the hash", "{case}");
        }

        let of_one = delivery(1, 1, good);
        let held = [part(1, good)];
        assert_eq!(
            text(Verdict::of(&of_one, &held, Some(&changed))),
            "failed: 0  content_hash"
        );
        let held = [part(1, &[("GBP", 1, 80)])];
        assert_eq!(
            text(Verdict::of(&of_one, &held, Some(&changed))),
            "failed: 0  content_hash, 0 BilledCost control_totals, 0 EffectiveCost control_totals"
        );
        let fault = (1, "BilledCost".to_owned(), "not_null".to_owned());
        let faulty = HeldPart::confirmed(2, Vec::new(), vec![fault], 1);
        let held = [part(1, good), faulty];
        assert_eq!(
            text(Verdict::of(&delivery(1, 2, good), &held, None)),
            "failed: "
        );
    }

    /// T4 of the third part.
    #[test]
    fn digests_that_are_not_all_there() {
        const LINES_OF_A_ROW: u64 = 16_384;
        let of = |from: u64, lines: u64| -> Vec<u8> {
            (from..from + lines)
                .flat_map(|row| Sha256::digest(row.to_le_bytes()))
                .collect()
        };
        let rows = [
            (1, of(1, LINES_OF_A_ROW)),
            (16_385, of(16_385, LINES_OF_A_ROW)),
            (32_769, of(32_769, 7_232)),
        ];
        let delivery = delivery(40_000, 40_000, &[]);
        let parts = [part(1, &[])];
        let single = format!("{:x}", Sha256::digest(of(1, 40_000)));
        let whole: Vec<(u64, &[u8])> = rows.iter().map(|(row, all)| (*row, &all[..])).collect();
        let without = |left_out: usize| {
            let mut rows = whole.clone();
            rows.remove(left_out);
            rows
        };
        let mut one_less = whole.clone();
        one_less[2].1 = &one_less[2].1[32..];
        // As many digests as there should be, and the second row twice.
        let twice = vec![whole[0], whole[1], whole[1]];
        for (case, rows) in [
            ("no row", vec![]),
            ("without the first", without(0)),
            ("without the second", without(1)),
            ("without the last", without(2)),
            ("one digest less", one_less),
            ("one row twice", twice),
        ] {
            let mut hash = HashOfParts::new(&delivery, &parts);
            let wanted = hash.wanted().expect("the part");
            for (rows, is_whole) in [(&rows, false), (&whole, true)] {
                let mut reading = hash.read(&wanted);
                for (first_row, digests) in rows {
                    reading.take(*first_row, digests);
                }
                assert_eq!(hash.keep(&wanted, reading), is_whole, "{case}");
            }
            assert_eq!(hash.finish(), single, "{case}");
        }

        let two_parts = super::tests::delivery(1_000_000, 1_000_001, &[]);
        let parts = [part(1, &[]), part(2, &[])];
        let mut hash = HashOfParts::new(&two_parts, &parts);
        for (first_row, lines) in [(1, 1_000_000), (1_000_001, 1)] {
            let wanted = hash.wanted().expect("a part");
            let mut reading = hash.read(&wanted);
            reading.take(first_row, &vec![7; lines * 32]);
            assert!(hash.keep(&wanted, reading), "{first_row}");
        }
    }
}

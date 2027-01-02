//! The way through a part: gunzipped, a line in memory at a time, each
//! checked, made into what is stored, and handed on.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};

use flate2::bufread::MultiGzDecoder;
use pulsus_delivery::catalogue::{StoredFault, Uuid};
use pulsus_delivery::create::Delivery;
use pulsus_delivery::part::{Faults, Insert, LineSink, PartRead, SinkError};
use sha2::{Digest, Sha256};

use crate::amounts::Publishes;
use crate::checks::{Check, FORMAT, ROW_COUNT, TOO_LARGE};
use crate::encode::write_row;
use crate::kind::CarbonQl;
use crate::record::Row;
use crate::row_key::{Key, fault_after, row_id};
use crate::terms::Month;

/// The most bytes of a part that is unfolded.
const MOST_UNFOLDED: u64 = 1 << 30;
/// The most bytes of a line, with the one that ends it.
const LONGEST_LINE: usize = 1 << 20;

/// What a part is read by.
#[derive(Debug, Clone)]
pub struct Plan {
    pub tenant: String,
    /// The batch its rows are stored under.
    pub batch_id: Uuid,
    /// The manifest's.
    pub provider: String,
    /// The delivery's account, its month as it was sent, and its method
    /// version.
    pub account: String,
    pub month_name: String,
    pub month: Month,
    pub method_version: Option<String>,
    /// The fields by which the rows are sorted.
    pub row_key: Vec<String>,
    pub publishes: Publishes,
    /// The ordinal of its first row, and how many it has to have.
    pub first_row: u64,
    pub row_count: u64,
    /// Whether the rows are stored, or their digests alone.
    pub stores_lines: bool,
}

/// A project or an account inside a billing account: its ID and its number, of
/// which one is empty.
pub type Project = (String, String);

/// What is kept of a part: its first and its last key, and the projects that
/// its rows name, each once and in order. All are empty when it has a fault.
pub type Summary = (Key, Key, Vec<Project>);

/// The projects of several parts, each once and in order.
pub(crate) fn sub_accounts<'a>(parts: impl Iterator<Item = &'a Summary>) -> Vec<Project> {
    let projects: BTreeSet<&Project> = parts.flat_map(|(_, _, projects)| projects).collect();
    projects.into_iter().cloned().collect()
}

/// Reads a part to its end, or to where it can be read no further.
pub fn read_part(
    file: File,
    plan: &Plan,
    sink: &mut impl LineSink,
) -> Result<PartRead<Summary>, SinkError> {
    let mut part = Part {
        plan,
        faults: Faults::default(),
        row_count: 0,
        ends: None,
        sub_accounts: BTreeSet::new(),
        insert: Insert::default(),
        encoded: Vec::new(),
    };
    part.read(&mut Lines::of(file), sink)?;
    Ok(PartRead {
        row_count: part.row_count,
        summary: match part.ends.filter(|_| part.faults.is_empty()) {
            Some((first, last)) => (first, last, part.sub_accounts.into_iter().collect()),
            None => Summary::default(),
        },
        faults: part.faults,
    })
}

/// What is wrong between the parts of a delivery, which are in order:
/// each has to begin above the last row of the one before it. `names` are the
/// fields of the key.
pub(crate) fn between_parts(
    delivery: &Delivery<CarbonQl>,
    names: &[String],
    parts: &[&Summary],
) -> Vec<StoredFault> {
    let pairs = parts.windows(2).zip(2..);
    let faults = pairs.filter_map(|(pair, part)| {
        let (column, check) = fault_after(names, &pair[0].1, &pair[1].0)?;
        let first = delivery.rows_of(part)?.first;
        Some((first, column, check.to_owned()))
    });
    faults.collect()
}

/// The lines of a file, each with the `\n` that ends it.
struct Lines {
    input: BufReader<MultiGzDecoder<BufReader<File>>>,
    unfolded: u64,
    line: Vec<u8>,
}

impl Lines {
    fn of(file: File) -> Lines {
        Lines {
            input: BufReader::new(MultiGzDecoder::new(BufReader::new(file))),
            unfolded: 0,
            line: Vec::new(),
        }
    }

    /// The next one. The last may lack its `\n` and gets it here.
    fn next(&mut self) -> Result<Option<&[u8]>, Check> {
        self.line.clear();
        let allowed = (LONGEST_LINE as u64).min(MOST_UNFOLDED - self.unfolded) + 1;
        let mut input = self.input.by_ref().take(allowed);
        let read = input.read_until(b'\n', &mut self.line);
        let read = read.map_err(|_| FORMAT)?;
        self.unfolded += read as u64;
        if read == 0 {
            return Ok(None);
        }
        if !self.line.ends_with(b"\n") {
            self.line.push(b'\n');
        }
        let is_too_large = self.line.len() > LONGEST_LINE || self.unfolded > MOST_UNFOLDED;
        match is_too_large {
            true => Err(TOO_LARGE),
            false => Ok(Some(&self.line)),
        }
    }
}

/// A part under way.
struct Part<'a> {
    plan: &'a Plan,
    faults: Faults,
    row_count: u64,
    /// The first key, and that of the row before.
    ends: Option<(Key, Key)>,
    /// Those that the rows name.
    sub_accounts: BTreeSet<Project>,
    insert: Insert,
    /// The row that is being written.
    encoded: Vec<u8>,
}

impl Part<'_> {
    fn read(&mut self, lines: &mut Lines, sink: &mut impl LineSink) -> Result<(), SinkError> {
        loop {
            sink.is_wanted()?;
            let had_faults = !self.faults.is_empty();
            match lines.next() {
                Ok(Some(_)) if self.row_count == self.plan.row_count => {
                    self.faults.of_file("", ROW_COUNT);
                }
                Ok(Some(line)) => self.row(line, sink)?,
                Ok(None) if self.row_count < self.plan.row_count => {
                    self.faults.of_file("", ROW_COUNT);
                }
                Ok(None) => break,
                Err(check) => self.faults.of_file("", check),
            }
            if !had_faults && !self.faults.is_empty() {
                sink.break_off()?;
            }
            if self
                .faults
                .named
                .first()
                .is_some_and(|fault| fault.row_ordinal == 0)
            {
                // The file's own: the rest is not read.
                return Ok(());
            }
        }
        match self.faults.is_empty() {
            true => self.insert.end(sink),
            false => Ok(()),
        }
    }

    fn row(&mut self, line: &[u8], sink: &mut impl LineSink) -> Result<(), SinkError> {
        let plan = self.plan;
        let row_ordinal = plan.first_row + self.row_count;
        self.row_count += 1;
        let mut fault = |path: String, check| self.faults.of_line(row_ordinal, &path, check);
        let text = std::str::from_utf8(&line[..line.len() - 1]).unwrap_or_default();
        let Some(row) = Row::read(text, plan, &mut fault) else {
            return Ok(());
        };
        // A row with a fault in its key is not compared.
        let Some(key) = row.key(&plan.row_key) else {
            return Ok(());
        };
        if let Some((_, before)) = &self.ends
            && let Some((column, check)) = fault_after(&plan.row_key, before, &key)
        {
            fault(column, check);
        }
        if self.faults.is_empty() {
            self.sub_accounts.extend(row.project());
            self.encoded.clear();
            if plan.stores_lines {
                let id = row_id(&plan.provider, &plan.account, &plan.month_name, &key);
                write_row(&mut self.encoded, plan, id, &row);
            }
            let digest = Sha256::digest(line).into();
            self.insert.take(row_ordinal, digest, &self.encoded, sink)?;
        }
        match &mut self.ends {
            Some((_, last)) => *last = key,
            None => self.ends = Some((key.clone(), key)),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Seek, Write};

    use bytes::Bytes;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use serde_json::{Value, json};

    use super::*;
    use crate::amounts::ScopesIn;
    use crate::terms;
    use crate::testing::{CREATE_1, HASH_1, LINE_3, lines_1, plan_1, with};

    fn zipped(text: &[u8]) -> Vec<u8> {
        let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
        writer.write_all(text).expect("zipped");
        writer.finish().expect("zipped")
    }

    /// `bytes` as an open file without a name.
    fn file_of(bytes: &[u8]) -> File {
        let path = std::env::temp_dir().join(format!(
            "pulsus-carbonql-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let options = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path);
        let mut file = options.expect("a temporary file");
        std::fs::remove_file(&path).expect("its name is removed");
        file.write_all(bytes).expect("the file is written");
        file.rewind().expect("the file is read from its start");
        file
    }

    /// What a part handed on.
    #[derive(Default)]
    struct Taken {
        digests: Vec<u8>,
        bytes: usize,
        is_broken_off: bool,
    }

    impl LineSink for Taken {
        fn chunk(&mut self, bytes: Bytes) -> Result<(), SinkError> {
            assert!(!self.is_broken_off, "a row after the fault");
            self.bytes += bytes.len();
            Ok(())
        }

        fn insert_ends(&mut self, _: u64, digests: Vec<u8>) -> Result<(), SinkError> {
            assert!(!self.is_broken_off, "an insert after the fault");
            self.digests.extend(digests);
            Ok(())
        }

        fn break_off(&mut self) -> Result<(), SinkError> {
            assert!(!self.is_broken_off, "broken off twice");
            self.is_broken_off = true;
            Ok(())
        }

        fn is_wanted(&self) -> Result<(), SinkError> {
            Ok(())
        }
    }

    fn read(file: &[u8], plan: &Plan) -> (PartRead<Summary>, Taken) {
        let mut taken = Taken::default();
        let read = read_part(file_of(file), plan, &mut taken);
        (read.expect("the sink takes everything"), taken)
    }

    /// The faults of a part as `row column check`.
    fn faults(file: &[u8], plan: &Plan) -> Vec<String> {
        let (read, taken) = read(file, plan);
        assert_eq!(taken.is_broken_off, !read.faults.is_empty());
        let rows = read.faults.rows().into_iter();
        rows.map(|(row, column, check)| format!("{row} {column} {check}"))
            .collect()
    }

    fn hash_of(digests: &[u8]) -> String {
        format!("{:x}", Sha256::digest(digests))
    }

    fn key(values: [Option<&str>; 4]) -> Key {
        values.map(|value| value.map(str::to_owned)).to_vec()
    }

    /// T7.
    #[test]
    fn a_part_is_read() {
        let lines = lines_1();
        let text = lines.join("\n") + "\n";
        let whole = zipped(text.as_bytes());
        let first = key([Some("data"), None, Some("BigQuery"), Some("us-central1")]);
        let last = key([
            Some("shop"),
            None,
            Some("Compute Engine"),
            Some("europe-west1"),
        ]);

        let projects: Vec<Project> = ["data", "shop"]
            .map(|id| (id.to_owned(), String::new()))
            .to_vec();

        let (head, tail) = text.as_bytes().split_at(700);
        let in_two = [zipped(head), zipped(tail)].concat();
        let without_end = zipped(text.trim_end().as_bytes());
        for (ctx, file) in [
            ("B1's file", &whole),
            ("without its last end", &without_end),
            ("in two members", &in_two),
        ] {
            let (read, taken) = read(file, &plan_1());
            assert!(read.faults.is_empty(), "{ctx}: {:?}", read.faults);
            assert_eq!(read.row_count, 3, "{ctx}");
            let summary = (first.clone(), last.clone(), projects.clone());
            assert_eq!(read.summary, summary, "{ctx}");
            assert_eq!(hash_of(&taken.digests), HASH_1, "{ctx}");
            assert!(taken.bytes > 0, "{ctx}");
        }
        let trial = Plan {
            stores_lines: false,
            ..plan_1()
        };
        let (_, taken) = read(&whole, &trial);
        assert_eq!((hash_of(&taken.digests).as_str(), taken.bytes), (HASH_1, 0));

        let plan = plan_1();
        let of_lines = |lines: &[&str]| zipped((lines.join("\n") + "\n").as_bytes());
        let [one, two, three] = lines.each_ref().map(String::as_str);
        let long = |bytes: usize| format!("{three}{}", " ".repeat(bytes - three.len()));
        let mib = 1 << 20;
        let (longest, too_long) = (long(mib - 1), long(mib));
        let trailing = [whole.as_slice(), b"more"].concat();
        for (ctx, file, expected) in [
            ("not gzip", text.as_bytes().to_vec(), &["0  format"][..]),
            ("nothing", Vec::new(), &["0  format"]),
            (
                "cut short",
                whole[..whole.len() - 9].to_vec(),
                &["0  format"],
            ),
            ("bytes after the end", trailing, &["0  format"]),
            ("a blank line", of_lines(&[one, "", three]), &["2  format"]),
            ("a line of 1 MiB", of_lines(&[one, two, &longest]), &[]),
            (
                "a byte more",
                of_lines(&[one, two, &too_long]),
                &["0  too_large"],
            ),
            ("2 rows for 3", of_lines(&[one, two]), &["0  row_count"]),
            (
                "4 rows for 3",
                of_lines(&[one, two, three, "no JSON"]),
                &["0  row_count"],
            ),
            (
                "a row twice",
                of_lines(&[one, two, two]),
                &["3 row_key row_repeated"],
            ),
            (
                "a row below the one before it",
                of_lines(&[one, three, two]),
                &["3 cloud_service row_order"],
            ),
            (
                "a row with a fault in its key between two",
                of_lines(&[
                    two,
                    &one.replace(r#""sub_account_id":"data""#, r#""sub_account_id":7"#),
                    two,
                ]),
                &["2 sub_account_id value", "3 row_key row_repeated"],
            ),
        ] {
            assert_eq!(faults(&file, &plan), expected, "{ctx}");
        }

        let (short, _) = read(&of_lines(&[one, two]), &plan);
        assert_eq!(short.row_count, 2, "the rows that were read");

        // E12a, and a row without a version after one that has it.
        let declared = Plan {
            method_version: Some("18".to_owned()),
            ..plan_1()
        };
        let differs = [1, 2, 3].map(|row| format!("{row} method_version version_differs"));
        assert_eq!(faults(&whole, &declared), differs);
        let without = two.replace(r#""method_version":"17","#, "");
        let file = of_lines(&[one, &without, three]);
        assert_eq!(faults(&file, &plan), ["2 method_version version_differs"]);

        // Parts of two rows, where the second begins at or below the last key
        // of the first.
        let sent = json!({"rows_per_part": 2, "part_count": 2, "row_count": 4});
        let delivery = terms::delivery(with(CREATE_1, sent).to_string().as_bytes());
        let delivery = delivery.expect("a create");
        let names = plan_1().row_key;
        let between = |second: &Key| {
            let parts = [
                (first.clone(), last.clone(), Vec::new()),
                (second.clone(), last.clone(), Vec::new()),
            ];
            between_parts(&delivery, &names, &[&parts[0], &parts[1]])
        };
        let fault = |column: &str, check: &str| vec![(3, column.to_owned(), check.to_owned())];
        assert_eq!(between(&last), fault("row_key", "row_repeated"));
        assert_eq!(between(&first), fault("sub_account_id", "row_order"));
        let above = key([Some("web"), None, None, None]);
        assert_eq!(between(&above), []);
        assert_eq!(between_parts(&delivery, &names, &[]), []);

        // A part with a fault has no keys to compare.
        let (faulty, _) = read(&file, &plan);
        assert_eq!(faulty.summary, Summary::default());
    }

    /// The scope of a row is known where its value is not.
    #[test]
    fn a_scope_in_the_key_is_compared_beside_a_fault() {
        let mut plan = plan_1();
        plan.row_key = ["resource_id", "scope"].map(str::to_owned).to_vec();
        plan.publishes.scopes_in = ScopesIn::Rows;
        let row = |scope: Value, value: Value| {
            let amount = json!({"measure": "emissions", "scope": scope, "basis": "both",
                "value": value, "unit": "kgCO2e"});
            let sent = json!({"resource_id": "vm-1", "amounts": [amount]});
            with(LINE_3, sent).to_string()
        };
        for (second, third, expected) in [
            (
                row(json!("2"), json!(null)),
                row(json!("2"), json!("1")),
                &["2 amounts[0].value not_null", "3 row_key row_repeated"][..],
            ),
            (
                row(json!("2"), json!("1")),
                row(json!("1"), json!("x")),
                &["3 amounts[0].value value", "3 scope row_order"],
            ),
            // Without a scope there is nothing to compare.
            (
                row(json!("2"), json!("1")),
                row(json!(null), json!("1")),
                &["3 amounts[0].scope not_null"],
            ),
            // Nor is there beside one that no row may have.
            (
                row(json!("total"), json!("1")),
                row(json!("2"), json!("1")),
                &["2 amounts[0].scope one_scope"],
            ),
        ] {
            let lines = [row(json!("1"), json!("1")), second, third];
            let file = zipped((lines.join("\n") + "\n").as_bytes());
            assert_eq!(faults(&file, &plan), expected, "{lines:?}");
        }
    }
}

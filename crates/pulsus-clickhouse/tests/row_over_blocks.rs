//! When the row cursor decodes the bytes it holds (issue #1120).
//!
//! The source is under the test's control: it gives a block, fails or ends on
//! command, and is otherwise pending. The clock stands still and is moved by
//! the test, inside a decode as well, so nothing here depends on the speed of
//! the machine or on how a socket delivers.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use bytes::Bytes;
use clickhouse::_priv::{RowsOver, serialize_row_unvalidated};
use clickhouse::Row;
use clickhouse::error::{Error, Result};

thread_local! {
    /// How many times a row was begun, and how long each decode takes.
    static DECODES: Cell<usize> = const { Cell::new(0) };
    static DECODE_TAKES: Cell<Duration> = const { Cell::new(Duration::ZERO) };
}

/// A `String` that counts its decodes and moves the clock on by the time one
/// takes.
#[derive(serde::Serialize, Debug, Clone, PartialEq)]
struct Text(String);

impl<'de> serde::Deserialize<'de> for Text {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        DECODES.set(DECODES.get() + 1);
        let takes = DECODE_TAKES.get();
        if !takes.is_zero() {
            // The first poll of `advance` moves the clock.
            let mut context = Context::from_waker(Waker::noop());
            let _ = pin!(tokio::time::advance(takes)).poll(&mut context);
        }
        String::deserialize(deserializer).map(Text)
    }
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
struct TextRow {
    text: Text,
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

type Steps = Rc<RefCell<VecDeque<Result<Option<Bytes>>>>>;
type Source = Box<dyn FnMut(&mut Context<'_>) -> Poll<Result<Option<Bytes>>>>;

/// A reader of rows, the steps its source has still to take, and the number
/// of times the reader was woken.
struct Reader {
    rows: RowsOver<Source>,
    steps: Steps,
    wakes: Arc<Wakes>,
}

impl Reader {
    fn new() -> Self {
        DECODES.set(0);
        let steps = Steps::default();
        let taken = Rc::clone(&steps);
        let source: Source = Box::new(move |_| {
            let mut steps = taken.borrow_mut();
            // The client's own source stays ended once it has ended.
            if matches!(steps.front(), Some(Ok(None))) {
                return Poll::Ready(Ok(None));
            }
            steps.pop_front().map_or(Poll::Pending, Poll::Ready)
        });
        Reader {
            rows: RowsOver::new(source),
            steps,
            wakes: Arc::default(),
        }
    }

    fn block(&self, bytes: &[u8]) {
        self.steps
            .borrow_mut()
            .push_back(Ok(Some(Bytes::copy_from_slice(bytes))));
    }

    fn end(&self) {
        self.steps.borrow_mut().push_back(Ok(None));
    }

    fn fail(&self) {
        self.steps
            .borrow_mut()
            .push_back(Err(Error::BadResponse("395".to_string())));
    }

    /// One poll: `row <first letter>x<length>`, `end`, `error <text>` or `pending`.
    fn poll(&mut self) -> String {
        let waker = Waker::from(Arc::clone(&self.wakes));
        match self
            .rows
            .poll_next::<TextRow>(&mut Context::from_waker(&waker))
        {
            Poll::Pending => "pending".to_string(),
            Poll::Ready(Ok(None)) => "end".to_string(),
            Poll::Ready(Ok(Some(TextRow { text: Text(text) }))) => {
                let letter = text.chars().next().expect("a letter");
                assert!(text.chars().all(|other| other == letter));
                format!("row {letter}x{}", text.len())
            }
            Poll::Ready(Err(error)) => format!("error {error}"),
        }
    }

    /// Polls until the source has nothing more.
    fn drain(&mut self) -> Vec<String> {
        let mut seen = Vec::new();
        loop {
            let polled = self.poll();
            let last = !polled.starts_with("row");
            seen.push(polled);
            if last {
                return seen;
            }
        }
    }

    fn wakes(&self) -> usize {
        self.wakes.0.load(Ordering::Relaxed)
    }
}

/// A row of one text, of `length` encoded bytes (from 130 to 16,385).
fn row(letter: &str, length: usize) -> Vec<u8> {
    let text = Text(letter.repeat(length - 2));
    let encoded = serialize_row_unvalidated(&TextRow { text }).expect("encode");
    assert_eq!(encoded.len(), length);
    encoded
}

fn millis(count: u64) -> Duration {
    Duration::from_millis(count)
}

#[test]
fn a_row_over_many_blocks_is_decoded_again_only_when_the_buffer_has_doubled() {
    let mut seen = Vec::new();
    for count in [1, 3, 64, 100] {
        let mut reader = Reader::new();
        for block in row("x", count * 150).chunks(150) {
            reader.block(block);
        }
        reader.end();
        assert_eq!(
            reader.drain(),
            [format!("row xx{}", count * 150 - 2), "end".to_string()]
        );
        seen.push((count, DECODES.get()));
    }
    assert_eq!(seen, [(1, 1), (3, 3), (64, 7), (100, 8)]);

    let letters = ["a", "b", "c", "d", "e", "f", "g", "h", "i"];
    let nine = letters.map(|letter| row(letter, 700)).concat();
    let mut reader = Reader::new();
    for block in nine.chunks(900) {
        reader.block(block);
    }
    reader.end();
    let mut expected = letters.map(|letter| format!("row {letter}x698")).to_vec();
    expected.push("end".to_string());
    assert_eq!(reader.drain(), expected);
    assert_eq!(DECODES.get(), 15);
}

#[test]
fn a_whole_row_is_given_while_the_source_has_no_more() {
    let mut reader = Reader::new();
    let (first, second) = (row("a", 700), row("b", 700));
    reader.block(&first[..600]);
    reader.block(&first[600..]);
    assert_eq!(reader.poll(), "row ax698");
    reader.block(&second[..100]);
    for _ in 0..3 {
        assert_eq!(reader.poll(), "pending");
    }
    // Two for the first row, one for the 100 bytes: a wake alone decodes nothing.
    assert_eq!(DECODES.get(), 3);
    reader.block(&second[100..]);
    reader.end();
    assert_eq!(reader.drain(), ["row bx698", "end"]);
}

/// Every answer holds less than twice the 600 bytes of the first try.
#[test]
fn whole_rows_are_given_before_the_error_or_the_end_that_follows_them() {
    let first = row("a", 700);
    let short = "error not enough data, probably a row type mismatches a database schema";
    let two_more = [row("b", 200), row("c", 150)].concat();
    let cases: [(&[u8], bool, &[&str]); 6] = [
        (&[], true, &["row ax698", "error bad response: 395"]),
        (&[], false, &["row ax698", "end"]),
        (
            &two_more,
            true,
            &[
                "row ax698",
                "row bx198",
                "row cx148",
                "error bad response: 395",
            ],
        ),
        (
            &two_more,
            false,
            &["row ax698", "row bx198", "row cx148", "end"],
        ),
        (
            &two_more[..100],
            true,
            &["row ax698", "error bad response: 395"],
        ),
        (&two_more[..100], false, &["row ax698", short]),
    ];
    for (tail, fails, expected) in cases {
        let mut reader = Reader::new();
        reader.block(&first[..600]);
        reader.block(&[&first[600..], tail].concat());
        if fails {
            reader.fail();
        } else {
            reader.end();
        }
        assert_eq!(
            reader.drain(),
            expected,
            "{} bytes, fails: {fails}",
            tail.len()
        );
    }
}

/// A row of 750 bytes, given in blocks of 150 up to the fourth. Each decode
/// takes `takes`, and `decodes` are the counts after each block.
fn four_blocks_of_five(takes: Duration, decodes: [usize; 4]) -> (Reader, Vec<u8>) {
    DECODE_TAKES.set(takes);
    let mut reader = Reader::new();
    let row = row("a", 750);
    for (block, decodes) in row[..600].chunks(150).zip(decodes) {
        reader.block(block);
        assert_eq!(reader.poll(), "pending");
        assert_eq!(DECODES.get(), decodes);
    }
    (reader, row[600..].to_vec())
}

#[tokio::test(start_paused = true)]
async fn an_idle_source_is_given_as_long_as_the_last_try_took_before_the_next() {
    // Two durations, each with its own end: a wait of a fixed length fails.
    for takes in [20, 5] {
        let (mut reader, last) = four_blocks_of_five(millis(takes), [1, 2, 2, 3]);
        reader.block(&last);
        assert_eq!(reader.poll(), "pending", "a try of {takes} ms");
        let before = reader.wakes();
        tokio::time::advance(millis(takes - 1)).await;
        assert_eq!(
            (reader.wakes(), reader.poll().as_str()),
            (before, "pending"),
            "a try of {takes} ms"
        );
        tokio::time::advance(millis(1)).await;
        assert_eq!(
            (reader.wakes(), reader.poll().as_str()),
            (before + 1, "row ax748"),
            "a try of {takes} ms"
        );
        assert_eq!(DECODES.get(), 4);
    }

    let (mut reader, last) = four_blocks_of_five(millis(1), [1, 2, 3, 4]);
    reader.block(&last);
    assert_eq!(reader.poll(), "row ax748", "a short try is not waited for");
}

#[tokio::test(start_paused = true)]
async fn a_further_block_does_not_begin_the_wait_again() {
    let (mut reader, last) = four_blocks_of_five(millis(20), [1, 2, 2, 3]);
    reader.block(&last);
    assert_eq!(reader.poll(), "pending");
    let before = reader.wakes();
    tokio::time::advance(millis(15)).await;
    let second = row("b", 300);
    reader.block(&second[..150]);
    assert_eq!(reader.poll(), "pending");
    tokio::time::advance(millis(4)).await;
    assert_eq!(
        (reader.wakes(), reader.poll().as_str()),
        (before, "pending")
    );
    tokio::time::advance(millis(1)).await;
    assert_eq!(
        (reader.wakes(), reader.poll().as_str()),
        (before + 1, "row ax748")
    );
    reader.block(&second[150..]);
    reader.end();
    assert_eq!(reader.drain(), ["row bx298", "end"]);
}

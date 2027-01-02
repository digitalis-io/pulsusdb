//! A proxy before ClickHouse's HTTP port that loses or holds back the one
//! request it is told to (issue #1043).
//!
//! A request has a name by which a fault finds it: an insert that claims a
//! row has its key without the tenant, the end of its deduplication token
//! `<tenant>/<key>`; any other insert has its table's name; a change of a
//! table is `alter`; and a read has `read `, and the last of the tables of
//! deliveries it names, or one of [`NAMED_READS`].
//!
//! Each connection carries one request: the proxy asks ClickHouse to close
//! after its answer, so the end of an answer is the end of the stream.

#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// What becomes of a request.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// ClickHouse gets it; its sender's connection is closed unanswered.
    LoseAnswer,
    /// ClickHouse does not get it; the connection is closed.
    LoseInsert,
    /// ClickHouse gets it when [`LossyProxy::release`] says so; the
    /// connection is closed then, unanswered.
    HoldBack,
    /// ClickHouse gets it when [`LossyProxy::release`] says so, and its
    /// answer is passed on.
    Delay,
    /// ClickHouse does not get it; this is its error code that is answered.
    Refuse(i32),
}

/// Where a fault is laid.
#[derive(Clone, Copy)]
struct Laid {
    fault: Fault,
    /// The requests of the name that are let through before it.
    after: usize,
    /// Every later one as well, or this one alone.
    every: bool,
}

#[derive(Default)]
struct Shared {
    faults: HashMap<String, Laid>,
    /// How many requests of a name met a fault.
    arrived: HashMap<String, usize>,
    released: HashSet<String>,
    answered: HashSet<String>,
}

pub struct LossyProxy {
    pub address: SocketAddr,
    shared: Arc<(Mutex<Shared>, Condvar)>,
}

impl LossyProxy {
    /// Serves until the test's process ends.
    pub fn before(upstream: String) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind the proxy");
        let address = listener.local_addr().expect("the proxy's address");
        let shared: Arc<(Mutex<Shared>, Condvar)> = Arc::default();
        let of_connections = Arc::clone(&shared);
        std::thread::spawn(move || {
            for connection in listener.incoming().flatten() {
                let (upstream, shared) = (upstream.clone(), Arc::clone(&of_connections));
                std::thread::spawn(move || serve(connection, &upstream, &shared));
            }
        });
        LossyProxy { address, shared }
    }

    /// Lays `fault` on the next request called `name`.
    pub fn lay(&self, name: &str, fault: Fault) {
        self.lay_after(name, 0, fault);
    }

    /// Lays `fault` on the next but `after` request called `name`.
    pub fn lay_after(&self, name: &str, after: usize, fault: Fault) {
        self.put(
            name,
            Laid {
                fault,
                after,
                every: false,
            },
        );
    }

    /// Lays `fault` on every request called `name` from now on.
    pub fn lay_on_every(&self, name: &str, fault: Fault) {
        self.put(
            name,
            Laid {
                fault,
                after: 0,
                every: true,
            },
        );
    }

    /// Lets every later request called `name` through.
    pub fn lift(&self, name: &str) {
        let mut shared = self.shared.0.lock().expect("the proxy's state");
        shared.faults.remove(name);
    }

    fn put(&self, name: &str, laid: Laid) {
        let mut shared = self.shared.0.lock().expect("the proxy's state");
        shared.arrived.remove(name);
        shared.released.remove(name);
        shared.answered.remove(name);
        shared.faults.insert(name.to_owned(), laid);
    }

    /// The requests called `name` that met their fault.
    pub fn arrived(&self, name: &str) -> usize {
        let shared = self.shared.0.lock().expect("the proxy's state");
        shared.arrived.get(name).copied().unwrap_or(0)
    }

    /// Waits until the request has come.
    pub fn wait_arrived(&self, name: &str) {
        self.wait_arrived_times(name, 1);
    }

    pub fn wait_arrived_times(&self, name: &str, times: usize) {
        wait_for(&self.shared, name, |shared| {
            shared.arrived.get(name).copied().unwrap_or(0) >= times
        });
    }

    /// Lets requests that were held back go on, without waiting.
    pub fn let_go(&self, name: &str) {
        let (state, changed) = &*self.shared;
        let mut shared = state.lock().expect("the proxy's state");
        shared.released.insert(name.to_owned());
        changed.notify_all();
    }

    /// Sends a request that was held back, and waits for ClickHouse's answer.
    pub fn release(&self, name: &str) {
        self.let_go(name);
        self.wait_answered(name);
    }

    /// Waits until ClickHouse has answered that request.
    pub fn wait_answered(&self, name: &str) {
        wait_for(&self.shared, name, |shared| shared.answered.contains(name));
    }
}

fn wait_for(
    (state, changed): &(Mutex<Shared>, Condvar),
    name: &str,
    holds: impl Fn(&Shared) -> bool,
) {
    let shared = state.lock().expect("the proxy's state");
    let (_shared, waited) = changed
        .wait_timeout_while(shared, Duration::from_secs(60), |shared| !holds(shared))
        .expect("the proxy's state");
    assert!(!waited.timed_out(), "{name}: the proxy waited 60 s");
}

/// One request and its answer, or what its fault leaves of them.
fn serve(client: TcpStream, upstream: &str, shared: &(Mutex<Shared>, Condvar)) -> Option<()> {
    let mut reader = BufReader::new(client);
    let request = read_request(&mut reader)?;
    let mut client = reader.into_inner();
    let (state, changed) = shared;
    let fault = name_of(&request).and_then(|name| {
        let mut shared = state.lock().expect("the proxy's state");
        let laid = shared.faults.get_mut(&name)?;
        if laid.after > 0 {
            laid.after -= 1;
            return None;
        }
        let Laid { fault, every, .. } = *laid;
        if !every {
            shared.faults.remove(&name);
        }
        *shared.arrived.entry(name.clone()).or_default() += 1;
        changed.notify_all();
        Some((name, fault))
    });
    let Some((name, fault)) = fault else {
        client.write_all(&forward(upstream, &request.bytes)?).ok()?;
        return client.shutdown(Shutdown::Both).ok();
    };
    if fault == Fault::LoseInsert {
        return client.shutdown(Shutdown::Both).ok();
    }
    if let Fault::Refuse(code) = fault {
        let body = format!("Code: {code}. DB::Exception: refused by the test. (TEST)\n");
        let answer = format!(
            "HTTP/1.1 500 Internal Server Error\r\nX-ClickHouse-Exception-Code: {code}\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        client.write_all(answer.as_bytes()).ok()?;
        return client.shutdown(Shutdown::Both).ok();
    }
    if matches!(fault, Fault::HoldBack | Fault::Delay) {
        wait_for(shared, &name, |shared| shared.released.contains(&name));
    }
    let answer = forward(upstream, &request.bytes)?;
    assert!(
        fault == Fault::Delay || answer.starts_with(b"HTTP/1.1 200"),
        "{name}: {}",
        String::from_utf8_lossy(&answer)
    );
    let mut shared = state.lock().expect("the proxy's state");
    shared.answered.insert(name);
    changed.notify_all();
    drop(shared);
    if fault == Fault::Delay {
        client.write_all(&answer).ok()?;
    }
    client.shutdown(Shutdown::Both).ok()
}

struct Request {
    line: String,
    bytes: Vec<u8>,
}

/// A request, whole, with the word that the connection ends after it.
fn read_request(reader: &mut impl BufRead) -> Option<Request> {
    let mut line = String::new();
    reader.read_line(&mut line).ok().filter(|read| *read > 0)?;
    let mut bytes = format!("{line}Connection: close\r\n").into_bytes();
    let (mut length, mut chunked) = (0, false);
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).ok()?;
        let (name, value) = header.split_once(':').unwrap_or_default();
        match name.to_ascii_lowercase().as_str() {
            "connection" => continue,
            "content-length" => length = value.trim().parse().ok()?,
            "transfer-encoding" => chunked = true,
            _ => {}
        }
        bytes.extend_from_slice(header.as_bytes());
        if header == "\r\n" {
            break;
        }
    }
    while chunked {
        let mut size = String::new();
        reader.read_line(&mut size).ok()?;
        bytes.extend_from_slice(size.as_bytes());
        let size = usize::from_str_radix(size.trim(), 16).ok()?;
        take(reader, size + 2, &mut bytes)?;
        chunked = size > 0;
    }
    take(reader, length, &mut bytes)?;
    Some(Request { line, bytes })
}

fn take(reader: &mut impl BufRead, size: usize, bytes: &mut Vec<u8>) -> Option<()> {
    let start = bytes.len();
    bytes.resize(start + size, 0);
    reader.read_exact(&mut bytes[start..]).ok()
}

/// Reads that go by a name of their own, and what only they say.
const NAMED_READS: [(&str, &str); 5] = [
    ("judged_batches", " AS next_batches"),
    ("newest_epoch", " AS newest_published_at"),
    ("scope_publications", "scope_key = "),
    ("lines_held", " AS charge_start"),
    ("bills_reported", " AS newest_bills"),
];

/// What the names of the tables of deliveries begin with.
const FAMILIES: [&str; 2] = ["cost_", "carbon_"];

/// The name by which a fault finds the request: see the module's text.
fn name_of(request: &Request) -> Option<String> {
    let mut line = request.line.replace('+', " ");
    for (code, letter) in [("%20", " "), ("%28", "("), ("%2F", "/"), ("%60", "")] {
        line = line.replace(code, letter);
    }
    if let Some((_, token)) = line.split_once("insert_deduplication_token=") {
        let token = token.split(['&', ' ']).next()?;
        return Some(token.split_once('/')?.1.to_owned());
    }
    if let Some((_, insert)) = line.split_once("INSERT INTO ") {
        let table = insert.split(['(', '&', ' ']).next()?;
        return Some(table.replace('`', ""));
    }
    let statement = String::from_utf8_lossy(&request.bytes);
    if statement.contains("ALTER TABLE ") {
        return Some("alter".to_owned());
    }
    if !statement.contains("SELECT ") {
        return None;
    }
    let named = |(_, says): &&(&str, &str)| statement.contains(says);
    if let Some((name, _)) = NAMED_READS.iter().find(named) {
        return Some(format!("read {name}"));
    }
    let last_of = |family: &&str| statement.rfind(&format!(".{family}"));
    let start = FAMILIES.iter().filter_map(last_of).max()? + 1;
    let mut table =
        statement[start..].split(|letter: char| !letter.is_ascii_alphanumeric() && letter != '_');
    Some(format!("read {}", table.next()?))
}

fn forward(upstream: &str, request: &[u8]) -> Option<Vec<u8>> {
    let mut stream = TcpStream::connect(upstream).ok()?;
    stream.write_all(request).ok()?;
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).ok()?;
    Some(answer)
}

//! A proxy before ClickHouse's HTTP port that loses or holds back the one
//! insert it is told to (issue #1043).
//!
//! Each connection carries one request: the proxy asks ClickHouse to close
//! after its answer, so the end of an answer is the end of the stream.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// What becomes of the next insert that claims a source.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// ClickHouse gets it; its sender's connection is closed unanswered.
    LoseAnswer,
    /// ClickHouse does not get it; the connection is closed.
    LoseInsert,
    /// ClickHouse gets it when [`LossyProxy::release`] says so; the
    /// connection is closed then, unanswered.
    HoldBack,
}

#[derive(Default)]
struct Shared {
    faults: HashMap<String, Fault>,
    arrived: HashSet<String>,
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

    /// Lays `fault` on the next insert that claims `source_id`.
    pub fn lay(&self, source_id: &str, fault: Fault) {
        let mut shared = self.shared.0.lock().expect("the proxy's state");
        shared.faults.insert(source_id.to_owned(), fault);
    }

    /// Waits until that insert has come.
    pub fn wait_arrived(&self, source_id: &str) {
        self.wait(source_id, |shared| &shared.arrived);
    }

    /// Sends an insert that was held back, and waits for ClickHouse's answer.
    pub fn release(&self, source_id: &str) {
        let (state, changed) = &*self.shared;
        let mut shared = state.lock().expect("the proxy's state");
        shared.released.insert(source_id.to_owned());
        changed.notify_all();
        drop(shared);
        self.wait_answered(source_id);
    }

    /// Waits until ClickHouse has answered that insert.
    pub fn wait_answered(&self, source_id: &str) {
        self.wait(source_id, |shared| &shared.answered);
    }

    fn wait(&self, source_id: &str, of: fn(&Shared) -> &HashSet<String>) {
        wait_for(&self.shared, source_id, of);
    }
}

fn wait_for(
    (state, changed): &(Mutex<Shared>, Condvar),
    source_id: &str,
    of: fn(&Shared) -> &HashSet<String>,
) {
    let shared = state.lock().expect("the proxy's state");
    let (_shared, waited) = changed
        .wait_timeout_while(shared, Duration::from_secs(60), |shared| {
            !of(shared).contains(source_id)
        })
        .expect("the proxy's state");
    assert!(!waited.timed_out(), "{source_id}: the proxy waited 60 s");
}

/// One request and its answer, or what its fault leaves of them.
fn serve(client: TcpStream, upstream: &str, shared: &(Mutex<Shared>, Condvar)) -> Option<()> {
    let mut reader = BufReader::new(client);
    let request = read_request(&mut reader)?;
    let mut client = reader.into_inner();
    let (state, changed) = shared;
    let claimed = claimed_source(&request.line);
    let fault = claimed.as_ref().and_then(|source_id| {
        let mut shared = state.lock().expect("the proxy's state");
        let fault = shared.faults.remove(source_id)?;
        shared.arrived.insert(source_id.clone());
        changed.notify_all();
        Some((source_id.clone(), fault))
    });
    let Some((source_id, fault)) = fault else {
        client.write_all(&forward(upstream, &request.bytes)?).ok()?;
        return client.shutdown(Shutdown::Both).ok();
    };
    if fault == Fault::LoseInsert {
        return client.shutdown(Shutdown::Both).ok();
    }
    if fault == Fault::HoldBack {
        wait_for(shared, &source_id, |shared| &shared.released);
    }
    let answer = forward(upstream, &request.bytes)?;
    assert!(
        answer.starts_with(b"HTTP/1.1 200"),
        "{source_id}: {}",
        String::from_utf8_lossy(&answer)
    );
    let mut shared = state.lock().expect("the proxy's state");
    shared.answered.insert(source_id);
    changed.notify_all();
    drop(shared);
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

/// The source an insert claims, by its deduplication token `<tenant>/<source>`.
fn claimed_source(line: &str) -> Option<String> {
    let (_, token) = line.split_once("insert_deduplication_token=")?;
    let token = token.split(['&', ' ']).next()?.replace("%2F", "/");
    Some(token.split_once('/')?.1.to_owned())
}

fn forward(upstream: &str, request: &[u8]) -> Option<Vec<u8>> {
    let mut stream = TcpStream::connect(upstream).ok()?;
    stream.write_all(request).ok()?;
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).ok()?;
    Some(answer)
}

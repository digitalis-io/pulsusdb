//! A stub ClickHouse HTTP server for read-failure tests (issue #803).
//!
//! A std-thread server on an ephemeral loopback port (`127.0.0.1:0`, so it
//! declares nothing in the reserved fixed-port range and two can run at
//! once). It reads request after request on each connection. A request
//! whose query text is exactly `SELECT 1` gets `200` and `1\n`, so the
//! pool's connect ping passes; every other request is answered by the
//! stub's [`Mode`], and its query text is recorded in arrival order, with
//! its request target and body (issue #914). Every request, `SELECT 1`
//! included, is counted on arrival ([`StubServer::arrived`]).
//!
//! Success bodies are framed as `mock_clickhouse.rs` frames its blocks: one
//! LZ4 block (`clickhouse::_priv::lz4_compress`) holding a
//! `RowBinaryWithNamesAndTypes` result.
//!
//! Included by `#[path]` from `pulsus-clickhouse`, `pulsus-read` and
//! `pulsus-server` tests.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

/// The `X-ClickHouse-Query-Id` every answer states, as a server states the
/// id it gave a statement (issue #956).
pub const STUB_QUERY_ID: &str = "stub-query-id";

/// One scripted answer.
#[derive(Clone, Debug)]
pub enum Reply {
    /// `500` with `X-ClickHouse-Exception-Code: n` and the body
    /// `Code: n. DB::Exception: stub`.
    Code(i32),
    /// A `200` result with this header, as `(name, ClickHouse type)` pairs
    /// copied from the fields of the row struct the statement decodes, and
    /// no rows.
    Empty(Vec<(&'static str, &'static str)>),
    /// A `200` result with one `String` column of this name and these rows.
    Strings(&'static str, Vec<String>),
    /// [`Reply::Strings`] in compressed blocks of so many bytes each (issue
    /// #990).
    Blocks(&'static str, Vec<String>, usize),
    /// A `200` result with this header and these rows, already encoded as
    /// RowBinary (issue #914).
    Rows(Vec<(&'static str, &'static str)>, Vec<u8>),
    /// [`Reply::Rows`], then the exception of this code in the body, as a
    /// server ends an answer that fails after some rows (issue #873).
    RowsThenException(Vec<(&'static str, &'static str)>, Vec<u8>, i32),
    /// No answer: the connection is held, as [`Mode::Silent`] holds all of
    /// them (issue #1171).
    Never,
}

#[path = "exception_frame.rs"]
mod exception_frame;

/// The tag of [`Reply::RowsThenException`]'s frame, which its answer states.
const EXCEPTION_TAG: &str = "zgnglmkjouifsqby";

/// How a stub answers every request other than `SELECT 1`.
#[derive(Clone, Debug)]
pub enum Mode {
    /// Holds the socket and never answers.
    Silent,
    /// [`Reply::Code`] to every request.
    Code(i32),
    /// One reply per request, in arrival order; a request past the end
    /// gets `Code(60)`.
    Script(Vec<Reply>),
    /// `reply` to a request whose query text starts with `prefix`,
    /// `otherwise` to every other.
    Route {
        prefix: &'static str,
        reply: Reply,
        otherwise: Reply,
    },
    /// The reply of the first `(needle, reply)` whose needle the query
    /// text contains; `otherwise` to every other (issue #989 step P2).
    Needles {
        routes: Vec<(&'static str, Reply)>,
        otherwise: Reply,
    },
}

/// One request other than `SELECT 1`, as it arrived (issue #914): its
/// request target (path and query string) and its body, untrimmed. Issue
/// #989 step P3a adds the request line's method, every header line as
/// sent, and the body's raw bytes (a request with external tables carries
/// binary parts, which `body` holds lossily).
#[derive(Clone, Debug)]
pub struct Recorded {
    pub target: String,
    pub body: String,
    pub method: String,
    pub headers: Vec<String>,
    pub raw: Vec<u8>,
}

impl Recorded {
    /// The request's query text exactly as it arrived: the body when it
    /// has one, else the decoded `query` URL parameter, untrimmed.
    pub fn text(&self) -> String {
        if !self.body.is_empty() {
            return self.body.clone();
        }
        self.url_pairs()
            .into_iter()
            .find(|(k, _)| k == "query")
            .map(|(_, v)| v)
            .unwrap_or_default()
    }

    /// The target's URL parameters, decoded, in order.
    pub fn url_pairs(&self) -> Vec<(String, String)> {
        self.target
            .split_once('?')
            .map(|(_, q)| q)
            .unwrap_or("")
            .split('&')
            .filter(|kv| !kv.is_empty())
            .map(|kv| {
                let (name, value) = kv.split_once('=').unwrap_or((kv, ""));
                (percent_decode(name), percent_decode(value))
            })
            .collect()
    }

    /// The value of header `name`, matched without regard to case.
    pub fn header(&self, name: &str) -> Option<String> {
        self.headers.iter().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_string())
        })
    }
}

/// What the serving threads share.
struct Shared {
    mode: Mode,
    script: Mutex<VecDeque<Reply>>,
    requests: Mutex<Vec<String>>,
    recorded: Mutex<Vec<Recorded>>,
    /// Every request as it arrived, `SELECT 1` included (issue #914).
    every: Mutex<Vec<Recorded>>,
    arrived: AtomicUsize,
    stop: AtomicBool,
    pace: Option<Arc<Pace>>,
}

/// The bytes of one paced piece: well inside a loopback socket's first
/// receive buffer, so a piece is written whole while the client waits.
const PIECE: usize = 16 * 1024;

#[derive(Default)]
struct PaceState {
    parked: bool,
    parks: u64,
    writing: bool,
    last: u64,
}

/// T-P4a-15: replies written in [`PIECE`]-byte pieces, each only while
/// the client's runtime thread is parked and after it parked again since
/// the last piece; the thread, woken, waits until the piece is whole. So
/// every read finds whole pieces, the same on every run. Its two hooks are
/// the runtime's `on_thread_park` and `on_thread_unpark`.
#[derive(Default)]
pub struct Pace {
    state: Mutex<PaceState>,
    changed: Condvar,
}

impl Pace {
    pub fn before_park(&self) {
        let mut st = lock(&self.state);
        st.parked = true;
        st.parks += 1;
        self.changed.notify_all();
    }

    pub fn after_unpark(&self) {
        let mut st = lock(&self.state);
        while st.writing {
            st = self.changed.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        st.parked = false;
    }

    fn write(&self, sock: &mut TcpStream, bytes: &[u8]) -> std::io::Result<()> {
        for piece in bytes.chunks(PIECE) {
            {
                let mut st = lock(&self.state);
                while !(st.parked && st.parks > st.last) {
                    st = self.changed.wait(st).unwrap_or_else(|e| e.into_inner());
                }
                st.writing = true;
            }
            let wrote = sock.write_all(piece).and_then(|()| sock.flush());
            let mut st = lock(&self.state);
            st.writing = false;
            st.last = st.parks;
            self.changed.notify_all();
            wrote?;
        }
        Ok(())
    }
}

fn send(sock: &mut TcpStream, shared: &Shared, head: &[u8], body: &[u8]) -> std::io::Result<()> {
    match &shared.pace {
        Some(pace) => {
            let mut all = head.to_vec();
            all.extend_from_slice(body);
            pace.write(sock, &all)
        }
        None => {
            sock.write_all(head)?;
            sock.write_all(body)?;
            sock.flush()
        }
    }
}

/// A running stub. Dropping it stops the accept loop and every connection.
pub struct StubServer {
    pub addr: SocketAddr,
    shared: Arc<Shared>,
    handle: Option<thread::JoinHandle<()>>,
}

impl StubServer {
    pub fn start(mode: Mode) -> Self {
        Self::start_with(mode, None)
    }

    /// [`StubServer::start`], its replies paced by `pace` (T-P4a-15).
    pub fn start_paced(mode: Mode, pace: Arc<Pace>) -> Self {
        Self::start_with(mode, Some(pace))
    }

    fn start_with(mode: Mode, pace: Option<Arc<Pace>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the stub");
        let addr = listener.local_addr().expect("local_addr");
        listener.set_nonblocking(true).expect("nonblocking");
        let script = match &mode {
            Mode::Script(replies) => replies.iter().cloned().collect(),
            _ => VecDeque::new(),
        };
        let shared = Arc::new(Shared {
            mode,
            script: Mutex::new(script),
            requests: Mutex::new(Vec::new()),
            recorded: Mutex::new(Vec::new()),
            every: Mutex::new(Vec::new()),
            arrived: AtomicUsize::new(0),
            stop: AtomicBool::new(false),
            pace,
        });
        let accept_shared = Arc::clone(&shared);
        let handle = thread::spawn(move || {
            while !accept_shared.stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((sock, _)) => {
                        let conn_shared = Arc::clone(&accept_shared);
                        thread::spawn(move || serve_connection(sock, &conn_shared));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            shared,
            handle: Some(handle),
        }
    }

    /// The query text of every request other than `SELECT 1`, in arrival
    /// order.
    pub fn requests(&self) -> Vec<String> {
        lock(&self.shared.requests).clone()
    }

    /// How many requests other than `SELECT 1` arrived.
    pub fn answered(&self) -> usize {
        lock(&self.shared.requests).len()
    }

    /// Every request, `SELECT 1` included, target and body untrimmed, in
    /// arrival order (issue #914).
    pub fn every_request(&self) -> Vec<Recorded> {
        lock(&self.shared.every).clone()
    }

    /// Every request other than `SELECT 1`, target and body, in arrival
    /// order (issue #914).
    pub fn recorded(&self) -> Vec<Recorded> {
        lock(&self.shared.recorded).clone()
    }

    /// How many requests arrived, `SELECT 1` included, each counted before
    /// it is answered (issue #914).
    pub fn arrived(&self) -> usize {
        self.shared.arrived.load(Ordering::SeqCst)
    }
}

impl Drop for StubServer {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// One parsed request: its query text, from the body or else the `query`
/// URL parameter, and the request as it arrived.
fn read_request(
    sock: &mut TcpStream,
    shared: &Shared,
    pending: &mut Vec<u8>,
) -> Option<(String, Recorded)> {
    let mut tmp = [0u8; 4096];
    let head_end = loop {
        if let Some(i) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        match sock.read(&mut tmp) {
            Ok(0) => return None,
            Ok(n) => pending.extend_from_slice(&tmp[..n]),
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    || error.kind() == std::io::ErrorKind::TimedOut =>
            {
                if shared.stop.load(Ordering::Relaxed) {
                    return None;
                }
            }
            Err(_) => return None,
        }
    };
    let head = String::from_utf8_lossy(&pending[..head_end]).to_string();
    let content_length: usize = head
        .split("\r\n")
        .find_map(|line| {
            let lower = line.to_ascii_lowercase();
            lower
                .strip_prefix("content-length:")
                .map(|v| v.trim().to_string())
        })
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    while pending.len() < head_end + content_length {
        match sock.read(&mut tmp) {
            Ok(0) => return None,
            Ok(n) => pending.extend_from_slice(&tmp[..n]),
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    || error.kind() == std::io::ErrorKind::TimedOut =>
            {
                if shared.stop.load(Ordering::Relaxed) {
                    return None;
                }
            }
            Err(_) => return None,
        }
    }
    let raw = pending[head_end..head_end + content_length].to_vec();
    let body = String::from_utf8_lossy(&raw).to_string();
    pending.drain(..head_end + content_length);
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let method = request_line
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_string();
    let target = request_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("")
        .to_string();
    let headers = lines
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();
    let recorded = Recorded {
        target: target.clone(),
        body: body.clone(),
        method,
        headers,
        raw,
    };
    if !body.trim().is_empty() {
        return Some((body.trim().to_string(), recorded));
    }
    let query = target
        .split_once('?')
        .map(|(_, q)| q)
        .unwrap_or("")
        .split('&')
        .find_map(|kv| kv.strip_prefix("query="))
        .map(percent_decode)
        .unwrap_or_default();
    Some((query.trim().to_string(), recorded))
}

fn percent_decode(encoded: &str) -> String {
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(b) => {
                        out.push(b);
                        i += 2;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn serve_connection(mut sock: TcpStream, shared: &Shared) {
    sock.set_nonblocking(false).ok();
    sock.set_read_timeout(Some(Duration::from_millis(100))).ok();
    let mut pending = Vec::new();
    while let Some((query, recorded)) = read_request(&mut sock, shared, &mut pending) {
        shared.arrived.fetch_add(1, Ordering::SeqCst);
        lock(&shared.every).push(recorded.clone());
        if query == "SELECT 1" {
            if write_result(&mut sock, shared, b"1\n").is_err() {
                return;
            }
            continue;
        }
        lock(&shared.requests).push(query.clone());
        lock(&shared.recorded).push(recorded);
        let reply = match &shared.mode {
            Mode::Silent => Reply::Never,
            Mode::Code(n) => Reply::Code(*n),
            Mode::Script(_) => {
                let mut script = lock(&shared.script);
                match script.front() {
                    Some(next) if is_node_lookup(&query) && !is_series(next) => one_series(),
                    _ => script.pop_front().unwrap_or(Reply::Code(60)),
                }
            }
            Mode::Route {
                prefix,
                reply,
                otherwise,
            } => {
                if statement_of(&query).starts_with(prefix) {
                    reply.clone()
                } else {
                    otherwise.clone()
                }
            }
            Mode::Needles { routes, otherwise } => routes
                .iter()
                .find(|(needle, _)| query.contains(needle))
                .map_or_else(|| otherwise.clone(), |(_, reply)| reply.clone()),
        };
        let reply = match &shared.mode {
            Mode::Code(_) | Mode::Silent => reply,
            _ if is_node_lookup(&query) => node_series(&query, reply),
            _ => reply,
        };
        let sent = match fold_reply(&query, reply) {
            Reply::Never => {
                while !shared.stop.load(Ordering::Relaxed) {
                    thread::sleep(Duration::from_millis(20));
                }
                return;
            }
            Reply::Code(n) => write_code(&mut sock, shared, n),
            Reply::Empty(columns) => write_result(&mut sock, shared, &header(&columns)),
            Reply::Rows(columns, rows) => {
                let mut body = header(&columns);
                body.extend_from_slice(&rows);
                write_result(&mut sock, shared, &body)
            }
            Reply::RowsThenException(columns, rows, code) => {
                let mut body = header(&columns);
                body.extend_from_slice(&rows);
                write_broken_result(&mut sock, shared, &body, code)
            }
            Reply::Strings(column, values) => {
                write_result(&mut sock, shared, &strings(column, &values))
            }
            Reply::Blocks(column, values, size) => {
                write_blocks(&mut sock, shared, strings(column, &values).chunks(size))
            }
        };
        if sent.is_err() {
            return;
        }
    }
}

/// One `String` column of this name and these rows, header first.
fn strings(column: &'static str, values: &[String]) -> Vec<u8> {
    let mut body = header(&[(column, "String")]);
    for value in values {
        body.extend_from_slice(&varint(value.len()));
        body.extend_from_slice(value.as_bytes());
    }
    body
}

/// LEB128, which is what RowBinary uses for lengths.
fn varint(mut value: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return out;
        }
        out.push(byte | 0x80);
    }
}

/// The SQL of a request, which a request with tables holds as its first part.
pub fn statement_of(query: &str) -> &str {
    let part = match query.starts_with("--") {
        true => query.split_once("\r\n\r\n"),
        false => None,
    };
    part.map_or(query, |(_, after)| {
        after.split_once("\r\n--").map_or(after, |(sql, _)| sql)
    })
}

/// Whether `query` looks up a pushed node's series (issue #989 step P8a).
fn is_node_lookup(query: &str) -> bool {
    query.starts_with("SELECT fingerprint, ") && query.contains(" AS key FROM (")
}

/// Whether `reply` holds series and their labels.
fn is_series(reply: &Reply) -> bool {
    let (Reply::Empty(columns) | Reply::Rows(columns, _)) = reply else {
        return false;
    };
    matches!(
        columns.iter().map(|(name, _)| *name).collect::<Vec<_>>()[..],
        ["fingerprint", "metric_name", "labels"]
    )
}

/// The one series `m{i="1"}`, for a stub that names none.
fn one_series() -> Reply {
    let mut row = 9_060_001u128.to_le_bytes().to_vec();
    for text in ["m", "{\"i\":\"1\"}"] {
        row.extend_from_slice(&varint(text.len()));
        row.extend_from_slice(text.as_bytes());
    }
    let columns = vec![
        ("fingerprint", "UInt128"),
        ("metric_name", "String"),
        ("labels", "String"),
    ];
    Reply::Rows(columns, row)
}

/// The series of `reply`, or [`one_series`], as the node's lookup asks for
/// them: the labels cut to its grouping's.
fn node_series(query: &str, reply: Reply) -> Reply {
    if matches!(&reply, Reply::Code(_)) && !is_series(&reply) {
        return node_series(query, one_series());
    }
    let reply = if is_series(&reply) {
        reply
    } else {
        one_series()
    };
    let rows = match reply {
        Reply::Rows(_, rows) => rows,
        _ => Vec::new(),
    };
    let head = query.split(" AS key FROM (").next().unwrap_or("");
    let quoted = |text: &str| -> Vec<String> {
        text.split('\'')
            .skip(1)
            .step_by(2)
            .map(str::to_string)
            .collect()
    };
    let kept = |key: &str| match (head.split_once(" NOT IN ("), head.split_once(" IN (")) {
        (Some((_, list)), _) => {
            !quoted(list.split(')').next().unwrap_or("")).contains(&key.to_string())
        }
        (_, Some((_, list))) => {
            quoted(list.split(')').next().unwrap_or("")).contains(&key.to_string())
        }
        _ => !head.contains("CAST([]"),
    };
    let named = !head.contains("'' AS metric_name");
    let (mut out, mut rest) = (Vec::new(), rows.as_slice());
    while !rest.is_empty() {
        let (id, tail) = rest.split_at(16);
        out.extend_from_slice(id);
        rest = tail;
        let mut texts = Vec::new();
        for _ in 0..2 {
            let (mut len, mut shift) = (0usize, 0);
            loop {
                let byte = rest[0];
                rest = &rest[1..];
                len |= ((byte & 0x7f) as usize) << shift;
                shift += 7;
                if byte < 0x80 {
                    break;
                }
            }
            let (text, tail) = rest.split_at(len);
            texts.push(String::from_utf8(text.to_vec()).expect("text"));
            rest = tail;
        }
        let name = if named { texts[0].as_str() } else { "" };
        out.extend_from_slice(&varint(name.len()));
        out.extend_from_slice(name.as_bytes());
        let parts: Vec<String> = texts[1]
            .split('"')
            .skip(1)
            .step_by(2)
            .map(str::to_string)
            .collect();
        let pairs: Vec<&[String]> = parts.chunks(2).filter(|pair| kept(&pair[0])).collect();
        out.extend_from_slice(&varint(pairs.len()));
        for text in pairs.into_iter().flatten() {
            out.extend_from_slice(&varint(text.len()));
            out.extend_from_slice(text.as_bytes());
        }
    }
    let columns = vec![
        ("fingerprint", "UInt128"),
        ("metric_name", "String"),
        ("key", "Array(Tuple(String, String))"),
    ];
    Reply::Rows(columns, out)
}

/// A group's labels.
type Key = Vec<(String, String)>;

/// A group's points: a step and its value.
type Points = Vec<(u32, f64)>;

/// A range aggregate's rows `(gid, gi, agg)`, given to the statement that asks
/// for them by number: the groups numbered in label order, the facts under 0.
fn fold_reply(query: &str, reply: Reply) -> Reply {
    let (columns, rows) = match &reply {
        Reply::Empty(columns) => (columns, &Vec::new()),
        Reply::Rows(columns, rows) => (columns, rows),
        _ => return reply,
    };
    let names: Vec<&str> = columns.iter().map(|(name, _)| *name).collect();
    let told = names == ["gid", "gi", "agg"] || names.contains(&"gi_start");
    if !told || !query.contains(" AS grouped") {
        return reply;
    }
    let points: u32 = query
        .split_once(" AS grid_n")
        .and_then(|(head, _)| head.rsplit([' ', ',']).next())
        .and_then(|text| text.parse().ok())
        .expect("a grid");
    fn take<'a>(rows: &mut &'a [u8], count: usize) -> &'a [u8] {
        let (head, tail) = rows.split_at(count);
        *rows = tail;
        head
    }
    fn len(rows: &mut &[u8]) -> usize {
        let (mut value, mut shift) = (0usize, 0);
        loop {
            let byte = take(rows, 1)[0];
            value |= ((byte & 0x7f) as usize) << shift;
            shift += 7;
            if byte < 0x80 {
                return value;
            }
        }
    }
    let mut groups: std::collections::BTreeMap<Key, Points> = Default::default();
    let mut facts = Vec::new();
    let mut rest = rows.as_slice();
    if names.contains(&"gi_start") {
        // Rows of runs, `arm` first at a level: 5 a run, 0 the built time, 4
        // the histograms any selector met. A run whose steps are several is
        // its first and "holds to its last" (issue #989 step P8a2).
        let mut numbers: std::collections::BTreeMap<u32, Points> = Default::default();
        let mut own_histograms = 0u32;
        while !rest.is_empty() {
            let arm = match names[0] {
                "arm" => take(&mut rest, 1)[0],
                _ => 5,
            };
            let mut four = || u32::from_le_bytes(take(&mut rest, 4).try_into().expect("4"));
            let (gid, start, end) = (four(), four(), four());
            let agg = match columns.iter().find(|(name, _)| *name == "agg") {
                Some((_, "UInt32")) => f64::from(four()),
                _ => f64::from_le_bytes(take(&mut rest, 8).try_into().expect("8")),
            };
            let flags = match names.contains(&"flags") {
                true => take(&mut rest, 1)[0],
                false => 1,
            };
            let histograms = match names.contains(&"t") {
                true => i64::from_le_bytes(take(&mut rest, 8).try_into().expect("8")),
                false => 0,
            };
            match arm {
                0 => facts.push((points, agg)),
                4 if histograms > 0 => facts.push((points + 2, histograms as f64)),
                5 => {
                    own_histograms += u32::from(flags & 2 != 0);
                    if flags & 1 != 0 {
                        let of = numbers.entry(gid + 1).or_default();
                        of.push((start, agg));
                        if end > start {
                            of.push(((1 << 31) | end, agg));
                        }
                    }
                }
                _ => {}
            }
        }
        if own_histograms > 0 {
            facts.push((points + 1, f64::from(own_histograms)));
        }
        if !facts.is_empty() {
            numbers.insert(0, facts);
        }
        return runs_reply(numbers);
    }
    while !rest.is_empty() {
        let pairs = len(&mut rest);
        let mut text = || {
            let size = len(&mut rest);
            String::from_utf8(take(&mut rest, size).to_vec()).expect("text")
        };
        let gid: Key = (0..pairs).map(|_| (text(), text())).collect();
        let gi = u32::from_le_bytes(take(&mut rest, 4).try_into().expect("4"));
        if take(&mut rest, 1)[0] == 1 {
            // A group without a value: it has a number and no row.
            groups.entry(gid).or_default();
            continue;
        }
        let agg = f64::from_le_bytes(take(&mut rest, 8).try_into().expect("8"));
        match gid.as_slice() {
            [(key, what)] if key.is_empty() => match what.as_str() {
                "built" => facts.push((points, agg)),
                "" => facts.push((points + 1, agg)),
                "hist_n" => facts.push((points + 2, agg)),
                _ => {}
            },
            _ => groups.entry(gid).or_default().push((gi, agg)),
        }
    }
    let mut numbers: std::collections::BTreeMap<u32, Points> = Default::default();
    if !facts.is_empty() {
        numbers.insert(0, facts);
    }
    for (at, mut points) in groups.into_values().enumerate() {
        if !points.is_empty() {
            points.sort_by_key(|(gi, _)| *gi);
            numbers.insert(at as u32 + 1, points);
        }
    }
    runs_reply(numbers)
}

/// The rows of an aggregate's statement: a number and its points.
fn runs_reply(numbers: std::collections::BTreeMap<u32, Points>) -> Reply {
    let mut out = Vec::new();
    for (number, points) in &numbers {
        out.extend_from_slice(&number.to_le_bytes());
        out.extend_from_slice(&varint(points.len()));
        for (gi, agg) in points {
            out.extend_from_slice(&gi.to_le_bytes());
            out.extend_from_slice(&agg.to_le_bytes());
        }
    }
    Reply::Rows(
        vec![
            ("sn", "UInt32"),
            ("points", "Array(Tuple(UInt32, Float64))"),
        ],
        out,
    )
}

/// The `RowBinaryWithNamesAndTypes` prelude: the column count, every
/// name, then every type.
fn header(columns: &[(&str, &str)]) -> Vec<u8> {
    let mut out = varint(columns.len());
    for (name, _) in columns {
        out.extend_from_slice(&varint(name.len()));
        out.extend_from_slice(name.as_bytes());
    }
    for (_, ty) in columns {
        out.extend_from_slice(&varint(ty.len()));
        out.extend_from_slice(ty.as_bytes());
    }
    out
}

fn write_result(sock: &mut TcpStream, shared: &Shared, block: &[u8]) -> std::io::Result<()> {
    write_blocks(sock, shared, std::iter::once(block))
}

fn write_blocks<'a>(
    sock: &mut TcpStream,
    shared: &Shared,
    blocks: impl Iterator<Item = &'a [u8]>,
) -> std::io::Result<()> {
    let compress = clickhouse::_priv::lz4_compress;
    let body: Vec<u8> = blocks
        .flat_map(|block| compress(block).expect("lz4 compress a stub block"))
        .collect();
    let head = format!(
        "HTTP/1.1 200 OK\r\nX-ClickHouse-Query-Id: {STUB_QUERY_ID}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    send(sock, shared, head.as_bytes(), &body)
}

/// The rows as one block and the exception's frame as the next.
fn write_broken_result(
    sock: &mut TcpStream,
    shared: &Shared,
    block: &[u8],
    code: i32,
) -> std::io::Result<()> {
    let message = format!("Code: {code}. DB::Exception: stub");
    let frame = exception_frame::frame_bytes(&message, EXCEPTION_TAG);
    let body: Vec<u8> = [block, &frame]
        .into_iter()
        .flat_map(|part| {
            clickhouse::_priv::lz4_compress(part)
                .expect("lz4 compress a stub block")
                .to_vec()
        })
        .collect();
    let head = format!(
        "HTTP/1.1 200 OK\r\nX-ClickHouse-Query-Id: {STUB_QUERY_ID}\r\n\
         X-ClickHouse-Exception-Tag: {EXCEPTION_TAG}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    send(sock, shared, head.as_bytes(), &body)
}

fn write_code(sock: &mut TcpStream, shared: &Shared, code: i32) -> std::io::Result<()> {
    let body = format!("Code: {code}. DB::Exception: stub");
    let head = format!(
        "HTTP/1.1 500 Internal Server Error\r\nX-ClickHouse-Exception-Code: {code}\r\n\
         X-ClickHouse-Query-Id: {STUB_QUERY_ID}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    send(sock, shared, head.as_bytes(), body.as_bytes())
}

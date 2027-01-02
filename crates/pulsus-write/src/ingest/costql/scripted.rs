//! A ClickHouse for the tests of this directory: it answers each statement
//! as a script says, and keeps what it was sent.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::{ChClient, ChConnConfig};

/// What a statement is answered.
pub enum Scripted {
    /// These rows, see [`Rows`].
    Rows(Vec<u8>),
    /// The beginning of an answer, which then neither goes on nor ends.
    Stalls(Vec<u8>),
    /// An error of ClickHouse's with this code.
    Fails(i32),
}

/// A connection to it, and the statements that came over all of them.
pub struct ScriptedServer {
    pub client: ChClient,
    sent: Arc<Mutex<Vec<String>>>,
}

impl ScriptedServer {
    /// `script` gets the line and the body of each request but the probes.
    /// One connection at a time, each request ended by the client after
    /// `query_timeout`.
    pub async fn start(
        query_timeout: Duration,
        mut script: impl FnMut(&str) -> Scripted + Send + 'static,
    ) -> ScriptedServer {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a listener");
        let address = listener.local_addr().expect("its address");
        let sent = Arc::new(Mutex::new(Vec::new()));
        let kept = sent.clone();
        std::thread::spawn(move || {
            let mut stalled = Vec::new();
            for mut connection in listener.incoming().flatten() {
                let statement = request(&mut connection);
                let answer = match statement.ends_with("SELECT 1") || statement.is_empty() {
                    true => Scripted::Rows(Vec::new()),
                    false => script(&statement),
                };
                kept.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(statement);
                let bytes = match &answer {
                    Scripted::Rows(rows) => ended("200 OK", rows),
                    Scripted::Stalls(beginning) => beginning.clone(),
                    Scripted::Fails(code) => {
                        let text = format!("Code: {code}. DB::Exception: as the script says");
                        ended("500 Internal Server Error", text.as_bytes())
                    }
                };
                let _ = connection.write_all(&bytes);
                if matches!(answer, Scripted::Stalls(_)) {
                    stalled.push(connection);
                }
            }
        });
        let config = ChConnConfig {
            server: address.ip().to_string(),
            http_port: address.port(),
            pool_size: 1,
            query_timeout,
            ..ChConnConfig::default()
        };
        let client = ChClient::new(config).await.expect("connected");
        ScriptedServer { client, sent }
    }

    /// Whether a statement with all of `words` has come.
    pub fn was_sent(&self, words: &[&str]) -> bool {
        let sent = self.sent.lock().unwrap_or_else(PoisonError::into_inner);
        sent.iter()
            .any(|statement| words.iter().all(|word| statement.contains(word)))
    }
}

/// The line and the body of one request.
fn request(connection: &mut TcpStream) -> String {
    let (mut bytes, mut piece) = (Vec::new(), [0; 4096]);
    loop {
        let read = connection.read(&mut piece).unwrap_or(0);
        bytes.extend_from_slice(&piece[..read]);
        let text = String::from_utf8_lossy(&bytes);
        if read == 0 {
            return String::new();
        }
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let length = head.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            let is_length = name.eq_ignore_ascii_case("content-length");
            is_length.then(|| value.trim().parse().expect("a length"))
        });
        let is_whole = match length {
            Some(length) => body.len() >= length,
            None => body.ends_with("0\r\n\r\n"),
        };
        if is_whole {
            return format!("{}\n{body}", head.lines().next().unwrap_or_default());
        }
    }
}

fn ended(status: &str, body: &[u8]) -> Vec<u8> {
    let length = body.len();
    let head =
        format!("HTTP/1.1 {status}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n");
    [head.as_bytes(), body].concat()
}

/// Rows as ClickHouse sends them: the names and the types of the columns,
/// then the values, one after the other.
pub struct Rows(Vec<u8>);

impl Rows {
    pub fn of(columns: &[(&str, &str)]) -> Rows {
        let mut rows = Rows(Vec::new()).count(columns.len());
        for (name, _) in columns {
            rows = rows.text(name);
        }
        for (_, kind) in columns {
            rows = rows.text(kind);
        }
        rows
    }

    /// How many elements an array has that follows.
    pub fn count(self, elements: usize) -> Rows {
        self.bytes(&[u8::try_from(elements).expect("a short one")])
    }

    pub fn text(self, text: &str) -> Rows {
        self.count(text.len()).bytes(text.as_bytes())
    }

    /// A number's, the lowest first.
    pub fn bytes(mut self, bytes: &[u8]) -> Rows {
        self.0.extend_from_slice(bytes);
        self
    }

    pub fn number(self, number: u64) -> Rows {
        self.bytes(&number.to_le_bytes())
    }

    pub fn compressed(self) -> Vec<u8> {
        let compressed = clickhouse::_priv::lz4_compress(&self.0);
        compressed.expect("a block").to_vec()
    }
}

/// The tables of a single server.
pub fn tables() -> CatalogueTables {
    CatalogueTables {
        database: "pulsus".to_owned(),
        language: "cost",
        cluster: None,
        insert_quorum: 0,
        log_comment: None,
    }
}

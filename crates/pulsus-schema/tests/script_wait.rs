//! `schema/schema.sh` waits for a successful, authenticated answer before it
//! sends anything. A server that is still starting can answer HTTP 503; the
//! script must keep waiting through it, not take it as ready.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn script_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schema/schema.sh")
}

/// One request the stand-in received: when, its body, and whether it
/// carried credentials.
#[derive(Debug, Clone)]
struct Seen {
    at: Duration,
    body: String,
    authorized: bool,
}

/// A plain-HTTP stand-in that answers 503 to everything for `busy`, then
/// 200 with a server version to everything.
fn stub(busy: Duration) -> (u16, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    let start = Instant::now();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let (mut length, mut authorized) = (0usize, false);
            let mut line = String::new();
            loop {
                line.clear();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
                let lower = line.to_ascii_lowercase();
                if let Some(v) = lower.strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap_or(0);
                }
                if lower.starts_with("authorization:") {
                    authorized = true;
                }
                if line == "\r\n" {
                    break;
                }
            }
            let mut body = vec![0; length];
            let _ = reader.read_exact(&mut body);
            let at = start.elapsed();
            log.lock().expect("log").push(Seen {
                at,
                body: String::from_utf8_lossy(&body).into_owned(),
                authorized,
            });
            let answer: &[u8] = if at < busy {
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            } else {
                b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n26.11.11.13"
            };
            let _ = stream.write_all(answer);
        }
    });
    (addr.port(), seen)
}

/// A server answering 503 for its first two seconds: the script keeps
/// waiting, asks with its credentials, and sends nothing but the wait's
/// `SELECT 1` until the server answers it successfully.
#[test]
fn the_wait_takes_only_a_successful_authenticated_answer() {
    let busy = Duration::from_secs(2);
    let (listening, seen) = stub(busy);
    let out = Command::new("sh")
        .arg(script_path())
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("PULSUS_RETENTION_DAYS", "7")
        .env("CLICKHOUSE_SERVER", "127.0.0.1")
        .env("CLICKHOUSE_HTTP_PORT", listening.to_string())
        .env("CLICKHOUSE_AUTH", "pulsus:secret")
        .env("PULSUS_SCHEMA_WAIT_SECONDS", "10")
        .output()
        .expect("run sh");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{stdout}\n{stderr}");
    assert!(stdout.contains("statements applied"), "{stdout}");
    let seen = seen.lock().expect("log").clone();
    for s in &seen {
        assert!(s.authorized, "a request without credentials: {s:?}");
        if s.at < busy {
            assert_eq!(s.body, "SELECT 1", "sent while the server was busy: {s:?}");
        }
    }
    assert!(
        seen.iter().any(|s| s.at < busy),
        "the wait asked while the server was busy: {seen:?}"
    );
}

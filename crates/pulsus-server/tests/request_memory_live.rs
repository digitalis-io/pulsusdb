//! Issue #990 through the shipped binary: no read route leaves memory on the
//! count of the request it served, and a server short of memory ends the
//! query that holds the most.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test request_memory_live
//! ```

#[path = "support/live_db.rs"]
mod live_db;
#[path = "support/manifest.rs"]
mod manifest;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use manifest::{Gate, RouteStatus, route_manifest};
use prost::Message;
use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};
use pulsus_profiles_wire::google_v1::Profile;

const ROUTES_PORT: u16 = 31_587;
const IDLE_PORT: u16 = 31_599;
const LIMITED_PORT: u16 = 31_610;
const MANY_IDLE_PORT: u16 = 31_038;
const MANY_LIMITED_PORT: u16 = 31_039;

const MIB: u64 = 1 << 20;
const JSON: (&str, &str) = ("Content-Type", "application/json");

fn is_live() -> bool {
    let live = pulsus_testkit::live_clickhouse_enabled();
    if !live {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test");
    }
    live
}

/// Requests of one kind: every path gets the same one, and every answer
/// holds the same. `<from>` and the like are filled in by [`Values`].
struct Row {
    paths: &'static [&'static str],
    ask: Ask,
    holds: Holds,
}

enum Ask {
    /// A `GET` with these parameters, not encoded yet.
    Get(&'static str),
    /// A `POST` of this JSON.
    Post(&'static str),
}

enum Holds {
    /// All of these texts.
    Texts(&'static [&'static str]),
    /// These too, and the read cache answers `miss` and then `hit`.
    CacheHit(&'static [&'static str]),
    /// Unzipped, a profile with a sample that is not 0 and whose stack holds
    /// each of these functions.
    Stack(&'static [&'static str]),
}

/// The requests: each route that reads something stored has one here, and
/// `status/tsdb` and `tail` are asked in a way of their own ([`is_tail`]).
const ASKED: &[Row] = &[
    Row {
        paths: &["/api/logs/v1/query_range", "/loki/api/v1/query_range"],
        ask: Ask::Get(
            r#"query=sum by (k8s_pod_name) (rate({service_name=~"svc.+"} | logfmt | line_format "{{.note}}" [5m]))&step=60&start=<from_ns>&end=<to_ns>"#,
        ),
        holds: Holds::Texts(&[r#""values":[["#, "pod-19"]),
    },
    Row {
        paths: &["/api/logs/v1/query", "/loki/api/v1/query"],
        ask: Ask::Get(r#"query=sum(count_over_time({service_name=~"svc.+"}[1h]))&time=<to_ns>"#),
        holds: Holds::Texts(&[r#""60000""#]),
    },
    Row {
        paths: &["/api/logs/v1/labels", "/loki/api/v1/labels"],
        ask: Ask::Get("start=<from_ns>&end=<to_ns>"),
        holds: Holds::Texts(&[r#""service_name""#, r#""k8s_pod_name""#]),
    },
    Row {
        paths: &[
            "/api/logs/v1/label/service_name/values",
            "/loki/api/v1/label/service_name/values",
        ],
        ask: Ask::Get("start=<from_ns>&end=<to_ns>"),
        holds: Holds::Texts(&[r#""svc-0""#, r#""svc-9""#]),
    },
    Row {
        paths: &["/api/logs/v1/series", "/loki/api/v1/series"],
        ask: Ask::Get(r#"match[]={service_name=~"svc.+"}&start=<from_ns>&end=<to_ns>"#),
        holds: Holds::Texts(&[r#""svc-0""#, r#""svc-9""#]),
    },
    Row {
        paths: &["/api/logs/v1/stats", "/loki/api/v1/index/stats"],
        ask: Ask::Get(r#"query={service_name=~"svc.+"}&start=<from_ns>&end=<to_ns>"#),
        holds: Holds::Texts(&[r#""streams":20"#, r#""entries":60000"#]),
    },
    Row {
        paths: &["/api/logs/v1/volume", "/loki/api/v1/index/volume"],
        ask: Ask::Get(r#"query={service_name=~"svc.+"}&start=<from_ns>&end=<to_ns>"#),
        holds: Holds::Texts(&[r#""svc-0""#, r#""svc-9""#]),
    },
    Row {
        paths: &["/api/logs/v1/patterns", "/loki/api/v1/patterns"],
        ask: Ask::Get(r#"query={service_name=~"svc.+"}&start=<from_ns>&end=<to_ns>"#),
        holds: Holds::Texts(&[r#""pattern":""#, r#""samples":[["#]),
    },
    Row {
        paths: &[
            "/api/logs/v1/detected_labels",
            "/loki/api/v1/detected_labels",
        ],
        ask: Ask::Get(r#"query={service_name=~"svc.+"}&start=<from_ns>&end=<to_ns>"#),
        holds: Holds::Texts(&[r#""service_name""#]),
    },
    Row {
        paths: &[
            "/api/logs/v1/detected_fields",
            "/loki/api/v1/detected_fields",
        ],
        ask: Ask::Get(r#"query={service_name=~"svc.+"}&start=<from_ns>&end=<to_ns>"#),
        holds: Holds::Texts(&[r#""duration""#]),
    },
    Row {
        paths: &[
            "/api/logs/v1/detected_field/duration/values",
            "/loki/api/v1/detected_field/duration/values",
        ],
        ask: Ask::Get(r#"query={service_name=~"svc.+"}&start=<from_ns>&end=<to_ns>"#),
        holds: Holds::Texts(&[r#""values":[""#]),
    },
    Row {
        paths: &["/api/logs/v1/tail", "/loki/api/v1/tail"],
        ask: Ask::Get(r#"query={service_name=~"svc.+"}&start=<from_ns>&limit=5000"#),
        holds: Holds::Texts(&[r#""values":[["#, "svc-"]),
    },
    Row {
        paths: &["/api/v1/query"],
        ask: Ask::Get("query=rate(big_total[5m])&time=<to>"),
        holds: Holds::Texts(&[r#""pod-0""#, r#""pod-3999""#, r#""value":["#]),
    },
    Row {
        paths: &["/api/v1/query_range"],
        ask: Ask::Get("query=big_total&step=5&start=<from>&end=<to>"),
        holds: Holds::Texts(&[r#""pod-0""#, r#""pod-3999""#, r#""values":[["#]),
    },
    Row {
        paths: &["/api/v1/query_range"],
        ask: Ask::Get("query=native_seconds&step=15&start=<from>&end=<to>"),
        holds: Holds::Texts(&[r#""pod-299""#, r#""histograms":[["#]),
    },
    Row {
        paths: &["/api/v1/query_range"],
        ask: Ask::Get("query=rate(big_total[5m])&step=60&start=<from>&end=<to>"),
        holds: Holds::CacheHit(&[r#""pod-3999""#, r#""values":[["#]),
    },
    Row {
        paths: &["/api/v1/labels"],
        ask: Ask::Get("start=<from>&end=<to>"),
        holds: Holds::Texts(&[r#""pod""#, r#""__name__""#]),
    },
    Row {
        paths: &["/api/v1/label/pod/values"],
        ask: Ask::Get("start=<from>&end=<to>"),
        holds: Holds::Texts(&[r#""pod-0""#, r#""pod-3999""#]),
    },
    Row {
        paths: &["/api/v1/series"],
        ask: Ask::Get("match[]=big_total&start=<from>&end=<to>"),
        holds: Holds::Texts(&[r#""pod-0""#, r#""pod-3999""#]),
    },
    Row {
        paths: &["/api/v1/metadata"],
        ask: Ask::Get(""),
        holds: Holds::Texts(&[r#""big_total""#, "what it is"]),
    },
    Row {
        paths: &["/api/v1/query_exemplars"],
        ask: Ask::Get("query=big_total&start=<from>&end=<to>"),
        holds: Holds::Texts(&[r#""pod-49""#, r#""exemplars":[{"#]),
    },
    Row {
        paths: &["/api/v1/status/tsdb"],
        ask: Ask::Get(""),
        holds: Holds::Texts(&[
            r#"{"name":"big_total","value":4000}"#,
            r#"{"name":"native_seconds","value":300}"#,
        ]),
    },
    Row {
        paths: &[
            "/api/traces/v1/trace/<trace>",
            "/api/traces/v1/trace/<trace>/json",
            "/api/traces/<trace>",
            "/api/traces/<trace>/json",
            "/tempo/api/traces/<trace>",
            "/api/v2/traces/<trace>",
        ],
        ask: Ask::Get("start=<from>&end=<to>"),
        holds: Holds::Texts(&["/r/49"]),
    },
    Row {
        paths: &["/api/traces/v1/search", "/api/search"],
        ask: Ask::Get(r#"q={ span.http.method = "GET" }&limit=100&start=<from>&end=<to>"#),
        holds: Holds::Texts(&[r#""traceID":""#]),
    },
    Row {
        paths: &[
            "/api/traces/v1/tags",
            "/api/v2/search/tags",
            "/api/search/tags",
        ],
        ask: Ask::Get("start=<from>&end=<to>"),
        holds: Holds::Texts(&[r#""http.route""#]),
    },
    Row {
        paths: &[
            "/api/traces/v1/tag/http.route/values",
            "/api/search/tag/http.route/values",
        ],
        ask: Ask::Get("start=<from>&end=<to>"),
        holds: Holds::Texts(&["/r/49"]),
    },
    Row {
        paths: &["/api/v2/search/tag/span.http.route/values"],
        ask: Ask::Get("start=<from>&end=<to>"),
        holds: Holds::Texts(&["/r/49"]),
    },
    Row {
        paths: &[
            "/api/traces/v1/metrics/query_range",
            "/api/metrics/query_range",
            "/tempo/api/metrics/query_range",
        ],
        ask: Ask::Get("q={} | rate() by (span.http.route)&step=15s&start=<from>&end=<to>"),
        holds: Holds::Texts(&["/r/49", r#""samples":[{"#]),
    },
    Row {
        paths: &[
            "/api/traces/v1/metrics/query",
            "/api/metrics/query",
            "/tempo/api/metrics/query",
        ],
        ask: Ask::Get("q={} | rate() by (span.http.route)&start=<from>&end=<to>"),
        holds: Holds::Texts(&["/r/49"]),
    },
    Row {
        paths: &["/api/traces/v1/service_graph"],
        ask: Ask::Get("start=<from>&end=<to>"),
        holds: Holds::Texts(&[r#""shop""#, r#""pay""#]),
    },
    Row {
        paths: &["/api/traces/v1/error_origins"],
        ask: Ask::Get("start=<from>&end=<to>"),
        holds: Holds::Texts(&[r#""pay""#]),
    },
    Row {
        paths: &["/api/profiles/v1/types"],
        ask: Ask::Get("from=<from_ms>&until=<to_ms>"),
        holds: Holds::Texts(&["<type>"]),
    },
    Row {
        paths: &["/api/profiles/v1/labels"],
        ask: Ask::Get("from=<from_ms>&until=<to_ms>"),
        holds: Holds::Texts(&[r#""pod""#]),
    },
    Row {
        paths: &["/api/profiles/v1/label/pod/values"],
        ask: Ask::Get("from=<from_ms>&until=<to_ms>"),
        holds: Holds::Texts(&[r#""p1""#]),
    },
    Row {
        paths: &["/api/profiles/v1/series"],
        ask: Ask::Get("label_names[]=pod&from=<from_ms>&until=<to_ms>"),
        holds: Holds::Texts(&[r#""p1""#]),
    },
    Row {
        paths: &["/api/profiles/v1/merge"],
        ask: Ask::Get("query=<type>{}&maxNodes=100000&from=<from_ms>&until=<to_ms>"),
        holds: Holds::Texts(&[r#"function_1""#]),
    },
    Row {
        paths: &["/api/profiles/v1/export"],
        ask: Ask::Get("query=<type>{}&from=<from_ms>&until=<to_ms>"),
        holds: Holds::Stack(&["function_1"]),
    },
    Row {
        paths: &["/api/profiles/v1/select_series"],
        ask: Ask::Get("query=<type>{}&step=15&from=<from_ms>&until=<to_ms>"),
        holds: Holds::Texts(&[r#""points":[{"#]),
    },
    Row {
        paths: &["/api/profiles/v1/stats"],
        ask: Ask::Get(""),
        holds: Holds::Texts(&[r#""dataIngested":true"#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/render",
            "/pyroscope/render",
            "/api/profiles/v1/pyroscope/render",
        ],
        ask: Ask::Get("query=<type>{}&format=json&from=<from_ms>&until=<to_ms>"),
        holds: Holds::Texts(&[r#"function_1""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/render-diff",
            "/pyroscope/render-diff",
            "/api/profiles/v1/pyroscope/render-diff",
        ],
        ask: Ask::Get(
            "leftQuery=<type>{}&leftFrom=<from_ms>&leftUntil=<to_ms>&rightQuery=<type>{}&rightFrom=<from_ms>&rightUntil=<to_ms>",
        ),
        holds: Holds::Texts(&[r#"function_1""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/label-values",
            "/pyroscope/label-values",
            "/api/profiles/v1/pyroscope/label-values",
        ],
        ask: Ask::Get("label=pod&from=<from_ms>&until=<to_ms>"),
        holds: Holds::Texts(&[r#""p1""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/ProfileTypes",
            "/querier.v1.QuerierService/ProfileTypes",
        ],
        ask: Ask::Post(r#"{"start":<from_ms>,"end":<to_ms>}"#),
        holds: Holds::Texts(&["<type>"]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/LabelNames",
            "/querier.v1.QuerierService/LabelNames",
        ],
        ask: Ask::Post(r#"{"start":<from_ms>,"end":<to_ms>}"#),
        holds: Holds::Texts(&[r#""pod""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/LabelValues",
            "/querier.v1.QuerierService/LabelValues",
        ],
        ask: Ask::Post(r#"{"name":"pod","start":<from_ms>,"end":<to_ms>}"#),
        holds: Holds::Texts(&[r#""p1""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/Series",
            "/querier.v1.QuerierService/Series",
        ],
        ask: Ask::Post(r#"{"labelNames":["pod"],"start":<from_ms>,"end":<to_ms>}"#),
        holds: Holds::Texts(&[r#""p1""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
            "/querier.v1.QuerierService/SelectMergeStacktraces",
        ],
        ask: Ask::Post(
            r#"{"maxNodes":100000,"profileTypeID":"<type>","labelSelector":"{}","start":<from_ms>,"end":<to_ms>}"#,
        ),
        holds: Holds::Texts(&[r#"function_1""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
            "/querier.v1.QuerierService/SelectMergeProfile",
        ],
        ask: Ask::Post(
            r#"{"profileTypeID":"<type>","labelSelector":"{}","start":<from_ms>,"end":<to_ms>}"#,
        ),
        holds: Holds::Texts(&[r#"function_1""#, r#""sample":[{"#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
            "/querier.v1.QuerierService/SelectSeries",
        ],
        ask: Ask::Post(
            r#"{"step":15,"profileTypeID":"<type>","labelSelector":"{}","start":<from_ms>,"end":<to_ms>}"#,
        ),
        holds: Holds::Texts(&[r#""points":[{"#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/Diff",
            "/querier.v1.QuerierService/Diff",
        ],
        ask: Ask::Post(
            r#"{"left":{"profileTypeID":"<type>","labelSelector":"{}","start":<from_ms>,"end":<to_ms>},"right":{"profileTypeID":"<type>","labelSelector":"{}","start":<from_ms>,"end":<to_ms>}}"#,
        ),
        holds: Holds::Texts(&[r#"function_1""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
            "/querier.v1.QuerierService/SelectHeatmap",
        ],
        ask: Ask::Post(
            r#"{"step":60,"queryType":"HEATMAP_QUERY_TYPE_INDIVIDUAL","profileTypeID":"<type>","labelSelector":"{}","start":<from_ms>,"end":<to_ms>}"#,
        ),
        holds: Holds::Texts(&[r#""slots":[{"#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/querier.v1.QuerierService/GetProfileStats",
            "/querier.v1.QuerierService/GetProfileStats",
        ],
        ask: Ask::Post("{}"),
        holds: Holds::Texts(&[r#""dataIngested":true"#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/settings.v1.SettingsService/Get",
            "/settings.v1.SettingsService/Get",
        ],
        ask: Ask::Post("{}"),
        holds: Holds::Texts(&[r#""theme""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Get",
            "/adhocprofiles.v1.AdHocProfileService/Get",
        ],
        ask: Ask::Post(r#"{"id":"<up1>","maxNodes":100000}"#),
        holds: Holds::Texts(&[r#"function_1\""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Diff",
            "/adhocprofiles.v1.AdHocProfileService/Diff",
        ],
        ask: Ask::Post(r#"{"leftId":"<up1>","rightId":"<up2>","maxNodes":100000}"#),
        holds: Holds::Texts(&[r#"function_1\""#]),
    },
    Row {
        paths: &[
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/List",
            "/adhocprofiles.v1.AdHocProfileService/List",
        ],
        ask: Ask::Post("{}"),
        holds: Holds::Texts(&["<up1>", "one.folded"]),
    },
];

const NOT_ASKED: &[&str] = &[
    "/api/v1/status/buildinfo",
    "/api/v1/status/config",
    "/api/v1/status/flags",
    "/api/v1/status/runtimeinfo",
    "/api/echo",
    "/api/profiles/v1/settings.v1.SettingsService/Set",
    "/settings.v1.SettingsService/Set",
    "/api/profiles/v1/settings.v1.SettingsService/Delete",
    "/settings.v1.SettingsService/Delete",
    "/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery",
    "/querier.v1.QuerierService/AnalyzeQuery",
    "/api/profiles/v1/settings.v1.RecordingRulesService/{name}",
    "/settings.v1.RecordingRulesService/{name}",
    "/api/profiles/v1/vcs.v1.VCSService/{name}",
    "/vcs.v1.VCSService/{name}",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload",
    "/adhocprofiles.v1.AdHocProfileService/Upload",
];

/// The values the placeholders stand for, the same for the whole run.
struct Values(Vec<(&'static str, String)>);

impl Values {
    fn fill(&self, text: &str) -> String {
        let filled = self.0.iter().fold(text.to_string(), |text, (name, value)| {
            text.replace(name, value)
        });
        assert!(!filled.contains('<'), "a placeholder is left: {filled}");
        filled
    }
}

fn is_tail(path: &str) -> bool {
    path.ends_with("/tail")
}

/// Whether `path` is one of the route `template`.
fn fits(template: &str, path: &str) -> bool {
    let (template, path) = (template.split('/'), path.split('/'));
    template.clone().count() == path.clone().count()
        && template
            .zip(path)
            .all(|(part, own)| part == own || part.starts_with('{'))
}

/// Every route mounted for reading is in exactly one of the two lists, and
/// the lists hold nothing else.
#[test]
fn every_read_route_is_asked_or_said_not_to_be() {
    let reads: BTreeSet<&str> = route_manifest()
        .iter()
        .filter(|route| route.status == RouteStatus::Mounted)
        .filter(|route| matches!(route.gate, Gate::ReaderMode | Gate::CompatAndReader))
        .map(|route| route.path)
        .collect();
    let asked: BTreeSet<&str> = ASKED.iter().flat_map(|row| row.paths).copied().collect();
    for route in &reads {
        let paths = asked.iter().filter(|path| fits(route, path)).count();
        let named = NOT_ASKED.iter().filter(|path| *path == route).count();
        assert_eq!(paths + named, 1, "{route}: {paths} asked, {named} not");
    }
    for path in asked.iter().chain(NOT_ASKED) {
        assert!(reads.iter().any(|route| fits(route, path)), "{path}");
    }
}

// -- HTTP over loopback ---------------------------------------------------

struct Answer {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().find_map(|line| {
            let (own, value) = line.split_once(':')?;
            own.eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }

    fn holds(&self, text: &str) -> bool {
        self.body
            .windows(text.len())
            .any(|window| window == text.as_bytes())
    }

    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).expect("a JSON answer")
    }
}

struct Question {
    method: &'static str,
    path: String,
    headers: Vec<(&'static str, &'static str)>,
    body: Vec<u8>,
}

impl Question {
    fn get(path: impl Into<String>) -> Self {
        Question {
            method: "GET",
            path: path.into(),
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    fn post(
        path: impl Into<String>,
        headers: &[(&'static str, &'static str)],
        body: Vec<u8>,
    ) -> Self {
        Question {
            method: "POST",
            path: path.into(),
            headers: headers.to_vec(),
            body,
        }
    }

    /// Sent, its answer not read yet.
    fn send(&self, port: u16) -> std::io::Result<TcpStream> {
        let mut stream = TcpStream::connect(("127.0.0.1", port))?;
        stream.set_read_timeout(Some(Duration::from_secs(120)))?;
        let mut head = format!(
            "{} {} HTTP/1.1\r\nHost: localhost\r\n",
            self.method, self.path
        );
        for (name, value) in &self.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        if !self.headers.iter().any(|(name, _)| *name == "Connection") {
            head.push_str("Connection: close\r\n");
        }
        head.push_str(&format!("Content-Length: {}\r\n\r\n", self.body.len()));
        stream.write_all(head.as_bytes())?;
        stream.write_all(&self.body)?;
        Ok(stream)
    }

    fn try_ask(&self, port: u16) -> Option<Answer> {
        let mut stream = self.send(port).ok()?;
        let mut all = Vec::new();
        stream.read_to_end(&mut all).ok()?;
        let (head, body) = parted(all)?;
        let chunked = head
            .to_ascii_lowercase()
            .contains("transfer-encoding: chunked");
        Some(Answer {
            status: status_of(&head)?,
            body: if chunked { dechunked(&body) } else { body },
            head,
        })
    }

    fn ask(&self, port: u16) -> Answer {
        self.try_ask(port)
            .unwrap_or_else(|| panic!("{} {}: no answer", self.method, self.path))
    }

    /// Sent, and the connection closed 50 ms later.
    fn cut_off(&self, port: u16) {
        let stream = self.send(port).expect("sent");
        std::thread::sleep(Duration::from_millis(50));
        // The server may have answered and closed first.
        let _ = stream.shutdown(Shutdown::Both);
    }
}

fn parted(mut all: Vec<u8>) -> Option<(String, Vec<u8>)> {
    let end = all.windows(4).position(|window| window == b"\r\n\r\n")?;
    let body = all.split_off(end + 4);
    Some((String::from_utf8_lossy(&all).into_owned(), body))
}

fn status_of(head: &str) -> Option<u16> {
    head.split_whitespace().nth(1)?.parse().ok()
}

fn dechunked(mut rest: &[u8]) -> Vec<u8> {
    let mut whole = Vec::new();
    while let Some(line) = rest.windows(2).position(|window| window == b"\r\n") {
        let size = std::str::from_utf8(&rest[..line]).expect("a chunk's size");
        let size = usize::from_str_radix(size.trim(), 16).expect("a chunk's size");
        if size == 0 {
            break;
        }
        whole.extend_from_slice(&rest[line + 2..line + 2 + size]);
        rest = &rest[line + 2 + size + 2..];
    }
    whole
}

fn encoded(text: &str) -> String {
    let mut encoded = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

/// The answer of a live tail: its handshake, and the first data frame.
fn tail(port: u16, question: &Question) -> Answer {
    let mut stream = question.send(port).expect("sent");
    let mut all = Vec::new();
    let mut part = vec![0; 1 << 16];
    // Reads on until `all` holds what `done` finds in it.
    let mut until = |all: &mut Vec<u8>, done: &dyn Fn(&[u8]) -> Option<usize>| loop {
        if let Some(found) = done(all) {
            return found;
        }
        let read = stream.read(&mut part).expect("the tail goes on");
        assert!(read > 0, "the tail ended");
        all.extend_from_slice(&part[..read]);
    };
    let head = until(&mut all, &|all| {
        let end = all.windows(4).position(|window| window == b"\r\n\r\n");
        end.map(|end| end + 4)
    });
    let head: Vec<u8> = all.drain(..head).collect();
    let head = String::from_utf8_lossy(&head).into_owned();
    let status = status_of(&head).expect("a status");
    if status != 101 {
        return Answer {
            status,
            head,
            body: all,
        };
    }
    loop {
        // A server's frame has no mask: its kind, its length, itself.
        let start = until(&mut all, &|all| {
            let start = match all.get(1)? & 127 {
                126 => 4,
                127 => 10,
                _ => 2,
            };
            (all.len() >= start).then_some(start)
        });
        let length = match start {
            2 => u64::from(all[1] & 127),
            4 => u64::from(u16::from_be_bytes([all[2], all[3]])),
            _ => u64::from_be_bytes(all[2..10].try_into().expect("eight bytes")),
        };
        let end = start + usize::try_from(length).expect("a frame that fits");
        until(&mut all, &|all| (all.len() >= end).then_some(end));
        let is_data = all[0] & 15 < 8;
        let frame = all.drain(..end).skip(start).collect();
        if is_data {
            return Answer {
                status,
                head,
                body: frame,
            };
        }
    }
}

/// Whether the profile has a sample that is not 0 whose stack holds
/// `function`.
fn has_stack(zipped: &[u8], function: &str) -> bool {
    let mut raw = Vec::new();
    let mut unzip = flate2::read::GzDecoder::new(zipped);
    unzip.read_to_end(&mut raw).expect("a zipped profile");
    let profile = Profile::decode(raw.as_slice()).expect("a profile");
    let functions: BTreeSet<u64> = profile
        .function
        .iter()
        .filter(|one| profile.string_table[one.name as usize].ends_with(function))
        .map(|one| one.id)
        .collect();
    let locations: BTreeSet<u64> = profile
        .location
        .iter()
        .filter(|one| {
            one.line
                .iter()
                .any(|line| functions.contains(&line.function_id))
        })
        .map(|one| one.id)
        .collect();
    profile.sample.iter().any(|sample| {
        let holds = sample.location_id.iter().any(|id| locations.contains(id));
        holds && sample.value.iter().any(|value| *value != 0)
    })
}

// -- the server -----------------------------------------------------------

struct Server {
    child: Child,
    port: u16,
    log: Arc<Mutex<Vec<String>>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn spawn(port: u16, db: &live_db::ScopedDb, settings: &[(&str, &str)]) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pulsusdb"));
        command
            .env("PULSUS_HOST", "127.0.0.1")
            .env("PULSUS_PORT", port.to_string())
            .env("PULSUS_MODE", "all")
            .env("PULSUS_CACHE_WINDOW", "24h")
            .env("NO_COLOR", "1")
            .env("CLICKHOUSE_SERVER", live_db::ch_host())
            .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
            .env("CLICKHOUSE_DB", db.name())
            .envs(settings.iter().copied())
            .stdout(Stdio::piped());
        let mut child = command.spawn().expect("spawn pulsusdb");
        let stdout = child.stdout.take().expect("piped stdout");
        let log = Arc::new(Mutex::new(Vec::new()));
        let lines = Arc::clone(&log);
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                lines.lock().expect("the log").push(line);
            }
        });
        let server = Server { child, port, log };
        settled("/ready", Duration::from_secs(60), || {
            let ready = Question::get("/ready").try_ask(port);
            ready.is_some_and(|answer| answer.status == 200)
        });
        server
    }

    fn metric(&self, name: &str) -> u64 {
        let answer = Question::get("/metrics").ask(self.port);
        let text = String::from_utf8_lossy(&answer.body).into_owned();
        let value = text.lines().find_map(|line| {
            let (own, value) = line.split_once(' ')?;
            (own == name).then(|| value.parse::<f64>().expect("a number"))
        });
        value.unwrap_or_else(|| panic!("{name} is not told")) as u64
    }

    fn push(&self, what: &str, question: Question) -> Answer {
        let answer = question.ask(self.port);
        let text = String::from_utf8_lossy(&answer.body);
        assert!(answer.status < 300, "{what}: {} {text}", answer.status);
        answer
    }
}

/// Asks `is_so` until it is, for at most `most`.
fn settled(what: &str, most: Duration, mut is_so: impl FnMut() -> bool) {
    let deadline = Instant::now() + most;
    while !is_so() {
        assert!(Instant::now() < deadline, "{what} never came");
        std::thread::sleep(Duration::from_millis(200));
    }
}

// -- what is stored -------------------------------------------------------

mod stored {
    use super::*;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use pulsus_write::protocols::remote_write::{
        BucketSpan, Exemplar, Histogram, HistogramCount, Label, MetricMetadataProto, Sample,
        TimeSeries, WriteRequest,
    };

    const SECOND: u64 = 1_000_000_000;

    fn label(name: &str, value: impl Into<String>) -> Label {
        Label {
            name: name.to_string(),
            value: value.into(),
        }
    }

    fn remote_write(request: &WriteRequest) -> Question {
        let zipped = snap::raw::Encoder::new().compress_vec(&request.encode_to_vec());
        Question::post(
            "/api/v1/write",
            &[
                ("Content-Type", "application/x-protobuf"),
                ("Content-Encoding", "snappy"),
                ("X-Prometheus-Remote-Write-Version", "0.1.0"),
            ],
            zipped.expect("snappy"),
        )
    }

    /// `big_total`: 4,000 series of 600 samples, one every 5 s, from 50
    /// minutes ago; its metadata, and exemplars on the first 50.
    pub fn counters(server: &Server, now_ms: i64) {
        const SAMPLES: i64 = 25;
        let start = now_ms - 3_000_000;
        for (group, piece) in (0..4).flat_map(|group| (0..24).map(move |piece| (group, piece))) {
            let first = piece * SAMPLES;
            let one = |pod: i64| TimeSeries {
                labels: vec![
                    label("__name__", "big_total"),
                    label("pod", format!("pod-{pod}")),
                ],
                samples: (first..first + SAMPLES)
                    .map(|at| Sample {
                        // Digits that do not compress: the answer is large.
                        value: ((pod * 7_919 + at * 104_729) % 1_000_003) as f64 / 7.0,
                        timestamp: start + at * 5_000,
                    })
                    .collect(),
                exemplars: (pod < 50)
                    .then(|| Exemplar {
                        labels: vec![label("trace_id", format!("{pod:032x}"))],
                        value: 2.0,
                        timestamp: start + first * 5_000,
                    })
                    .into_iter()
                    .collect(),
                ..TimeSeries::default()
            };
            let metadata = MetricMetadataProto {
                r#type: 1,
                metric_family_name: "big_total".to_string(),
                help: "what it is".to_string(),
                unit: String::new(),
            };
            let request = WriteRequest {
                timeseries: (group * 1_000..(group + 1) * 1_000).map(one).collect(),
                metadata: (piece == 0).then_some(metadata).into_iter().collect(),
            };
            server.push("counters", remote_write(&request));
        }
    }

    /// `native_seconds`: 300 series of 40 histograms of 60 buckets, the last
    /// ten minutes.
    pub fn native_histograms(server: &Server, now_ms: i64) {
        const BUCKETS: usize = 60;
        const SAMPLES: i64 = 10;
        for piece in 0..4 {
            let start = now_ms - 600_000 + piece * 150_000;
            let histogram = |at: i64| {
                let each = 3 + at;
                let mut deltas = vec![0; BUCKETS];
                deltas[0] = each;
                Histogram {
                    count: Some(HistogramCount::Int(BUCKETS as u64 * each as u64)),
                    sum: 12.5 * each as f64,
                    schema: 3,
                    zero_threshold: 1e-128,
                    zero_count: Some(HistogramCount::Int(0)),
                    positive_spans: vec![BucketSpan {
                        offset: -20,
                        length: BUCKETS as u32,
                    }],
                    positive_deltas: deltas,
                    timestamp: start + at * 15_000,
                    ..Histogram::default()
                }
            };
            let one = |pod: i64| TimeSeries {
                labels: vec![
                    label("__name__", "native_seconds"),
                    label("pod", format!("pod-{pod}")),
                ],
                histograms: (0..SAMPLES).map(histogram).collect(),
                ..TimeSeries::default()
            };
            let request = WriteRequest {
                timeseries: (0..300).map(one).collect(),
                ..WriteRequest::default()
            };
            server.push("native histograms", remote_write(&request));
        }
    }

    fn text(value: impl Into<String>) -> Option<AnyValue> {
        Some(AnyValue {
            value: Some(Value::StringValue(value.into())),
        })
    }

    fn attribute(key: &str, value: impl Into<String>) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: text(value),
            ..KeyValue::default()
        }
    }

    /// 20 streams, 60,000 lines, the last six minutes.
    pub fn lines(server: &Server, now_ns: u64) {
        for minute in 0..6 {
            let start = now_ns - minute * 60 * SECOND - 10 * SECOND;
            let line = |stream: u64, at: u64| LogRecord {
                time_unix_nano: start + at * 1_000 + stream,
                severity_number: 9,
                severity_text: "INFO".to_string(),
                body: text(format!(
                    "level=info request={} path=/api/v1/resource/{} status=200 duration=0.0{at} \
                     note=\"request served in good time\"",
                    start + at,
                    at % 200
                )),
                ..LogRecord::default()
            };
            let stream = |stream: u64| ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![
                        attribute("service.name", format!("svc-{}", stream % 10)),
                        attribute("k8s.pod.name", format!("pod-{stream}")),
                    ],
                    ..Resource::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records: (0..500).map(|at| line(stream, at)).collect(),
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            };
            let request = ExportLogsServiceRequest {
                resource_logs: (0..20).map(stream).collect(),
            };
            let headers = [("Content-Type", "application/x-protobuf")];
            let question = Question::post("/v1/logs", &headers, request.encode_to_vec());
            server.push("log lines", question);
        }
    }

    fn spans(service: &str, spans: Vec<serde_json::Value>) -> serde_json::Value {
        serde_json::json!({
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": service}},
            ]},
            "scopeSpans": [{"spans": spans}],
        })
    }

    fn push_traces(server: &Server, resource_spans: Vec<serde_json::Value>) {
        let body = serde_json::json!({ "resourceSpans": resource_spans });
        let question = Question::post("/v1/traces", &[JSON], body.to_string().into_bytes());
        server.push("spans", question);
    }

    /// `count` spans of one trace that starts at `start`, named by its start.
    fn trace(start: u64, count: u64) -> Vec<serde_json::Value> {
        let attribute = |key: &str, value: String| serde_json::json!({"key": key, "value": {"stringValue": value}});
        let span = |at: u64| {
            serde_json::json!({
                "traceId": format!("{start:032x}"),
                "spanId": format!("{:016x}", at + 1),
                "parentSpanId": if at == 0 { String::new() } else { format!("{:016x}", 1) },
                "name": format!("GET /r/{}", at % 50),
                "kind": 2,
                "startTimeUnixNano": (start + at * 1_000).to_string(),
                "endTimeUnixNano": (start + at * 1_000 + 5_000_000).to_string(),
                "attributes": [
                    attribute("http.route", format!("/r/{}", at % 50)),
                    attribute("http.method", "GET".to_string()),
                    attribute("note", "n".repeat(200)),
                ],
                "status": {},
            })
        };
        (0..count).map(span).collect()
    }

    /// One call from `shop` to `pay`, which answers with an error; 160 traces
    /// of 100 spans; and one of 2,000, whose id is returned.
    pub fn traces(server: &Server, now_ns: u64) -> String {
        let call = now_ns - 100 * SECOND;
        let side = |id: &str, parent: &str, kind: u32, status: serde_json::Value| {
            serde_json::json!({
                "traceId": format!("{call:032x}"),
                "spanId": id,
                "parentSpanId": parent,
                "name": "call",
                "kind": kind,
                "startTimeUnixNano": call.to_string(),
                "endTimeUnixNano": (call + 1_000_000).to_string(),
                "status": status,
            })
        };
        let (client, server_side) = ("00000000000000a1", "00000000000000a2");
        push_traces(
            server,
            vec![
                spans("shop", vec![side(client, "", 3, serde_json::json!({}))]),
                spans(
                    "pay",
                    vec![side(server_side, client, 2, serde_json::json!({"code": 2}))],
                ),
            ],
        );
        for push in 0..8 {
            let start = now_ns - (push + 2) * 30 * SECOND;
            let one = |at: u64| {
                let service = format!("svc-{}", at % 10);
                spans(&service, trace(start + at * 1_000_000, 100))
            };
            push_traces(server, (0..20).map(one).collect());
        }
        let start = now_ns - 700 * SECOND;
        push_traces(server, vec![spans("svc-0", trace(start, 2_000))]);
        format!("{start:032x}")
    }

    /// 5,000 stacks of 20 frames, functions `function_0` to `function_996`.
    fn folded() -> String {
        let stack = |at: usize| {
            let frame =
                |depth: usize| format!("module_{depth}::function_{}", (at * 31 + depth) % 997);
            let frames: Vec<String> = (0..20).map(frame).collect();
            format!("{} {}", frames.join(";"), at % 17 + 1)
        };
        (0..5_000).map(stack).collect::<Vec<_>>().join("\n")
    }

    /// Six profiles, two uploads, whose ids are returned, and one setting.
    pub fn profiles(server: &Server, now_s: u64) -> [String; 2] {
        for minute in 1..=6 {
            let until = now_s - 60 * minute;
            let path = format!(
                "/api/profiles/v1/ingest?name=app.cpu%7Bpod%3Dp1%7D&from={}&until={until}\
                 &format=folded&sampleRate=100",
                until - 10
            );
            let headers = [("Content-Type", "text/plain")];
            server.push(
                "profiles",
                Question::post(path, &headers, folded().into_bytes()),
            );
        }
        let setting = serde_json::json!({"setting": {"name": "theme", "value": "dark"}});
        let path = "/api/profiles/v1/settings.v1.SettingsService/Set";
        let question = Question::post(path, &[JSON], setting.to_string().into_bytes());
        server.push("a setting", question);
        [0, 1].map(|_| {
            let profile = base64::engine::general_purpose::STANDARD.encode(folded());
            let upload = serde_json::json!({"name": "one.folded", "profile": profile});
            let path = "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload";
            let question = Question::post(path, &[JSON], upload.to_string().into_bytes());
            let uploaded = server.push("an upload", question).json();
            uploaded["id"].as_str().expect("an id").to_string()
        })
    }
}

// -- the two cases --------------------------------------------------------

/// What `answer` lacks of what it must hold.
fn lacking(path: &str, answer: &Answer, holds: &Holds, values: &Values) -> Vec<String> {
    let expected = if is_tail(path) { 101 } else { 200 };
    if answer.status != expected {
        let start = &answer.body[..answer.body.len().min(300)];
        return vec![format!(
            "{}: {}",
            answer.status,
            String::from_utf8_lossy(start)
        )];
    }
    let is_held = |text: &str| match holds {
        Holds::Stack(_) => has_stack(&answer.body, text),
        Holds::Texts(_) | Holds::CacheHit(_) => answer.holds(text),
    };
    let (Holds::Texts(texts) | Holds::CacheHit(texts) | Holds::Stack(texts)) = holds;
    let texts = texts.iter().map(|text| values.fill(text));
    texts.filter(|text| !is_held(text)).collect()
}

/// Every read route, asked over stored data twice and once more by a client
/// that leaves after 50 ms, frees for its request what it allocated for it.
#[tokio::test(flavor = "multi_thread")]
async fn no_route_leaves_memory_on_its_request() {
    if !is_live() {
        return;
    }
    let db =
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_request_memory_it_routes")).await;
    let server = Server::spawn(ROUTES_PORT, &db, &[("PULSUS_COMPAT_ENDPOINTS", "true")]);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the time")
        .as_nanos() as u64;
    let now_s = now / 1_000_000_000;
    // First, and the call before the other spans: the service graph's totals
    // of a five-minute interval are made from three minutes after it ends,
    // and leave out a call stored later. The other pushes can take longer
    // than the call has left.
    let trace = stored::traces(&server, now);
    stored::counters(&server, (now / 1_000_000) as i64);
    stored::native_histograms(&server, (now / 1_000_000) as i64);
    stored::lines(&server, now);
    let [first_upload, second_upload] = stored::profiles(&server, now_s);

    let from_s = now_s - 3_600;
    let types = Question::get(format!(
        "/api/profiles/v1/types?from={from_s}000&until={now_s}000"
    ));
    let mut profile_type = None;
    settled("a profile's type", Duration::from_secs(60), || {
        let types = types.ask(server.port).json();
        let id = types["profileTypes"][0]["ID"].as_str().map(String::from);
        profile_type = id;
        profile_type.is_some()
    });
    let values = Values(vec![
        ("<from>", from_s.to_string()),
        ("<to>", now_s.to_string()),
        ("<from_ms>", format!("{from_s}000")),
        ("<to_ms>", format!("{now_s}000")),
        ("<from_ns>", format!("{from_s}000000000")),
        ("<to_ns>", format!("{now_s}000000000")),
        ("<type>", profile_type.expect("a type")),
        ("<trace>", trace),
        ("<up1>", first_upload),
        ("<up2>", second_upload),
    ]);

    let question = |path: &str, ask: &Ask| {
        let path = values.fill(path);
        let mut question = match ask {
            Ask::Post(body) => Question::post(path, &[JSON], values.fill(body).into_bytes()),
            Ask::Get("") => Question::get(path),
            Ask::Get(parameters) => {
                let parameters: Vec<String> = parameters
                    .split('&')
                    .map(|one| one.split_once('=').expect("a parameter"))
                    .map(|(name, value)| format!("{name}={}", encoded(&values.fill(value))))
                    .collect();
                Question::get(format!("{path}?{}", parameters.join("&")))
            }
        };
        if is_tail(question.path.split('?').next().expect("a path")) {
            question.headers = vec![
                ("Connection", "Upgrade"),
                ("Upgrade", "websocket"),
                ("Sec-WebSocket-Version", "13"),
                ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ];
        }
        question
    };
    let ask = |path: &str, question: &Question| {
        if is_tail(path) {
            tail(server.port, question)
        } else {
            question.ask(server.port)
        }
    };
    // What was pushed is stored a moment later, and `status/tsdb` counts the
    // series at the label index's next pass: a route's first request is asked
    // again until its answer is whole.
    let mut wrong = Vec::new();
    for row in ASKED {
        for path in row.paths {
            let question = question(path, &row.ask);
            let most = if path.ends_with("/tsdb") { 180 } else { 30 };
            let deadline = Instant::now() + Duration::from_secs(most);
            let first = loop {
                let answer = ask(path, &question);
                let cache = answer.header("x-pulsus-read-cache");
                let is_miss = !matches!(row.holds, Holds::CacheHit(_)) || cache == Some("miss");
                let lacks = lacking(path, &answer, &row.holds, &values);
                if lacks.is_empty() && is_miss || Instant::now() > deadline {
                    break lacks;
                }
                std::thread::sleep(Duration::from_secs(1));
            };
            let second = ask(path, &question);
            if matches!(row.holds, Holds::CacheHit(_)) {
                assert_eq!(second.header("x-pulsus-read-cache"), Some("hit"), "{path}");
            }
            let second = lacking(path, &second, &row.holds, &values);
            if !(first.is_empty() && second.is_empty()) {
                wrong.push(format!("{path}: {first:?}, {second:?}"));
            }
            question.cut_off(server.port);
        }
    }
    assert!(wrong.is_empty(), "answers that lack something: {wrong:#?}");
    std::thread::sleep(Duration::from_secs(2));
    let most = server.metric("pulsus_memory_most_miscounted_bytes");
    eprintln!("the most left on a count: {most} bytes");
    let miscounted = server.metric("pulsus_memory_miscounted_requests_total");
    assert_eq!(miscounted, 0, "the furthest by {most} bytes");
}

/// A server whose limit leaves 24 MiB above what it holds idle refuses the
/// query that needs more, and says how much that one held.
#[tokio::test(flavor = "multi_thread")]
async fn the_shipped_server_ends_the_query_that_holds_the_most() {
    if !is_live() {
        return;
    }
    // One a second, 67 minutes: a range that short reads the raw samples.
    const SAMPLES: i64 = 4_000;
    let db =
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_request_memory_it_limit")).await;
    let client = ChClient::new(live_db::conn_config(db.name()))
        .await
        .expect("connect");
    let end_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the time")
        .as_millis() as i64
        / 1_000
        * 1_000;
    // The id of a series starts with its metric's.
    let series = "SELECT 'wide_total' AS metric, number AS pod, \
         concat('{\"pod\":\"pod-', toString(number), '\"}') AS labels, \
         bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
         bitAnd(toUInt128(cityHash64(metric, pod)), bitShiftLeft(toUInt128(1), 96) - 1)) AS id \
         FROM numbers(1000)";
    for statement in [
        format!(
            "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
             unix_milli, labels, value_type) SELECT '', {end_ms}, 2, metric, id, \
             {end_ms} - 3600000 * toInt64(hour.number), labels, 0 \
             FROM ({series}) AS series, numbers(8) AS hour"
        ),
        format!(
            "INSERT INTO metric_samples (org_id, fingerprint, unix_milli, value) \
             SELECT '', id, {end_ms} - 1000 * toInt64(sample.number), \
             toFloat64(pod + sample.number) \
             FROM ({series}) AS series, numbers({SAMPLES}) AS sample"
        ),
    ] {
        let settings = QuerySettings::new();
        let stored = client.execute(&statement, &settings, Idempotency::Idempotent);
        stored.await.expect("stored");
    }
    let idle = {
        let server = Server::spawn(IDLE_PORT, &db, &[]);
        std::thread::sleep(Duration::from_secs(3));
        server.metric("pulsus_memory_used_bytes")
    };
    // Its last quarter is kept free: queries are ended at three quarters.
    let limit = (idle + 24 * MIB) / 3 * 4;
    let setting = limit.to_string();
    let server = Server::spawn(
        LIMITED_PORT,
        &db,
        &[("PULSUS_MEMORY_LIMIT_BYTES", setting.as_str())],
    );
    assert_eq!(server.metric("pulsus_memory_limit_bytes"), limit);
    let answer = Question::get(format!(
        "/api/v1/query_range?query=wide_total&step=1&start={}&end={}",
        end_ms / 1_000 - (SAMPLES - 1),
        end_ms / 1_000
    ))
    .ask(server.port);
    let text = String::from_utf8_lossy(&answer.body[..answer.body.len().min(600)]).into_owned();
    assert_eq!(answer.status, 422, "{text}");
    assert_eq!(answer.json()["errorType"], "execution", "{text}");
    assert!(
        text.contains("query stopped") && text.contains(&setting),
        "{text}"
    );
    let id = answer.header("x-pulsus-query-id").expect("a request id");
    let mut line = None;
    settled("the line of the stop", Duration::from_secs(5), || {
        let log = server.log.lock().expect("the log");
        line = log
            .iter()
            .find(|line| line.contains("query stopped"))
            .cloned();
        line.is_some()
    });
    let line = line.expect("a line");
    let field = |name: &str| {
        let value = line.split_once(&format!("{name}="))?.1;
        Some(value.split(' ').next()?.trim_matches('"').to_string())
    };
    assert_eq!(
        field("path").as_deref(),
        Some("/api/v1/query_range"),
        "{line}"
    );
    assert_eq!(field("request_id").as_deref(), Some(id), "{line}");
    let bytes: u64 = field("bytes").expect("bytes").parse().expect("a number");
    assert!(bytes >= 8 * MIB, "{line}");
    assert_eq!(server.metric("pulsus_memory_stopped_requests_total"), 1);
    // The server goes on.
    let small = Question::get("/api/v1/query?query=1").ask(server.port);
    assert_eq!(small.status, 200);
}

/// Issue #873: a comparison of more series than a server has memory for is
/// ended as any query is, and the server goes on. 150,000 series of eight
/// labels, whose tables and pairs need more than the 24 MiB there are.
#[tokio::test(flavor = "multi_thread")]
async fn a_comparison_of_too_many_series_is_ended() {
    if !is_live() {
        return;
    }
    const SERIES: u64 = 150_000;
    let db =
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_request_memory_it_compare")).await;
    let client = ChClient::new(live_db::conn_config(db.name()))
        .await
        .expect("connect");
    let end_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the time")
        .as_millis() as i64
        / 1_000
        * 1_000;
    let labels = [
        "pod", "node", "zone", "route", "status", "team", "image", "job",
    ];
    let labels: Vec<String> = labels
        .iter()
        .zip([150_000, 900, 3, 40, 5, 12, 700, 9])
        .map(|(name, values)| format!("'\"{name}\":\"{name}-', toString(number % {values}), '\"'"))
        .collect();
    let series = format!(
        "SELECT 'many' AS metric, concat('{{', {}, '}}') AS labels, \
         bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
         bitAnd(toUInt128(cityHash64(metric, number)), bitShiftLeft(toUInt128(1), 96) - 1)) AS id, \
         number FROM numbers({SERIES})",
        labels.join(", ',', ")
    );
    for statement in [
        format!(
            "INSERT INTO metric_landing (org_id, received_ms, kind, metric_name, fingerprint, \
             unix_milli, labels, value_type) SELECT '', {end_ms}, 2, metric, id, \
             {end_ms} - 3600000 * toInt64(hour.number), labels, 0 \
             FROM ({series}) AS series, numbers(2) AS hour"
        ),
        format!(
            "INSERT INTO metric_samples (org_id, fingerprint, unix_milli, value) \
             SELECT '', id, {end_ms} - 30000, 1 FROM ({series})"
        ),
    ] {
        let settings = QuerySettings::new();
        let stored = client.execute(&statement, &settings, Idempotency::Idempotent);
        stored.await.expect("stored");
    }
    let many = [("PULSUS_CACHE_MAX_SERIES", "200000")];
    let listed = |server: &Server| {
        settled("the series listed", Duration::from_secs(120), || {
            server.metric("pulsus_label_cache_series_count") == SERIES
        });
    };
    let idle = {
        let server = Server::spawn(MANY_IDLE_PORT, &db, &many);
        listed(&server);
        std::thread::sleep(Duration::from_secs(3));
        server.metric("pulsus_memory_used_bytes")
    };
    let limit = (idle + 24 * MIB) / 3 * 4;
    let setting = limit.to_string();
    let server = Server::spawn(
        MANY_LIMITED_PORT,
        &db,
        &[many[0], ("PULSUS_MEMORY_LIMIT_BYTES", setting.as_str())],
    );
    listed(&server);
    let query = encoded(r#"compare(many, many{zone="zone-1"})"#);
    let answer = Question::get(format!(
        "/api/v1/query?query={query}&time={}",
        end_ms / 1_000
    ))
    .ask(server.port);
    let text = String::from_utf8_lossy(&answer.body[..answer.body.len().min(600)]).into_owned();
    assert_eq!(answer.status, 422, "{text}");
    assert_eq!(answer.json()["errorType"], "execution", "{text}");
    assert!(
        text.contains("query stopped") && text.contains(&setting),
        "{text}"
    );
    // The ended query is answered before its memory is given back, and until
    // then any query is the one that holds the most. The server reads what it
    // uses more often than this looks.
    settled("the memory given back", Duration::from_secs(60), || {
        std::thread::sleep(Duration::from_millis(200));
        server.metric("pulsus_memory_used_bytes") < limit / 4 * 3
    });
    let small = encoded(r#"compare(many{pod=~"pod-[0-9]"}, many{pod="pod-1"})"#);
    let small = Question::get(format!(
        "/api/v1/query?query={small}&time={}",
        end_ms / 1_000
    ))
    .ask(server.port);
    let text = String::from_utf8_lossy(&small.body[..small.body.len().min(600)]).into_owned();
    assert_eq!(small.status, 200, "{text}");
    // The big one let go soon after it was told to stop.
    std::thread::sleep(Duration::from_millis(600));
    let log = server.log.lock().expect("the log").join("\n");
    assert!(log.contains("query stopped"), "{log}");
    let id = answer.header("x-pulsus-query-id").expect("its ID");
    let mut late = log
        .lines()
        .filter(|line| line.contains("still holds its memory"));
    assert!(!late.any(|line| line.contains(id)), "{log}");
}

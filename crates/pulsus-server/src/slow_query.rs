//! The slow query log (issue #956): a read request on a query route that
//! takes at least `PULSUS_SLOW_QUERY_THRESHOLD` writes one `slow_query` log
//! line saying where its time went, and counts once in
//! `pulsus_slow_queries_total{cause}`.
//!
//! [`apply`] wraps each query route. A request on one runs inside a
//! [`RequestRecord`], which the places that already measure something write
//! to (`pulsus_clickhouse::request_record`). The encoder counts the answer
//! and times its writing as it writes it ([`Meter`]); the response body
//! counts its bytes, and when the body is dropped the request's time is
//! compared with the threshold. Only above it is anything read back,
//! decoded or formatted: the query text is kept as the shared form body and
//! URL, never copied. With the log `off`, no route is wrapped.
//!
//! The line's fields:
//!
//! - `total_ms`: from the request reaching the layer to its body's end.
//! - `route`, `status`, `tenant` (`-` when it fails validation),
//!   `query_id` (the request's id).
//! - `range`, `step`: where the handler noted them (PromQL and LogQL
//!   `query_range`), else `-`.
//! - `query`: the form body's or the URL's `query` or `q`, credentials
//!   masked by the documented rule set ([`RULES`], [`redact`]), quoted and
//!   escaped, the whole
//!   field at most [`MAX_QUERY_BYTES`] with `…` when cut
//!   ([`escaped_field`]); `query_bytes`: its length as sent.
//! - `read_cache`: `hit`, `miss` or `bypass(<reason>)`; `memory`: `served`
//!   or `declined(<outcome>)`; `peers`: `<answered>/<asked> <ending>` or
//!   `not_ready`, with `peers_ms`; each `-` when not reached.
//! - `eval_slot_ms`, `memory_slot_ms`: the waits for the two slots, also
//!   when the deadline ended them.
//! - `ch_statements`, `ch_ms` (summed time waiting on ClickHouse),
//!   `ch_rows` (rows returned), `ch_bytes` (response bytes received) and
//!   `ch_query_ids`: each statement's `query_id`, at most
//!   [`MAX_QUERY_IDS`] of them.
//! - `eval_ms`: PromQL evaluation on the blocking pool.
//! - `encode_ms`: writing the answer, before and after the handler
//!   returns, and compressing it ([`CompressionClock`]); `client_ms`: the
//!   rest of the time from the handler's answer to the body's end, which
//!   is the client reading it.
//! - `other_ms`: the total less every measured part.
//! - `series`, `points` (as the encoder wrote them; `0` for an empty
//!   answer, `-` for a route whose encoder does not count),
//!   `response_bytes` (before compression).
//! - `cause`: the largest part ([`cause`]).

use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{MatchedPath, Request};
use axum::http::{HeaderValue, Uri};
use axum::middleware::Next;
use axum::response::Response;
use pulsus_clickhouse::request_record::{self, Decision, Notes, RequestRecord};
use pulsus_read::languages;

use crate::app::AppState;

/// The query routes the log covers, in byte order (binary-searched).
pub(crate) const QUERY_ROUTES: &[&str] = &[
    "/api/logs/v1/query",
    "/api/logs/v1/query_range",
    "/api/metrics/query",
    "/api/metrics/query_range",
    "/api/profiles/v1/merge",
    "/api/profiles/v1/pyroscope/render",
    "/api/profiles/v1/pyroscope/render-diff",
    "/api/profiles/v1/querier.v1.QuerierService/Diff",
    "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
    "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
    "/api/profiles/v1/render",
    "/api/profiles/v1/render-diff",
    "/api/profiles/v1/select_series",
    "/api/search",
    "/api/traces/v1/metrics/query",
    "/api/traces/v1/metrics/query_range",
    "/api/traces/v1/search",
    "/api/traces/v1/trace/{traceId}",
    "/api/traces/v1/trace/{traceId}/json",
    "/api/traces/{traceId}",
    "/api/traces/{traceId}/json",
    "/api/v1/query",
    "/api/v1/query_range",
    "/api/v2/traces/{traceId}",
    "/loki/api/v1/query",
    "/loki/api/v1/query_range",
    "/pyroscope/render",
    "/pyroscope/render-diff",
    "/querier.v1.QuerierService/Diff",
    "/querier.v1.QuerierService/SelectHeatmap",
    "/querier.v1.QuerierService/SelectMergeProfile",
    "/querier.v1.QuerierService/SelectMergeStacktraces",
    "/querier.v1.QuerierService/SelectSeries",
    "/tempo/api/metrics/query",
    "/tempo/api/metrics/query_range",
    "/tempo/api/traces/{traceId}",
];

/// The most bytes the query field takes on a line, its quotes, escapes and
/// `…` included.
const MAX_QUERY_BYTES: usize = 1024;

/// The most statement ids one line lists; past it, `+<n>`.
const MAX_QUERY_IDS: usize = 32;

/// `router` with the slow query log on its query routes, unless
/// `threshold` is `None`.
pub(crate) fn apply(router: Router<AppState>, threshold: Option<Duration>) -> Router<AppState> {
    match threshold {
        None => router,
        Some(t) => router.layer(axum::middleware::from_fn(move |req, next| {
            observe(t, req, next)
        })),
    }
}

/// Runs a query route's request inside a record and wraps its body.
async fn observe(threshold: Duration, req: Request, next: Next) -> Response {
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .and_then(|m| QUERY_ROUTES.binary_search(&m.as_str()).ok())
        .map(|i| QUERY_ROUTES[i]);
    let Some(route) = route else {
        return next.run(req).await;
    };
    // Issue #914: an explain-only request is not served, so it is neither
    // logged nor counted; its statements are still numbered as the served
    // request's are.
    if crate::middleware::explain_mode(req.headers()) == crate::middleware::ExplainMode::Only {
        let record = Arc::new(RequestRecord::new(crate::request_id::current_or_new()));
        return request_record::scope(record, next.run(req)).await;
    }
    let start = Instant::now();
    let record = Arc::new(RequestRecord::new(crate::request_id::current_or_new()));
    let mut tenants = req.headers().get_all(pulsus_model::TENANT_HEADER).iter();
    let tenant = (tenants.next().cloned(), tenants.next().is_some());
    let uri = req.uri().clone();
    let mut res = request_record::scope(Arc::clone(&record), next.run(req)).await;
    // For the outermost body, which times compression.
    res.extensions_mut().insert(Recorded(Arc::clone(&record)));
    let seen = Seen {
        threshold,
        start,
        answered: Instant::now(),
        record,
        route,
        status: res.status().as_u16(),
        tenant,
        uri,
    };
    res.map(|inner| {
        Body::new(SlowBody {
            inner,
            bytes: 0,
            seen: Some(seen),
        })
    })
}

/// Notes a range request's range and step, in milliseconds.
pub(crate) fn note_range(range_ms: i64, step_ms: i64) {
    request_record::note(|n| n.range_ms = Some((range_ms, step_ms)));
}

/// Notes a form POST's body, shared, for its query text.
pub(crate) fn note_form(body: &Bytes) {
    if request_record::active() {
        let body = body.clone();
        request_record::note(|n| n.form = Some(body));
    }
}

/// Counts the answer and times its writing as the encoder writes it; does
/// nothing outside a record.
pub(crate) struct Meter(Option<Arc<RequestRecord>>);

impl Meter {
    /// The encoder has an answer to write: it counts from zero series and
    /// zero points, so an empty answer logs `0`.
    pub(crate) fn accept() -> Self {
        let meter = Meter(request_record::current());
        meter.add(0, 0);
        meter
    }

    /// Times writing without counting the answer, for an encoder that
    /// does not count it.
    pub(crate) fn timing() -> Self {
        Meter(request_record::current())
    }

    /// Whether a record is counting.
    pub(crate) fn is_on(&self) -> bool {
        self.0.is_some()
    }

    /// An answer of `series` series and `points` points, written at once.
    pub(crate) fn add(&self, series: usize, points: usize) {
        if let Some(r) = &self.0 {
            r.add_answer(series as u64, points as u64);
        }
    }

    /// Times the writing done until the returned value is dropped.
    pub(crate) fn timer(&self) -> MeterTimer {
        MeterTimer(self.0.clone().map(|r| (r, Instant::now())))
    }

    /// `render`, which writes one item into a buffer, counting the item as
    /// one series of `points(item)` points and timing it.
    pub(crate) fn render_into<T, R>(
        &self,
        points: fn(&T) -> usize,
        render: R,
    ) -> impl Fn(&T, &mut Vec<u8>) + Send + 'static
    where
        T: 'static,
        R: Fn(&T, &mut Vec<u8>) + Send + 'static,
    {
        let record = self.0.clone();
        move |item, out| match &record {
            None => render(item, out),
            Some(kept) => {
                let started = Instant::now();
                render(item, out);
                kept.add_encode(started.elapsed());
                kept.add_answer(1, points(item) as u64);
            }
        }
    }

    /// `render`, which returns one item's bytes, counting and timing it as
    /// [`Meter::render_into`] does.
    pub(crate) fn render<T, O, R>(
        &self,
        points: fn(&T) -> usize,
        render: R,
    ) -> impl Fn(&T) -> O + Send + 'static
    where
        T: 'static,
        O: 'static,
        R: Fn(&T) -> O + Send + 'static,
    {
        let record = self.0.clone();
        move |item| match &record {
            None => render(item),
            Some(kept) => {
                let started = Instant::now();
                let out = render(item);
                kept.add_encode(started.elapsed());
                kept.add_answer(1, points(item) as u64);
                out
            }
        }
    }
}

/// Adds the time from [`Meter::timer`] to its drop to the writing time.
pub(crate) struct MeterTimer(Option<(Arc<RequestRecord>, Instant)>);

impl Drop for MeterTimer {
    fn drop(&mut self) {
        if let Some((r, started)) = self.0.take() {
            r.add_encode(started.elapsed());
        }
    }
}

/// What the layer saw of a request before its body.
struct Seen {
    threshold: Duration,
    start: Instant,
    /// When the handler answered.
    answered: Instant,
    record: Arc<RequestRecord>,
    route: &'static str,
    status: u16,
    /// The first `X-Scope-OrgID`, and whether there is another.
    tenant: (Option<HeaderValue>, bool),
    uri: Uri,
}

pin_project_lite::pin_project! {
    /// The response body: counts its bytes, and checks the request's time
    /// when it is dropped.
    struct SlowBody {
        #[pin]
        inner: Body,
        bytes: u64,
        seen: Option<Seen>,
    }
    impl PinnedDrop for SlowBody {
        fn drop(this: Pin<&mut Self>) {
            let this = this.project();
            if let Some(seen) = this.seen.take() {
                seen.finish(*this.bytes);
            }
        }
    }
}

impl HttpBody for SlowBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let this = self.project();
        let started = Instant::now();
        let polled = this.inner.poll_frame(cx);
        if let Some(seen) = this.seen.as_ref() {
            seen.record.add_poll(false, started.elapsed());
        }
        let frame = std::task::ready!(polled);
        if let Some(Ok(sent)) = &frame
            && let Some(data) = sent.data_ref()
        {
            *this.bytes += data.len() as u64;
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// The measured parts of one request's time.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Parts {
    pub(crate) total: Duration,
    pub(crate) clickhouse: Duration,
    pub(crate) eval: Duration,
    pub(crate) encode: Duration,
    pub(crate) client: Duration,
    pub(crate) eval_slot: Duration,
    pub(crate) memory_slot: Duration,
    pub(crate) peers: Duration,
}

impl Parts {
    /// The total less every measured part, at least 0.
    fn other(&self) -> Duration {
        self.total
            .saturating_sub(self.clickhouse)
            .saturating_sub(self.eval)
            .saturating_sub(self.encode)
            .saturating_sub(self.client)
            .saturating_sub(self.eval_slot)
            .saturating_sub(self.memory_slot)
            .saturating_sub(self.peers)
    }
}

/// The `cause` label: the largest part of the request's time, the
/// unmeasured rest counting as `other`. Bounded: eight values.
pub(crate) fn cause(parts: &Parts) -> &'static str {
    [
        (parts.clickhouse, "clickhouse"),
        (parts.eval, "eval"),
        (parts.encode, "encode"),
        (parts.client, "client"),
        (parts.eval_slot, "eval_slot"),
        (parts.memory_slot, "memory_slot"),
        (parts.peers, "peers"),
        (parts.other(), "other"),
    ]
    .into_iter()
    .fold((Duration::ZERO, "other"), |best, (d, name)| {
        if d > best.0 { (d, name) } else { best }
    })
    .1
}

impl Seen {
    /// Counts the request and writes its line when it took at least the
    /// threshold; nothing otherwise.
    fn finish(self, response_bytes: u64) {
        let total = self.start.elapsed();
        if total < self.threshold {
            return;
        }
        let notes = self.record.notes();
        let peers = notes.peers.map_or(Duration::ZERO, |p| p.wait);
        // After the handler answered, the body's polls are server work:
        // writing the answer and, in the outermost body, compressing it.
        // The rest of that time is the client's.
        let (inner_polls, outer_polls) = self.record.polls();
        let compression = outer_polls.map_or(Duration::ZERO, |o| o.saturating_sub(inner_polls));
        let encode = self.record.encode() + compression;
        let polls = outer_polls.unwrap_or(inner_polls).max(inner_polls);
        let parts = Parts {
            total,
            clickhouse: notes.statements.iter().map(|s| s.elapsed).sum(),
            eval: notes.eval,
            encode,
            client: self.answered.elapsed().saturating_sub(polls),
            eval_slot: notes.eval_slot_wait,
            memory_slot: notes.memory_slot_wait,
            peers,
        };
        let cause = cause(&parts);
        metrics::counter!("pulsus_slow_queries_total", "cause" => cause).increment(1);
        let tenant = match pulsus_model::Tenant::from_header(self.tenant.0.as_ref(), self.tenant.1)
        {
            Ok(t) => t.as_str().to_string(),
            Err(_) => "-".to_string(),
        };
        let raw = query_text(notes.form.as_ref(), &self.uri);
        let query_bytes = raw.as_ref().map_or(0, String::len);
        let query = raw.map_or_else(|| "-".to_string(), |q| escaped_field(&redact(&q)));
        let (range, step) = notes
            .range_ms
            .map_or(("-".to_string(), "-".to_string()), |(r, s)| {
                (duration_text(r), duration_text(s))
            });
        let (series, points) = self
            .record
            .answer()
            .map_or(("-".to_string(), "-".to_string()), |(s, p)| {
                (s.to_string(), p.to_string())
            });
        tracing::warn!(
            total_ms = ms(total),
            route = %self.route,
            status = self.status,
            tenant = ?tenant,
            query_id = %self.record.id(),
            range = %range,
            step = %step,
            query = %query,
            query_bytes,
            read_cache = %decision_text(notes.read_cache),
            memory = %decision_text(notes.memory),
            peers = ?peers_text(&notes),
            peers_ms = ms(peers),
            eval_slot_ms = ms(parts.eval_slot),
            memory_slot_ms = ms(parts.memory_slot),
            ch_statements = notes.statements.len(),
            ch_ms = ms(parts.clickhouse),
            ch_rows = notes.statements.iter().map(|s| s.rows).sum::<u64>(),
            ch_bytes = notes.statements.iter().map(|s| s.bytes).sum::<u64>(),
            ch_query_ids = %query_ids_text(&notes),
            eval_ms = ms(parts.eval),
            encode_ms = ms(parts.encode),
            client_ms = ms(parts.client),
            other_ms = ms(parts.other()),
            series = %series,
            points = %points,
            response_bytes,
            cause = %cause,
            "slow_query"
        );
    }
}

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// `ms` in the largest of `h`, `m`, `s` and `ms` that divides it.
fn duration_text(ms: i64) -> String {
    match ms {
        0 => "0s".to_string(),
        m if m % 3_600_000 == 0 => format!("{}h", m / 3_600_000),
        m if m % 60_000 == 0 => format!("{}m", m / 60_000),
        m if m % 1_000 == 0 => format!("{}s", m / 1_000),
        m => format!("{m}ms"),
    }
}

fn decision_text(decision: Option<Decision>) -> String {
    match decision {
        None => "-".to_string(),
        Some(Decision {
            outcome,
            reason: None,
        }) => outcome.to_string(),
        Some(Decision {
            outcome,
            reason: Some(r),
        }) => format!("{outcome}({r})"),
    }
}

fn peers_text(notes: &Notes) -> String {
    match notes.peers {
        None => "-".to_string(),
        Some(p) if p.ending == "not_ready" => p.ending.to_string(),
        Some(p) => format!("{}/{} {}", p.answered, p.asked, p.ending),
    }
}

fn query_ids_text(notes: &Notes) -> String {
    if notes.statements.is_empty() {
        return "-".to_string();
    }
    let mut out: Vec<&str> = notes
        .statements
        .iter()
        .take(MAX_QUERY_IDS)
        .map(|s| s.query_id.as_str())
        .collect();
    let more = notes.statements.len().saturating_sub(MAX_QUERY_IDS);
    let extra = format!("+{more}");
    if more > 0 {
        out.push(&extra);
    }
    out.join(",")
}

/// The request's `query` or `q`, from the form body first and then the URL,
/// as the handlers read it.
fn query_text(form: Option<&Bytes>, uri: &Uri) -> Option<String> {
    let body = form.map(|b| String::from_utf8_lossy(b).into_owned());
    [body.as_deref(), uri.query()]
        .into_iter()
        .flatten()
        .flat_map(crate::prom_api::params::parse_pairs)
        .find(|(k, v)| (k == "query" || k == "q") && !v.is_empty())
        .map(|(_, v)| v)
}

/// The masking rules for the logged query text (`docs/configuration.md`,
/// the slow query log's masking): the common set, each applied to the text
/// inside each string literal and to the text outside them, each match's
/// secret becoming `<redacted>`. In order:
///
/// 1. a private-key PEM block;
/// 2. the `user:password` part of a URL;
/// 3. the whole parameter list after `Digest`: to the end of the literal
///    inside one, to the end of the line outside ([`DIGEST`], in [`redact`]);
/// 4. the credential after `Basic`, `Bearer`, `Negotiate`, `NTLM`,
///    `AWS4-HMAC-SHA256` or `SCRAM-*`;
/// 5. the value of a `key=value` or `key: value` pair whose key is one of
///    [`MASKED_KEYS`], in any case, `_`, `-` and `.` alike; a quoted value
///    (`"…"`, `'…'`, `` `…` ``, or `\"…\"` inside a literal) is one value,
///    quotes and spaces included;
/// 6. a JSON web token; an AWS access key id (`AKIA…`, `ASIA…`); a GitHub
///    token (`ghp_`, `gho_`, `ghs_`, `ghu_`, `github_pat_`); a Slack token
///    (`xoxa-`, `xoxb-`, `xoxp-`, `xoxr-`, `xoxs-`); a Google API key
///    (`AIza…`);
/// 7. an email address;
/// 8. a payment card number: 13 to 19 digits, spaces or dashes between
///    them, that pass the Luhn check ([`CARD`], masked by [`mask`]).
static RULES: LazyLock<Vec<(regex::Regex, &'static str)>> = LazyLock::new(|| {
    let re = |p: &str| regex::Regex::new(p).expect("a valid pattern");
    let keys = MASKED_KEYS
        .iter()
        .map(|k| k.replace(['_', '-', '.'], "[_.-]"))
        .collect::<Vec<_>>()
        .join("|");
    vec![
        (
            re(r"(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)"),
            "<redacted>",
        ),
        (
            re(r#"(?i)\b([a-z][a-z0-9+.\-]*://)[^/\s:@"'`\\]+:[^/\s@"'`\\]*@"#),
            "${1}<redacted>@",
        ),
        (re(r"(?i)\b(digest\s+)\S.*"), "${1}<redacted>"),
        (
            re(concat!(
                r"(?i)\b(basic|bearer|negotiate|ntlm|aws4-hmac-sha256|scram-[a-z0-9\-]+)",
                r#"(\s+)[^\s"'`\;]+"#
            )),
            "${1}${2}<redacted>",
        ),
        (
            re(&format!(
                r#"(?i)\b({keys})\b(\\?["'`]?\s*[=:]\s*)(?:\\"(?:[^"\\]|\\[^"])*\\"|"[^"]*"|'[^']*'|`[^`]*`|[^\s"'`\\,;&|(){{}}]+)"#
            )),
            "${1}${2}<redacted>",
        ),
        (
            re(r"\beyJ[A-Za-z0-9_\-]{5,}\.[A-Za-z0-9_\-]{5,}\.[A-Za-z0-9_\-]*"),
            "<redacted>",
        ),
        (re(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"), "<redacted>"),
        (
            re(r"\b(?:gh[opsu]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})"),
            "<redacted>",
        ),
        (re(r"\bxox[abprs]-[A-Za-z0-9\-]{10,}"), "<redacted>"),
        (re(r"\bAIza[0-9A-Za-z_\-]{35}"), "<redacted>"),
        (
            re(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b"),
            "<redacted>",
        ),
    ]
});

/// The keys whose `key=value` and `key: value` values are masked; `_`, `-`
/// and `.` in them match one another, and case is ignored. Longer keys come
/// before the keys they begin with.
const MASKED_KEYS: &[&str] = &[
    "proxy-authorization",
    "authorization",
    "client_secret",
    "access_token",
    "refresh_token",
    "id_token",
    "x-api-key",
    "api_key",
    "apikey",
    "set-cookie",
    "cookie",
    "credentials",
    "credential",
    "private_key",
    "sessionid",
    "session",
    "signature",
    "sig",
    "password",
    "passwd",
    "pwd",
    "pass",
    "secret",
    "token",
    "auth",
];

/// A run of 13 to 19 digits, spaces or dashes between them: a payment card
/// number when it passes the Luhn check.
static CARD: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"\b\d(?:[ \-]?\d){12,18}\b").expect("a valid pattern"));

/// `Digest` and the start of its parameter list, outside a literal.
static DIGEST: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"(?i)\b(digest\s+)\S").expect("a valid pattern"));

/// A credential-named label and a comparison just before a string literal,
/// as in `password="…"` or `token=~"…"`: the literal is replaced whole.
static NAMED: LazyLock<regex::Regex> = LazyLock::new(|| {
    let keys = MASKED_KEYS
        .iter()
        .map(|k| k.replace(['_', '-', '.'], "[_.-]"))
        .collect::<Vec<_>>()
        .join("|");
    regex::Regex::new(&format!(r#"(?i)\b(?:{keys})["']?\s*(?:=~|!~|!=|=|:)\s*$"#))
        .expect("a valid pattern")
});

/// `query` masked for the log.
///
/// The query is read as text and string literals (`"…"` and `'…'` with
/// backslash escapes, `` `…` `` raw, an unclosed one running to the end).
/// A literal right after a [`NAMED`] comparison, or compared with a label
/// whose values a language hides, is replaced whole by `"<redacted>"`. Every other literal's content, and the text between
/// literals, is masked by [`RULES`] and [`CARD`].
fn redact(query: &str) -> String {
    let mut out = String::with_capacity(query.len());
    let mut rest = query;
    let mut literal_before = "";
    loop {
        let next = rest.find(['"', '\'', '`']);
        // Outside a literal, a Digest parameter list runs to the end of its
        // line, across any quotes in it.
        if let Some(found) = DIGEST.captures(&rest[..next.unwrap_or(rest.len())]) {
            let (whole, word) = (
                found.get(0).expect("a match"),
                found.get(1).expect("the word"),
            );
            out.push_str(&mask(&rest[..whole.start()]));
            out.push_str(word.as_str());
            out.push_str("<redacted>");
            let line_end = rest[whole.start()..]
                .find('\n')
                .map_or(rest.len(), |i| whole.start() + i);
            rest = &rest[line_end..];
            continue;
        }
        let Some(start) = next else { break };
        let (text, from) = rest.split_at(start);
        let (end, closed) = literal_end(from);
        out.push_str(&mask(text));
        let inner = &from[1..if closed { end - 1 } else { end }];
        let is_hidden = compared_label(text, literal_before).is_some_and(languages::hide);
        literal_before = inner;
        if is_hidden || NAMED.is_match(text) {
            out.push_str("\"<redacted>\"");
        } else {
            let quote = &from[..1];
            out.push_str(quote);
            out.push_str(&mask(inner));
            if closed {
                out.push_str(quote);
            }
        }
        rest = &from[end..];
    }
    out.push_str(&mask(rest));
    out
}

/// The label that a literal is compared with, when a comparison stands
/// before it: `text` is what is between this literal and `literal_before`,
/// which is the label if it is quoted.
fn compared_label<'a>(text: &'a str, literal_before: &'a str) -> Option<&'a str> {
    let text = text.trim_end();
    let mut operators = ["=~", "!~", "!=", "="].into_iter();
    let before = operators.find_map(|operator| text.strip_suffix(operator))?;
    let before = before.trim_end();
    let of_label = |letter: char| letter.is_ascii_alphanumeric() || letter == '_';
    let label = &before[before.trim_end_matches(of_label).len()..];
    match label {
        "" if before.is_empty() => Some(literal_before),
        "" => None,
        label => Some(label),
    }
}

/// The length of the string literal `from` starts, its closing quote
/// included, and whether it is closed; all of `from` when it is not.
fn literal_end(from: &str) -> (usize, bool) {
    let bytes = from.as_bytes();
    let quote = bytes[0];
    let mut i = 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' if quote != b'`' => i += 2,
            c if c == quote => return (i + 1, true),
            _ => i += 1,
        }
    }
    (bytes.len(), false)
}

/// `text` with [`RULES`] and [`CARD`] applied.
fn mask(text: &str) -> String {
    let mut out = text.to_string();
    for (re, with) in RULES.iter() {
        if re.is_match(&out) {
            out = re.replace_all(&out, *with).into_owned();
        }
    }
    if CARD.is_match(&out) {
        out = CARD
            .replace_all(&out, |candidate: &regex::Captures<'_>| {
                let digits: Vec<u32> = candidate[0]
                    .chars()
                    .filter_map(|ch| ch.to_digit(10))
                    .collect();
                if luhn(&digits) {
                    "<redacted>".to_string()
                } else {
                    candidate[0].to_string()
                }
            })
            .into_owned();
    }
    out
}

/// Whether `digits` pass the Luhn check.
fn luhn(digits: &[u32]) -> bool {
    let sum: u32 = digits
        .iter()
        .rev()
        .enumerate()
        .map(|(i, &digit)| {
            if i % 2 == 1 {
                let x = digit * 2;
                if x > 9 { x - 9 } else { x }
            } else {
                digit
            }
        })
        .sum();
    sum.is_multiple_of(10)
}

/// `text` as one quoted field, escaped as a log line writes a string
/// (`\"`, `\\`, `\n`, `\r`, `\t`, `\u{..}`), the whole field at most
/// [`MAX_QUERY_BYTES`]: when the escaped text does not fit, it is cut on a
/// character and ends with `…`.
fn escaped_field(text: &str) -> String {
    const ELLIPSIS: &str = "…";
    let mut out = String::with_capacity(text.len().min(MAX_QUERY_BYTES) + 2);
    out.push('"');
    let mut chars = text.chars().peekable();
    while let Some(character) = chars.next() {
        let escaped: std::borrow::Cow<'_, str> = match character {
            '"' => "\\\"".into(),
            '\\' => "\\\\".into(),
            '\n' => "\\n".into(),
            '\r' => "\\r".into(),
            '\t' => "\\t".into(),
            c if c.is_control() => format!("\\u{{{:x}}}", c as u32).into(),
            c => c.to_string().into(),
        };
        // Room for this character and the closing quote, and, unless it is
        // the last character, for an ellipsis after it.
        let tail = if chars.peek().is_some() {
            ELLIPSIS.len() + 1
        } else {
            1
        };
        if out.len() + escaped.len() + tail > MAX_QUERY_BYTES {
            out.push_str(ELLIPSIS);
            out.push('"');
            return out;
        }
        out.push_str(&escaped);
    }
    out.push('"');
    out
}

/// The record of a request on a covered route, put on its response for
/// [`CompressionClock`].
#[derive(Clone)]
struct Recorded(Arc<RequestRecord>);

/// The layer outside response compression: times each poll of the
/// outermost body of a covered request, so compressing the answer counts
/// as writing it rather than as the client's wait. A response with no
/// record passes through untouched and costs nothing.
#[derive(Clone, Copy, Default)]
pub(crate) struct CompressionClock;

impl<S> tower::Layer<S> for CompressionClock {
    type Service = CompressionClockService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        CompressionClockService { inner }
    }
}

#[derive(Clone)]
pub(crate) struct CompressionClockService<S> {
    inner: S,
}

impl<S, ReqB, B> tower::Service<axum::http::Request<ReqB>> for CompressionClockService<S>
where
    S: tower::Service<axum::http::Request<ReqB>, Response = axum::http::Response<B>>,
{
    type Response = axum::http::Response<ClockedBody<B>>;
    type Error = S::Error;
    type Future = ClockedFuture<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: axum::http::Request<ReqB>) -> Self::Future {
        ClockedFuture {
            inner: self.inner.call(req),
        }
    }
}

pin_project_lite::pin_project! {
    pub(crate) struct ClockedFuture<F> {
        #[pin]
        inner: F,
    }
}

impl<F, B, E> std::future::Future for ClockedFuture<F>
where
    F: std::future::Future<Output = Result<axum::http::Response<B>, E>>,
{
    type Output = Result<axum::http::Response<ClockedBody<B>>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let res = std::task::ready!(self.project().inner.poll(cx))?;
        let record = res.extensions().get::<Recorded>().map(|r| Arc::clone(&r.0));
        Poll::Ready(Ok(res.map(|inner| ClockedBody { inner, record })))
    }
}

pin_project_lite::pin_project! {
    /// The outermost body of a response: each poll timed when the response
    /// carries a record.
    pub(crate) struct ClockedBody<B> {
        #[pin]
        inner: B,
        record: Option<Arc<RequestRecord>>,
    }
}

impl<B: HttpBody> HttpBody for ClockedBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let this = self.project();
        match this.record {
            None => this.inner.poll_frame(cx),
            Some(record) => {
                let started = Instant::now();
                let polled = this.inner.poll_frame(cx);
                record.add_poll(true, started.elapsed());
                polled
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use pulsus_config::{Config, HumanDuration};
    use tokio::sync::RwLock;
    use tower::ServiceExt;
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;
    use crate::app::{BuildInfo, build_router};
    use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Captured {
        type Writer = Captured;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    impl Captured {
        /// Every captured `slow_query` line.
        fn slow_lines(&self) -> Vec<String> {
            String::from_utf8(self.0.lock().unwrap().clone())
                .expect("the log is text")
                .lines()
                .filter(|l| l.contains("slow_query"))
                .map(str::to_string)
                .collect()
        }
    }

    fn capture() -> (Captured, tracing::subscriber::DefaultGuard) {
        capture_at("info")
    }

    fn capture_at(level: &str) -> (Captured, tracing::subscriber::DefaultGuard) {
        let captured = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(level))
            .with_writer(captured.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        (captured, guard)
    }

    /// The `key=value` fields of one log line; a quoted value is read to
    /// its closing quote, with `\"` and `\\` unescaped.
    fn fields(line: &str) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        let bytes = line.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            let Some(eq) = line[i..].find('=') else { break };
            let key_start = line[..i + eq].rfind(' ').map_or(0, |s| s + 1);
            let key = line[key_start..i + eq].to_string();
            let mut j = i + eq + 1;
            let mut value: Vec<u8> = Vec::new();
            if bytes.get(j) == Some(&b'"') {
                j += 1;
                while j < bytes.len() && bytes[j] != b'"' {
                    if bytes[j] == b'\\' && j + 1 < bytes.len() {
                        j += 1;
                    }
                    value.push(bytes[j]);
                    j += 1;
                }
                j += 1;
            } else {
                while j < bytes.len() && bytes[j] != b' ' {
                    value.push(bytes[j]);
                    j += 1;
                }
            }
            out.insert(key, String::from_utf8_lossy(&value).into_owned());
            i = j;
        }
        out
    }

    fn test_state(config: &Config) -> AppState {
        AppState {
            pool: Arc::new(RwLock::new(None)),
            retention_days: Arc::new(std::sync::OnceLock::from(7)),
            config: Arc::new(config.clone()),
            metrics: metrics_exporter_prometheus::PrometheusBuilder::new()
                .build_recorder()
                .handle(),
            build: BuildInfo::from_build_env(),
            writer: Arc::new(WriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            metric_writer: Arc::new(MetricWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            trace_writer: Arc::new(TraceWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            label_cache: Arc::new(std::sync::OnceLock::new()),
            rollup_levels: Arc::new(pulsus_read::metrics::rollup::LevelSlot::new()),
            graph_target: pulsus_read::GraphTargetCache::default(),
            read_cache: Default::default(),
            eval_gate: Arc::new(pulsus_read::EvalGate::new(
                Config::default().reader.query_eval_concurrency,
            )),
            started_at: std::time::SystemTime::now(),
            tail: Arc::new(crate::app::TailRuntime::for_tests()),
            request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
            recent: None,
        }
    }

    fn router(threshold: Option<Duration>) -> Router {
        let config = Config {
            slow_query_threshold: threshold.map(HumanDuration),
            ..Config::default()
        };
        build_router(test_state(&config), &config).expect("the router builds")
    }

    /// Sends `req`, reads its body to the end and drops it; returns the
    /// status, the request id and the body's length.
    async fn send(router: &Router, req: Request<Body>) -> (StatusCode, String, usize) {
        let res = router.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let id = res
            .headers()
            .get("x-pulsus-query-id")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        (status, id, body.len())
    }

    fn get(uri: &str) -> Request<Body> {
        Request::get(uri)
            .header("X-Scope-OrgID", "team-a")
            .body(Body::empty())
            .unwrap()
    }

    /// At a threshold of 0 a query request writes one line naming its
    /// route, tenant, status, query, request id and response size. With no
    /// pool it answers `503` and sends no statement.
    #[tokio::test]
    async fn a_query_request_at_the_threshold_logs_one_line() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        let (status, id, len) = send(&app, get("/api/v1/query?query=up")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let logged = fields(&lines[0]);
        assert_eq!(
            logged.get("route").map(String::as_str),
            Some("/api/v1/query")
        );
        assert_eq!(logged.get("tenant").map(String::as_str), Some("team-a"));
        assert_eq!(logged.get("status").map(String::as_str), Some("503"));
        assert_eq!(logged.get("query").map(String::as_str), Some("up"));
        assert_eq!(logged.get("query_id"), Some(&id));
        assert_eq!(logged.get("ch_statements").map(String::as_str), Some("0"));
        assert_eq!(logged.get("response_bytes"), Some(&len.to_string()));
        assert!(logged.contains_key("total_ms"), "{logged:?}");
        assert!(logged.contains_key("cause"), "{logged:?}");
    }

    /// A form POST's query, range and step are on the line: the handler
    /// reads them from the body, which the layer never sees.
    #[tokio::test]
    async fn a_form_post_logs_its_query_range_and_step() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        let req = Request::post("/api/v1/query_range")
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(Body::from(
                "query=rate%28x%5B5m%5D%29&start=0&end=21600&step=15",
            ))
            .unwrap();
        let (status, _, _) = send(&app, req).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let logged = fields(&lines[0]);
        assert_eq!(
            logged.get("route").map(String::as_str),
            Some("/api/v1/query_range")
        );
        assert_eq!(logged.get("query").map(String::as_str), Some("rate(x[5m])"));
        assert_eq!(logged.get("range").map(String::as_str), Some("6h"));
        assert_eq!(logged.get("step").map(String::as_str), Some("15s"));
    }

    /// Below the threshold, and with the log off, nothing is written; the
    /// same request at 0 writes its line, so the silence is the threshold's.
    #[tokio::test]
    async fn below_the_threshold_nothing_is_logged() {
        let (captured, _guard) = capture();
        send(
            &router(Some(Duration::from_secs(3600))),
            get("/api/v1/query?query=up"),
        )
        .await;
        send(&router(None), get("/api/v1/query?query=up")).await;
        assert_eq!(captured.slow_lines(), Vec::<String>::new());
        send(&router(Some(Duration::ZERO)), get("/api/v1/query?query=up")).await;
        assert_eq!(captured.slow_lines().len(), 1);
    }

    /// A route that is not a query route writes nothing at 0.
    #[tokio::test]
    async fn a_discovery_route_is_not_logged() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        send(&app, get("/api/v1/labels")).await;
        send(&app, get("/api/v1/query?query=up")).await;
        assert_eq!(captured.slow_lines().len(), 1);
    }

    /// Every listed route is a mounted template.
    #[test]
    fn every_query_route_is_a_mounted_template() {
        assert!(QUERY_ROUTES.len() >= 30, "{}", QUERY_ROUTES.len());
        assert!(
            QUERY_ROUTES.windows(2).all(|w| w[0] < w[1]),
            "in byte order, for the binary search"
        );
        for route in QUERY_ROUTES {
            assert!(
                crate::request_metrics::ROUTE_TEMPLATES.contains(route),
                "{route} is not a mounted template"
            );
        }
    }

    /// `text` percent-encoded for a URL.
    fn enc(text: &str) -> String {
        text.bytes()
            .map(|byte| {
                if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
                    (byte as char).to_string()
                } else {
                    format!("%{byte:02X}")
                }
            })
            .collect()
    }

    /// Issue #956 review: every query route, the compatibility paths
    /// included, writes its line when reached through the router; and the
    /// trace lookups under `/json` and the profile renders under
    /// `/pyroscope/` are listed.
    #[tokio::test]
    async fn every_query_route_logs_through_the_router() {
        // Written out here rather than read from `QUERY_ROUTES`, so a route
        // dropped from that list fails this test.
        const EXPECTED: &[(&str, &str)] = &[
            ("GET", "/api/v1/query"),
            ("GET", "/api/v1/query_range"),
            ("GET", "/api/logs/v1/query"),
            ("GET", "/api/logs/v1/query_range"),
            ("GET", "/loki/api/v1/query"),
            ("GET", "/loki/api/v1/query_range"),
            ("GET", "/api/traces/v1/search"),
            ("GET", "/api/search"),
            ("GET", "/api/traces/v1/metrics/query"),
            ("GET", "/api/traces/v1/metrics/query_range"),
            ("GET", "/api/metrics/query"),
            ("GET", "/api/metrics/query_range"),
            ("GET", "/tempo/api/metrics/query"),
            ("GET", "/tempo/api/metrics/query_range"),
            ("GET", "/api/traces/v1/trace/{traceId}"),
            ("GET", "/api/traces/v1/trace/{traceId}/json"),
            ("GET", "/api/traces/{traceId}"),
            ("GET", "/api/traces/{traceId}/json"),
            ("GET", "/api/v2/traces/{traceId}"),
            ("GET", "/tempo/api/traces/{traceId}"),
            (
                "POST",
                "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
            ),
            (
                "POST",
                "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
            ),
            (
                "POST",
                "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
            ),
            (
                "POST",
                "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
            ),
            ("POST", "/api/profiles/v1/querier.v1.QuerierService/Diff"),
            ("POST", "/querier.v1.QuerierService/SelectMergeStacktraces"),
            ("POST", "/querier.v1.QuerierService/SelectSeries"),
            ("POST", "/querier.v1.QuerierService/SelectMergeProfile"),
            ("POST", "/querier.v1.QuerierService/SelectHeatmap"),
            ("POST", "/querier.v1.QuerierService/Diff"),
            ("GET", "/api/profiles/v1/render"),
            ("GET", "/api/profiles/v1/render-diff"),
            ("GET", "/api/profiles/v1/merge"),
            ("GET", "/api/profiles/v1/select_series"),
            ("GET", "/api/profiles/v1/pyroscope/render"),
            ("GET", "/api/profiles/v1/pyroscope/render-diff"),
            ("GET", "/pyroscope/render"),
            ("GET", "/pyroscope/render-diff"),
        ];
        let mut listed: Vec<&str> = QUERY_ROUTES.to_vec();
        let mut expected: Vec<&str> = EXPECTED.iter().map(|(_, r)| *r).collect();
        listed.sort_unstable();
        expected.sort_unstable();
        assert_eq!(listed, expected, "the covered routes");
        let (captured, _guard) = capture();
        let config = Config {
            slow_query_threshold: Some(HumanDuration(Duration::ZERO)),
            compat_endpoints: true,
            ..Config::default()
        };
        let app = build_router(test_state(&config), &config).expect("the router builds");
        for (method, route) in EXPECTED {
            let path = route.replace("{traceId}", "0123456789abcdef0123456789abcdef");
            let uri = format!("{path}?query=up");
            let before = captured.slow_lines().len();
            let req = Request::builder()
                .method(*method)
                .uri(&uri)
                .header("X-Scope-OrgID", "team-a")
                .body(Body::empty())
                .unwrap();
            send(&app, req).await;
            let lines = captured.slow_lines();
            assert_eq!(lines.len(), before + 1, "{route}: {lines:?}");
            let f = fields(&lines[before]);
            assert_eq!(f.get("route").map(String::as_str), Some(*route), "{f:?}");
        }
    }

    /// The masking rules (`docs/configuration.md`, the slow query log's
    /// masking), one row per rule: a LogQL query carrying the secret and a
    /// plain literal. The secret, and each listed fragment of it, is absent
    /// from the line; the plain literal is kept; the line says `<redacted>`.
    const MASKING_ROWS: &[(&str, &str, &[&str])] = &[
        // key=value and key: value, the key in any case and with `_`, `-`
        // and `.` alike.
        ("pwd", r#"{job="api"} |= "pwd=hunter2""#, &["hunter2"]),
        (
            "password",
            r#"{job="api"} |= "Password: hunter2""#,
            &["hunter2"],
        ),
        (
            "passwd",
            r#"{job="api"} |= "passwd=Tr0ub4dor""#,
            &["Tr0ub4dor"],
        ),
        ("pass", r#"{job="api"} |= "pass=letmein42""#, &["letmein42"]),
        (
            "secret",
            r#"{job="api"} |= "secret=s3kr1tv4l""#,
            &["s3kr1tv4l"],
        ),
        (
            "client_secret",
            r#"{job="api"} |= "client.secret: cs-9f8e7d""#,
            &["cs-9f8e7d"],
        ),
        (
            "token",
            r#"{job="api"} |= "token=tok123abc""#,
            &["tok123abc"],
        ),
        (
            "access_token",
            r#"{job="api"} |= "access-token=at-777xyz""#,
            &["at-777xyz"],
        ),
        (
            "refresh_token",
            r#"{job="api"} |= "refresh_token=rt-555qrs""#,
            &["rt-555qrs"],
        ),
        (
            "id_token",
            r#"{job="api"} |= "ID_TOKEN=idt-333mno""#,
            &["idt-333mno"],
        ),
        (
            "api_key",
            r#"{job="api"} |= "api.key=ak-111def""#,
            &["ak-111def"],
        ),
        (
            "apikey",
            r#"{job="api"} |= "apikey: ak-222ghi""#,
            &["ak-222ghi"],
        ),
        (
            "x-api-key",
            r#"{job="api"} |= "X-Api-Key: xak-444jkl""#,
            &["xak-444jkl"],
        ),
        ("auth", r#"{job="api"} |= "auth=au-666pqr""#, &["au-666pqr"]),
        (
            "credential",
            r#"{job="api"} |= "credential=cr-888stu""#,
            &["cr-888stu"],
        ),
        (
            "credentials",
            r#"{job="api"} |= "credentials: crs-999vwx""#,
            &["crs-999vwx"],
        ),
        (
            "private_key",
            r#"{job="api"} |= "private_key=pk-123yza""#,
            &["pk-123yza"],
        ),
        (
            "session",
            r#"{job="api"} |= "session=sess-456bcd""#,
            &["sess-456bcd"],
        ),
        (
            "sessionid",
            r#"{job="api"} |= "SESSIONID=sid-789efg""#,
            &["sid-789efg"],
        ),
        (
            "cookie",
            r#"{job="api"} |= "cookie: ck-246hij""#,
            &["ck-246hij"],
        ),
        (
            "set-cookie",
            r#"{job="api"} |= "Set-Cookie: sc-135klm""#,
            &["sc-135klm"],
        ),
        (
            "signature",
            r#"{job="api"} |= "signature=sg-864nop""#,
            &["sg-864nop"],
        ),
        ("sig", r#"{job="api"} |= "sig=deadbeef99""#, &["deadbeef99"]),
        (
            "authorization",
            r#"{job="api"} |= "authorization=az-975qrs""#,
            &["az-975qrs"],
        ),
        (
            "proxy-authorization",
            r#"{job="api"} |= "Proxy-Authorization: paz-531tuv""#,
            &["paz-531tuv"],
        ),
        // A quoted value is one value, spaces included: in a backtick
        // literal, and escaped inside a double-quoted one.
        (
            "quoted value, backtick",
            r#"{job="api"} |= `password="winter holiday"`"#,
            &["winter", "holiday"],
        ),
        (
            "quoted value, escaped",
            r#"{job="api"} |= "secret=\"summer breeze\"""#,
            &["summer", "breeze"],
        ),
        (
            "quoted value, single quotes",
            r#"{job="api"} |= `token='autumn leaves'`"#,
            &["autumn", "leaves"],
        ),
        // Outside every literal: a comment, to the end of its line.
        (
            "outside: key=value",
            "{job=\"api\"} # pwd=out-hunter2\n",
            &["out-hunter2"],
        ),
        (
            "outside: Bearer",
            "{job=\"api\"} # Bearer out-bearer-tok\n",
            &["out-bearer-tok"],
        ),
        (
            "outside: Digest through the line",
            "{job=\"api\"} # Digest username=\"alice2\", response=\"abcdef12\"\n",
            &["alice2", "abcdef12"],
        ),
        (
            "outside: email",
            "{job=\"api\"} # carol@example.org\n",
            &["carol@"],
        ),
        // A literal compared against a credential-named label.
        (
            "named label",
            r#"{job="api", password="hunter2"}"#,
            &["hunter2"],
        ),
        // Authorization schemes.
        (
            "Basic",
            r#"{job="api"} |= "Authorization: Basic dXNlcjpzZWNyZXQ=""#,
            &["dXNlcjpzZWNyZXQ"],
        ),
        (
            "Bearer",
            r#"{job="api"} |= "Bearer abc.def-ghi_jkl""#,
            &["abc.def-ghi_jkl"],
        ),
        (
            "Digest, escaped quotes",
            r#"{job="api"} |= "Authorization: Digest username=\"alice\", realm=\"api\", response=\"6629fae49393a053\"""#,
            &["alice", "6629fae49393a053"],
        ),
        (
            "Digest, backtick",
            r#"{job="api"} |= `Digest username="bob", response="deadbeefcafe"`"#,
            &["bob", "deadbeefcafe"],
        ),
        (
            "Negotiate",
            r#"{job="api"} |= "Negotiate YIIGhgYGKwYB""#,
            &["YIIGhgYGKwYB"],
        ),
        (
            "NTLM",
            r#"{job="api"} |= "NTLM TlRMTVNTUAAB""#,
            &["TlRMTVNTUAAB"],
        ),
        (
            "AWS4-HMAC-SHA256",
            r#"{job="api"} |= "AWS4-HMAC-SHA256 akid4example0830""#,
            &["akid4example0830"],
        ),
        (
            "SCRAM",
            r#"{job="api"} |= "SCRAM-SHA-256 c=biws,r=rOprNGfwEbeRWgbNEkqO""#,
            &["rOprNGfwEbeRWgbNEkqO"],
        ),
        // Token shapes.
        (
            "JWT",
            r#"{job="api"} |= "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.c2lnbmF0dXJl""#,
            &["eyJhbGciOiJIUzI1NiJ9", "c2lnbmF0dXJl"],
        ),
        (
            "AKIA",
            r#"{job="api"} |= "AKIAIOSFODNN7EXAMPLE""#,
            &["IOSFODNN7EXAMPLE"],
        ),
        (
            "ASIA",
            r#"{job="api"} |= "ASIAIOSFODNN7EXAMPLE""#,
            &["IOSFODNN7EXAMPLE"],
        ),
        (
            "GitHub ghp_",
            r#"{job="api"} |= "ghp_abcdefghijklmnopqrstuvwxyz0123456789""#,
            &["abcdefghijklmnopqrstuvwxyz0123456789"],
        ),
        (
            "GitHub github_pat_",
            r#"{job="api"} |= "github_pat_11ABCDEFG0123456789_abcdefghij""#,
            &["11ABCDEFG0123456789_abcdefghij"],
        ),
        (
            "Slack",
            r#"{job="api"} |= "xoxb-1234567890-abcdefghijkl""#,
            &["1234567890-abcdefghijkl"],
        ),
        (
            "Google",
            r#"{job="api"} |= "AIzaSyA1234567890abcdefghijklmnopqrstuv""#,
            &["SyA1234567890abcdefghijklmnopqrstuv"],
        ),
        (
            "PEM",
            r#"{job="api"} |= "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA\n-----END RSA PRIVATE KEY-----""#,
            &["MIIEowIBAAKCAQEA"],
        ),
        // Personal data.
        (
            "email",
            r#"{job="api"} |= "alice.smith@example.com""#,
            &["alice.smith"],
        ),
        (
            "card",
            r#"{job="api"} |= "4111 1111 1111 1111""#,
            &["4111 1111", "1111 1111"],
        ),
        (
            "URL user:password",
            r#"{job="api"} |= "https://bob:s3cretpw@example.com/x""#,
            &["s3cretpw", "bob:"],
        ),
    ];

    /// Issue #956, the owner's decision of 2026-12-07: the logged query is
    /// masked by the documented rule set, inside literals and outside.
    #[tokio::test]
    async fn the_masking_rules_mask_each_secret_and_keep_plain_text() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        // Every row is run and every failure listed, so removing one rule
        // names each row that only that rule masks.
        let mut failed: Vec<String> = Vec::new();
        for (rule, query, secrets) in MASKING_ROWS {
            let query = format!(r#"{query} |= "connection reset""#);
            let uri = format!(
                "/api/logs/v1/query_range?query={}&start=0&end=60000000000",
                enc(&query)
            );
            let before = captured.slow_lines().len();
            send(&app, get(&uri)).await;
            let lines = captured.slow_lines();
            assert_eq!(lines.len(), before + 1, "{rule}: {lines:?}");
            let line = &lines[before];
            let logged = fields(line).get("query").cloned().unwrap_or_default();
            for secret in *secrets {
                if line.contains(secret) {
                    failed.push(format!("{rule}: {secret} in {logged}"));
                }
            }
            if !logged.contains("<redacted>") {
                failed.push(format!("{rule}: nothing masked in {logged}"));
            }
            if !logged.ends_with(r#"|= "connection reset""#) {
                failed.push(format!("{rule}: the plain literal is lost: {logged}"));
            }
        }
        assert!(
            failed.is_empty(),
            "{} failures:\n{}",
            failed.len(),
            failed.join("\n")
        );
    }

    /// T8 of query plan 4: what stands beside a label that can name a person
    /// is no part of the log, whatever it holds.
    #[tokio::test]
    async fn a_value_beside_a_label_of_personal_data_is_not_logged() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        for (query, logged) in [
            (
                r#"x{"tag:owner"="Ana Lima"}"#,
                r#"x{"tag:owner"="<redacted>"}"#,
            ),
            (
                r#"x{"tag:owner"="Ana Lima", region="x"}"#,
                r#"x{"tag:owner"="<redacted>", region="x"}"#,
            ),
            (
                r#"x{'tag:owner' != 'Ana'}"#,
                r#"x{'tag:owner' != "<redacted>"}"#,
            ),
            (
                r#"x{`tag:owner`=~ `Ana.*`}"#,
                r#"x{`tag:owner`=~ "<redacted>"}"#,
            ),
            (
                r#"x{"tag:owner" !~"Ana"}"#,
                r#"x{"tag:owner" !~"<redacted>"}"#,
            ),
            (
                r#"x{sub_account_name="Ana", "focus:ResourceName"="Ana"}"#,
                r#"x{sub_account_name="<redacted>", "focus:ResourceName"="<redacted>"}"#,
            ),
            (
                r#"x{"tag_state:owner"="value", owner="Ana", region="a"}"#,
                r#"x{"tag_state:owner"="value", owner="Ana", region="a"}"#,
            ),
            (
                r#"sum by ("tag:owner", "tag:team") (x)"#,
                r#"sum by ("tag:owner", "tag:team") (x)"#,
            ),
        ] {
            send(&app, get(&format!("/api/v1/query?query={}", enc(query)))).await;
            let lines = captured.slow_lines();
            let line = lines.last().expect("a line");
            assert_eq!(fields(line).get("query").map(String::as_str), Some(logged));
        }
    }

    /// T8b of query plan 4: of a request's address the log has the path.
    #[tokio::test]
    async fn a_request_is_logged_by_its_path() {
        let (captured, _guard) = capture_at("debug");
        let app = router(None);
        for path in ["/api/v1/query", "/admin/api/v1/status"] {
            let before = captured.0.lock().unwrap().len();
            send(&app, get(&format!("{path}?query=ana%40example.com"))).await;
            let logged = captured.0.lock().unwrap()[before..].to_vec();
            let logged = String::from_utf8(logged).expect("the log is text");
            assert!(logged.contains(&format!("path={path}")), "{logged}");
            assert!(logged.contains("method=GET"), "{logged}");
            assert!(!logged.contains("ana"), "{logged}");
            assert!(!logged.contains("query="), "{logged}");
        }
    }

    /// Issue #956 review r4: an explain-only request is not served, so it
    /// is neither logged nor counted, at a threshold of 0 too.
    #[tokio::test]
    async fn an_explain_only_request_is_not_logged() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        for path in [
            "/api/v1/query?query=up",
            "/api/v1/query_range?query=up&start=0&end=60&step=15",
        ] {
            let req = Request::get(path)
                .header("X-Pulsus-Explain", "only")
                .body(Body::empty())
                .unwrap();
            send(&app, req).await;
        }
        assert_eq!(captured.slow_lines(), Vec::<String>::new());
        send(&app, get("/api/v1/query?query=up")).await;
        assert_eq!(
            captured.slow_lines().len(),
            1,
            "the same route logs without the header"
        );
    }

    /// Issue #956 review: a long query is cut to a fixed length, ends with
    /// an ellipsis, and the line gives its length.
    #[tokio::test]
    async fn a_long_query_is_cut_and_its_length_given() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        // Every quote and backslash doubles when escaped, so the field on
        // the line, not the text, is what is held to the bound.
        for query in [
            format!("up{{a=\"{}\"}}", "x".repeat(5_000)),
            "\"\\".repeat(2_000),
        ] {
            let uri = format!("/api/v1/query?query={}", enc(&query));
            send(&app, get(&uri)).await;
            let lines = captured.slow_lines();
            let line = lines.last().expect("a line");
            let field = raw_field(line, "query");
            assert!(field.starts_with('"'), "{field}");
            assert!(field.ends_with("…\""), "{}", &field[field.len() - 20..]);
            assert!(field.len() <= MAX_QUERY_BYTES, "{}", field.len());
            let f = fields(line);
            assert_eq!(f.get("query_bytes"), Some(&query.len().to_string()));
            assert!(query.starts_with(f.get("query").unwrap().trim_end_matches('…')));
        }
    }

    /// One field of a line as written, quotes and escapes included.
    fn raw_field<'a>(line: &'a str, key: &str) -> &'a str {
        let start = line
            .find(&format!(" {key}="))
            .unwrap_or_else(|| panic!("no {key} in {line}"))
            + key.len()
            + 2;
        let rest = &line[start..];
        if let Some(body) = rest.strip_prefix('"') {
            let bytes = body.as_bytes();
            let mut i = 0;
            while i < bytes.len() && bytes[i] != b'"' {
                if bytes[i] == b'\\' {
                    i += 1;
                }
                i += 1;
            }
            &rest[..i + 2]
        } else {
            rest.split(' ').next().unwrap_or("")
        }
    }

    /// Issue #956 review: a tenant that fails validation is logged as `-`.
    #[tokio::test]
    async fn an_invalid_tenant_is_logged_as_a_dash() {
        let (captured, _guard) = capture();
        let app = router(Some(Duration::ZERO));
        let req = Request::get("/api/v1/query?query=up")
            .header("X-Scope-OrgID", "bad tenant!")
            .body(Body::empty())
            .unwrap();
        send(&app, req).await;
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1);
        assert!(!lines[0].contains("bad tenant"), "{}", lines[0]);
        assert_eq!(
            fields(&lines[0]).get("tenant").map(String::as_str),
            Some("-")
        );
    }

    /// Issue #956 review: time spent waiting for a slow client is
    /// `client_ms`, not `encode_ms`, and is the cause when it is the
    /// largest part.
    #[tokio::test]
    async fn a_slow_client_is_client_time_not_encode_time() {
        let (captured, _guard) = capture();
        let config = Config::default();
        let app = apply(
            Router::new().route(
                "/api/v1/query",
                axum::routing::get(|| async {
                    let chunks = [&b"a"[..], &b"b"[..], &b"c"[..]].map(|c| {
                        Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(c))
                    });
                    Body::from_stream(futures::stream::iter(chunks))
                }),
            ),
            Some(Duration::ZERO),
        )
        .with_state(test_state(&config));
        let res = app.oneshot(get("/api/v1/query?query=up")).await.unwrap();
        let mut body = res.into_body().into_data_stream();
        use futures::StreamExt;
        while body.next().await.is_some() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        drop(body);
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let logged = fields(&lines[0]);
        let ms = |name: &str| -> u64 {
            logged
                .get(name)
                .unwrap_or_else(|| panic!("{name}: {logged:?}"))
                .parse()
                .unwrap()
        };
        assert!(ms("client_ms") >= 250, "{logged:?}");
        assert!(ms("encode_ms") < 100, "{logged:?}");
        assert_eq!(
            logged.get("cause").map(String::as_str),
            Some("client"),
            "{logged:?}"
        );
    }

    /// Issue #956 review r2: a successful empty answer logs zero series
    /// and points, not `-`.
    #[tokio::test]
    async fn an_empty_answer_logs_zero_series_and_points() {
        let (captured, _guard) = capture();
        let config = Config::default();
        let app = apply(
            Router::new().route(
                "/api/v1/query_range",
                axum::routing::get(|| async {
                    crate::prom_api::encode::query_response_annotated(
                        pulsus_read::QueryResult::Matrix(Vec::new()),
                        None,
                        0,
                        "up",
                        pulsus_promql::Annotations::default(),
                        crate::prom_api::encode::ResponseShape {
                            ordered: false,
                            limit: None,
                            stats_requested: false,
                        },
                    )
                }),
            ),
            Some(Duration::ZERO),
        )
        .with_state(test_state(&config));
        send(&app, get("/api/v1/query_range?query=up")).await;
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let f = fields(&lines[0]);
        assert_eq!(f.get("series").map(String::as_str), Some("0"), "{f:?}");
        assert_eq!(f.get("points").map(String::as_str), Some("0"), "{f:?}");
    }

    /// Issue #956 review r2: compressing the answer is server work, so it
    /// is `encode_ms`; a client that reads at once waits for nothing.
    #[tokio::test]
    async fn compression_is_encode_time_not_client_time() {
        let (captured, _guard) = capture();
        let config = Config::default();
        let app = crate::app::outer_layers(
            apply(
                Router::new().route(
                    "/api/v1/query_range",
                    axum::routing::get(|| async {
                        // 8 MiB of text in 64 KiB chunks, varied enough
                        // that compressing it takes measurable time.
                        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
                        let chunks: Vec<Result<axum::body::Bytes, std::convert::Infallible>> = (0
                            ..128)
                            .map(|_| {
                                let chunk: Vec<u8> = (0..65_536)
                                    .map(|_| {
                                        seed = seed
                                            .wrapping_mul(6_364_136_223_846_793_005)
                                            .wrapping_add(1);
                                        b'a' + ((seed >> 33) % 26) as u8
                                    })
                                    .collect();
                                Ok(axum::body::Bytes::from(chunk))
                            })
                            .collect();
                        Body::from_stream(futures::stream::iter(chunks))
                    }),
                ),
                Some(Duration::ZERO),
            ),
            &config,
            None,
        )
        .expect("the layers build")
        .with_state(test_state(&config));
        let req = Request::get("/api/v1/query_range?query=up")
            .header("Accept-Encoding", "gzip")
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(
            res.headers().get("content-encoding").map(|v| v.as_bytes()),
            Some(&b"gzip"[..])
        );
        to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let lines = captured.slow_lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let logged = fields(&lines[0]);
        let ms = |name: &str| -> u64 {
            logged
                .get(name)
                .unwrap_or_else(|| panic!("{name}: {logged:?}"))
                .parse()
                .unwrap()
        };
        assert!(ms("encode_ms") >= 10, "compression is encoding: {logged:?}");
        assert!(ms("client_ms") < ms("encode_ms"), "{logged:?}");
        assert_ne!(
            logged.get("cause").map(String::as_str),
            Some("client"),
            "{logged:?}"
        );
    }

    /// The cause is the largest part; the unmeasured rest is `other`.
    #[test]
    fn the_cause_is_the_largest_part() {
        let ms = Duration::from_millis;
        let base = Parts {
            total: ms(1000),
            ..Parts::default()
        };
        let cases = [
            (
                Parts {
                    clickhouse: ms(600),
                    ..base
                },
                "clickhouse",
            ),
            (
                Parts {
                    eval: ms(600),
                    ..base
                },
                "eval",
            ),
            (
                Parts {
                    encode: ms(600),
                    ..base
                },
                "encode",
            ),
            (
                Parts {
                    client: ms(600),
                    ..base
                },
                "client",
            ),
            (
                Parts {
                    eval_slot: ms(600),
                    ..base
                },
                "eval_slot",
            ),
            (
                Parts {
                    memory_slot: ms(600),
                    ..base
                },
                "memory_slot",
            ),
            (
                Parts {
                    peers: ms(600),
                    ..base
                },
                "peers",
            ),
            (
                Parts {
                    clickhouse: ms(200),
                    encode: ms(300),
                    ..base
                },
                "other",
            ),
        ];
        for (parts, want) in cases {
            assert_eq!(cause(&parts), want, "{parts:?}");
        }
    }
}

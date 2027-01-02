//! Issue #914 (U9): an explain-only engine sends nothing to any server —
//! not the engine's, and not the label cache's — on the three common
//! paths: a concrete-name selector the cache cannot list (its fallback
//! read), a selector with no metric name (statement R), and a pushed range
//! aggregation. Each stub counts every request on arrival, so a send of any
//! kind, tagged or not, moves its count.

use std::sync::Arc;

use pulsus_model::Tenant;

use super::exec::{MetricQueryParams, MetricsEngine};
use super::labels::LabelCache;
use super::pass_failure_tests::{cache_config, stub_client};
use super::read_cache_stub_tests::metrics_config;
use super::stub_server::{Mode, StubServer};

const NOW_MS: i64 = 1_765_000_000_000;

async fn engine(server: &StubServer, cache_server: &StubServer) -> MetricsEngine {
    MetricsEngine::new(
        stub_client(&[server]).await,
        Arc::new(LabelCache::new(
            stub_client(&[cache_server]).await,
            cache_config(),
        )),
        metrics_config(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn an_explain_only_engine_sends_nothing_to_either_server() {
    let server = StubServer::start(Mode::Code(60));
    let cache_server = StubServer::start(Mode::Code(60));

    // The count sees a request no statement path records: a ping.
    let probe = stub_client(&[&server]).await;
    let before = server.arrived();
    probe.ping().await.expect("the stub answers a ping");
    assert_eq!(server.arrived(), before + 1, "a ping arrives");
    assert_eq!(
        server.requests(),
        Vec::<String>::new(),
        "a ping is not recorded"
    );

    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let instant = MetricQueryParams {
        start_ms: NOW_MS,
        end_ms: NOW_MS,
        step_ms: 0,
        peer_view: None,
    };
    let range = MetricQueryParams {
        start_ms: NOW_MS - 1_800_000,
        end_ms: NOW_MS,
        step_ms: 60_000,
        peer_view: None,
    };
    let only = engine(&server, &cache_server).await.explain_only();
    let (a0, b0) = (server.arrived(), cache_server.arrived());
    // Each call lists its own statements only, on one engine reused.
    let mut earlier: Vec<String> = Vec::new();
    for (query, params) in [
        (r#"m{job="x"}"#, instant.clone()),
        (r#"{job="x"}"#, instant.clone()),
        ("sum(rate(m[5m]))", range),
    ] {
        let expr = pulsus_promql::parse(query).expect("parses");
        let answer = only
            .query_explain_only(&tenant, &expr, &params, None, false)
            .await
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
        assert!(
            !answer.statements.is_empty(),
            "{query}: lists its first statement"
        );
        for st in &answer.statements {
            assert!(
                !earlier.contains(&st.sql),
                "{query}: lists an earlier call's statement: {}",
                st.sql
            );
        }
        earlier.extend(answer.statements.iter().map(|st| st.sql.clone()));
    }
    assert_eq!(server.arrived(), a0, "nothing reached the engine's server");
    assert_eq!(
        cache_server.arrived(),
        b0,
        "nothing reached the label cache's server"
    );

    // Control: the ordinary entry point on the same engine, not explain-only.
    let plain = engine(&server, &cache_server).await;
    let a1 = server.arrived();
    let _ = plain
        .query(
            &tenant,
            &pulsus_promql::parse(r#"m{job="x"}"#).expect("parses"),
            &instant,
        )
        .await;
    assert!(server.arrived() > a1, "the ordinary run sends");
}

/// The discovery filters of `query`'s selectors, as the server builds them.
fn filters(query: &str) -> Vec<super::matcher::DiscoveryFilter> {
    let expr = pulsus_promql::parse(query).expect("parses");
    pulsus_promql::exemplar_selectors(&expr)
        .expect("selectors")
        .into_iter()
        .map(
            |(metric_name, name_matchers, matchers)| super::matcher::DiscoveryFilter {
                metric_name,
                name_matchers,
                matchers,
            },
        )
        .collect()
}

/// **A9 (issue #914 part 2)**: each discovery call on an explain-only
/// engine sends nothing, and its record lists what it would send first,
/// whether those rows decide what it sends next, and the probe's note.
#[tokio::test(flavor = "multi_thread")]
async fn discovery_on_an_explain_only_engine_sends_nothing() {
    use super::matcher::DataWindow;
    use crate::ReadError;
    use pulsus_clickhouse::ChError;
    let server = StubServer::start(Mode::Code(60));
    let cache_server = StubServer::start(Mode::Code(60));
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let window = DataWindow {
        start_ms: NOW_MS - 3_600_000,
        end_ms: NOW_MS,
    };
    let only = engine(&server, &cache_server).await.explain_only();
    let (a0, b0) = (server.arrived(), cache_server.arrived());
    let tenants0 = only.resolver.tenants_in_use();
    let job_x = filters(r#"m{job="x"}"#);
    let job_y = filters(r#"m{job="y"}"#);
    let by_name = filters(r#"{__name__=~"m|n"}"#);
    let matchers = filters("m");
    let two_direct: Vec<_> = job_x.iter().chain(&job_y).cloned().collect();
    let direct_and_probe: Vec<_> = job_x.iter().chain(&by_name).cloned().collect();
    // (call, statements listed, lead, the probe's note)
    let mut results: Vec<(&str, Result<(), ReadError>, crate::logql::WithheldRun)> = Vec::new();
    macro_rules! call {
        ($what:expr, $fut:expr) => {{
            let outcome = $fut.await.map(|_| ());
            let run = only.take_explain_only();
            assert!(
                only.take_explain_only().statements.is_empty(),
                "{}: a second take is empty",
                $what
            );
            assert_eq!(
                only.resolver.tenants_in_use(),
                tenants0,
                "{}: no tenant registered",
                $what
            );
            results.push(($what, outcome, run));
        }};
    }
    call!("label_names", only.label_names(&tenant, &[], window));
    call!(
        "label_values job",
        only.label_values(&tenant, "job", &[], window)
    );
    call!(
        "label_values __name__",
        only.label_values(&tenant, "__name__", &[], window)
    );
    call!("series m{job=x}", only.series(&tenant, &job_x, window));
    call!("series by name", only.series(&tenant, &by_name, window));
    call!("metadata", only.metadata(&tenant, None, None, None));
    call!("exemplars", only.exemplars(&tenant, &matchers, window));
    call!(
        "series two direct",
        only.series(&tenant, &two_direct, window)
    );
    call!(
        "series direct and probe",
        only.series(&tenant, &direct_and_probe, window)
    );
    let want: [(usize, bool, bool); 9] = [
        (1, false, false),
        (1, false, false),
        (1, false, false),
        (1, false, false),
        (1, true, true),
        (1, false, false),
        (1, true, false),
        (2, false, false),
        (2, true, true),
    ];
    for ((what, result, run), (count, lead, note)) in results.iter().zip(want) {
        assert!(
            matches!(result, Err(ReadError::Clickhouse(ChError::NotSent))),
            "{what}: {result:?}"
        );
        assert_eq!(run.statements.len(), count, "{what}: {:?}", run.statements);
        assert_eq!(run.lead, lead, "{what}");
        if note {
            assert_eq!(run.notes.len(), 1, "{what}: {:?}", run.notes);
            assert_eq!(
                run.notes[0].1, "label cache cannot list: ColdCache",
                "{what}"
            );
            assert!(
                run.statements.iter().any(|s| s.sql == run.notes[0].0),
                "{what}: the note's statement is listed"
            );
            assert!(
                run.notes[0].0.starts_with("SELECT DISTINCT metric_name\n"),
                "{what}: the note is the name probe's: {}",
                run.notes[0].0
            );
        } else {
            assert!(run.notes.is_empty(), "{what}: {:?}", run.notes);
        }
    }
    assert_eq!(server.arrived(), a0, "nothing reached the engine's server");
    assert_eq!(
        cache_server.arrived(),
        b0,
        "nothing reached the label cache's server"
    );

    // Control: the same call on an engine that sends, counted from after
    // the engine is built (building it checks the connection).
    let plain = engine(&server, &cache_server).await;
    let a1 = server.arrived();
    let _ = plain.metadata(&tenant, None, None, None).await;
    assert!(server.arrived() > a1, "the ordinary run sends");
}

/// The filters of a request's `match[]` parameters.
fn match_filters(selectors: &[&str]) -> Vec<super::matcher::DiscoveryFilter> {
    selectors.iter().flat_map(|text| filters(text)).collect()
}

/// The conditions each statement of a run puts on the metric name and the
/// labels, in the order written. A statement that names a metric writes them
/// twice, on the labels it reads and on the series it reads them for; one
/// that names none asks the label index, once.
fn conditions_asked(run: &crate::logql::WithheldRun) -> Vec<String> {
    let asked = |part: &str| {
        let conditions: Vec<&str> = part
            .lines()
            .filter_map(|line| {
                let on_the_series = line.trim().strip_prefix("AND ").filter(|condition| {
                    condition.starts_with("metric_name ")
                        || condition.starts_with("JSONExtractString(")
                });
                on_the_series.or_else(|| {
                    let (_, indexed) = line.split_once("FROM metric_label_index WHERE ")?;
                    indexed.strip_prefix("org_id = '' AND ")
                })
            })
            .collect();
        conditions.join(" AND ")
    };
    run.statements
        .iter()
        .map(|statement| {
            let (labels, series) = statement
                .sql
                .split_once("AND fingerprint IN (")
                .expect("the labels are read for the series found");
            let found = asked(series);
            let names_a_metric = found.starts_with("metric_name ");
            let on_the_labels = if names_a_metric { found.as_str() } else { "" };
            assert_eq!(asked(labels), on_the_labels, "{}", statement.sql);
            found
        })
        .collect()
}

/// Metric names asked for under the same label matchers are one statement.
/// Its label conditions are those of the first of them, as written there.
#[tokio::test(flavor = "multi_thread")]
async fn names_under_the_same_matchers_are_one_statement() {
    use super::matcher::DataWindow;
    let server = StubServer::start(Mode::Code(60));
    let cache_server = StubServer::start(Mode::Code(60));
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let window = DataWindow {
        start_ms: NOW_MS - 3_600_000,
        end_ms: NOW_MS,
    };
    let only = engine(&server, &cache_server).await.explain_only();
    const JOB: &str = "JSONExtractString(labels, 'job') = 'x'";
    const ZONE: &str = "JSONExtractString(labels, 'zone') = 'y'";
    /// The `match[]` values, and the conditions of each statement.
    type Case = (&'static [&'static str], &'static [&'static [&'static str]]);
    let cases: [Case; 7] = [
        (
            &[r#"a{zone="y",job="x"}"#, r#"b{job="x",zone="y",job="x"}"#],
            &[&["metric_name IN ('a', 'b')", ZONE, JOB]],
        ),
        (
            &["b", "a", "c", "a"],
            &[&["metric_name IN ('a', 'b', 'c')"]],
        ),
        (&["a", "a"], &[&["metric_name = 'a'"]]),
        (
            &[r#"a{job="x"}"#, "b", r#"c{job="x"}"#, "d"],
            &[
                &["metric_name IN ('a', 'c')", JOB],
                &["metric_name IN ('b', 'd')"],
            ],
        ),
        (
            &["a", r#"a{job="x"}"#],
            &[&["metric_name = 'a'"], &["metric_name = 'a'", JOB]],
        ),
        (
            &["a", r#"{job="x"}"#, "b"],
            &[
                &["metric_name IN ('a', 'b')"],
                &["key = 'job' AND value = 'x'"],
            ],
        ),
        (
            &["a", r#"{__name__="b",__name__!="c"}"#, "d"],
            &[
                &["metric_name IN ('a', 'd')"],
                &["metric_name = 'b'", "metric_name != 'c'"],
            ],
        ),
    ];
    for (selectors, want) in cases {
        let want: Vec<String> = want.iter().map(|asked| asked.join(" AND ")).collect();
        let _ = only
            .series(&tenant, &match_filters(selectors), window)
            .await;
        let run = only.take_explain_only();
        assert_eq!(conditions_asked(&run), want, "/series {selectors:?}");
    }
    let asked = match_filters(&["a", "b", "c"]);
    let want = ["metric_name IN ('a', 'b', 'c')"];
    let _ = only.label_names(&tenant, &asked, window).await;
    let run = only.take_explain_only();
    assert_eq!(conditions_asked(&run), want, "/labels");
    let _ = only.label_values(&tenant, "job", &asked, window).await;
    let run = only.take_explain_only();
    assert_eq!(conditions_asked(&run), want, "the values of job");
}

// -- issue #980 part 2: a selector the label cache cannot list -------------

mod split_lookup {
    use std::sync::Arc;

    use pulsus_model::{Fingerprint, LabelSet, Tenant};

    use super::super::exec::{MetricQueryParams, MetricsConfig, MetricsEngine};
    use super::super::labels::{Access, LabelCache, LabelledResolution};
    use super::super::matcher::{DataWindow, LabelMatcher, MatchOp};
    use super::super::pass_failure_tests::{cache_config, stub_client};
    use super::super::promql_label_index::{LabelIndex, count_probe};
    use super::super::promql_recent::{Outcome, RecentRoute};
    use super::super::read_cache_stub_tests::metrics_config;
    use super::super::rollup::{Level, LevelSlot, Levels};
    use super::super::series::{Note, SeriesPlans};
    use super::super::stub_server::{Mode, Reply, StubServer, statement_of};
    use super::NOW_MS;
    use pulsus_recent::promql::{PromqlStore, StoreConfig};

    const HOUR: i64 = 3_600_000;
    /// The first fixture fingerprint; each is `FP + i`, so its literal
    /// `'900000i'` names it alone in a statement.
    pub(super) const FP: u128 = 9_000_001;

    pub(super) fn tenant(org: Option<&'static str>) -> Tenant {
        let header = org.map(http::HeaderValue::from_static);
        Tenant::from_header(header.as_ref(), false).expect("a tenant")
    }

    fn range(start_ms: i64, end_ms: i64) -> MetricQueryParams {
        MetricQueryParams {
            start_ms,
            end_ms,
            step_ms: 60_000,
            peer_view: None,
        }
    }

    /// `[NOW_MS − 30 h, NOW_MS]` at 60 s: it starts before every cache's covered edge.
    fn thirty_hours() -> MetricQueryParams {
        range(NOW_MS - 30 * HOUR, NOW_MS)
    }

    pub(super) fn leb(out: &mut Vec<u8>, mut left: usize) {
        loop {
            let byte = (left & 0x7f) as u8;
            left >>= 7;
            if left == 0 {
                out.push(byte);
                return;
            }
            out.push(byte | 0x80);
        }
    }

    pub(super) fn string(out: &mut Vec<u8>, text: &str) {
        leb(out, text.len());
        out.extend_from_slice(text.as_bytes());
    }

    fn label_text(pairs: &[(&str, &str)]) -> String {
        let (set, _) =
            LabelSet::from_normalized(pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        set.to_canonical_json()
    }

    /// Statement 1's answer: `(fingerprint, labels)` rows of metric `m`.
    fn series_rows(rows: &[(u128, String)]) -> Reply {
        let mut out = Vec::new();
        for (fp, labels) in rows {
            out.extend_from_slice(&fp.to_le_bytes());
            string(&mut out, "m");
            string(&mut out, labels);
        }
        Reply::Rows(
            vec![
                ("fingerprint", "UInt128"),
                ("metric_name", "String"),
                ("labels", "String"),
            ],
            out,
        )
    }

    /// So many `series` `{job="x", i="<k>"}` from `FP`.
    fn n_series(series: usize) -> Vec<(u128, String)> {
        (0..series)
            .map(|series| {
                (
                    FP + series as u128,
                    label_text(&[("job", "x"), ("i", &format!("s{series}"))]),
                )
            })
            .collect()
    }

    pub(super) fn paired_header() -> Vec<(&'static str, &'static str)> {
        let hist_type: &'static str = Box::leak(
            format!("Array({})", super::super::render::routed::HIST_TUPLE).into_boxed_str(),
        );
        vec![
            ("arm", "UInt8"),
            ("fingerprint", "UInt128"),
            ("t", "Int64"),
            ("v", "Float64"),
            ("h", hist_type),
        ]
    }

    /// A `count`/`group` run statement's answer: one `(gid, gi_start,
    /// gi_end, agg)` row a run.
    fn count_runs(rows: &[(u32, u32, u32, u32)]) -> Reply {
        let mut out = Vec::new();
        for (gid, lo, hi, agg) in rows {
            for word in [gid, lo, hi, agg] {
                out.extend_from_slice(&word.to_le_bytes());
            }
        }
        Reply::Rows(
            vec![
                ("gid", "UInt32"),
                ("gi_start", "UInt32"),
                ("gi_end", "UInt32"),
                ("agg", "UInt32"),
            ],
            out,
        )
    }

    /// The cache-hit read's answer: one float sample per `(fp, t, v)`.
    pub(super) fn paired_rows(rows: &[(u128, i64, f64)]) -> Reply {
        let mut out = Vec::new();
        for (fp, at_ms, value) in rows {
            out.push(3);
            out.extend_from_slice(&fp.to_le_bytes());
            out.extend_from_slice(&at_ms.to_le_bytes());
            out.extend_from_slice(&value.to_le_bytes());
            leb(&mut out, 0);
        }
        Reply::Rows(paired_header(), out)
    }

    /// A label cache over `cache_server`, warm with `held` series of `m{job="x"}` when
    /// given: last pass at `NOW_MS`, covered edge at `NOW_MS − 24 h`.
    async fn cache(
        cache_server: &StubServer,
        held: Option<usize>,
        tenant: &Tenant,
    ) -> Arc<LabelCache> {
        let residents = held.map(|count| {
            (0..count)
                .map(|k| vec![("job", "x".to_string()), ("i", format!("h{k}"))])
                .collect()
        });
        cache_at(cache_server, residents, tenant, NOW_MS, cache_config()).await
    }

    /// A label cache over `cache_server` with `config`, warm with one series of `m`
    /// per label list in `residents` when given (fingerprint `FP + 50,000 +
    /// k`, registered an hour before `sweep`): last pass at `sweep`,
    /// covered edge at `sweep − 24 h`.
    async fn cache_at(
        cache_server: &StubServer,
        residents: Option<Vec<Vec<(&'static str, String)>>>,
        tenant: &Tenant,
        sweep: i64,
        config: super::super::labels::LabelCacheConfig,
    ) -> Arc<LabelCache> {
        let cache = Arc::new(LabelCache::new(stub_client(&[cache_server]).await, config));
        if let Some(residents) = residents {
            let mut index = LabelIndex::default();
            for (series, labels) in residents.into_iter().enumerate() {
                index.apply(
                    Fingerprint::from_raw(FP + 50_000 + series as u128),
                    "m",
                    sweep - HOUR,
                    0,
                    || {
                        LabelSet::from_normalized(
                            labels.iter().map(|(k, v)| (k.to_string(), v.clone())),
                        )
                        .0
                    },
                );
            }
            index.sweep_time_ms = sweep;
            index.covered_from_ms = sweep - 24 * HOUR;
            index.generation = 1;
            *cache.tenant_cache(tenant).write_index() = index;
        }
        cache
    }

    pub(super) async fn engine_over(
        server: &StubServer,
        cache: Arc<LabelCache>,
        cfg: MetricsConfig,
    ) -> MetricsEngine {
        MetricsEngine::new(stub_client(&[server]).await, cache, cfg)
    }

    /// The requests that arrived at `server` since `from`, `SELECT 1` aside.
    pub(super) fn since(server: &StubServer, from: usize) -> Vec<String> {
        server.requests()[from..].to_vec()
    }

    fn lit(resident: usize) -> String {
        format!("'{}'", FP + resident as u128)
    }

    /// Runs `query`; only what it sends is read.
    async fn run(engine: &MetricsEngine, tenant: &Tenant, query: &str, params: &MetricQueryParams) {
        let expr = pulsus_promql::parse(query).expect("parses");
        let _ = engine.query(tenant, &expr, params).await;
    }

    /// **E1**: a cold cache sends statement 1, then the cache-hit read of
    /// the two series it lists.
    #[tokio::test(flavor = "multi_thread")]
    async fn e1_a_cold_selector_sends_its_lookup_then_the_listed_read() {
        let rows = n_series(2);
        let server = StubServer::start(Mode::Script(vec![
            series_rows(&rows),
            Reply::Empty(paired_header()),
        ]));
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let engine = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await;
        let from = server.answered();
        let _ = run(&engine, &tenant, r#"m{job="x"}"#, &thirty_hours()).await;
        let sent = since(&server, from);
        assert_eq!(sent.len(), 2, "{sent:#?}");
        let window = DataWindow {
            start_ms: NOW_MS - 30 * HOUR - 300_000,
            end_ms: NOW_MS,
        };
        let s1 = super::super::render::series::split_lookup_query(
            &tenant,
            "metric_series",
            "metric_labels",
            "m",
            window,
            &[eq("job", "x")],
            256,
        );
        assert_eq!(sent[0], s1, "the first is statement 1");
        assert!(
            sent[1].contains(&lit(0)) && sent[1].contains(&lit(1)),
            "{}",
            sent[1]
        );
        assert!(
            !sent[1].contains("metric_series") && !sent[1].contains("metric_labels"),
            "{}",
            sent[1]
        );
        assert_eq!(cache_server.answered(), 0);
    }

    fn eq(key: &str, value: &str) -> LabelMatcher {
        LabelMatcher {
            key: key.to_string(),
            op: MatchOp::Eq,
            value: value.to_string(),
        }
    }

    /// **E2**: more than 256 rows spend statement 1 and send today's
    /// statement; 256 rows are listed.
    #[tokio::test(flavor = "multi_thread")]
    async fn e2_statement_one_over_its_cap_sends_todays_statement() {
        for (series, today) in [(257usize, true), (256, false)] {
            let rows = n_series(series);
            let server = StubServer::start(Mode::Script(vec![
                series_rows(&rows),
                Reply::Empty(paired_header()),
            ]));
            let cache_server = StubServer::start(Mode::Code(60));
            let tenant = tenant(None);
            let engine = engine_over(
                &server,
                cache(&cache_server, None, &tenant).await,
                metrics_config(),
            )
            .await;
            let from = server.answered();
            let _ = run(&engine, &tenant, r#"m{job="x"}"#, &thirty_hours()).await;
            let sent = since(&server, from);
            assert_eq!(sent.len(), 2, "{series}: {sent:#?}");
            assert_eq!(
                sent[1].contains("metric_series"),
                today,
                "{series}: {}",
                sent[1]
            );
            if !today {
                assert!(
                    (0..series).all(|k| sent[1].contains(&lit(k))),
                    "{series}: every literal"
                );
            }
        }
    }

    /// **E3**: with the cache holding more than 128 series for the selector
    /// statement 1 is not sent; with 128 it is. The count stops at 129.
    #[tokio::test(flavor = "multi_thread")]
    async fn e3_a_selector_the_cache_holds_widely_keeps_todays_statement() {
        for (held, requests) in [(129usize, 1usize), (128, 2)] {
            let server = StubServer::start(Mode::Script(vec![
                series_rows(&n_series(2)),
                Reply::Empty(paired_header()),
            ]));
            let cache_server = StubServer::start(Mode::Code(60));
            let tenant = tenant(None);
            let engine = engine_over(
                &server,
                cache(&cache_server, Some(held), &tenant).await,
                metrics_config(),
            )
            .await;
            let from = server.answered();
            let _ = run(&engine, &tenant, r#"m{job="x"}"#, &thirty_hours()).await;
            let sent = since(&server, from);
            assert_eq!(sent.len(), requests, "{held} held: {sent:#?}");
            if requests == 1 {
                assert!(sent[0].contains("metric_series"), "{}", sent[0]);
            }
        }
        // The count over 10,000 held series that all match stops at 129.
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let label_cache = cache(&cache_server, Some(10_000), &tenant).await;
        count_probe::VISITED.with(|v| v.set(0));
        let got = label_cache.resident_count_upto(
            Access::Serve,
            &tenant,
            "m",
            &[eq("job", "x")],
            DataWindow {
                start_ms: NOW_MS - 30 * HOUR,
                end_ms: NOW_MS,
            },
            128,
        );
        assert_eq!(got, Some(129));
        assert_eq!(
            count_probe::VISITED.with(|v| v.get()),
            129,
            "candidates visited"
        );
    }

    /// **E3b**: the count is taken only for a window ending within the
    /// tolerance of the last pass.
    #[tokio::test(flavor = "multi_thread")]
    async fn e3b_the_count_needs_a_window_reaching_the_last_pass() {
        for (end, requests) in [(NOW_MS - 120_000, 1usize), (NOW_MS - 24 * HOUR, 2)] {
            let server = StubServer::start(Mode::Script(vec![
                series_rows(&n_series(2)),
                Reply::Empty(paired_header()),
            ]));
            let cache_server = StubServer::start(Mode::Code(60));
            let tenant = tenant(None);
            let engine = engine_over(
                &server,
                cache(&cache_server, Some(129), &tenant).await,
                metrics_config(),
            )
            .await;
            let from = server.answered();
            let _ = run(
                &engine,
                &tenant,
                r#"m{job="x"}"#,
                &range(end - 30 * HOUR, end),
            )
            .await;
            let sent = since(&server, from);
            assert_eq!(sent.len(), requests, "ending {}: {sent:#?}", NOW_MS - end);
        }
    }

    fn range_agg_header() -> Reply {
        Reply::Empty(vec![
            ("gid", "Array(Tuple(String, String))"),
            ("gi", "UInt32"),
            ("agg", "Nullable(Float64)"),
        ])
    }

    /// The notes of `explain`'s `series_resolution` stages.
    fn resolution_notes(explain: &crate::logql::PlanExplain) -> Vec<String> {
        explain
            .stages
            .iter()
            .filter(|s| s.name == "series_resolution")
            .map(|s| s.note.clone().unwrap_or_default())
            .collect()
    }

    /// **E4, E4b**: a raw side of a pushed join aggregate keeps today's one
    /// statement, and its stage says why; a range aggregate's series are
    /// looked up first (step P8a).
    #[tokio::test(flavor = "multi_thread")]
    async fn e4_a_raw_side_of_a_pushed_aggregate_keeps_its_statement() {
        for (query, statements, sides) in [
            (r#"sum by (i) (rate(m{job="x"}[5m]))"#, 2, 0usize),
            (r#"sum(rate(m{job="x"}[5m]) / rate(m{job="y"}[5m]))"#, 3, 0),
        ] {
            let server = StubServer::start(Mode::Script(vec![range_agg_header()]));
            let cache_server = StubServer::start(Mode::Code(60));
            let tenant = tenant(None);
            let engine = engine_over(
                &server,
                cache(&cache_server, None, &tenant).await,
                metrics_config(),
            )
            .await;
            let from = server.answered();
            let expr = pulsus_promql::parse(query).expect("parses");
            let got = engine
                .query_explained(&tenant, &expr, &thirty_hours())
                .await;
            let sent = since(&server, from);
            assert_eq!(sent.len(), statements, "{query}: {sent:#?}");
            let (_, _, explain) = got.unwrap_or_else(|err| panic!("{query}: {err:?}"));
            let notes = resolution_notes(&explain);
            assert_eq!(
                notes
                    .iter()
                    .filter(|n| n.contains("lookup inside: pushed raw aggregate"))
                    .count(),
                sides,
                "{query}: {notes:#?}"
            );
        }
    }

    /// **E5**: an explain-only engine lists statement 1 alone and stops.
    #[tokio::test(flavor = "multi_thread")]
    async fn e5_explain_only_lists_statement_one_and_stops() {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let only = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await
        .explain_only();
        let (a0, b0) = (server.arrived(), cache_server.arrived());
        let expr = pulsus_promql::parse(r#"m{job="x"}"#).expect("parses");
        let answer = only
            .query_explain_only(&tenant, &expr, &thirty_hours(), None, false)
            .await
            .expect("lists");
        assert_eq!(answer.statements.len(), 1, "{:#?}", answer.statements);
        assert!(
            answer.statements[0].sql.ends_with("\nLIMIT 257"),
            "{}",
            answer.statements[0].sql
        );
        assert!(
            answer
                .explain
                .undetermined
                .iter()
                .any(|u| u == super::super::exec::STOPPED_ENTRY),
            "{:?}",
            answer.explain.undetermined
        );
        assert_eq!(
            (server.arrived(), cache_server.arrived()),
            (a0, b0),
            "nothing arrived"
        );
    }

    /// **E6**: tenant `t2` in statement 1's three reads and in the read.
    #[tokio::test(flavor = "multi_thread")]
    async fn e6_the_tenant_is_in_every_read() {
        let server = StubServer::start(Mode::Script(vec![
            series_rows(&n_series(2)),
            Reply::Empty(paired_header()),
        ]));
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(Some("t2"));
        let engine = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await;
        let from = server.answered();
        let _ = run(&engine, &tenant, r#"m{job="x"}"#, &thirty_hours()).await;
        let sent = since(&server, from);
        assert_eq!(sent.len(), 2, "{sent:#?}");
        assert_eq!(sent[0].matches("org_id = 't2'").count(), 3, "{}", sent[0]);
        assert!(!sent[0].contains("org_id = ''"), "{}", sent[0]);
        // The read's float and histogram branches each name the tenant.
        let branches: Vec<&str> = sent[1].split("UNION ALL").collect();
        assert_eq!(branches.len(), 2, "{}", sent[1]);
        for (branch, (table, scope)) in branches.iter().zip([
            ("FROM metric_samples\n", "WHERE org_id = 't2' AND"),
            (
                "FROM metric_hist_samples AS hs",
                "WHERE hs.org_id = 't2' AND",
            ),
        ]) {
            assert!(branch.contains(table), "{table}: {branch}");
            assert!(
                branch.contains(scope) && !branch.contains("org_id = ''"),
                "{table}: {branch}"
            );
        }
    }

    /// **E7**: `count(m)` over a split selector pushes over the split's
    /// list (issue #989 step P4a): the statement is sent beside the table of
    /// the listed IDs, and its one run is charged 1.
    #[tokio::test(flavor = "multi_thread")]
    async fn e7_count_pushes_over_the_splits_list() {
        let rows = n_series(3);
        let server = StubServer::start(Mode::Script(vec![
            series_rows(&rows),
            count_runs(&[(0, 0, 0, 3)]),
        ]));
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let mut cfg = metrics_config();
        cfg.max_samples = 1;
        let engine = engine_over(&server, cache(&cache_server, None, &tenant).await, cfg).await;
        let from = server.answered();
        let expr = pulsus_promql::parse(r#"count(m{job="x"})"#).expect("parses");
        let got = engine
            .query(
                &tenant,
                &expr,
                &MetricQueryParams {
                    start_ms: NOW_MS,
                    end_ms: NOW_MS,
                    step_ms: 0,
                    peer_view: None,
                },
            )
            .await;
        let sent = since(&server, from);
        assert_eq!(sent.len(), 2, "{sent:#?}");
        assert!(
            sent[1].contains("name=\"ids_lhs\""),
            "the listed series' table: {}",
            sent[1]
        );
        assert!(
            sent[1].contains(LAST_TEXT) && sent[1].contains("FROM ids_lhs"),
            "the grouped statement: {}",
            sent[1]
        );
        match got {
            Ok((crate::QueryResult::Vector(vector), _)) => {
                assert_eq!(vector.len(), 1, "{vector:?}");
                assert_eq!(vector[0].value, 3.0);
            }
            other => panic!("{other:?}"),
        }
    }

    /// **E8**: errors keep today's order. `m` is listed by the cache and
    /// its read passes the sample cap; `n`'s matcher needs ClickHouse's
    /// regex engine, so the cache cannot list it and its lookup fails. The
    /// refusal of the first selector's read is the answer, as before the
    /// lookup.
    #[tokio::test(flavor = "multi_thread")]
    async fn e8_a_failed_lookup_keeps_the_error_order() {
        let server = StubServer::start(Mode::Route {
            prefix: "SELECT fingerprint, any(name)",
            reply: Reply::Code(60),
            otherwise: paired_rows(&[
                (FP + 50_000, NOW_MS - 60_000, 1.0),
                (FP + 50_000, NOW_MS, 2.0),
            ]),
        });
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let mut cfg = metrics_config();
        cfg.max_samples = 1;
        let engine = engine_over(&server, cache(&cache_server, Some(1), &tenant).await, cfg).await;
        let expr =
            pulsus_promql::parse(r#"m{job="x"} or n{job=~`[\p{Alphabetic}]`}"#).expect("parses");
        let got = engine
            .query(&tenant, &expr, &range(NOW_MS - HOUR, NOW_MS))
            .await;
        assert!(
            matches!(
                got,
                Err(crate::ReadError::QueryTooBroad(
                    crate::logql::TooBroadReason::MetricSamples { .. }
                ))
            ),
            "{got:?}: {:#?}",
            server.requests()
        );
    }

    // -- issue #980 part 3: a request ending in the future -----------------

    /// N, the time each part 3 case reads once: the engine's clock.
    fn now() -> i64 {
        super::super::refresh::now_unix_ms()
    }

    /// The cache's tolerance for `cache_config()`: 3 × TTL.
    fn tolerance() -> i64 {
        let config = cache_config();
        config.ttl.as_millis() as i64 * i64::from(config.staleness_multiplier)
    }

    /// `[N − 30 min, N + tolerance + 1 h]` at 60 s: it ends in the future,
    /// past the tolerance.
    fn future(now: i64) -> MetricQueryParams {
        range(now - 30 * 60_000, now + tolerance() + HOUR)
    }

    /// So many (`series`) residents `m{job="x", i="h<k>"}`.
    fn held(series: usize) -> Option<Vec<Vec<(&'static str, String)>>> {
        Some(
            (0..series)
                .map(|k| vec![("job", "x".to_string()), ("i", format!("h{k}"))])
                .collect(),
        )
    }

    /// So many (`series`) residents `m{i="<k>"}`.
    fn numbered(series: usize) -> Option<Vec<Vec<(&'static str, String)>>> {
        Some((0..series).map(|k| vec![("i", k.to_string())]).collect())
    }

    /// Resident `resident`'s fingerprint literal.
    fn held_lit(resident: usize) -> String {
        format!("'{}'", FP + 50_000 + resident as u128)
    }

    /// `query` over `params` on an explain-only engine over a cache that `make`
    /// builds: the statements it lists and its explain.
    async fn listed(
        residents: Option<Vec<Vec<(&'static str, String)>>>,
        sweep: i64,
        config: super::super::labels::LabelCacheConfig,
        query: &str,
        params: &MetricQueryParams,
    ) -> (Vec<String>, crate::logql::PlanExplain) {
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let cache = cache_at(&cache_server, residents, &tenant, sweep, config).await;
        listed_from(cache, query, params).await
    }

    /// [`listed`] over `cache`, for no tenant.
    async fn listed_from(
        cache: Arc<LabelCache>,
        query: &str,
        params: &MetricQueryParams,
    ) -> (Vec<String>, crate::logql::PlanExplain) {
        let server = StubServer::start(Mode::Code(60));
        let only = engine_over(&server, cache, metrics_config())
            .await
            .explain_only();
        let from = server.requests().len();
        let expr = pulsus_promql::parse(query).expect("parses");
        let answer = only
            .query_explain_only(&tenant(None), &expr, params, None, false)
            .await
            .expect("lists");
        assert_eq!(since(&server, from), Vec::<String>::new());
        (
            answer.statements.into_iter().map(|s| s.sql).collect(),
            answer.explain,
        )
    }

    fn is_lookup(sql: &str) -> bool {
        sql.ends_with("\nLIMIT 257")
    }

    /// **P3-E1**: three residents, an end in the future: no statement 1, one
    /// listed read naming the three, and the stage says "end after now".
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_e1_a_future_end_is_listed_by_the_cache() {
        let now = now();
        let (sent, explain) =
            listed(held(3), now, cache_config(), r#"m{job="x"}"#, &future(now)).await;
        assert!(
            !sent.iter().any(|s| is_lookup(s)),
            "no statement 1: {sent:#?}"
        );
        assert_eq!(sent.len(), 1, "{sent:#?}");
        assert!(
            (0..3).all(|k| sent[0].contains(&held_lit(k))),
            "{}",
            sent[0]
        );
        assert!(!sent[0].contains("metric_series"), "{}", sent[0]);
        let stages: Vec<String> = explain
            .stages
            .iter()
            .filter(|s| s.name == "series_resolution")
            .map(|s| format!("{} {}", s.sql, s.note.clone().unwrap_or_default()))
            .collect();
        assert!(
            stages
                .iter()
                .any(|s| s.contains("3 matching series (end after now)")),
            "{stages:#?}"
        );
    }

    /// **P3-E2**: 129 residents are listed too: one listed read with the
    /// 129, no statement 1 and no nested lookup.
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_e2_129_residents_are_listed() {
        let now = now();
        let (sent, _) = listed(
            held(129),
            now,
            cache_config(),
            r#"m{job="x"}"#,
            &future(now),
        )
        .await;
        assert_eq!(sent.len(), 1, "{sent:#?}");
        assert!(
            !is_lookup(&sent[0]) && !sent[0].contains("metric_series"),
            "{}",
            sent[0]
        );
        assert!(
            (0..129).all(|k| sent[0].contains(&held_lit(k))),
            "every resident"
        );
    }

    /// **P3-E3**: 257 residents keep today's nested read: one statement
    /// that looks the series up inside it, the same text for any number
    /// of residents over 256.
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_e3_257_residents_keep_the_nested_read() {
        let now = now();
        let params = future(now);
        let (sent, _) = listed(held(257), now, cache_config(), r#"m{job="x"}"#, &params).await;
        assert_eq!(sent.len(), 1, "{sent:#?}");
        assert!(
            sent[0].contains("metric_series") && !is_lookup(&sent[0]),
            "{}",
            sent[0]
        );
        assert!(!sent[0].contains(&held_lit(0)), "no listed ID: {}", sent[0]);
        let (wider, _) = listed(held(300), now, cache_config(), r#"m{job="x"}"#, &params).await;
        assert_eq!(
            sent, wider,
            "the nested read does not depend on the residents"
        );
    }

    /// **T-P8a-9**: past now, a range node's series are the label cache's as
    /// of now, whatever their number, and no list with its labels is made of
    /// them; past the 10,000 candidates that recheck walks, or the cache's
    /// own cap, they are looked up first.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p8a_9_a_range_node_past_now_is_listed_whatever_its_size() {
        let now = now();
        let cap = |cache_max_series| super::super::labels::LabelCacheConfig {
            cache_max_series,
            ..cache_config()
        };
        let (all, none, untested) = (r#"job="x""#, r#"job="y""#, r#"job=~"\\p{L}""#);
        for (residents, config, matcher, from_cache) in [
            (257, cap(20_000), all, true),
            (REASK_AT_MOST, cap(20_000), all, true),
            (REASK_AT_MOST + 1, cap(20_000), all, false),
            (257, cap(257), all, true),
            (257, cap(256), all, false),
            // Within both limits, but it lists nothing.
            (25, cap(20_000), none, false),
            (25, cap(20_000), r#"job!="x""#, false),
            (25, cap(20_000), untested, false),
        ] {
            let query = &format!("sum by (i) (rate(m{{{matcher}}}[5m]))");
            let (sent, explain) = listed(held(residents), now, config, query, &future(now)).await;
            let stages: Vec<(&str, Option<&str>)> = explain
                .stages
                .iter()
                .filter(|stage| stage.name == "series_resolution")
                .map(|stage| (stage.sql.as_str(), stage.note.as_deref()))
                .collect();
            assert_eq!(sent.len(), 1, "{residents} {matcher}: {sent:#?}");
            if from_cache {
                assert!(sent[0].contains("FROM ids_lhs"), "{}", sent[0]);
                assert!(rows_sent(&explain.stages, residents), "{explain:#?}");
                assert!(!sent[0].contains("metric_series"), "{}", sent[0]);
                let stage = format!("label cache: {residents} matching series (end after now)");
                assert_eq!(stages, [(stage.as_str(), None)]);
            } else {
                // An explain-only run stops at the lookup.
                assert!(sent[0].contains(" AS key FROM ("), "{}", sent[0]);
                assert_eq!(stages.len(), 1, "{stages:#?}");
                assert_eq!(stages[0].0, sent[0]);
            }
        }
    }

    /// **T-988-1**: a selector matched on its name whose window ends after now
    /// is read as one that ends now is: one statement naming the label
    /// cache's series that match, no lookup.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_988_1_a_name_regex_past_now_is_read_as_of_now() {
        let now = now();
        let stage = "label cache: 3 matching series across 1 metric names \
                     (name-less selector fan-out, cap 1000)";
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let cache = cache_at(&cache_server, held(3), &tenant, now, cache_config()).await;
        // A series of `up`, which only its name tells from those of `m`.
        cache.tenant_cache(&tenant).write_index().apply(
            Fingerprint::from_raw(FP + 50_003),
            "up",
            now - HOUR,
            0,
            || LabelSet::from_normalized([("job".to_string(), "x".to_string())]).0,
        );
        for (query, pushed) in [
            (r#"{__name__=~"m",job="x"}"#, false),
            (r#"{__name__!="up",job="x"}"#, false),
            (r#"sum by (i) (rate({__name__=~"m"}[5m]))"#, true),
        ] {
            for params in [range(now - 30 * 60_000, now), future(now)] {
                let (sent, explain) = listed_from(Arc::clone(&cache), query, &params).await;
                assert_eq!(sent.len(), 1, "{query}: {sent:#?}");
                assert!(!sent[0].contains("metric_series"), "{}", sent[0]);
                // The samples are read to the request's own end.
                let read_to = format!("unix_milli <= {}", params.end_ms);
                assert!(sent[0].contains(&read_to), "{read_to}: {}", sent[0]);
                if pushed {
                    assert!(sent[0].contains("FROM ids_lhs"), "{}", sent[0]);
                    assert!(rows_sent(&explain.stages, 3), "{explain:#?}");
                } else {
                    let named: Vec<usize> = (0..4)
                        .filter(|&resident| sent[0].contains(&held_lit(resident)))
                        .collect();
                    assert_eq!(named, [0, 1, 2], "{query}: {}", sent[0]);
                }
                let resolved: Vec<&str> = explain
                    .stages
                    .iter()
                    .filter(|stage| stage.name == "series_resolution")
                    .map(|stage| stage.sql.as_str())
                    .collect();
                assert_eq!(resolved, [stage], "{query}");
            }
        }
        // Nothing matches: nothing to send.
        let none = r#"{__name__=~"none",job="x"}"#;
        let (sent, _) = listed_from(cache, none, &future(now)).await;
        assert_eq!(sent, Vec::<String>::new());
    }

    /// `query` over `params`, served over `cache` by a server that answers each
    /// lookup in turn with so many series (`found`) of `m` and any read with
    /// nothing: what was sent, and the explain or the refusal.
    async fn looked_up(
        cache: Arc<LabelCache>,
        config: MetricsConfig,
        query: &str,
        params: &MetricQueryParams,
        found: &[usize],
    ) -> (Vec<String>, Result<crate::logql::PlanExplain, String>) {
        let mut replies: Vec<Reply> = found
            .iter()
            .map(|series| series_rows(&n_series(*series)))
            .collect();
        replies.extend((0..2).map(|_| Reply::Empty(paired_header())));
        let server = StubServer::start(Mode::Script(replies));
        let engine = engine_over(&server, cache, config).await;
        let from = server.requests().len();
        let expr = pulsus_promql::parse(query).expect("parses");
        let answer = engine.query_explained(&tenant(None), &expr, params).await;
        let answer = answer.map(|(_, _, explain)| explain);
        (since(&server, from), answer.map_err(|e| e.to_string()))
    }

    /// The notes of the stages that say where the series came from.
    fn found_by(explain: &crate::logql::PlanExplain) -> Vec<String> {
        explain
            .stages
            .iter()
            .filter(|stage| stage.name == "series_resolution")
            .map(|stage| stage.note.clone().unwrap_or_default())
            .collect()
    }

    /// What the label cache has counted: its hits, and its misses by reason.
    fn counted(cache: &LabelCache) -> [(&'static str, u64); 6] {
        let counted = cache.metrics();
        [
            ("hits", counted.hits_total),
            ("cold", counted.miss_cold_total),
            ("out_of_window", counted.miss_out_of_window_total),
            ("stale", counted.miss_stale_total),
            ("over", counted.miss_over_cardinality_total),
            ("regex", counted.miss_regex_unsupported_total),
        ]
    }

    /// `(name, count)` pairs as [`counted`] gives them, the others 0.
    fn only(moved: &[(&'static str, u64)]) -> [(&'static str, u64); 6] {
        ["hits", "cold", "out_of_window", "stale", "over", "regex"].map(|name| {
            let count = moved.iter().find(|(of, _)| *of == name);
            (name, count.map_or(0, |(_, count)| *count))
        })
    }

    /// Whether `sql` is the lookup of a selector with no fixed name.
    fn is_name_lookup(sql: &str) -> bool {
        sql.starts_with("SELECT fingerprint, any(name)") && sql.contains("\nLIMIT 50001")
    }

    /// **T-988-2**: a label cache last read too long ago answers a selector
    /// matched on its name whose window ended while the cache was fresh; the
    /// preview of one whose window ends at or after now lists its lookup and
    /// stops there. A preview counts nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_988_2_a_stale_cache_answers_only_what_it_knew() {
        let now = now();
        let read_at = now - tolerance() - HOUR;
        let tenant = tenant(None);
        let query = r#"{__name__=~"m",job="x"}"#;
        let cache_server = StubServer::start(Mode::Code(60));
        for (end, known) in [
            (read_at, true),
            (now, false),
            (now + tolerance() + HOUR, false),
        ] {
            let cache = cache_at(&cache_server, held(3), &tenant, read_at, cache_config()).await;
            let params = range(read_at - HOUR, end);
            let (listed, explain) = listed_from(Arc::clone(&cache), query, &params).await;
            assert_eq!(listed.len(), 1, "{listed:#?}");
            assert_eq!(is_name_lookup(&listed[0]), !known, "{}", listed[0]);
            assert_eq!(listed[0].contains(&held_lit(0)), known, "{}", listed[0]);
            if !known {
                assert_eq!(found_by(&explain), [""]);
                assert_eq!(
                    explain.undetermined,
                    ["statements after these depend on their rows"]
                );
            }
            assert_eq!(counted(&cache), only(&[]));
        }
    }

    /// **T-988-5**: the same selector sent, its window ending at or after
    /// now: looked up, the cache's age counted to now.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_988_5_past_a_stale_cache_the_series_are_looked_up() {
        let now = now();
        let read_at = now - tolerance() - HOUR;
        let query = r#"{__name__=~"m",job="x"}"#;
        let cache_server = StubServer::start(Mode::Code(60));
        for end in [now, now + tolerance() + HOUR] {
            let tenant = tenant(None);
            let cache = cache_at(&cache_server, held(3), &tenant, read_at, cache_config()).await;
            let params = range(read_at - HOUR, end);
            let (sent, explain) =
                looked_up(Arc::clone(&cache), metrics_config(), query, &params, &[2]).await;
            assert_eq!(sent.len(), 2, "{sent:#?}");
            assert!(is_name_lookup(&sent[0]), "{}", sent[0]);
            assert!(sent[1].contains(&lit(1)), "{}", sent[1]);
            let notes = found_by(&explain.expect("answers"));
            let [note] = &notes[..] else {
                panic!("{notes:?}")
            };
            let age: i64 = note
                .strip_prefix("StaleCache { age_ms: ")
                .and_then(|rest| rest.strip_suffix(" }; label lookup: 2 series"))
                .and_then(|digits| digits.parse().ok())
                .unwrap_or_else(|| panic!("{note}"));
            let since_read = now - read_at;
            assert!((since_read..since_read + HOUR).contains(&age), "{note}");
            assert_eq!(counted(&cache), only(&[("stale", 1)]));
        }
    }

    /// **T-988-3**: a selector by a name regex that the label cache cannot
    /// answer, for its start or for being cold, is looked up, then its samples
    /// read by ID; past the series cap the lookup is all that is sent.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_988_3_what_the_cache_cannot_answer_is_looked_up() {
        let now = now();
        let query = r#"{__name__=~"m",job="x"}"#;
        let cache_server = StubServer::start(Mode::Code(60));
        for (residents, start, why) in [
            (held(3), now - 26 * HOUR, "OutOfWindow"),
            (None, now - HOUR, "ColdCache"),
        ] {
            let tenant = tenant(None);
            let params = range(start, now);
            let cache = cache_at(&cache_server, residents, &tenant, now, cache_config()).await;
            let config = metrics_config();
            let (sent, explain) =
                looked_up(Arc::clone(&cache), config.clone(), query, &params, &[3]).await;
            assert_eq!(sent.len(), 2, "{sent:#?}");
            let [lookup, read] = &sent[..] else {
                unreachable!()
            };
            assert!(
                lookup.contains(r"(metric_name, '(?-s)^(?:m)$')"),
                "{lookup}"
            );
            // In the ID set and in the labels' read: the name's own range.
            assert_eq!(lookup.matches("metric_name IN ('m')").count(), 2);
            assert!(lookup.contains(&format!("\nLIMIT {}", config.cache_max_series + 1)));
            assert!((0..3).all(|series| read.contains(&lit(series))), "{read}");
            assert!(!read.contains("metric_series"), "{read}");
            let note = found_by(&explain.expect("answers"));
            assert_eq!(note, [format!("{why}; label lookup: 3 series")]);
            // One miss, not a hit.
            let missed = match why {
                "ColdCache" => "cold",
                _ => "out_of_window",
            };
            assert_eq!(counted(&cache), only(&[(missed, 1)]));

            // None found: nothing to read.
            let (sent, explain) =
                looked_up(Arc::clone(&cache), config.clone(), query, &params, &[0]).await;
            assert_eq!(sent.len(), 1, "{sent:#?}");
            let note = found_by(&explain.expect("answers"));
            assert_eq!(note, [format!("{why}; label lookup: 0 series")]);

            // One past the cap: refused before a sample is read.
            let capped = MetricsConfig {
                cache_max_series: 2,
                ..config
            };
            let (sent, answer) = looked_up(cache, capped, query, &params, &[3]).await;
            assert_eq!(sent.len(), 1, "{sent:#?}");
            assert!(sent[0].contains("\nLIMIT 3"), "{}", sent[0]);
            assert_eq!(
                answer.expect_err("refused"),
                "name-less selector cannot be resolved: OverCardinality { matched: 3, cap: 2 }"
            );
        }
    }

    /// **T-988-6**: of several selectors the cache cannot answer, each is
    /// looked up and counted, all before any sample; one over the limit
    /// refuses the query. One the cache can answer beside them is still read
    /// from it.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_988_6_several_selectors_are_each_looked_up() {
        let now = now();
        let cache_server = StubServer::start(Mode::Code(60));
        let params = range(now - HOUR, now);
        let two = r#"{__name__=~"m",job="x"} + {__name__=~"m",job="y"}"#;
        let cold =
            || async { cache_at(&cache_server, None, &tenant(None), now, cache_config()).await };

        let cache = cold().await;
        let (sent, explain) =
            looked_up(Arc::clone(&cache), metrics_config(), two, &params, &[3, 3]).await;
        let lookups = sent.iter().take_while(|sql| is_name_lookup(sql)).count();
        assert_eq!((lookups, sent.len()), (2, 3), "{sent:#?}");
        let note = "ColdCache; label lookup: 3 series";
        assert_eq!(found_by(&explain.expect("answers")), [note, note]);
        assert_eq!(counted(&cache), only(&[("cold", 2)]));

        // The preview lists each once, with its stage, and counts neither.
        let cache = cold().await;
        let (listed, explain) = listed_from(Arc::clone(&cache), two, &params).await;
        assert_eq!(listed.len(), 2, "{listed:#?}");
        assert_eq!(found_by(&explain), ["", ""]);
        for job in ["x", "y"] {
            let of_job = |sql: &str| {
                is_name_lookup(sql)
                    && sql.contains(&format!("JSONExtractString(labels, 'job') = '{job}'"))
            };
            assert_eq!(listed.iter().filter(|sql| of_job(sql)).count(), 1);
            let staged = explain.stages.iter().filter(|stage| of_job(&stage.sql));
            assert_eq!(staged.count(), 1, "{explain:#?}");
        }
        assert_eq!(
            explain.undetermined,
            ["statements after these depend on their rows"]
        );
        assert_eq!(counted(&cache), only(&[]));

        // One side within the cache, one before it.
        let mixed = r#"{__name__=~"m",job="x"} + {__name__=~"m",job="x"} offset 2d"#;
        let cache = cache_at(&cache_server, held(3), &tenant(None), now, cache_config()).await;
        let (sent, explain) =
            looked_up(Arc::clone(&cache), metrics_config(), mixed, &params, &[2]).await;
        // The cache's side is told as today, the other by its lookup.
        let explain = explain.expect("answers");
        assert_eq!(
            found_by(&explain),
            ["OutOfWindow; label lookup: 2 series", ""]
        );
        let walked = |stage: &&crate::logql::explain::ExplainStage| {
            stage
                .sql
                .starts_with("label cache: 3 matching series across 1 metric names")
        };
        assert_eq!(explain.stages.iter().filter(walked).count(), 1);
        // The lookup, over its own two days, then one read for both.
        assert_eq!(sent.len(), 2, "{sent:#?}");
        assert!(is_name_lookup(&sent[0]), "{sent:#?}");
        let today = chrono::DateTime::from_timestamp_millis(now).expect("a time");
        let today = today.format("%Y-%m-%d").to_string();
        assert!(!sent[0].contains(&today), "{}", sent[0]);
        assert!(sent[1].contains(&held_lit(0)), "{}", sent[1]);
        assert!(sent[1].contains(&lit(0)), "{}", sent[1]);
        assert_eq!(counted(&cache), only(&[("hits", 1), ("out_of_window", 1)]));
        // 150 cached series of a plain name are listed, and read with the rest.
        let held_now = r#"m{job="x"} + {__name__=~"m",job="x"} offset 2d"#;
        let cache = cache_at(&cache_server, held(150), &tenant(None), now, cache_config()).await;
        let (sent, explain) = looked_up(
            Arc::clone(&cache),
            metrics_config(),
            held_now,
            &params,
            &[2],
        )
        .await;
        explain.expect("answers");
        assert_eq!(sent.len(), 2, "{sent:#?}");
        assert!(is_name_lookup(&sent[0]), "{sent:#?}");
        assert!(sent[1].contains(&held_lit(149)), "{}", sent[1]);
        assert!(sent[1].contains(&lit(1)), "{}", sent[1]);
        assert_eq!(counted(&cache), only(&[("hits", 1), ("out_of_window", 1)]));
        // Where the cache cannot answer for them, they are read by themselves,
        // as before: one lookup, the matched name's.
        let held_many = r#"m{job="x"} + {__name__=~"m",job="x"}"#;
        let older = range(now - 26 * HOUR, now);
        let cache = cache_at(&cache_server, held(150), &tenant(None), now, cache_config()).await;
        let (listed, explain) = listed_from(Arc::clone(&cache), held_many, &older).await;
        assert_eq!(listed.len(), 1, "{listed:#?}");
        assert!(is_name_lookup(&listed[0]), "{}", listed[0]);
        assert_eq!(found_by(&explain), [""]);
        assert_eq!(counted(&cache), only(&[]));
        let (sent, explain) = looked_up(
            Arc::clone(&cache),
            metrics_config(),
            held_many,
            &older,
            &[2],
        )
        .await;
        assert_eq!(sent.len(), 3, "{sent:#?}");
        let lookups = sent.iter().filter(|sql| is_name_lookup(sql)).count();
        assert_eq!((lookups, is_name_lookup(&sent[0])), (1, true), "{sent:#?}");
        let mut notes = found_by(&explain.expect("answers"));
        notes.sort();
        let [looked, inside] = &notes[..] else {
            panic!("{notes:?}")
        };
        assert_eq!(looked, "OutOfWindow; label lookup: 2 series");
        assert_eq!(inside, "OutOfWindow; lookup inside: over 128 held");
        assert_eq!(counted(&cache), only(&[("out_of_window", 2)]));
        // Under an aggregate the database answers, they are looked up.
        let summed = r#"sum(rate(m{job="x"}[5m])) + sum(rate({__name__=~"m",job="x"}[5m]))"#;
        let (listed, _) = listed_from(Arc::clone(&cache), summed, &older).await;
        assert_eq!(listed.len(), 2, "{listed:#?}");
        assert!(
            listed.iter().all(|sql| sql.contains(" AS key FROM (")),
            "{listed:#?}"
        );
        // Before the cache's hours it cannot count them, so they are looked up.
        let both_old = r#"m{job="x"} offset 2d + {__name__=~"m",job="x"} offset 2d"#;
        let cache = cache_at(&cache_server, held(150), &tenant(None), now, cache_config()).await;
        let (sent, explain) = looked_up(
            Arc::clone(&cache),
            metrics_config(),
            both_old,
            &params,
            &[2, 2],
        )
        .await;
        explain.expect("answers");
        let lookups = sent.iter().filter(|sql| is_name_lookup(sql)).count();
        assert_eq!((lookups, sent.len()), (1, 3), "{sent:#?}");
        assert_eq!(counted(&cache), only(&[("out_of_window", 2)]));
        // The plain name over its own 256 is read by itself, as before.
        let beside = r#"m{job="y"} + {__name__=~"m",job="x"}"#;
        let (sent, answer) =
            looked_up(cold().await, metrics_config(), beside, &params, &[257, 257]).await;
        assert_eq!(sent.len(), 4, "{sent:#?}");
        let notes = found_by(&answer.expect("answers"));
        assert!(
            notes.contains(&"ColdCache; label lookup: 257 series".to_string()),
            "{notes:?}"
        );
        // Names spelt out are the range of both reads of the labels.
        let spelt = r#"{__name__=~"m|n",job="x"}"#;
        let (listed, _) = listed_from(cold().await, spelt, &params).await;
        for (text, times) in [
            ("metric_name IN ('m', 'n')", 2),
            ("(metric_name, '(?-s)^(?:m|n)$')", 2),
        ] {
            assert_eq!(listed[0].matches(text).count(), times, "{}", listed[0]);
        }
        // A pattern only the database can refuse is listed, not refused.
        let rejected = r#"{__name__=~"m",job=~"[a--b]"}"#;
        let (listed, _) = listed_from(cold().await, rejected, &params).await;
        assert_eq!(listed.len(), 1, "{listed:#?}");
        // One this process cannot judge is looked up whatever the range.
        let unjudged = r#"{__name__=~"m",job=~"\\p{Greek}"}"#;
        let cache = cache_at(&cache_server, held(3), &tenant(None), now, cache_config()).await;
        let (sent, explain) = looked_up(
            Arc::clone(&cache),
            metrics_config(),
            unjudged,
            &params,
            &[2],
        )
        .await;
        explain.expect("answers");
        assert_eq!(sent.len(), 2, "{sent:#?}");
        assert!(is_name_lookup(&sent[0]), "{}", sent[0]);
        assert_eq!(counted(&cache), only(&[("regex", 1)]));
    }

    /// One side of a pair: what finds its series, and how many they are: none,
    /// within the limit of 2, or over it.
    #[derive(Clone, Copy)]
    struct Side {
        kind: &'static str,
        name: &'static str,
        /// `none` has no series, `few` 2, `many` 3, in the cache and in a lookup.
        job: &'static str,
        offset: &'static str,
    }

    /// Every side: a name fixed, matched or absent; within the cache or two
    /// days before it, which for no name is all the same.
    fn sides() -> Vec<Side> {
        let mut out = Vec::new();
        for (kind, name, offset) in [
            ("plain hit", "m", ""),
            ("plain miss", "m", " offset 2d"),
            ("matched hit", r#"__name__=~"m","#, ""),
            ("matched miss", r#"__name__=~"m","#, " offset 2d"),
            ("no name", "", ""),
        ] {
            let jobs = match kind {
                "no name" => ["none_i", "few_i", "many_i"],
                _ => ["none", "few", "many"],
            };
            out.extend(jobs.map(|job| Side {
                kind,
                name,
                job,
                offset,
            }));
        }
        out
    }

    /// **T-988-7**: every pair of two sides, each with no series, within the limit
    /// on them or over it, read raw and under an aggregate the database answers: what is
    /// sent and counted, how it ends, and what its preview lists.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_988_7_every_pair_of_selectors() {
        let now = now();
        let params = range(now - HOUR, now);
        let residents: Vec<Vec<(&'static str, String)>> = [("few", 2), ("many", 3)]
            .iter()
            .flat_map(|(job, series)| {
                (0..*series).flat_map(move |one| {
                    ["l", "r"].map(|side| {
                        vec![
                            ("job", job.to_string()),
                            ("side", side.to_string()),
                            ("i", format!("s{one}")),
                        ]
                    })
                })
            })
            .collect();
        let capped = super::super::labels::LabelCacheConfig {
            cache_max_series: 2,
            ..cache_config()
        };
        let config = MetricsConfig {
            cache_max_series: 2,
            ..metrics_config()
        };
        // A labelled read's label rows: no sample, the text in the tuple.
        let label_rows = |series: usize| {
            let mut out = Vec::new();
            for (fp, labels) in n_series(series) {
                out.push(2);
                out.extend_from_slice(&fp.to_le_bytes());
                out.extend_from_slice(&[0; 16]);
                leb(&mut out, 1);
                // The tuple's numbers (33 bytes), seven empty arrays, a hint.
                out.extend_from_slice(&[0; 33 + 7 + 1]);
                string(&mut out, &format!("{labels}\nm"));
            }
            Reply::Rows(labelled_header(), out)
        };
        let of = |series| series_rows(&n_series(series));
        let is_lookup = |sql: &str| sql.starts_with("SELECT fingerprint, ");
        let mut table = String::new();
        for (form, open, close) in [("raw", "", ""), ("sum", "sum(rate(", "))")] {
            let grouped = form == "sum";
            let no_name = |series| match grouped {
                true => of(series),
                false => label_rows(series),
            };
            for left in sides() {
                for right in sides() {
                    let text = |side: Side, at: &str| {
                        let Side {
                            name, job, offset, ..
                        } = side;
                        let labels = format!(r#"job="{job}",side="{at}""#);
                        let selector = match name {
                            "m" => format!("m{{{labels}}}"),
                            name => format!("{{{name}{labels}}}"),
                        };
                        let range = if grouped { "[5m]" } else { "" };
                        format!("{open}{selector}{range}{offset}{close}")
                    };
                    let query = format!("{} + {}", text(left, "l"), text(right, "r"));
                    let server = StubServer::start(Mode::Needles {
                        routes: vec![
                            (" AS grid_start", range_agg_header()),
                            ("= 'many_i'", no_name(3)),
                            ("= 'few_i'", no_name(2)),
                            ("= 'none_i'", no_name(0)),
                            // A read with its lookup inside.
                            ("(SELECT toUInt8(2)", Reply::Empty(labelled_header())),
                            ("= 'none'", of(0)),
                            ("= 'many'", of(3)),
                            ("= 'few'", of(2)),
                        ],
                        otherwise: Reply::Empty(paired_header()),
                    });
                    let cache_server = StubServer::start(Mode::Code(60));
                    let cache = cache_at(
                        &cache_server,
                        Some(residents.clone()),
                        &tenant(None),
                        now,
                        capped.clone(),
                    )
                    .await;
                    let expr = pulsus_promql::parse(&query).expect("parses");
                    let ended = |error: crate::ReadError| match error {
                        crate::ReadError::NamelessSelectorUnresolvable { reason } => {
                            reason.split(' ').next().unwrap_or_default().to_string()
                        }
                        other => format!("{other:?}"),
                    };
                    let count = |cache: &LabelCache| {
                        let counted = cache.metrics();
                        [
                            counted.hits_total,
                            counted.miss_out_of_window_total,
                            counted.miss_over_cardinality_total,
                        ]
                    };

                    let only = engine_over(&server, Arc::clone(&cache), config.clone())
                        .await
                        .explain_only();
                    let from = server.requests().len();
                    let preview = only
                        .query_explain_only(&tenant(None), &expr, &params, None, false)
                        .await;
                    assert_eq!(since(&server, from), Vec::<String>::new(), "{query}");
                    assert_eq!(count(&cache), [0; 3], "{query}");
                    let preview = match preview {
                        Ok(preview) => {
                            let listed = preview.statements.iter();
                            let lookups = listed.filter(|one| is_lookup(&one.sql)).count();
                            let after = "statements after these depend on their rows";
                            let more = preview.explain.undetermined.iter().any(|one| one == after);
                            format!(
                                "{lookups}+{}{}",
                                preview.statements.len() - lookups,
                                if more { ", more to come" } else { "" }
                            )
                        }
                        Err(error) => ended(error),
                    };

                    let engine = engine_over(&server, Arc::clone(&cache), config.clone()).await;
                    let from = server.requests().len();
                    let answer = engine.query_explained(&tenant(None), &expr, &params).await;
                    let sent = since(&server, from);
                    let lookups = sent.iter().filter(|sql| is_lookup(sql)).count();
                    // Every lookup is sent before any read.
                    assert!(sent[..lookups].iter().all(|sql| is_lookup(sql)), "{query}");
                    let status = answer.map_or_else(ended, |_| "answers".to_string());
                    let [hits, out_of_window, over] = count(&cache);
                    let limit = |side: Side| match side.job {
                        "none" | "none_i" => "none",
                        "few" | "few_i" => "within",
                        _ => "over",
                    };
                    table.push_str(&format!(
                        "{form}\t{}\t{}\t{}\t{}\t{status}\t{lookups}+{}\t{hits}\t{out_of_window}\t{over}\t{preview}\n",
                        left.kind,
                        limit(left),
                        right.kind,
                        limit(right),
                        sent.len() - lookups,
                    ));
                }
            }
        }
        let recorded = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/golden/promql_compiler/p988_pairs.tsv"
        );
        if let Some(path) = std::env::var_os("PULSUS_WRITE_988") {
            std::fs::write(path, &table).expect("writes");
            return;
        }
        let recorded = std::fs::read_to_string(recorded).expect("the recorded table");
        for (got, want) in table.lines().zip(recorded.lines()) {
            assert_eq!(got, want);
        }
        assert_eq!(table.lines().count(), recorded.lines().count());
    }

    /// **T-P8b-11** (issue #989 step P8b): past now, each side of a pair is
    /// found by itself: one from the label cache, which the explain says, the
    /// other, which it does not list, by a lookup.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p8b_11_each_side_past_now_is_found_by_itself() {
        let now = now();
        let query = r#"sum(rate(m{job="x"}[5m]) / rate(m{job="y"}[5m]))"#;
        let (sent, explain) = listed(held(257), now, cache_config(), query, &future(now)).await;
        let stages: Vec<&str> = explain
            .stages
            .iter()
            .filter(|stage| stage.name == "series_resolution")
            .map(|stage| stage.sql.as_str())
            .collect();
        assert_eq!(sent.len(), 1, "{sent:#?}");
        assert!(sent[0].contains(" AS key FROM ("), "{}", sent[0]);
        let cached = "label cache: 257 matching series (end after now)";
        assert_eq!(stages, [cached, &*sent[0]]);
    }

    /// **T-P8a-10**: a range node's series from the label cache, a whole
    /// metric, a part of one or by a name regex, at and past every number
    /// another selector turns at: one statement that names them all. Past
    /// the cache's cap a metric by name is looked up first, a regex refused.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p8a_10_no_number_of_cached_series_changes_the_form() {
        let now = now();
        let config = super::super::labels::LabelCacheConfig {
            cache_max_series: 10_001,
            ..cache_config()
        };
        let params = range(now - HOUR, now);
        for query in [
            "sum by (i) (rate(m[5m]))",
            r#"sum by (i) (rate(m{i!="none"}[5m]))"#,
            r#"sum by (i) (rate({__name__=~"m"}[5m]))"#,
        ] {
            for residents in [128, 129, 256, 257, 4_000, 4_001, 10_000, 10_001, 10_002] {
                let server = StubServer::start(Mode::Code(60));
                let cache_server = StubServer::start(Mode::Code(60));
                let tenant = tenant(None);
                let cache =
                    cache_at(&cache_server, held(residents), &tenant, now, config.clone()).await;
                let only = engine_over(&server, cache, metrics_config())
                    .await
                    .explain_only();
                let expr = pulsus_promql::parse(query).expect("parses");
                let answer = only
                    .query_explain_only(&tenant, &expr, &params, None, false)
                    .await;
                let tag = format!("{query}, {residents}");
                if residents > 10_001 && query.contains("=~") {
                    assert!(
                        matches!(
                            answer,
                            Err(crate::ReadError::NamelessSelectorUnresolvable { .. })
                        ),
                        "{tag}"
                    );
                    continue;
                }
                let answer = answer.expect("lists");
                let sent = &answer.statements;
                assert_eq!(sent.len(), 1, "{tag}");
                let sql = &sent[0].sql;
                if residents > 10_001 {
                    assert!(sql.contains(" AS key FROM ("), "{tag}: {sql}");
                } else {
                    assert!(sql.contains("FROM ids_lhs"), "{tag}: {sql}");
                    assert!(rows_sent(&answer.explain.stages, residents), "{tag}");
                    assert!(!sql.contains("metric_labels"), "{tag}");
                }
            }
        }
    }

    /// **T-P8a-11**: past now, a range node's series are numbered with no
    /// list of their labels made: what its samples would be read by is the
    /// lookup. A plain read's list stands in place of its miss.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p8a_11_no_label_list_is_held_for_a_node_past_now() {
        let now = now();
        for (query, listed, made) in [("sum(rate(m[5m]))", false, 0), ("m", true, 3)] {
            let server = StubServer::start(Mode::Code(60));
            let cache_server = StubServer::start(Mode::Code(60));
            let tenant = tenant(None);
            let cache = cache_at(&cache_server, held(3), &tenant, now, cache_config()).await;
            let engine = engine_over(&server, cache, metrics_config()).await;
            let expr = pulsus_promql::parse(query).expect("parses");
            let before = server.answered();
            count_probe::LABEL_SETS.with(|sets| sets.set(0));
            let series = engine
                .series_for(&tenant, &expr, &future(now))
                .await
                .expect("stage S");
            assert_eq!(server.answered(), before, "{query}: no statement");
            let sets = count_probe::LABEL_SETS.with(|sets| sets.get());
            assert_eq!(sets, made, "{query}: label sets made");
            let naming = series.naming_for_test(0).expect("a concrete name");
            assert_eq!(
                matches!(naming, LabelledResolution::Series { .. }),
                listed,
                "{query}"
            );
        }
    }

    /// Whether the node's one table holds `series` rows.
    fn rows_sent(stages: &[crate::logql::explain::ExplainStage], series: usize) -> bool {
        let sent = format!(
            "the series are sent beside the statement as an external table: ids_lhs ({series} rows)"
        );
        let mut nodes = stages
            .iter()
            .filter(|stage| stage.name == "pushed_aggregate");
        nodes
            .next()
            .and_then(|stage| stage.note.as_ref())
            .is_some_and(|note| note.ends_with(&sent))
            && nodes.next().is_none()
    }

    /// The candidates the recheck walks (`REASK_MAX_CANDIDATES`).
    const REASK_AT_MOST: usize = 10_000;

    /// **P3-E4**: a cache whose last pass is stale at now too sends
    /// statement 1, as today.
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_e4_a_cache_stale_at_now_sends_statement_one() {
        let now = now();
        let sweep = now - tolerance() - 60_000;
        let (sent, _) = listed(
            held(3),
            sweep,
            cache_config(),
            r#"m{job="x"}"#,
            &future(now),
        )
        .await;
        assert_eq!(sent.len(), 1, "{sent:#?}");
        assert!(is_lookup(&sent[0]), "{}", sent[0]);
    }

    /// The re-ask's own call, as `split_lookups` makes it, with the
    /// candidates it visited.
    fn reask(
        cache: &LabelCache,
        tenant: &Tenant,
        matchers: &[LabelMatcher],
        now: i64,
        max: usize,
    ) -> (Option<Vec<(Fingerprint, LabelSet)>>, u64) {
        count_probe::VISITED.with(|v| v.set(0));
        let got = cache.resident_list_upto(
            Access::Serve,
            tenant,
            "m",
            matchers,
            DataWindow {
                start_ms: now - HOUR,
                end_ms: now,
            },
            10_000,
            max,
        );
        (got, count_probe::VISITED.with(|v| v.get()))
    }

    fn re(key: &str, value: &str) -> LabelMatcher {
        LabelMatcher {
            key: key.to_string(),
            op: MatchOp::Re,
            value: value.to_string(),
        }
    }

    /// **P3-E5**: 10,001 candidates: the re-ask visits at most 10,000 and
    /// declines, and the route is today's statement 1.
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_e5_over_ten_thousand_candidates_declines() {
        let now = now();
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let label_cache = cache_at(
            &cache_server,
            numbered(10_001),
            &tenant,
            now,
            cache_config(),
        )
        .await;
        let (got, visited) = reask(&label_cache, &tenant, &[re("i", "5000")], now, 256);
        assert!(got.is_none(), "{got:?}");
        assert!(visited <= 10_000, "visited {visited}");
        let (sent, _) = listed(
            numbered(10_001),
            now,
            cache_config(),
            r#"m{i=~"5000"}"#,
            &future(now),
        )
        .await;
        assert_eq!(sent.len(), 1, "{sent:#?}");
        assert!(is_lookup(&sent[0]), "{}", sent[0]);
    }

    /// **P3-E8**: exactly 10,000 candidates: all are visited and the one
    /// match is listed, with no statement 1.
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_e8_ten_thousand_candidates_are_walked() {
        let now = now();
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let label_cache = cache_at(
            &cache_server,
            numbered(10_000),
            &tenant,
            now,
            cache_config(),
        )
        .await;
        let (got, visited) = reask(&label_cache, &tenant, &[re("i", "5000")], now, 256);
        assert_eq!(visited, 10_000);
        let got = got.expect("listed");
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].0, Fingerprint::from_raw(FP + 50_000 + 5_000));
        let (sent, _) = listed(
            numbered(10_000),
            now,
            cache_config(),
            r#"m{i=~"5000"}"#,
            &future(now),
        )
        .await;
        assert_eq!(sent.len(), 1, "{sent:#?}");
        assert!(
            !is_lookup(&sent[0]) && sent[0].contains(&held_lit(5_000)),
            "{}",
            sent[0]
        );
    }

    /// **P3-E7**: with `PULSUS_CACHE_MAX_SERIES` 128, 129 matching residents
    /// keep today's nested read.
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_e7_the_configured_cap_bounds_the_list() {
        let now = now();
        let mut config = cache_config();
        config.cache_max_series = 128;
        let (sent, _) = listed(held(129), now, config, r#"m{job="x"}"#, &future(now)).await;
        assert_eq!(sent.len(), 1, "{sent:#?}");
        assert!(
            sent[0].contains("metric_series") && !is_lookup(&sent[0]),
            "{}",
            sent[0]
        );
    }

    /// **P3-E6**: the bounded walk lists 256 matches, and declines 257.
    #[test]
    fn p3_e6_the_walk_lists_256_and_declines_257() {
        let regex = super::super::labels::RegexCache::new(16);
        let mut index = LabelIndex::default();
        let add = |index: &mut LabelIndex, series: usize| {
            index.apply(
                Fingerprint::from_raw(FP + series as u128),
                "m",
                NOW_MS,
                0,
                || {
                    LabelSet::from_normalized([
                        ("job".to_string(), "x".to_string()),
                        ("i".to_string(), series.to_string()),
                    ])
                    .0
                },
            );
        };
        for series_index in 0..256 {
            add(&mut index, series_index);
        }
        let got = index
            .select_bounded("m", &[eq("job", "x")], &regex, 10_000, 256)
            .expect("in process");
        assert_eq!(got.map(|ids| ids.len()), Some(256));
        add(&mut index, 256);
        let got = index
            .select_bounded("m", &[eq("job", "x")], &regex, 10_000, 256)
            .expect("in process");
        assert_eq!(got, None);
    }

    /// **P3-U6**: a never-built cache (generation 0) holding a matching
    /// series in a fresh, covered window declines.
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_u6_a_never_built_cache_declines() {
        let now = now();
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let label_cache = cache_at(&cache_server, held(1), &tenant, now, cache_config()).await;
        let (built, _) = reask(&label_cache, &tenant, &[eq("job", "x")], now, 256);
        assert_eq!(built.map(|v| v.len()), Some(1), "the same cache, built");
        label_cache.tenant_cache(&tenant).write_index().generation = 0;
        let (got, _) = reask(&label_cache, &tenant, &[eq("job", "x")], now, 256);
        assert_eq!(got, None);
    }

    /// **P3-U7**: a window starting before the covered edge declines.
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_u7_a_window_before_the_covered_edge_declines() {
        let now = now();
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let label_cache = cache_at(&cache_server, held(1), &tenant, now, cache_config()).await;
        let got = label_cache.resident_list_upto(
            Access::Serve,
            &tenant,
            "m",
            &[eq("job", "x")],
            DataWindow {
                start_ms: now - 25 * HOUR,
                end_ms: now,
            },
            10_000,
            256,
        );
        assert_eq!(got, None);
        let (fresh, _) = reask(&label_cache, &tenant, &[eq("job", "x")], now, 256);
        assert_eq!(
            fresh.map(|v| v.len()),
            Some(1),
            "the same series inside the edge"
        );
    }

    /// **P3-U8**: a matcher that needs ClickHouse's regex engine declines.
    #[tokio::test(flavor = "multi_thread")]
    async fn p3_u8_a_matcher_needing_clickhouse_declines() {
        let now = now();
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let label_cache = cache_at(&cache_server, held(1), &tenant, now, cache_config()).await;
        let matcher = re("job", r"[\p{Alphabetic}]");
        assert!(
            super::super::re2_authority::first_matcher_requiring_re2_authority(
                std::slice::from_ref(&matcher)
            )
            .is_some(),
            "the matcher needs ClickHouse"
        );
        let (got, _) = reask(&label_cache, &tenant, &[matcher], now, 256);
        assert_eq!(got, None);
        let (plain, _) = reask(&label_cache, &tenant, &[re("job", "x")], now, 256);
        assert_eq!(
            plain.map(|v| v.len()),
            Some(1),
            "a matcher evaluated in process"
        );
    }

    // -- issue #989 step 3.1: stage S --------------------------------------

    /// A resolution as the S3 tests compare it: `-`, `series` and its
    /// fingerprint literals, or `miss` and its reason.
    fn shown(resolution: Option<&LabelledResolution>) -> String {
        match resolution {
            None => "-".to_string(),
            Some(LabelledResolution::Series { pairs, .. }) => {
                let fps: Vec<String> = pairs
                    .iter()
                    .map(|(fp, _)| fp.sql_literal().to_string())
                    .collect();
                format!("series {}", fps.join(","))
            }
            Some(LabelledResolution::SqlFallback { reason, .. }) => format!("miss {reason:?}"),
        }
    }

    /// Each of `series` selectors' (naming, replaced, inside): the naming as
    /// held, the first answer's reason when a list replaced it, and the
    /// inside reason as the explain note gives it.
    fn plans(mut plans: SeriesPlans, series: usize) -> Vec<(String, String, String)> {
        (0..series)
            .map(|id| {
                let naming = shown(plans.naming_for_test(id));
                let replaced = plans
                    .replaced_reason_for_test(id)
                    .map_or("-".to_string(), |r| format!("miss {r:?}"));
                let inside = match plans.take_for_test(id).map(|sel| sel.note().into_inside()) {
                    Some(Some(why)) => why.to_string(),
                    _ => "-".to_string(),
                };
                (naming, replaced, inside)
            })
            .collect()
    }

    /// Stage S of `query` over `params` on `engine`.
    async fn stage_s(
        engine: &MetricsEngine,
        tenant: &Tenant,
        query: &str,
        params: &MetricQueryParams,
    ) -> SeriesPlans {
        let expr = pulsus_promql::parse(query).expect("parses");
        engine
            .series_for(tenant, &expr, params)
            .await
            .unwrap_or_else(|err| panic!("{query}: {err:?}"))
    }

    fn row(naming: &str, replaced: &str, inside: &str) -> (String, String, String) {
        (naming.to_string(), replaced.to_string(), inside.to_string())
    }

    /// S3-1's setups, (a)–(f): each case's stage S of `m{job="x"}`.
    /// (a) the cache lists the selector; (b) a cold selector whose lookup
    /// lists two series; (c) a raw side of a pushed join, which keeps the
    /// lookup inside; (d) a cache holding over 128 series for it; (e) a
    /// stale miss ending after now, asked again at now; (f) a lookup over
    /// its cap, which keeps the miss; (r) a pushed range aggregate, whose
    /// series are looked up and numbered: what its samples would be read by
    /// stays the lookup (step P8a).
    async fn stage_s_cases() -> Vec<(&'static str, SeriesPlans)> {
        let tenant = tenant(None);
        let query = r#"m{job="x"}"#;
        let cache_server = StubServer::start(Mode::Code(60));
        let mut out = Vec::new();
        let server = StubServer::start(Mode::Code(60));
        let engine = engine_over(
            &server,
            cache(&cache_server, Some(3), &tenant).await,
            metrics_config(),
        )
        .await;
        out.push((
            "a",
            stage_s(&engine, &tenant, query, &range(NOW_MS - HOUR, NOW_MS)).await,
        ));
        let server = StubServer::start(Mode::Script(vec![series_rows(&n_series(2))]));
        let engine = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await;
        out.push(("b", stage_s(&engine, &tenant, query, &thirty_hours()).await));
        let found = || series_rows(&n_series(2));
        let server = StubServer::start(Mode::Script(vec![found(), found()]));
        let engine = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await;
        let pushed = r#"sum by (i) (rate(m{job="x"}[5m]) / rate(m{job="y"}[5m]))"#;
        out.push((
            "c",
            stage_s(&engine, &tenant, pushed, &thirty_hours()).await,
        ));
        let engine = engine_over(
            &server,
            cache(&cache_server, Some(129), &tenant).await,
            metrics_config(),
        )
        .await;
        out.push(("d", stage_s(&engine, &tenant, query, &thirty_hours()).await));
        let engine = engine_over(
            &server,
            cache_at(&cache_server, held(3), &tenant, NOW_MS, cache_config()).await,
            metrics_config(),
        )
        .await
        .with_now_ms(NOW_MS);
        out.push(("e", stage_s(&engine, &tenant, query, &future(NOW_MS)).await));
        let server = StubServer::start(Mode::Script(vec![series_rows(&n_series(257))]));
        let engine = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await;
        out.push(("f", stage_s(&engine, &tenant, query, &thirty_hours()).await));
        let server = StubServer::start(Mode::Script(vec![series_rows(&n_series(2))]));
        let engine = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await;
        let ranged = r#"sum by (i) (rate(m{job="x"}[5m]))"#;
        out.push((
            "r",
            stage_s(&engine, &tenant, ranged, &thirty_hours()).await,
        ));
        out
    }

    /// **S3-1 (a)–(f), (r)**: each selector's series plan after stage S, over the
    /// split tests' setups.
    #[tokio::test(flavor = "multi_thread")]
    async fn s3_1_stage_s_plans_each_selector() {
        // `future(NOW_MS)` ends the tolerance and an hour past the pass at `NOW_MS`.
        let stale = format!("miss StaleCache {{ age_ms: {} }}", tolerance() + HOUR);
        let want = |case: &str| match case {
            "a" => row(S3_1_HELD, "-", "-"),
            "b" => row(S3_1_LOOKED_UP, S3_1_COLD, "-"),
            "d" => row(S3_1_WIDE, "-", "over 128 held"),
            "e" => row(S3_1_HELD, &stale, "-"),
            _ => row(S3_1_COLD, "-", "-"),
        };
        // Issue #989 part W: the cache's answer says whether it is the
        // metric's whole cached set; a list put in place of a miss (b: the
        // lookup's rows; e: the retry at now) never does.
        let want_whole = |case: &str| match case {
            "a" => Some(true),
            "b" | "e" => Some(false),
            _ => None,
        };
        let mut failures = Vec::new();
        for (case, series) in stage_s_cases().await {
            let whole = match series.naming_for_test(0) {
                Some(LabelledResolution::Series { whole, .. }) => Some(*whole),
                _ => None,
            };
            if whole != want_whole(case) {
                failures.push(format!(
                    "({case}) whole {whole:?}, want {:?}",
                    want_whole(case)
                ));
            }
            let (got, want) = (plans(series, 1), vec![want(case)]);
            if got != want {
                failures.push(format!("({case}) got {got:#?}\nwant {want:#?}"));
            }
        }
        assert!(failures.is_empty(), "S3-1:\n{}", failures.join("\n"));
    }

    /// A selector's explain note as S3-9 compares it.
    fn shown_note(note: Note<'_>) -> String {
        match note {
            Note::LookupStaged => "staged".to_string(),
            Note::Listed(n) => format!("listed {n}"),
            Note::Fallback { reason, inside } => {
                format!("fallback {reason:?} inside {inside:?}")
            }
        }
    }

    /// Selector 0's note after stage S.
    fn noted(mut series: SeriesPlans) -> String {
        let sel = series.take_for_test(0).expect("a concrete-name selector");
        shown_note(sel.note())
    }

    /// **S3-9**: each selector's explain note, over S3-1's setups;
    /// (g) is in `trailing_end`.
    #[tokio::test(flavor = "multi_thread")]
    async fn s3_9_each_selector_notes_its_series() {
        let want = |case: &str| match case {
            "a" => "listed 3",
            "b" | "e" => "staged",
            "d" => r#"fallback OutOfWindow inside Some("over 128 held")"#,
            _ => "fallback ColdCache inside None",
        };
        let mut failures = Vec::new();
        for (case, series) in stage_s_cases().await {
            let got = noted(series);
            if got != want(case) {
                failures.push(format!("({case}) {got}, want {}", want(case)));
            }
        }
        assert!(failures.is_empty(), "S3-9:\n{}", failures.join("\n"));
    }

    /// S3-1: the three residents of `held(3)`, `FP + 50,000 + k`.
    const S3_1_HELD: &str = "series toUInt128('9050001'),toUInt128('9050002'),toUInt128('9050003')";
    /// S3-1: the two series `e1`'s lookup lists, `FP + k`.
    const S3_1_LOOKED_UP: &str = "series toUInt128('9000001'),toUInt128('9000002')";
    /// S3-1: a cache never built.
    const S3_1_COLD: &str = "miss ColdCache";
    /// S3-1: `thirty_hours()` starts before the cache's covered edge.
    const S3_1_WIDE: &str = "miss OutOfWindow";

    /// A label cache over `cache_server` holding one series per `(metric, k)` of
    /// `residents`, labelled `{i="<k>"}`, fingerprint `FP + 60,000 + k`, each
    /// registered an hour before `NOW_MS`, listing at most `cap` series: last
    /// pass at `NOW_MS`, covered edge at `NOW_MS − 24 h`.
    pub(super) async fn cache_of(
        cache_server: &StubServer,
        residents: &[(&str, usize)],
        cap: u64,
    ) -> Arc<LabelCache> {
        cache_labelled(cache_server, residents, cap, &[]).await
    }

    /// [`cache_of`], each series also carrying the labels `extra`.
    async fn cache_labelled(
        cache_server: &StubServer,
        residents: &[(&str, usize)],
        cap: u64,
        extra: &[(&str, &str)],
    ) -> Arc<LabelCache> {
        let mut config = cache_config();
        config.cache_max_series = cap;
        let cache = Arc::new(LabelCache::new(stub_client(&[cache_server]).await, config));
        *cache.tenant_cache(&tenant(None)).write_index() = labelled_index(residents, extra);
        cache
    }

    /// [`labelled_index_at`], last swept at [`NOW_MS`].
    fn labelled_index(residents: &[(&str, usize)], extra: &[(&str, &str)]) -> LabelIndex {
        labelled_index_at(residents, extra, NOW_MS)
    }

    /// [`cache_labelled`]'s index: each resident `(metric, k)` the series
    /// `FP + 60,000 + k`, labelled `i="k"` and `extra`, registered an hour
    /// before the last sweep, `sweep`.
    fn labelled_index_at(
        residents: &[(&str, usize)],
        extra: &[(&str, &str)],
        sweep: i64,
    ) -> LabelIndex {
        let mut index = LabelIndex::default();
        for &(metric, series) in residents {
            index.apply(
                Fingerprint::from_raw(FP + 60_000 + series as u128),
                metric,
                sweep - HOUR,
                0,
                || {
                    LabelSet::from_normalized(
                        std::iter::once(("i".to_string(), series.to_string()))
                            .chain(extra.iter().map(|(k, v)| (k.to_string(), v.to_string()))),
                    )
                    .0
                },
            );
        }
        index.sweep_time_ms = sweep;
        index.covered_from_ms = sweep - 24 * HOUR;
        index.generation = 1;
        index
    }

    /// **T-P7b-10** (issue #989 step P7b): two matches in error, one at the
    /// steps and one pinned: the pinned one's is the request's error, though
    /// it is written last, for the evaluator answers what an `@` fixes
    /// before the first step.
    #[tokio::test]
    async fn t_p7b_10_a_pinned_matchs_error_comes_first() {
        const QUERY: &str = "sum(rate(m[5m]) / on(job) rate(n[5m])) \
             or sum(rate(n[10m] @ 1764999999) * on(job) rate(m[10m] @ 1764999999))";
        // Its one step.
        const PINNED: &[(u32, &[(u32, f64)])] = &[(0, &[(0, 3.0)])];
        let whole = (NOW_MS - HOUR - 600_000, NOW_MS);
        let first_of = |resident| -> &'static str { resident_lit(resident).leak() };
        let server = StubServer::start(Mode::Needles {
            routes: vec![
                ("WITH 1764999999000 AS grid_start", fold_rows(PINNED)),
                ("AS grid_start", fold_rows(WRONG)),
                (first_of(0), float_rows(0..2, whole)),
                (first_of(2), float_rows(2..4, whole)),
            ],
            otherwise: Reply::Code(241),
        });
        let (err, sent) = wrong_match_at(QUERY, NOW_MS, server).await;
        let crate::ReadError::Promql(pulsus_promql::PromqlError::BadMatching { detail }) = err
        else {
            panic!("want the matching error, got {err:?}")
        };
        let of_m = WRONG_TEXT
            .replace("__name__=\"n\", i=\"3\"", "__name__=\"m\", i=\"1\"")
            .replace("__name__=\"n\", i=\"2\"", "__name__=\"m\", i=\"0\"");
        assert_eq!(detail, of_m);
        assert_eq!(sent.len(), 6, "two nodes and their sides: {sent:#?}");
    }

    /// A line that every pair's statement has, and no other's.
    /// What an aggregate over a plain metric's statement alone holds: until
    /// when a reading stands.
    const LAST_TEXT: &str = " AS cover_end";
    const PAIR_TEXT: &str = "\nSELECT matched[sn] AS k";

    /// Issue #989 step P8b: an aggregate's reply: each number's points;
    /// number 0's are facts.
    fn fold_rows(rows: &[(u32, &[(u32, f64)])]) -> Reply {
        let mut out = Vec::new();
        for (number, points) in rows {
            out.extend_from_slice(&number.to_le_bytes());
            leb(&mut out, points.len());
            for (step, value) in *points {
                out.extend_from_slice(&step.to_le_bytes());
                out.extend_from_slice(&value.to_le_bytes());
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

    /// The float readings of residents `from..to`, one a minute in
    /// `(lo, hi]`, each 1 more than the one before it.
    fn float_rows(residents: std::ops::Range<u128>, (lo, hi): (i64, i64)) -> Reply {
        let mut out = Vec::new();
        for resident in residents {
            for minute in 1..=(hi - lo) / 60_000 {
                out.push(3);
                out.extend_from_slice(&(FP + 60_000 + resident).to_le_bytes());
                out.extend_from_slice(&(lo + minute * 60_000).to_le_bytes());
                out.extend_from_slice(&(minute as f64).to_le_bytes());
                out.push(0);
            }
        }
        Reply::Rows(paired_header(), out)
    }

    /// Step 3 of the request: 1764996400000 + 3 min.
    const WRONG_AT: i64 = 1_764_996_580_000;
    /// A wrong match told at steps 7 and 3.
    const WRONG: &[(u32, &[(u32, f64)])] = &[(0, &[(7, 3.0), (3, 3.0)])];
    const WRONG_TEXT: &str = "found duplicate series for the match group {job=\"x\"} on the right hand-side of the operation: [{__name__=\"n\", i=\"3\", job=\"x\"}, {__name__=\"n\", i=\"2\", job=\"x\"}];many-to-many matching not allowed: matching labels must be unique on one side";

    /// `query` over residents `m` 0 and 1 and `n` 2 and 3, all `job="x"`,
    /// from an hour before `NOW_MS` to `end_ms` at a step a minute: the
    /// aggregate's statement answered by
    /// `fold`, `m`'s and `n`'s reads by `sides`.
    async fn wrong_match(
        query: &str,
        end_ms: i64,
        fold: Reply,
        [left, right]: [Reply; 2],
    ) -> (crate::ReadError, Vec<String>) {
        let first_of = |resident| -> &'static str { resident_lit(resident).leak() };
        let server = StubServer::start(Mode::Needles {
            routes: vec![
                ("AS grid_start", fold),
                (first_of(0), left),
                (first_of(2), right),
            ],
            otherwise: Reply::Code(241),
        });
        wrong_match_at(query, end_ms, server).await
    }

    /// `query` as [`wrong_match`] asks it, of `server`.
    async fn wrong_match_at(
        query: &str,
        end_ms: i64,
        server: StubServer,
    ) -> (crate::ReadError, Vec<String>) {
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache = cache_labelled(
            &cache_server,
            &[("m", 0), ("m", 1), ("n", 2), ("n", 3)],
            1_000,
            &[("job", "x")],
        )
        .await;
        let engine = engine_over(&server, label_cache, metrics_config()).await;
        let from = server.answered();
        let expr = pulsus_promql::parse(query).expect("parses");
        let got = engine
            .query(&tenant(None), &expr, &range(NOW_MS - HOUR, end_ms))
            .await;
        (got.expect_err("an error"), since(&server, from))
    }

    /// **T-P8b-5** (issue #989 step P8b): a wrong match is told by the
    /// aggregate's statement; both sides are then read for that step alone,
    /// each at its own time, a side pinned by `@` as written, and the
    /// evaluator gives the error. The least step told counts.
    #[tokio::test]
    async fn t_p8b_5_a_wrong_match_reads_one_step() {
        const HOUR_BEFORE: i64 = WRONG_AT - HOUR;
        for (shift, at, end_ms) in [
            ("", WRONG_AT, NOW_MS),
            // A request that ends between two steps.
            ("", WRONG_AT, NOW_MS + 30_000),
            ("offset 1h", HOUR_BEFORE, NOW_MS),
            ("@ 1764996000", 1_764_996_000_000, NOW_MS),
        ] {
            let query = format!("sum(rate(m[5m]) / on(job) rate(n[5m] {shift}))");
            // A range, and the five minutes any read reaches back.
            let window = |end: i64| (end - 600_000, end);
            let sides = [
                float_rows(0..2, window(WRONG_AT)),
                float_rows(2..4, window(at)),
            ];
            let (err, sent) = wrong_match(&query, end_ms, fold_rows(WRONG), sides).await;
            assert!(
                matches!(&err, crate::ReadError::Promql(
                    pulsus_promql::PromqlError::BadMatching { detail }) if detail == WRONG_TEXT),
                "{query}: {err:?}"
            );
            assert_eq!(sent.len(), 3, "{query}: {sent:#?}");
            for (name, first, end) in [("m", 0, WRONG_AT), ("n", 2, at)] {
                let read = sent[1..]
                    .iter()
                    .find(|sql| sql.contains(&resident_lit(first)))
                    .unwrap_or_else(|| panic!("{query}: no read of {name}: {sent:#?}"));
                let (lo, hi) = window(end);
                assert!(
                    read.contains(&super::super::render::sample::window_predicate(lo, hi)),
                    "{query}: {name}, ({lo}, {hi}]: {read}"
                );
            }
        }
    }

    /// **T-P8b-5**, where the evaluator finds nothing wrong: only one
    /// step's readings were read, so the request fails and gives no answer.
    #[tokio::test]
    async fn t_p8b_5_a_wrong_match_the_evaluator_does_not_find_is_a_breach() {
        let none = || Reply::Empty(paired_header());
        let query = "sum(rate(m[5m]) / on(job) rate(n[5m]))";
        let (err, sent) = wrong_match(query, NOW_MS, fold_rows(WRONG), [none(), none()]).await;
        assert!(matches!(err, crate::ReadError::Contract(_)), "{err:?}");
        assert_eq!(sent.len(), 3, "{sent:#?}");
    }

    /// **T-P8b-5**, beside a histogram in the node's window: the sides are
    /// read whole, for the evaluator needs every step.
    #[tokio::test]
    async fn t_p8b_5_a_histogram_is_judged_before_a_wrong_match() {
        // 61 steps: the histogram count stands at 62.
        const BOTH: &[(u32, &[(u32, f64)])] = &[(0, &[(3, 3.0)]), (0, &[(62, 1.0)])];
        let whole = (NOW_MS - HOUR - 600_000, NOW_MS);
        let query = "sum(rate(m[5m]) / on(job) rate(n[5m]))";
        let sides = [float_rows(0..2, whole), float_rows(2..4, whole)];
        let (err, sent) = wrong_match(query, NOW_MS, fold_rows(BOTH), sides).await;
        assert!(
            matches!(&err, crate::ReadError::Promql(
                pulsus_promql::PromqlError::BadMatching { detail }) if detail == WRONG_TEXT),
            "{err:?}"
        );
        let window = super::super::render::sample::window_predicate(whole.0, whole.1);
        assert_eq!(sent.len(), 3, "{sent:#?}");
        assert!(
            sent[1..].iter().all(|sql| sql.contains(&window)),
            "{sent:#?}"
        );
    }

    /// **T-P8b-5**: the reads of a wrong match's sides are checked before
    /// one is sent.
    #[tokio::test]
    async fn t_p8b_5_a_wrong_matchs_reads_are_checked() {
        use super::super::render::{alteration, check};
        let id = resident_lit(2);
        alteration::set(
            &[&id, "ORDER BY fingerprint, unix_milli"],
            "org_id = ''",
            "org_id = 't9'",
        );
        let none = || Reply::Empty(paired_header());
        let query = "sum(rate(m[5m]) / on(job) rate(n[5m]))";
        let (err, sent) = wrong_match(query, NOW_MS, fold_rows(WRONG), [none(), none()]).await;
        alteration::clear();
        assert!(
            matches!(
                err,
                crate::ReadError::Contract(check::Breach {
                    rule: check::Rule::Tenancy,
                    ..
                })
            ),
            "{err:?}"
        );
        assert_eq!(sent.len(), 1, "the aggregate's statement alone: {sent:#?}");
    }

    /// Every statement answered with no rows.
    fn empty_reads() -> Mode {
        Mode::Route {
            prefix: "",
            reply: Reply::Empty(paired_header()),
            otherwise: Reply::Empty(paired_header()),
        }
    }

    /// **T-P8s-7**: once its reads are planned a request holds nothing of a
    /// refused aggregate, alone or beside one the database works out. Before
    /// refusals had an entry it held 14,593 and 27,148 bytes, without `on (i)`,
    /// which is 50 more.
    #[tokio::test]
    async fn t_p8s_7_a_refusal_is_let_go_before_the_read() {
        for (query, most) in [
            ("sum(m or on (i) n)", 14_643),
            ("sum(rate(m[5m])) + sum(m or on (i) n)", 26_492),
        ] {
            let held_series = (0..25).map(|k| ("m", k));
            let case = MeterCase {
                stub: Mode::Needles {
                    routes: vec![("toUInt8(3) AS arm", Reply::Empty(paired_header()))],
                    otherwise: Reply::Empty(vec![
                        ("sn", "UInt32"),
                        ("points", "Array(Tuple(UInt32, Float64))"),
                    ]),
                },
                residents: held_series.chain((100..125).map(|k| ("n", k))).collect(),
                labels: &[("job", "x")],
                cap: 1_000,
                levels: None,
                query,
                params: range(NOW_MS - HOUR, NOW_MS),
            };
            let (held, _) = phased(case).await;
            assert!(held.after_loop <= most, "{query}: {held:?}, at most {most}");
        }
    }

    const S3_Q: &str = "rate(m[5m]) / rate(n[5m])";

    /// **S3-3**: a request resolves each cached selector once; its
    /// statements are the base's.
    #[tokio::test]
    async fn s3_3_each_selector_is_resolved_once() {
        let server = StubServer::start(empty_reads());
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache = cache_of(&cache_server, &[("m", 0), ("n", 1)], 1_000).await;
        super::super::labels::resolve_probe::CALLS.with(|c| c.set(0));
        let engine = engine_over(&server, label_cache, metrics_config()).await;
        let from = server.answered();
        run(&engine, &tenant(None), S3_Q, &range(NOW_MS - HOUR, NOW_MS)).await;
        let calls = super::super::labels::resolve_probe::CALLS.with(|c| c.get());
        assert_eq!(calls, 2, "initial resolutions");
        assert_eq!(since(&server, from), S3_3_SENT, "the base's statements");
    }

    /// S3-3: the statements on the base (6bbab1a5).
    const S3_3_SENT: &[&str] = &[
        "WITH CAST(['9060001', '9060002'], 'Array(UInt128)') AS ids0\nSELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h\nFROM metric_samples\nWHERE org_id = '' AND (unix_milli > 1764995800000 AND unix_milli <= 1765000000000 AND has(ids0, fingerprint))\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)\nUNION ALL\n(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')]\nFROM metric_hist_samples AS hs\nWHERE hs.org_id = '' AND (hs.unix_milli > 1764995800000 AND hs.unix_milli <= 1765000000000 AND has(ids0, hs.fingerprint))\nORDER BY hs.fingerprint, hs.unix_milli)",
    ];

    /// One S3-5 case: the stub's replies, the cache's residents (by
    /// metric and index) and series cap, the level list the engine reads,
    /// and the query over its grid.
    struct MeterCase {
        stub: Mode,
        residents: Vec<(&'static str, usize)>,
        labels: &'static [(&'static str, &'static str)],
        cap: u64,
        levels: Option<Levels>,
        query: &'static str,
        params: MetricQueryParams,
    }

    /// What one metered run did: its peak heap bytes, its allocations, and
    /// the statements it sent.
    struct Metered {
        peak: i64,
        count: u64,
        sent: Vec<String>,
    }

    /// A run's answer as every S3-5 case expects it: the stubs return no
    /// rows, so the query answers an empty matrix.
    fn answered_empty(
        query: &str,
        got: Result<(crate::QueryResult, pulsus_promql::Annotations), crate::ReadError>,
    ) {
        match got {
            Ok((crate::QueryResult::Matrix(v), _)) if v.is_empty() => {}
            Ok((crate::QueryResult::Vector(v), _)) if v.is_empty() => {}
            other => panic!("{query}: want an empty answer, got {other:?}"),
        }
    }

    /// One run of `case`, metered on this thread, after one unmetered run:
    /// the client's connection is set up before the metered run, so it
    /// measures the engine alone. Both runs must answer.
    async fn metered(case: MeterCase) -> Metered {
        use super::super::promql_recent::tests::alloc_meter;
        let server = StubServer::start(case.stub);
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache =
            cache_labelled(&cache_server, &case.residents, case.cap, case.labels).await;
        let mut engine = engine_over(&server, label_cache, metrics_config()).await;
        if let Some(levels) = case.levels {
            let slot = LevelSlot::new();
            slot.set(levels);
            engine = engine.with_rollup_levels(Arc::new(slot));
        }
        let tenant = tenant(None);
        let expr = pulsus_promql::parse(case.query).expect("parses");
        answered_empty(case.query, engine.query(&tenant, &expr, &case.params).await);
        let from = server.answered();
        alloc_meter::watch();
        let got = engine.query(&tenant, &expr, &case.params).await;
        let count = alloc_meter::count();
        let peak = alloc_meter::stop();
        answered_empty(case.query, got);
        Metered {
            peak,
            count,
            sent: since(&server, from),
        }
    }

    /// `n`'s lookup rows: the series `FP + 60,000 + k` for `k` in `ks`,
    /// each with a label `pad` of `pad` bytes when `pad` is not 0.
    fn lookup_rows(ks: std::ops::Range<usize>, pad: usize) -> Reply {
        let padding = "p".repeat(pad);
        let rows: Vec<(u128, String)> = ks
            .map(|series| {
                let label = series.to_string();
                let labels = if pad == 0 {
                    label_text(&[("i", &label)])
                } else {
                    label_text(&[("i", &label), ("pad", &padding)])
                };
                (FP + 60_000 + series as u128, labels)
            })
            .collect();
        series_rows(&rows)
    }

    /// (a) `S3_Q` over `[NOW_MS − 1 h, NOW_MS]`, both selectors cached: a hit.
    fn hit_case() -> MeterCase {
        MeterCase {
            stub: empty_reads(),
            residents: vec![("m", 0), ("n", 1)],
            labels: &[],
            cap: 1_000,
            levels: None,
            query: S3_Q,
            params: range(NOW_MS - HOUR, NOW_MS),
        }
    }

    /// (b) `S3_Q` over `[NOW_MS − 1 h, NOW_MS]`: `m` cached; `n` has two residents
    /// over a series cap of 1, so its lookup is sent and lists both.
    fn mixed_case() -> MeterCase {
        MeterCase {
            stub: Mode::Route {
                prefix: "SELECT fingerprint, any(name)",
                reply: lookup_rows(1..3, 0),
                otherwise: Reply::Empty(paired_header()),
            },
            residents: vec![("m", 0), ("n", 1), ("n", 2)],
            labels: &[],
            cap: 1,
            levels: None,
            query: S3_Q,
            params: range(NOW_MS - HOUR, NOW_MS),
        }
    }

    /// The end of (c)'s grid, on the 720 s lattice.
    const ROUTED_END: i64 = 1_764_999_360_000;

    /// The query of (c): `m` read at the level from the cache's list;
    /// `n`'s matcher needs the database's regex engine, so the cache cannot
    /// list it and its lookup is sent.
    const ROUTED_Q: &str = r#"rate(m[12m]) / rate(n{i=~`[\p{Alphabetic}\d]+`}[12m])"#;

    /// A routed statement's header, `RoutedRow`'s columns.
    pub(super) fn routed_header() -> Vec<(&'static str, &'static str)> {
        let hist_type: &'static str = Box::leak(
            format!("Array({})", super::super::render::routed::HIST_TUPLE).into_boxed_str(),
        );
        vec![
            ("arm", "UInt8"),
            ("fingerprint", "UInt128"),
            ("t", "Int64"),
            ("t_last", "Int64"),
            ("last", "Float64"),
            ("min", "Float64"),
            ("max", "Float64"),
            ("sum", "Float64"),
            ("count", "UInt32"),
            ("inc", "Float64"),
            ("flags", "UInt8"),
            ("h", hist_type),
            ("labels", "String"),
            ("shard", "UInt32"),
        ]
    }

    /// (c) `ROUTED_Q` over `[ROUTED_END − 4 h, ROUTED_END]` at 720 s, one
    /// 720 s level: `m`'s 200 cached series are read at the level and are
    /// the histogram scope's list; `n`'s lookup lists 200 series, each with
    /// a 4 KiB label, so the lookup, while its rows and their parsed labels
    /// are both held, is the query's peak.
    fn routed_case() -> MeterCase {
        MeterCase {
            stub: Mode::Route {
                prefix: "SELECT fingerprint, any(name)",
                reply: lookup_rows(200..400, 4_096),
                otherwise: Reply::Empty(routed_header()),
            },
            residents: (0..200).map(|k| ("m", k)).collect(),
            labels: &[],
            cap: 1_000,
            levels: Some(Levels {
                levels: vec![Level {
                    res_ms: 720_000,
                    table: "metric_samples_720s".to_string(),
                    from_ms: 0,
                }],
                shards: 1,
                counter_buckets: 0,
            }),
            query: ROUTED_Q,
            params: MetricQueryParams {
                start_ms: ROUTED_END - 4 * HOUR,
                end_ms: ROUTED_END,
                step_ms: 720_000,
                peer_view: None,
            },
        }
    }

    /// T62b-5's routed rows: per series `FP + 60,000 + k`, a level row
    /// (arm 0) at each step end in `ends` with `max` = `k`, and a labels-arm
    /// row (arm 2) with the labels `{i="row<k>"}`; and the level's run row,
    /// built to `ends[0]`.
    fn t62b_5_rows(series: usize, ends: &[i64]) -> Reply {
        let mut out = Vec::new();
        let mut row =
            |arm: u8, fp: u128, at_ms: i64, max: f64, count: u32, labels: &str, shard: u32| {
                out.push(arm);
                out.extend_from_slice(&fp.to_le_bytes());
                out.extend_from_slice(&at_ms.to_le_bytes());
                out.extend_from_slice(&at_ms.to_le_bytes());
                for aggregate in [max, max, max, max] {
                    out.extend_from_slice(&aggregate.to_le_bytes());
                }
                out.extend_from_slice(&count.to_le_bytes());
                out.extend_from_slice(&0f64.to_le_bytes());
                out.push(0);
                leb(&mut out, 0);
                string(&mut out, labels);
                out.extend_from_slice(&shard.to_le_bytes());
            };
        // The level's run row: built to the last step end, on shard 1.
        row(0, 0, ends[0], 0., 0, "", 1);
        for series in 0..series {
            let fp = FP + 60_000 + series as u128;
            for &end_ms in ends {
                row(0, fp, end_ms, series as f64, 1, "", 0);
            }
        }
        for series in 0..series {
            let fp = FP + 60_000 + series as u128;
            row(
                2,
                fp,
                0,
                0.,
                0,
                &label_text(&[("i", &format!("row{series}"))]),
                0,
            );
        }
        Reply::Rows(routed_header(), out)
    }

    /// **T62b-5** (issue #989 step 6.2b): a routed selector whose list does
    /// not fit the statement cap is read by its lookup, and its series take
    /// their labels from the statement's labels arm, not from the cache. The
    /// explain is the base's for this input.
    #[tokio::test]
    async fn t62b_5_a_routed_lookup_answers_with_its_rows_labels() {
        const SERIES: usize = 300;
        let ends: Vec<i64> = (0..=20).map(|j| ROUTED_END - j * 720_000).collect();
        let server = StubServer::start(Mode::Route {
            prefix: "WITH ifNull((SELECT count()",
            reply: t62b_5_rows(SERIES, &ends),
            otherwise: Reply::Empty(routed_header()),
        });
        let cache_server = StubServer::start(Mode::Code(60));
        let residents: Vec<(&str, usize)> = (0..SERIES).map(|k| ("m", k)).collect();
        let label_cache = cache_labelled(&cache_server, &residents, 1_000, &[]).await;
        let slot = LevelSlot::new();
        slot.set(Levels {
            levels: vec![Level {
                res_ms: 720_000,
                table: "metric_samples_720s".to_string(),
                from_ms: 0,
            }],
            shards: 1,
            counter_buckets: 0,
        });
        let engine = engine_over(&server, label_cache, metrics_config())
            .await
            .with_rollup_levels(Arc::new(slot))
            .with_statement_cap(T62B_5_CAP);
        let expr = pulsus_promql::parse("max_over_time(m[12m])").expect("parses");
        let params = MetricQueryParams {
            start_ms: ROUTED_END - 4 * HOUR,
            end_ms: ROUTED_END,
            step_ms: 720_000,
            peer_view: None,
        };
        let from = server.answered();
        let (result, _, explain) = engine
            .query_explained(&tenant(None), &expr, &params)
            .await
            .expect("answers");
        let sent = since(&server, from);
        assert!(
            sent.iter().any(|s| s.contains("toUInt8(2) AS arm")),
            "the lookup with its labels arm: {sent:#?}"
        );
        let crate::QueryResult::Matrix(series) = &result else {
            panic!("a matrix: {result:?}")
        };
        assert_eq!(series.len(), SERIES, "every series answers");
        // Series `k` answers `k`, and its labels are its own row's.
        for one_series in series {
            let label = one_series
                .labels
                .iter()
                .find(|(k, _)| k == "i")
                .map_or("", |(_, v)| v.as_str());
            let first_value = one_series.points.first().map_or(-1.0, |(_, v)| *v);
            assert_eq!(
                label,
                format!("row{first_value}"),
                "labels from its own row: {:?}",
                one_series.labels
            );
        }
        let stages: Vec<(String, String)> = explain
            .stages
            .iter()
            .map(|s| {
                let note = s.note.as_deref().unwrap_or("-");
                (s.name.to_string(), format!("{}\n-- note: {note}", s.sql))
            })
            .collect();
        let keys: Vec<String> = stages
            .iter()
            .enumerate()
            .map(|(n, (name, _))| format!("{n} {name}"))
            .collect();
        let texts: Vec<(&str, String)> = keys
            .iter()
            .zip(&stages)
            .map(|(key, (_, sql))| (key.as_str(), sql.clone()))
            .collect();
        crate::metrics::t6_4::check_text(&texts, T62B_5_EXPLAIN);
    }

    /// T62b-5's statement cap: the routed statement naming the 300-ID list
    /// does not fit it; the one naming the lookup, 5,866 bytes, does.
    const T62B_5_CAP: u64 = 10_000;

    /// T62b-5: the explain's stages on the base (6.2a's head, 723d5f6e).
    const T62B_5_EXPLAIN: &[(&str, &str)] = &[
        (
            "0 rollup_lattice",
            "\n-- note: lattice 12m on the request's steps",
        ),
        (
            "1 series_resolution",
            "label cache: 300 matching series\n-- note: -",
        ),
        (
            "2 rollup_route",
            "\n-- note: metric_samples_720s, use Max, step 12m, range 12m",
        ),
        (
            "3 rollup_piece",
            "WITH ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = '' AND ((fingerprint IN (\nSELECT fingerprint\nFROM metric_series\nWHERE org_id = ''\n  AND day BETWEEN '2025-12-06' AND '2025-12-06'\n  AND bitAnd(hours, multiIf(day = '2025-12-06' AND day = '2025-12-06', 62, day = '2025-12-06', 16777214, day = '2025-12-06', 63, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (\n      SELECT fingerprint\n      FROM metric_labels\n      WHERE org_id = ''\n        AND metric_name = 'm'\n    ))) AS fingerprint\n  )\n) AND unix_milli > 1764983940000 AND unix_milli <= 1764999360000))), 0) AS hist_n\nSELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags,\n         CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(1) AS shard\n  FROM metric_samples_720s\n  WHERE kind = 0 AND org_id = '' AND t_end > 1764983940000 AND t_end <= 1764999360000 AND fingerprint GLOBAL IN (\nSELECT fingerprint\nFROM metric_series\nWHERE org_id = ''\n  AND day BETWEEN '2025-12-06' AND '2025-12-06'\n  AND bitAnd(hours, multiIf(day = '2025-12-06' AND day = '2025-12-06', 62, day = '2025-12-06', 16777214, day = '2025-12-06', 63, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (\n      SELECT fingerprint\n      FROM metric_labels\n      WHERE org_id = ''\n        AND metric_name = 'm'\n    ))) AS fingerprint\n  )\n) AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1764983940000 AND t_last < 1764999360000 AND hist_n = 0\n  UNION ALL\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = '' AND unix_milli > 1764983940000 AND unix_milli <= 1764999360000 AND fingerprint IN (\nSELECT fingerprint\nFROM metric_series\nWHERE org_id = ''\n  AND day BETWEEN '2025-12-06' AND '2025-12-06'\n  AND bitAnd(hours, multiIf(day = '2025-12-06' AND day = '2025-12-06', 62, day = '2025-12-06', 16777214, day = '2025-12-06', 63, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (\n      SELECT fingerprint\n      FROM metric_labels\n      WHERE org_id = ''\n        AND metric_name = 'm'\n    ))) AS fingerprint\n  )\n) AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = '' AND hs.unix_milli > 1764983940000 AND hs.unix_milli <= 1764999360000 AND fingerprint IN (\nSELECT fingerprint\nFROM metric_series\nWHERE org_id = ''\n  AND day BETWEEN '2025-12-06' AND '2025-12-06'\n  AND bitAnd(hours, multiIf(day = '2025-12-06' AND day = '2025-12-06', 62, day = '2025-12-06', 16777214, day = '2025-12-06', 63, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (\n      SELECT fingerprint\n      FROM metric_labels\n      WHERE org_id = ''\n        AND metric_name = 'm'\n    ))) AS fingerprint\n  )\n) AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(2) AS arm, fingerprint, toInt64(0) AS t, toInt64(0) AS t_last, 0. AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, labels, toUInt32(0) AS shard\n  FROM (\nSELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels\nFROM (\n  SELECT fingerprint, metric_name AS name, labels AS label_text\n  FROM metric_labels\n  WHERE org_id = ''\n    AND metric_name IN ('m')\n    AND fingerprint IN (\nSELECT fingerprint\nFROM metric_series\nWHERE org_id = ''\n  AND day BETWEEN '2025-12-06' AND '2025-12-06'\n  AND bitAnd(hours, multiIf(day = '2025-12-06' AND day = '2025-12-06', 62, day = '2025-12-06', 16777214, day = '2025-12-06', 63, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (\n      SELECT fingerprint\n      FROM metric_labels\n      WHERE org_id = ''\n        AND metric_name = 'm'\n    ))) AS fingerprint\n  )\n    )\n)\nGROUP BY fingerprint\nORDER BY metric_name, fingerprint\n  )\n  UNION ALL\n  SELECT toUInt8(4) AS arm, toUInt128(0) AS fingerprint, toInt64(hist_n) AS t, toInt64(0) AS t_last, 0. AS last,\n         0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels,\n         toUInt32(0) AS shard\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)\n-- note: metric_samples_720s.max served (1764983940000, 1764999360000], built to 1764999360000",
        ),
    ];

    /// **S3-5**: stage S holds what the base holds, when it holds it. The
    /// peak heap bytes of (a) a hit on both selectors and (b) a hit beside a
    /// lookup equal the base's; (c) a hit read at a level beside a lookup
    /// builds its histogram scope before the lookup, as the base does, which
    /// sets its peak. Every measured query answers.
    #[tokio::test]
    async fn s3_5_stage_s_allocates_as_the_base() {
        let hit = metered(hit_case()).await;
        let mixed = metered(mixed_case()).await;
        let routed = metered(routed_case()).await;
        eprintln!(
            "S3-5 hit {} {} mixed {} {} routed {} {}",
            hit.peak, hit.count, mixed.peak, mixed.count, routed.peak, routed.count
        );
        assert!(
            !hit.sent.iter().any(|s| is_lookup(s)),
            "(a) a hit: {:#?}",
            hit.sent
        );
        // The statement naming every series of `ks`.
        let naming = |run: &Metered, ks: std::ops::Range<usize>| {
            run.sent
                .iter()
                .find(|s| {
                    ks.clone()
                        .all(|k| s.contains(&format!("'{}'", FP + 60_000 + k as u128)))
                })
                .cloned()
        };
        for (case, run, listed) in [("(b)", &mixed, 1..3), ("(c)", &routed, 200..400)] {
            assert_eq!(
                run.sent.iter().filter(|s| is_lookup(s)).count(),
                1,
                "{case} n's lookup: {:#?}",
                run.sent
            );
            assert!(
                naming(run, listed).is_some_and(|s| !is_lookup(&s)),
                "{case} n's lookup returned every row, read as a list: {:#?}",
                run.sent
            );
        }
        let level = naming(&routed, 0..200).unwrap_or_default();
        assert!(
            level.contains("FROM metric_samples_720s"),
            "(c) m is read at the level from the cache's list: {:#?}",
            routed.sent
        );
        // Each case's peak is pinned. Its allocation count is printed, not
        // pinned: it follows when each answer arrives (case (a) read 552
        // alone and 559 beside the crate's other tests; (c) 5,424 to 5,432
        // in 20 runs, the same with the scope built after the split).
        assert_eq!(hit.peak, S3_5_HIT_PEAK, "(a) peak bytes");
        assert_eq!(mixed.peak, S3_5_MIXED_PEAK, "(b) peak bytes");
        assert_eq!(routed.peak, S3_5_ROUTED_PEAK, "(c) peak bytes");
    }

    /// S3-5 (a) and (b): the base's exact peaks (6bbab1a5), 20 runs agreeing.
    /// Step 6.1 re-recorded both falls, 20 runs agreeing: (a) 26,449 →
    /// 25,161; (b) 27,212 → 25,957. Step 9c (a statement's settings built
    /// once, not copied to be sent): → 23,151; → 23,947. Step 10 (no list of
    /// explained stages on a plain request): → 23,119; → 23,915. Issue #990
    /// (a read's grouping, made before its rows): → 23,391; → 24,187. Issue
    /// #1170 (a list's labels moved, with their spare room): (b) → 24,503.
    const S3_5_HIT_PEAK: i64 = 23_391;
    const S3_5_MIXED_PEAK: i64 = 24_503;
    /// S3-5 (c): the peak with the histogram scope built before the split,
    /// as the base builds it, 20 runs agreeing; built after the split, the
    /// peak is 1,710,209. Step 5.1 re-recorded it, 20 runs agreeing:
    /// 1,714,885 → 1,709,982; step 6.1, 20 runs agreeing: → 1,709,980;
    /// step 6.2a, 20 runs agreeing: → 1,707,830; step 6.3a, 20 runs
    /// agreeing: → 1,706,911; step 9c: → 1,704,531; step 10: → 1,704,467; step P8a, a staged
    /// node 48 bytes larger: → 1,704,515. Issue #1120, the lookup's 2 cursors
    /// ([`Phased`]): → 1,704,643.
    const S3_5_ROUTED_PEAK: i64 = 1_704_643;

    /// What one S3-7 run saw: its allocations, its peak, each phase's peak
    /// (first answers, the split, the loop and the reads), and the live
    /// bytes at the end of `read_selectors`' loop, all relative to the
    /// start of the query.
    ///
    /// Issue #1120: a client's cursor is 64 bytes larger, and a peak rises by
    /// that for each place for a cursor in the futures held at it. The future
    /// of one statement has 2 places. The future of one selector's fetch has
    /// 8: it can send samples and histograms together. A request holds one
    /// such future for each selector, 2 more for a listed read's statement,
    /// and 2 for each pushed node. Past 30 futures `join_all` allocates one
    /// more of their size.
    ///
    /// Issue #1125: a pushed aggregate's statement is sent with two more
    /// settings, 12 or 13 allocations, and a raw rate's text is 543 bytes
    /// shorter: where such a statement is the peak it is up to 2,044 bytes more,
    /// and some 957 where it holds a raw rate.
    #[derive(Debug, Clone, Copy, PartialEq)]
    struct Phased {
        count: u64,
        peak: i64,
        phases: [i64; 3],
        after_loop: i64,
    }

    /// `case` metered in phases: one unmetered run, then three metered
    /// runs. The count is the least of the three (a run whose answer was
    /// not ready when first polled allocates more), each peak and the live
    /// bytes the most. Every run must answer. Also the statements of the
    /// last run.
    async fn phased(case: MeterCase) -> (Phased, Vec<String>) {
        phased_as(case, false).await
    }

    /// [`phased`], the query explained when `explained`: its explain is
    /// held until the metering stops.
    async fn phased_as(case: MeterCase, explained: bool) -> (Phased, Vec<String>) {
        use super::super::promql_recent::tests::alloc_meter;
        use std::sync::atomic::{AtomicI64, Ordering};
        let server = StubServer::start(case.stub);
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache =
            cache_labelled(&cache_server, &case.residents, case.cap, case.labels).await;
        let live = Arc::new(AtomicI64::new(0));
        let seen = Arc::clone(&live);
        let mut engine = engine_over(&server, label_cache, metrics_config())
            .await
            .with_after_resolution(Arc::new(|| {
                alloc_meter::phase(1);
                Box::pin(async {})
            }))
            .with_after_split(Arc::new(|| alloc_meter::phase(2)))
            .with_after_loop(Arc::new(move || {
                seen.store(alloc_meter::live(), Ordering::Relaxed)
            }));
        if let Some(levels) = case.levels {
            let slot = LevelSlot::new();
            slot.set(levels);
            engine = engine.with_rollup_levels(Arc::new(slot));
        }
        let tenant = tenant(None);
        let expr = pulsus_promql::parse(case.query).expect("parses");
        answered_empty(case.query, engine.query(&tenant, &expr, &case.params).await);
        let mut runs = Vec::new();
        let mut sent = Vec::new();
        for _ in 0..3 {
            let from = server.answered();
            live.store(i64::MIN, Ordering::Relaxed);
            alloc_meter::watch();
            let got = if explained {
                engine
                    .query_explained(&tenant, &expr, &case.params)
                    .await
                    .map(|(r, a, x)| ((r, a), Some(x)))
            } else {
                engine
                    .query(&tenant, &expr, &case.params)
                    .await
                    .map(|r| (r, None))
            };
            let count = alloc_meter::count();
            let phases = alloc_meter::phase_peaks();
            let peak = alloc_meter::stop();
            answered_empty(case.query, got.map(|(r, _)| r));
            assert_ne!(
                live.load(Ordering::Relaxed),
                i64::MIN,
                "{}: the run recorded no live bytes at the end of the loop",
                case.query
            );
            runs.push(Phased {
                count,
                peak,
                phases,
                after_loop: live.load(Ordering::Relaxed),
            });
            sent = since(&server, from);
        }
        let most = |f: fn(&Phased) -> i64| runs.iter().map(f).max().unwrap_or(0);
        let phased = Phased {
            count: runs.iter().map(|r| r.count).min().unwrap_or(0),
            peak: most(|r| r.peak),
            phases: [
                most(|r| r.phases[0]),
                most(|r| r.phases[1]),
                most(|r| r.phases[2]),
            ],
            after_loop: most(|r| r.after_loop),
        };
        (phased, sent)
    }

    /// A request told to stop goes no further than the end of the step it is
    /// in: its series found, looked up, or planned. It sends nothing.
    #[tokio::test]
    async fn a_stopped_read_goes_no_further_than_its_step() {
        use pulsus_clickhouse::request_memory::{self, Requests};
        const STEPS: [&str; 3] = ["found", "looked up", "planned"];
        for stop_at in STEPS {
            let case = pushed_case();
            let server = StubServer::start(case.stub);
            let cache_server = StubServer::start(Mode::Code(60));
            let label_cache =
                cache_labelled(&cache_server, &case.residents, case.cap, case.labels).await;
            let reached = Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = Arc::clone(&reached);
            let step = Arc::new(move |step: &'static str| {
                seen.lock().unwrap().push(step);
                if step == stop_at {
                    request_memory::current().expect("a request").stop();
                }
            });
            let [found, looked_up, planned] = [0; 3].map(|_| Arc::clone(&step));
            let engine = engine_over(&server, label_cache, metrics_config())
                .await
                .with_after_resolution(Arc::new(move || {
                    found(STEPS[0]);
                    Box::pin(async {})
                }))
                .with_after_split(Arc::new(move || looked_up(STEPS[1])))
                .with_after_loop(Arc::new(move || planned(STEPS[2])));
            let (tenant, before) = (tenant(None), server.answered());
            let expr = pulsus_promql::parse(case.query).expect("parses");
            let request = Requests::default().enter("/q", "id");
            let read = request_memory::scope(request, engine.query(&tenant, &expr, &case.params));
            let answer = tokio::time::timeout(std::time::Duration::from_millis(300), read).await;
            assert!(answer.is_err(), "{stop_at}: answered");
            let reached = reached.lock().unwrap().clone();
            assert_eq!(reached.last(), Some(&stop_at), "{reached:?}");
            assert_eq!(since(&server, before), [""; 0], "{stop_at}");
        }
    }

    /// A request told to stop while its series are found reads none of them
    /// from memory: neither here, nor on another server. Told to after that,
    /// while this server's store is read, it asks no other server.
    #[tokio::test]
    async fn a_stopped_read_from_memory_reads_nowhere() {
        use pulsus_clickhouse::request_memory::{self, Requests};
        use pulsus_recent::members::View;
        use pulsus_recent::peer::{PeerConfig, Peers};
        use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
        // How many servers are asked, and after how many asks it is stopped.
        for (asked, asks) in [
            (0, None),
            (0, Some(0)),
            (1, None),
            (1, Some(0)),
            (1, Some(1)),
        ] {
            let (storage, labels) = (
                StubServer::start(Mode::Code(60)),
                StubServer::start(Mode::Code(60)),
            );
            let org = tenant(None);
            // The route judges its store's age by the wall clock.
            let at = now();
            let held_series = cache_at(&labels, held(3), &org, at, cache_config()).await;
            let store = Arc::new(PromqlStore::new(StoreConfig {
                budget_bytes: 1 << 20,
                started_ms: at - HOUR,
            }));
            let peers = Peers::new(PeerConfig::new("a", Vec::new(), None, "test"));
            let route = RecentRoute::new(store, 1, 1 << 20, 1 << 20, Some(peers));
            let others = [("b", "127.0.0.1:1")];
            let mut params = instant(at);
            params.peer_view = Some(Arc::new(View::fixed("test", &others[..asked])));
            let [own, other] = [(); 2].map(|()| Arc::new(AtomicU64::new(0)));
            let (own_hook, other_hook) = (Arc::clone(&own), Arc::clone(&other));
            let before = storage.answered();
            let engine = engine_over(&storage, held_series, metrics_config())
                .await
                .with_recent(Arc::new(route))
                .with_recent_resolution_hook(Arc::new(move || {
                    if let Some(asks) = asks {
                        request_memory::current()
                            .expect("a request")
                            .stop_after(asks);
                    }
                }))
                // Called before this server's store is read, where it is alone.
                .with_recent_check_hook(Arc::new(move || {
                    own_hook.fetch_add(1, Relaxed);
                }))
                .with_recent_peer_hook(Arc::new(move |_| {
                    other_hook.fetch_add(1, Relaxed);
                }));
            let expr = pulsus_promql::parse(r#"m{job="x"}"#).expect("parses");
            let request = Requests::default().enter("/q", "id");
            let read = request_memory::scope(request, engine.query(&org, &expr, &params));
            let answer = tokio::time::timeout(std::time::Duration::from_millis(300), read).await;
            let case = format!("asked {asked}, stopped after {asks:?}");
            assert_eq!(answer.is_err(), asks.is_some(), "{case}: answered");
            let reached = [&own, &other].map(|calls| calls.load(Relaxed) > 0);
            let goes_on = asks.is_none();
            // A stop is no outcome of the read from memory.
            assert_eq!(engine.recent_outcome().is_some(), goes_on, "{case}");
            assert_eq!(reached[1], goes_on && asked > 0, "{case}: another server");
            if asked == 0 {
                assert_eq!(reached[0], goes_on, "{case}: this server's store");
            }
            if !goes_on {
                assert_eq!(since(&storage, before), [""; 0], "{case}");
            }
        }
    }

    /// (c) `count by (job) (m{job="x"})` at `NOW_MS` over 200 series the cache
    /// lists, all with `job="x"`: one group, so the grouped instant read is
    /// pushed, and its 200-series list is the accepted push's.
    fn pushed_case() -> MeterCase {
        MeterCase {
            stub: Mode::Route {
                prefix: "",
                reply: Reply::Empty(vec![
                    ("gid", "UInt32"),
                    ("gi_start", "UInt32"),
                    ("gi_end", "UInt32"),
                    ("agg", "UInt32"),
                ]),
                otherwise: Reply::Empty(vec![
                    ("gid", "UInt32"),
                    ("gi_start", "UInt32"),
                    ("gi_end", "UInt32"),
                    ("agg", "UInt32"),
                ]),
            },
            residents: (0..200).map(|k| ("m", k)).collect(),
            labels: &[("job", "x")],
            cap: 1_000,
            levels: None,
            query: r#"count by (job) (m{job="x"})"#,
            params: MetricQueryParams {
                start_ms: NOW_MS,
                end_ms: NOW_MS,
                step_ms: 0,
                peer_view: None,
            },
        }
    }

    /// **S3-7**: the series' owner holds no more than the base held, and
    /// drops it where the base dropped it: (b) a hit read at a level beside
    /// a lookup, and (c) an accepted grouped instant push. Allocations equal
    /// the base's within [`COUNT_NOISE`]; each peak (the query's and each
    /// phase's) and the live bytes at the end of the loop are at most the
    /// base's.
    /// Issue #873: one allocation more a node, 128 bytes more at its peak and
    /// up to 224 held while others follow: what a comparison tells of each
    /// argument.
    #[tokio::test]
    async fn s3_7_the_series_are_held_as_the_base_holds_them() {
        let (routed, routed_sent) = phased(routed_case()).await;
        let (pushed, pushed_sent) = phased(pushed_case()).await;
        eprintln!("S3-7 routed {routed:?}\nS3-7 pushed {pushed:?}");
        assert_eq!(
            routed_sent.iter().filter(|s| is_lookup(s)).count(),
            1,
            "(b) n's lookup: {routed_sent:#?}"
        );
        assert!(
            pushed_sent.iter().any(|sql| sql.contains(LAST_TEXT)),
            "(c) the grouped statement was sent: {pushed_sent:#?}"
        );
        let mut failures = Vec::new();
        for (case, got, base) in [("(b)", routed, S3_7_ROUTED), ("(c)", pushed, S3_7_PUSHED)] {
            if got.count.abs_diff(base.count) > COUNT_NOISE {
                failures.push(format!(
                    "{case} allocations {}, base {}",
                    got.count, base.count
                ));
            }
            if got.peak > base.peak {
                failures.push(format!("{case} peak {}, base {}", got.peak, base.peak));
            }
            for (i, (got_phase, base_phase)) in got.phases.iter().zip(base.phases).enumerate() {
                if *got_phase > base_phase {
                    failures.push(format!(
                        "{case} phase {i} peak {got_phase}, base {base_phase}"
                    ));
                }
            }
            if got.after_loop > base.after_loop {
                failures.push(format!(
                    "{case} live after the loop {}, base {}",
                    got.after_loop, base.after_loop
                ));
            }
        }
        assert!(failures.is_empty(), "S3-7:\n{}", failures.join("\n"));
    }

    /// How far a run's allocation count strays from the base's with no
    /// change to the code: it follows how each answer arrives. Measured
    /// beside the crate's other tests: S3-5 (a) 552 to 559, S3-7 (b) 5,425
    /// to 5,429. A list cloned or kept adds hundreds.
    const COUNT_NOISE: u64 = 16;

    /// S3-7: the base's values (8732f13e), 20 runs agreeing. Step 5.1
    /// re-recorded the routed case's falls, 20 runs agreeing: peak and
    /// phase 2 1,714,885 → 1,709,982; phase 3 1,048,394 → 1,034,697.
    /// Step 6.1 re-recorded every figure that fell, its peaks, phases and
    /// live bytes 20 runs agreeing, its count the most frequent (routed
    /// 5,389 to 5,397, pushed 4,779 in all 20): routed count 5,429 → 5,393,
    /// peak and phase 2 1,709,982 → 1,709,980, phase 1 24,683 → 24,656,
    /// phase 3 1,034,697 → 1,027,693, live 949,121 → 942,117; pushed count
    /// 4,787 → 4,779, peak and phase 3 74,250 → 74,228, phase 2 33,800 →
    /// 33,798, live 18,223 → 18,201. Step 6.2a re-recorded the routed
    /// case's falls, 20 runs agreeing (its count the most frequent, 5,371
    /// to 5,375): count 5,393 → 5,375, peak and phase 2 1,709,980 →
    /// 1,707,830, phase 3 1,027,693 → 1,025,543, live 942,117 → 939,967.
    /// Step 6.2b, 20 runs agreeing (its count the most frequent, 5,369 to
    /// 5,373): count 5,375 → 5,373, phase 3 1,025,543 → 1,024,433, live
    /// 939,967 → 938,857. Step 9b-2 (its series list and raw arms no longer
    /// grown as texts of their own): count 5,373 → 5,337. Step 9c: counts
    /// 5,337 → 5,171 and 4,779 → 4,722. Step P5a: the pushed count 4,722 →
    /// 4,739, the three replica settings it is now sent with.
    /// Issue #990, a read's grouping: phase 3 989,983 → 991,023; pushed peak
    /// 64,352 → 64,488. Issue #1120, in cursors ([`Phased`]): routed peak and
    /// phase 2, the lookup's 2; phase 3, two fetches' 16; pushed peak, 2.
    const S3_7_ROUTED: Phased = Phased {
        count: 5_160,
        peak: 1_704_643,
        phases: [24_656, 1_704_643, 992_047],
        after_loop: 935_061,
    };
    // Step P8a2: the plain metric is sent beside its series' table and its
    // groups' numbers are held until its rows come: 4,739 allocations, peak
    // 74,292, 18,201 held after the loop before.
    // Step P6b, here and in the other records of a request with a pushed node:
    // a node says which members it keeps and may hold them; two allocations,
    // 72 bytes at the peak, 176 for a pair, 168 where its series are looked up.
    const S3_7_PUSHED: Phased = Phased {
        count: 1_399,
        peak: 66_788,
        phases: [33_970, 33_286, 66_788],
        after_loop: 40_372,
    };

    // -- issue #989 step 3.3: stage S decides every selector's source ------

    /// A labelled statement's header, `LabelledPairedRow`'s columns.
    fn labelled_header() -> Vec<(&'static str, &'static str)> {
        let hist_type: &'static str = Box::leak(
            format!("Array({})", super::super::render::routed::HIST_TUPLE_L).into_boxed_str(),
        );
        vec![
            ("arm", "UInt8"),
            ("fingerprint", "UInt128"),
            ("t", "Int64"),
            ("v", "Float64"),
            ("h", hist_type),
        ]
    }

    /// Every statement answered with no rows of `header`.
    fn empty_of(header: Vec<(&'static str, &'static str)>) -> Mode {
        Mode::Route {
            prefix: "",
            reply: Reply::Empty(header.clone()),
            otherwise: Reply::Empty(header),
        }
    }

    /// One S3-10 case over `[NOW_MS − 1 h, NOW_MS]` (or at `NOW_MS`), residents `m` 0–199
    /// and `n` 200–399.
    fn nameless_case(stub: Mode, query: &'static str, params: MetricQueryParams) -> MeterCase {
        MeterCase {
            stub,
            residents: (0..200)
                .map(|k| ("m", k))
                .chain((200..400).map(|k| ("n", k)))
                .collect(),
            labels: &[],
            cap: 1_000,
            levels: None,
            query,
            params,
        }
    }

    /// The five S3-10 cases: (a) a fan-out; (b) two fan-outs; (c) an index
    /// read; (d) an instant over groups, looked up; (e) a pushed range over groups.
    fn nameless_cases() -> Vec<(&'static str, MeterCase)> {
        let at = MetricQueryParams {
            start_ms: NOW_MS,
            end_ms: NOW_MS,
            step_ms: 0,
            peer_view: None,
        };
        vec![
            (
                "a",
                nameless_case(
                    empty_reads(),
                    r#"rate({__name__=~"m|n"}[5m])"#,
                    range(NOW_MS - HOUR, NOW_MS),
                ),
            ),
            (
                "b",
                nameless_case(
                    empty_reads(),
                    r#"rate({__name__=~"m|x"}[5m]) / rate({__name__=~"n|y"}[5m])"#,
                    range(NOW_MS - HOUR, NOW_MS),
                ),
            ),
            (
                "c",
                nameless_case(
                    empty_of(labelled_header()),
                    r#"{i="1"}"#,
                    range(NOW_MS - HOUR, NOW_MS),
                ),
            ),
            (
                "d",
                nameless_case(
                    Mode::Needles {
                        routes: vec![(LAST_TEXT, fold_rows(&[]))],
                        otherwise: lookup_rows(1..2, 0),
                    },
                    r#"count({i="1"})"#,
                    at,
                ),
            ),
            (
                "e",
                nameless_case(
                    empty_of(vec![
                        ("gid", "Array(Tuple(String, String))"),
                        ("gi", "UInt32"),
                        ("agg", "Nullable(Float64)"),
                    ]),
                    r#"sum(rate({__name__=~"m|n"}[5m]))"#,
                    range(NOW_MS - HOUR, NOW_MS),
                ),
            ),
            ("f", padded_fan_out()),
        ]
    }

    /// (f) (a)'s fan-out over series each carrying a 4 KiB label: taking
    /// the groups is the query's peak, because the read then moves their
    /// labels into its own map. Two copies at the take, a clone of the
    /// groups, would raise it.
    fn padded_fan_out() -> MeterCase {
        let pad: &'static str = Box::leak("p".repeat(4_096).into_boxed_str());
        let labels: &'static [(&'static str, &'static str)] =
            Box::leak(vec![("pad", pad)].into_boxed_slice());
        MeterCase {
            labels,
            ..nameless_case(
                empty_reads(),
                r#"rate({__name__=~"m|n"}[5m])"#,
                range(NOW_MS - HOUR, NOW_MS),
            )
        }
    }

    /// **S3-10**: stage S holds the name-less series no longer than the base
    /// did: six shapes, each answered and its statements identified; the
    /// allocations within [`COUNT_NOISE`] of the base's, every peak and the
    /// live bytes after the loop at most the base's.
    /// Issue #873: one allocation more a node, 128 bytes more at its peak and
    /// up to 224 held while others follow: what a comparison tells of each
    /// argument.
    #[tokio::test]
    async fn s3_10_name_less_series_are_held_as_the_base_holds_them() {
        let lit = |series: u128| format!("'{}'", FP + 60_000 + series);
        let mut failures = Vec::new();
        for (case, meter) in nameless_cases() {
            let (got, sent) = phased(meter).await;
            eprintln!("S3-10 ({case}) {got:?}");
            let holds = |text: &String, listed: &[u128]| {
                listed.iter().all(|series| text.contains(&lit(*series)))
            };
            let reached = match case {
                "a" | "f" => sent.iter().any(|s| holds(s, &[0, 399])),
                "b" => sent.iter().any(|s| holds(s, &[0])) && sent.iter().any(|s| holds(s, &[399])),
                "c" => sent.iter().any(|s| s.contains("FROM metric_series")),
                "d" => sent.iter().any(|sql| sql.contains(LAST_TEXT)),
                _ => sent.iter().any(|s| s.contains("AS gi")),
            };
            if !reached {
                failures.push(format!("({case}) statements: {sent:#?}"));
            }
            let base = S3_10[usize::from(case.as_bytes()[0] - b'a')];
            if got.count.abs_diff(base.count) > COUNT_NOISE {
                failures.push(format!(
                    "({case}) allocations {}, base {}",
                    got.count, base.count
                ));
            }
            if got.peak > base.peak {
                failures.push(format!("({case}) peak {}, base {}", got.peak, base.peak));
            }
            for (i, (got_phase, base_phase)) in got.phases.iter().zip(base.phases).enumerate() {
                if *got_phase > base_phase {
                    failures.push(format!(
                        "({case}) phase {i} peak {got_phase}, base {base_phase}"
                    ));
                }
            }
            if got.after_loop > base.after_loop {
                failures.push(format!(
                    "({case}) live after the loop {}, base {}",
                    got.after_loop, base.after_loop
                ));
            }
        }
        assert!(failures.is_empty(), "S3-10:\n{}", failures.join("\n"));
    }

    /// S3-10: the base's values (1502b23a), (a) to (e), 20 runs agreeing.
    /// With the groups cloned at the take, (f)'s peak is 3,399,664.
    ///
    /// Step 6.1 re-recorded every case, 20 runs agreeing (old → new):
    /// (a) count 2,052 → 2,048, peak 112,172 → 102,976, phase 2 1,872 →
    /// 1,870, live 75,458 → 66,278; (b) 2,405 → 2,396, 126,859 → 113,979,
    /// 3,094 → 3,092, 78,296 → 68,738; (c) 478 → 469, 32,278 → 32,260,
    /// 1,630 → 1,628, 5,854 → 5,852; (d) 550 → 527, 30,902 → 30,496, 3,422
    /// → 3,420, 8,346 → 8,324; (e) 2,205 → 2,184, 129,497 → 116,720, 3,724
    /// → 3,662, 88,338 → 75,945; (f) 2,852 → 2,848, 1,770,972 → 1,761,776,
    /// 1,872 → 1,870, 1,734,258 → 1,725,078. Step 6.2a re-recorded the
    /// counts that fell, 20 runs agreeing: (a) 2,048 → 2,021; (b) 2,396 →
    /// 2,335; (c) 469 → 464; (e) 2,184 → 2,154; (f) 2,848 → 2,821. Step
    /// 6.3a, 20 runs agreeing: (b) 2,335 → 2,223 (its fan-outs' settings
    /// are built only for a statement sent; the merged read answers them).
    /// Step 9c re-recorded the counts: (a) 2,021 → 1,964; (b) 2,223 →
    /// 2,157; (c) 464 → 400; (d) 527 → 464; (e) 1,709 → 1,646; (f) 2,821 →
    /// 2,764.
    // Step P8a2 records them again. (d) is looked up first, as a range is, and
    // its series numbered: 464 allocations, peak 30,229, 8,324 held before,
    // and 3,484 in the second phase, in which its lookup is now sent.
    // Issue #990, a read's grouping made before its rows: peaks +520 in (a),
    // (c) and (f), +272 in (b), +136 in (d) and (e).
    // Issue #1120, in cursors ([`Phased`]): a fetch's 8 in (a), (c) and (f); 2
    // in (d), its lookup's phase too, and in (e).
    const S3_10: [Phased; 6] = [
        Phased {
            count: 1_963,
            peak: 101_598,
            phases: [1_754, 1_870, 101_598],
            after_loop: 66_278,
        },
        Phased {
            count: 2_155,
            peak: 112_209,
            phases: [2_976, 3_092, 112_209],
            after_loop: 68_738,
        },
        Phased {
            count: 399,
            peak: 29_801,
            phases: [1_512, 1_628, 29_801],
            after_loop: 4_837,
        },
        Phased {
            count: 760,
            peak: 27_907,
            phases: [2_792, 21_806, 27_907],
            after_loop: 6_665,
        },
        // P3-cut: a pending range push holds one `Option<i64>` more
        // (`BuiltLeaves`): peak 116,720 on b26d5c50. Step 9b-2: its fan-out's
        // statement is not written: 2,154 allocations, peak 116,528, 75,945
        // held after the loop on 2a3333f1. Step P8a: its lookup first, its
        // series numbered: 1,646 allocations, peak 91,861, 58,117 held before.
        // Step P7a: a pushed function holds its number, so each of the four
        // places of the list of verdicts is 24 bytes larger: peak 98,201,
        // 63,732 held on a1f99e27. Step P8b: a node has room for a pair's
        // match: 64 bytes in the first two phases, 48 held.
        Phased {
            count: 1_624,
            peak: 97_463,
            phases: [3_034, 3_150, 97_463],
            after_loop: 63_596,
        },
        // (f), added for code review r1's note 1: recorded on 5395d7e3,
        // whose S3-10 values (a) to (e) are the base's, 20 runs agreeing.
        Phased {
            count: 2_763,
            peak: 1_760_398,
            phases: [1_754, 1_870, 1_760_398],
            after_loop: 1_725_078,
        },
    ];

    // -- issue #989 step 5.3: the settings each statement is sent with ----

    /// Each statement `server` received since `from`, as its URL parameters
    /// sorted, duplicates kept (review note 1): the settings as sent, after
    /// the client's own additions. `query_id` and `log_comment` differ per
    /// run and are left out.
    fn sent_settings_since(server: &StubServer, from: usize) -> Vec<Vec<(String, String)>> {
        server.recorded()[from..]
            .iter()
            .map(|request| {
                let mut pairs: Vec<(String, String)> = request
                    .url_pairs()
                    .into_iter()
                    .filter(|(k, _)| k != "query_id" && k != "log_comment")
                    .collect();
                pairs.sort();
                pairs
            })
            .collect()
    }

    /// **T5-12 (a)–(c)**: the settings each statement is sent with, as the
    /// stub receives them, equal the base's.
    #[tokio::test(flavor = "multi_thread")]
    async fn t5_12_each_statement_is_sent_its_shapes_settings() {
        // (a) `m` over 1 h, `m` cached: one listed read.
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let engine = engine_over(
            &server,
            cache_of(&cache_server, &[("m", 0)], 1_000).await,
            metrics_config(),
        )
        .await;
        let from = server.recorded().len();
        run(&engine, &tenant, "m", &range(NOW_MS - HOUR, NOW_MS)).await;
        let listed = sent_settings_since(&server, from);
        // (b) E1's fixture: the lookup lists two series, then the listed
        // read.
        let server = StubServer::start(Mode::Script(vec![
            series_rows(&n_series(2)),
            Reply::Empty(paired_header()),
        ]));
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await;
        let from = server.recorded().len();
        run(&engine, &tenant, r#"m{job="x"}"#, &thirty_hours()).await;
        let lookup = sent_settings_since(&server, from);
        // (c) E2's over-cap fixture: the lookup lists 257 series, so the
        // selector reads through today's fallback, its series inside
        // `IN (SELECT … FROM metric_series …)`.
        let server = StubServer::start(Mode::Script(vec![
            series_rows(&n_series(257)),
            Reply::Empty(paired_header()),
        ]));
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await;
        let from = server.recorded().len();
        run(&engine, &tenant, r#"m{job="x"}"#, &thirty_hours()).await;
        let fallback = sent_settings_since(&server, from);
        let want = |set: &[&[(&str, &str)]]| -> Vec<Vec<(String, String)>> {
            set.iter()
                .map(|pairs| {
                    let mut text: Vec<(String, String)> = pairs
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect();
                    text.sort();
                    text
                })
                .collect()
        };
        assert_eq!(listed, want(T5_12_A), "(a) the listed read");
        assert_eq!(
            lookup,
            want(T5_12_B),
            "(b) the lookup, then the listed read"
        );
        assert_eq!(
            fallback,
            want(T5_12_C),
            "(c) the lookup, then the fallback read"
        );
        let has =
            |pairs: &Vec<(String, String)>, name: &str| pairs.iter().any(|(key, _)| key == name);
        // The listed read keeps the lag guard and joins nothing.
        assert!(has(&listed[0], "max_replica_delay_for_distributed_queries"));
        assert!(!has(&listed[0], "join_algorithm"));
        // The lookup carries the series settings.
        assert!(lookup[0].contains(&("join_algorithm".to_string(), "hash".to_string())));
        // The fallback nests a table read in `IN (…)`: the series settings,
        // without the lag guard's three.
        let read = fallback.last().expect("the fallback read");
        assert!(read.contains(&("join_algorithm".to_string(), "hash".to_string())));
        for key in [
            "max_replica_delay_for_distributed_queries",
            "fallback_to_stale_replicas_for_distributed_queries",
            "prefer_localhost_replica",
        ] {
            assert!(!has(read, key), "(c) the fallback keeps `{key}`");
        }
    }

    /// `case` run once through its stubs: each statement's URL parameters,
    /// as [`sent_settings_since`] reads them.
    async fn recorded_settings(case: MeterCase) -> (Vec<String>, Vec<Vec<(String, String)>>) {
        let server = StubServer::start(case.stub);
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache =
            cache_labelled(&cache_server, &case.residents, case.cap, case.labels).await;
        let mut engine = engine_over(&server, label_cache, metrics_config()).await;
        if let Some(levels) = case.levels {
            let slot = LevelSlot::new();
            slot.set(levels);
            engine = engine.with_rollup_levels(Arc::new(slot));
        }
        let (from, sent_from) = (server.recorded().len(), server.answered());
        let expr = pulsus_promql::parse(case.query).expect("parses");
        let got = engine.query(&tenant(None), &expr, &case.params).await;
        assert!(got.is_ok(), "{}: {got:?}", case.query);
        (
            since(&server, sent_from),
            sent_settings_since(&server, from),
        )
    }

    /// **T5-12 (e), (f)**: a routed statement (S3-7's routed fixture) and a
    /// name-less read (S3-10 (c)) are sent the series settings, scoped,
    /// equal to the base's.
    #[tokio::test(flavor = "multi_thread")]
    async fn t5_12_e_f_routed_and_name_less_reads_carry_the_series_settings() {
        let (routed_sql, routed) = recorded_settings(routed_case()).await;
        let index = nameless_case(
            empty_of(labelled_header()),
            r#"{i="1"}"#,
            range(NOW_MS - HOUR, NOW_MS),
        );
        let (nameless_sql, nameless) = recorded_settings(index).await;
        let want = |set: &[&[(&str, &str)]]| -> Vec<Vec<(String, String)>> {
            set.iter()
                .map(|pairs| {
                    let mut text: Vec<(String, String)> = pairs
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect();
                    text.sort();
                    text
                })
                .collect()
        };
        assert_eq!(routed, want(T5_12_E), "(e) {routed_sql:#?}");
        assert_eq!(nameless, want(T5_12_F), "(f) {nameless_sql:#?}");
        let hash = ("join_algorithm".to_string(), "hash".to_string());
        // The routed statement reads at the level: `metric_samples_720s`.
        let at = routed_sql
            .iter()
            .position(|s| s.contains("metric_samples_720s"))
            .expect("a routed statement");
        assert!(
            routed[at].contains(&hash),
            "(e) the routed statement's settings"
        );
        assert!(
            nameless.iter().all(|p| p.contains(&hash)),
            "(f) every name-less statement"
        );
    }

    /// T5-12 (e), (f): the base's settings per statement, recorded on
    /// 48007908 (whose sending code is 5395d7e3's), sorted, `query_id` and
    /// `log_comment` left out.
    const T5_12_E: &[&[(&str, &str)]] = &[
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("group_by_overflow_mode", "throw"),
            ("join_algorithm", "hash"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "65409"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("fallback_to_stale_replicas_for_distributed_queries", "1"),
            ("group_by_overflow_mode", "throw"),
            ("join_algorithm", "hash"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "65409"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("max_replica_delay_for_distributed_queries", "5"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("prefer_localhost_replica", "1"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("fallback_to_stale_replicas_for_distributed_queries", "1"),
            ("group_by_overflow_mode", "throw"),
            ("join_algorithm", "hash"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "65409"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("max_replica_delay_for_distributed_queries", "5"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("prefer_localhost_replica", "1"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
    ];
    const T5_12_F: &[&[(&str, &str)]] = &[&[
        ("compress", "1"),
        ("database", "default"),
        ("default_format", "RowBinaryWithNamesAndTypes"),
        ("distinct_overflow_mode", "throw"),
        ("distributed_group_by_no_merge", "0"),
        ("empty_result_for_aggregation_by_empty_set", "0"),
        ("enable_parallel_replicas", "0"),
        ("group_by_overflow_mode", "throw"),
        ("join_algorithm", "hash"),
        ("join_overflow_mode", "throw"),
        ("max_block_size", "65409"),
        ("max_bytes_before_external_group_by", "0"),
        ("max_execution_time", "5.000"),
        ("max_memory_usage", "8589934592"),
        ("max_parallel_replicas", "1"),
        ("max_query_size", "8388608"),
        ("network_compression_method", "lz4"),
        ("optimize_empty_string_comparisons", "0"),
        ("optimize_skip_unused_shards", "0"),
        ("read_overflow_mode", "throw"),
        ("read_overflow_mode_leaf", "throw"),
        ("result_overflow_mode", "throw"),
        ("set_overflow_mode", "throw"),
        ("skip_unavailable_shards", "0"),
        (
            "skip_unavailable_shards_mode",
            "unavailable_or_table_missing",
        ),
        ("sort_overflow_mode", "throw"),
        ("timeout_overflow_mode", "throw"),
        ("timeout_overflow_mode_leaf", "throw"),
        ("transfer_overflow_mode", "throw"),
    ]];

    /// T5-12: the base's settings per statement (efb99775, whose settings
    /// are 5395d7e3's), sorted, `query_id` and `log_comment` left out.
    const T5_12_A: &[&[(&str, &str)]] = &[&[
        ("compress", "1"),
        ("database", "default"),
        ("default_format", "RowBinaryWithNamesAndTypes"),
        ("distinct_overflow_mode", "throw"),
        ("distributed_group_by_no_merge", "0"),
        ("empty_result_for_aggregation_by_empty_set", "0"),
        ("enable_parallel_replicas", "0"),
        ("fallback_to_stale_replicas_for_distributed_queries", "1"),
        ("group_by_overflow_mode", "throw"),
        ("join_overflow_mode", "throw"),
        ("max_block_size", "65409"),
        ("max_bytes_before_external_group_by", "0"),
        ("max_execution_time", "5.000"),
        ("max_memory_usage", "8589934592"),
        ("max_parallel_replicas", "1"),
        ("max_query_size", "8388608"),
        ("max_replica_delay_for_distributed_queries", "5"),
        ("network_compression_method", "lz4"),
        ("optimize_empty_string_comparisons", "0"),
        ("optimize_skip_unused_shards", "0"),
        ("prefer_localhost_replica", "1"),
        ("read_overflow_mode", "throw"),
        ("read_overflow_mode_leaf", "throw"),
        ("result_overflow_mode", "throw"),
        ("set_overflow_mode", "throw"),
        ("skip_unavailable_shards", "0"),
        (
            "skip_unavailable_shards_mode",
            "unavailable_or_table_missing",
        ),
        ("sort_overflow_mode", "throw"),
        ("timeout_overflow_mode", "throw"),
        ("timeout_overflow_mode_leaf", "throw"),
        ("transfer_overflow_mode", "throw"),
    ]];
    const T5_12_B: &[&[(&str, &str)]] = &[
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("group_by_overflow_mode", "throw"),
            ("join_algorithm", "hash"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "65409"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("fallback_to_stale_replicas_for_distributed_queries", "1"),
            ("group_by_overflow_mode", "throw"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "65409"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("max_replica_delay_for_distributed_queries", "5"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("prefer_localhost_replica", "1"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
    ];
    const T5_12_C: &[&[(&str, &str)]] = &[
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("group_by_overflow_mode", "throw"),
            ("join_algorithm", "hash"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "65409"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("group_by_overflow_mode", "throw"),
            ("join_algorithm", "hash"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "65409"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
    ];

    // -- issue #989 step 5.1: the in-flight probe holds over the drain ----

    /// One routed row, RowBinary-encoded in `routed_header`'s order: arm 3
    /// (a raw float) of the series `FP + 60,000`.
    fn one_routed_row() -> Vec<u8> {
        let mut out = vec![3u8];
        out.extend_from_slice(&(FP + 60_000).to_le_bytes());
        out.extend_from_slice(&(ROUTED_END - HOUR).to_le_bytes()); // t
        out.extend_from_slice(&0i64.to_le_bytes()); // t_last
        for _ in 0..4 {
            out.extend_from_slice(&1.0f64.to_le_bytes()); // last, min, max, sum
        }
        out.extend_from_slice(&0u32.to_le_bytes()); // count
        out.extend_from_slice(&0.0f64.to_le_bytes()); // inc
        out.push(0); // flags
        out.push(0); // h: no histogram
        out.push(0); // labels: ""
        out.extend_from_slice(&0u32.to_le_bytes()); // shard
        out
    }

    /// A server that answers `SELECT 1`, and every other request with
    /// `block`'s rows sent as one chunk, then holds the reply open until
    /// `release` says so (or 30 s pass). It stops accepting, and its
    /// connections stop reading, once `stop` is set.
    fn holding_server(
        block: Vec<u8>,
        release: std::sync::mpsc::Receiver<()>,
        stop: Arc<std::sync::atomic::AtomicBool>,
    ) -> u16 {
        use std::io::{Read, Write};
        use std::sync::atomic::Ordering;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.set_nonblocking(true).expect("non-blocking accept");
        let port = listener.local_addr().expect("addr").port();
        let release = Arc::new(std::sync::Mutex::new(release));
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let mut sock = match listener.accept() {
                    Ok((sock, _)) => sock,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                        continue;
                    }
                    Err(_) => return,
                };
                let (block, release, stop) =
                    (block.clone(), Arc::clone(&release), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let _ = sock.set_nonblocking(false);
                    let _ = sock.set_read_timeout(Some(std::time::Duration::from_millis(100)));
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    let mut read_more = |sock: &mut std::net::TcpStream, buf: &mut Vec<u8>| loop {
                        if stop.load(Ordering::Relaxed) {
                            return false;
                        }
                        match sock.read(&mut tmp) {
                            Ok(0) => return false,
                            Ok(read) => {
                                buf.extend_from_slice(&tmp[..read]);
                                return true;
                            }
                            Err(e)
                                if matches!(
                                    e.kind(),
                                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                                ) => {}
                            Err(_) => return false,
                        }
                    };
                    loop {
                        // One request: its head, then its body.
                        let head_end = loop {
                            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                break i + 4;
                            }
                            if !read_more(&mut sock, &mut buf) {
                                return;
                            }
                        };
                        let head = String::from_utf8_lossy(&buf[..head_end]).to_lowercase();
                        let len: usize = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse().ok())
                            .unwrap_or(0);
                        while buf.len() < head_end + len {
                            if !read_more(&mut sock, &mut buf) {
                                return;
                            }
                        }
                        let body =
                            String::from_utf8_lossy(&buf[head_end..head_end + len]).to_string();
                        buf.drain(..head_end + len);
                        let ping = body.trim() == "SELECT 1"
                            || head.contains("query=select%201")
                            || head.contains("query=select+1");
                        if ping {
                            let compressed = clickhouse::_priv::lz4_compress(b"1\n").expect("lz4");
                            let reply = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                                compressed.len()
                            );
                            if sock
                                .write_all(reply.as_bytes())
                                .and_then(|()| sock.write_all(&compressed))
                                .is_err()
                            {
                                return;
                            }
                            continue;
                        }
                        let compressed = clickhouse::_priv::lz4_compress(&block).expect("lz4");
                        let start = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
                        let chunk = format!("{:x}\r\n", compressed.len());
                        let _ = sock
                            .write_all(start)
                            .and_then(|()| sock.write_all(chunk.as_bytes()))
                            .and_then(|()| sock.write_all(&compressed))
                            .and_then(|()| sock.write_all(b"\r\n"))
                            .and_then(|()| sock.flush());
                        let _ = release
                            .lock()
                            .expect("the release channel")
                            .recv_timeout(std::time::Duration::from_secs(30));
                        let _ = sock.write_all(b"0\r\n\r\n").and_then(|()| sock.flush());
                    }
                });
            }
        });
        port
    }

    /// **T5-5**: a charged statement is counted in flight until its drain
    /// ends: `rate(m[12m])` read at S3-5 (c)'s 720 s level, its reply held
    /// open after one row.
    #[tokio::test(flavor = "multi_thread")]
    async fn t5_5_a_statement_is_in_flight_until_its_drain_ends() {
        let mut block = Vec::new();
        {
            let header = routed_header();
            leb(&mut block, header.len());
            for (name, _) in &header {
                leb(&mut block, name.len());
                block.extend_from_slice(name.as_bytes());
            }
            for (_, ty) in &header {
                leb(&mut block, ty.len());
                block.extend_from_slice(ty.as_bytes());
            }
        }
        block.extend_from_slice(&one_routed_row());
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let port = holding_server(block, release_rx, Arc::clone(&stop));
        let client = pulsus_clickhouse::ChClient::new(pulsus_clickhouse::ChConnConfig {
            endpoints: vec![pulsus_clickhouse::ChEndpoint {
                host: "127.0.0.1".to_string(),
                http_port: port,
                zone: None,
            }],
            database: "default".to_string(),
            pool_size: 4,
            query_timeout: std::time::Duration::from_secs(60),
            ..pulsus_clickhouse::ChConnConfig::default()
        })
        .await
        .expect("connect to the holding server");
        let cache_server = StubServer::start(Mode::Code(60));
        let case = routed_case();
        let cache = cache_labelled(&cache_server, &[("m", 0)], 1_000, &[]).await;
        let slot = LevelSlot::new();
        slot.set(case.levels.expect("a level"));
        let probe = super::super::exec::StatementProbe::new();
        let engine = MetricsEngine::new(client, cache, metrics_config())
            .with_rollup_levels(Arc::new(slot))
            .with_statement_probe(Arc::clone(&probe));
        let expr = pulsus_promql::parse("rate(m[12m])").expect("parses");
        let params = case.params;
        let task = tokio::spawn(async move {
            engine
                .query(&tenant(None), &expr, &params)
                .await
                .map(|_| ())
        });
        // Review r1, note 2: the probe is read once the client's drain has
        // taken the row, while the reply is still held open.
        let read = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while probe.drained() == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        let held = probe.current();
        release_tx.send(()).expect("the server waits");
        let got = task.await.expect("the query ends");
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(read.is_ok(), "the drain took no row within 20 s");
        assert_eq!(
            (held, got.is_ok(), probe.current()),
            (1, true, 0),
            "in flight while held, then answered and out: {got:?}"
        );
    }

    // -- issue #989 step 4.1: the push shapes, metered ---------------------

    /// A range push's rows header: `gid, gi, agg`.
    fn range_rows() -> Mode {
        empty_of(vec![
            ("gid", "Array(Tuple(String, String))"),
            ("gi", "UInt32"),
            ("agg", "Nullable(Float64)"),
        ])
    }

    /// One T4-3 case: residents `m` 0–199 and `n` 200–399, each with
    /// `job="x"`.
    fn push_case(
        stub: Mode,
        query: &'static str,
        params: MetricQueryParams,
        levels: Option<Levels>,
    ) -> MeterCase {
        push_request(stub, query, params, levels, 200)
    }

    /// [`push_case`] with `series` series a side (issue #989 step 8).
    fn push_request(
        stub: Mode,
        query: &'static str,
        params: MetricQueryParams,
        levels: Option<Levels>,
        series: usize,
    ) -> MeterCase {
        MeterCase {
            stub,
            residents: (0..series)
                .map(|k| ("m", k))
                .chain((series..2 * series).map(|k| ("n", k)))
                .collect(),
            labels: &[("job", "x")],
            cap: 1_000,
            levels,
            query,
            params,
        }
    }

    /// T4-3's four push shapes: (a) a raw range push; (b) two raw join
    /// sides; (c) a level range node; (d) a groups instant push.
    fn push_cases() -> Vec<(&'static str, MeterCase)> {
        let level = routed_case().levels;
        let four_hours = MetricQueryParams {
            start_ms: ROUTED_END - 4 * HOUR,
            end_ms: ROUTED_END,
            step_ms: 720_000,
            peer_view: None,
        };
        vec![
            (
                "a",
                push_case(
                    range_rows(),
                    "sum(rate(m[5m]))",
                    range(NOW_MS - HOUR, NOW_MS),
                    None,
                ),
            ),
            (
                "b",
                push_case(
                    range_rows(),
                    "sum(rate(m[5m]) / on(job) rate(n[5m]))",
                    range(NOW_MS - HOUR, NOW_MS),
                    None,
                ),
            ),
            (
                "c",
                push_case(
                    range_rows(),
                    "sum by (i) (rate(m[12m]))",
                    four_hours.clone(),
                    level.clone(),
                ),
            ),
            (
                "d",
                push_case(
                    pushed_case().stub,
                    r#"count({__name__=~"m|n"})"#,
                    MetricQueryParams {
                        start_ms: NOW_MS,
                        end_ms: NOW_MS,
                        step_ms: 0,
                        peer_view: None,
                    },
                    None,
                ),
            ),
            // Step 4.2 review r1, finding 1: a node declined, and no node
            // accepted.
            (
                "f",
                push_case(
                    empty_reads(),
                    "quantile by (job) (2, m)",
                    range(NOW_MS - HOUR, NOW_MS),
                    None,
                ),
            ),
            // Step 4.2: two level join sides.
            (
                "e",
                push_case(
                    range_rows(),
                    "sum(rate(m[12m]) / on(i) rate(n[12m]))",
                    four_hours,
                    level,
                ),
            ),
            // Issue #989 step 8: two raw join sides, the label cache listing
            // each whole metric.
            (
                "g",
                push_request(
                    range_rows(),
                    "sum(rate(m[5m]) / on(job) rate(n[5m]))",
                    range(NOW_MS - HOUR, NOW_MS),
                    None,
                    6,
                ),
            ),
            (
                "h",
                push_request(
                    range_rows(),
                    "sum(rate(m[5m]) / on(job) rate(n[5m]))",
                    range(NOW_MS - HOUR, NOW_MS),
                    None,
                    16,
                ),
            ),
        ]
    }

    /// **T4-3**: choosing each selector's shape once holds no more than the
    /// base held: four push shapes, each answered and its statements
    /// identified (the level node's equal to the base's); the
    /// allocations at most [`COUNT_NOISE`] above the base's (one-sided: a
    /// clone is removed), every peak and the live bytes after the loop at
    /// most the base's.
    /// Issue #873: one allocation more a node, 128 bytes more at its peak and
    /// up to 224 held while others follow: what a comparison tells of each
    /// argument.
    #[tokio::test]
    async fn t4_3_the_push_shapes_are_held_as_the_base_holds_them() {
        let mut failures = Vec::new();
        for (case, meter) in push_cases() {
            let (got, sent) = phased(meter).await;
            eprintln!("T4-3 ({case}) {got:?}");
            let reached = match case {
                "a" => sent.iter().any(|s| s.contains("AS gi")),
                // Issue #989 step P8b: a pair is one statement, its series
                // sent beside it.
                "b" | "g" | "h" => {
                    sent.len() == 1
                        && sent[0].contains("FROM metric_samples\n")
                        && sent[0].contains(PAIR_TEXT)
                        && !sent[0].contains("metric_series")
                }
                "c" => sent.iter().any(|s| {
                    statement_of(s) == T4_3_LEVEL && s.contains("FROM metric_samples_720s")
                }),
                "f" => sent.len() == 1,
                "e" => {
                    sent.len() == 1
                        && sent[0].contains("FROM metric_samples_720s")
                        && sent[0].contains(PAIR_TEXT)
                }
                _ => sent.iter().any(|sql| sql.contains(LAST_TEXT)),
            };
            if !reached {
                failures.push(format!("({case}) statements: {sent:#?}"));
            }
            let base = T4_3[usize::from(case.as_bytes()[0] - b'a')];
            if got.count > base.count + COUNT_NOISE {
                failures.push(format!(
                    "({case}) allocations {}, base {}",
                    got.count, base.count
                ));
            }
            if got.peak > base.peak {
                failures.push(format!("({case}) peak {}, base {}", got.peak, base.peak));
            }
            for (i, (got_phase, base_phase)) in got.phases.iter().zip(base.phases).enumerate() {
                if *got_phase > base_phase {
                    failures.push(format!(
                        "({case}) phase {i} peak {got_phase}, base {base_phase}"
                    ));
                }
            }
            if got.after_loop > base.after_loop {
                failures.push(format!(
                    "({case}) live after the loop {}, base {}",
                    got.after_loop, base.after_loop
                ));
            }
        }
        assert!(failures.is_empty(), "T4-3:\n{}", failures.join("\n"));
    }

    /// T4-3: the base's values (5395d7e3), (a) to (f), 20 runs agreeing.
    ///
    /// Step 6.1 re-recorded every case, 20 runs agreeing (phase 3 is the peak):
    /// (a) count 2,556 → 2,534, peak 83,395 → 74,991, phase 2 33,659 → 33,597,
    /// live 57,950 → 49,930; (b) count 4,844 → 4,791, peak 159,486 → 138,493,
    /// phase 2 65,015 → 64,945, live 95,561 → 85,637; (c) count 4,411 → 4,369,
    /// peak 149,051 → 127,851, live 91,333 → 75,015; (d) count 7,980 → 7,975,
    /// peak 167,080 → 143,984, phase 2 3,664 → 3,662, live 21,956 → 21,934; (e)
    /// count 8,546 → 8,465, peak 312,185 → 264,605, live 153,439 → 143,625; (f)
    /// count 2,438 → 2,434, peak 76,523 → 71,743, phase 2 33,652 → 33,650, live
    /// 45,532 → 40,752.
    ///
    /// Step 6.2a re-recorded the falls, 20 runs agreeing: (a) count 2,534 →
    /// 2,506; (b) count 4,791 → 4,729; (c) count 4,369 → 4,350, peak 127,851
    /// → 123,551, phase 2 45,564 → 44,206, live 75,015 → 72,865; (e) count
    /// 8,465 → 8,427, peak 264,605 → 256,005, phase 2 81,299 → 77,919, live
    /// 143,625 → 139,325; (f) count 2,434 → 2,409. Step 6.2b, 20 runs
    /// agreeing: (c) count 4,350 → 4,349, peak 123,551 → 123,069, live
    /// 72,865 → 72,383; (e) count 8,427 → 8,425, peak 256,005 → 255,041,
    /// live 139,325 → 138,361.
    /// P3-cut: (a) and (b), a pending range push holds one `Option<i64>`
    /// more (`BuiltLeaves`), peaks 74,991 and 138,493 on b26d5c50; (c), a level
    /// node on a range grid, also its statement's carrier text (plan
    /// section 1), peak 123,069 and live after the loop 72,383.
    /// Issue #989 step 7: (a) and (b), a raw side's fallback written only
    /// when it is sent, 20 runs agreeing: (a) count 2,506 → 1,493, peak
    /// 74,799 → 74,524, live 49,930 → 44,038; (b) count 4,729 → 2,655, peak
    /// 138,301 → 121,329, live 85,637 → 68,665.
    /// Issue #989 step P8b: a pair's series matched and numbered in
    /// PulsusDB and sent beside its one statement: (b) count 2,655 → 2,462,
    /// peak 121,329 → 129,201, live 68,665 → 91,337, the numbers held; (e)
    /// 8,425 → 2,623, 238,793 → 134,395, 138,361 → 96,427; (g) 720 → 522,
    /// 52,948 → 38,884; (h) 843 → 622, 60,771 → 43,524.
    // Step P8a2 records them again. (c), (d): the series of a plain metric are
    // numbered: 4,349 and 7,975 allocations, peaks 123,196 and 144,048 before;
    // (d) holds its numbers after the loop, 21,934 before.
    // Step P8b2: a pair's node has three empty lists of numbers more, 24
    // bytes: (b), (e), (g) and (h).
    // Issue #990, a node's room for its selector's grouping: peaks +136 in
    // (a), (c) and (d), +272 in (b), (g) and (h); (f), a read sent, +760.
    // Issue #1120, in cursors ([`Phased`]): the pushed node's 2; (f), a listed
    // read, 10; (e)'s peak holds none.
    const T4_3: [Phased; 8] = [
        Phased {
            count: 1_425,
            peak: 71_713,
            phases: [33_769, 33_085, 71_713],
            after_loop: 42_728,
        },
        Phased {
            count: 2_509,
            peak: 129_439,
            phases: [66_013, 65_329, 129_439],
            after_loop: 91_873,
        },
        Phased {
            count: 1_734,
            peak: 83_288,
            phases: [33_882, 41_796, 83_288],
            after_loop: 53_200,
        },
        Phased {
            count: 2_401,
            peak: 113_125,
            phases: [3_034, 3_150, 113_125],
            after_loop: 81_508,
        },
        // (e), step 4.2: recorded on 96a4aea1 (5395d7e3's product code),
        // 20 runs agreeing.
        Phased {
            count: 2_680,
            peak: 135_539,
            phases: [66_083, 76_405, 135_539],
            after_loop: 96_963,
        },
        // (f), step 4.2 review r1: recorded on 96a4aea1, 20 runs agreeing.
        Phased {
            count: 2_355,
            peak: 70_893,
            phases: [34_110, 33_426, 70_893],
            after_loop: 41_040,
        },
        // (g), (h), issue #989 step 8: two raw join sides of 6 and 16
        // series, recorded on 2788450c (step 7 merged), 3 runs agreeing:
        // (g) count 696, peak 59,602, live 9,696; (h) count 815, peak
        // 65,445, live 12,797. Step 8 names each side by its IDs, 3 runs
        // agreeing: (g) count 696 → 720, peak 59,602 → 52,948, live 9,696 →
        // 9,824; (h) count 815 → 843, peak 65,445 → 60,771, live 12,797 →
        // 13,309 (each side's list held until the node is staged).
        Phased {
            count: 569,
            peak: 39_122,
            phases: [6_349, 6_441, 39_122],
            after_loop: 8_153,
        },
        Phased {
            count: 669,
            peak: 43_762,
            phases: [9_409, 9_461, 43_762],
            after_loop: 12_453,
        },
    ];
    /// T4-3 (c): the level node's statement.
    const T4_3_LEVEL: &str = "WITH 1764984960000 AS grid_start, 720000 AS grid_step, 21 AS grid_n,\n  (SELECT arraySort(groupArray((rank, fp, toUInt32(labels)))) FROM ids_lhs) AS series,\n  series.2 AS series_ids,\n  series.3 AS grouped,\n  ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = '' AND ((fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1764983940000 AND unix_milli <= 1764999360000))), 0) AS hist_n\nSELECT g AS sn, arraySort(groupArray((gi, agg))) AS points\nFROM (\nSELECT g, gi,\n  arrayCumSum(arrayPushFront(vs, 0.)) AS t,\n  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,\n  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),\n           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,\n  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg0,\n  [agg0, arrayMin(vs)][(gi = grid_n) + 1] AS agg\nFROM (\n  SELECT grouped[sn] AS g, gi, arraySort((x, r) -> r, groupArray(v), groupArray(sn)) AS vs\n  FROM (\nSELECT sn, gi,\n  avg_dur * 1.1 AS threshold,\n  if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n  if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n  if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n  if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n  ((sampled + d_start + d_end) / sampled) / (toFloat64(720000) / 1000.) AS factor,\n  [result * factor, toFloat64(built)][(gi = grid_n) + 1] AS v\nFROM (\n  SELECT sn, built, gi, i_f, t_f, y_f, i_l, t_l, y_l,\n    if(y_f < 0., (y_l - y_f) + 0., y_l - y_f) AS base,\n    if(empty(rs), base, arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > i_f AND x.1 <= i_l, rs)), base))[-1]) AS result,\n  i_l - i_f + 1 AS n,\n  toFloat64(t_f - (grid_start + gi * grid_step - 720000)) / 1000. AS d_start_raw,\n  toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n  toFloat64(t_l - t_f) / 1000. AS sampled,\n  sampled / toFloat64(n - 1) AS avg_dur\n  FROM (\n    SELECT sn, built, rs, toUInt32(st.3) AS gi,\n      st.1.1 AS i_f, st.1.2 AS t_f, st.1.3 AS y_f, st.2.1 AS i_l, st.2.2 AS t_l, st.2.3 AS y_l\n    FROM (\n      SELECT transform(fingerprint, series_ids, arrayEnumerate(series_ids), toUInt32(0)) AS sn, built,\n      arrayMap((y, l, t, p, x) -> toUInt32(if(isNaN(y) OR l = t - 720000 + 1 AND reinterpretAsUInt64(p) = reinterpretAsUInt64(x), 1, 2)),\n               e.3, e.2, e.1, P, c) AS np,\n      arrayCumSum(np) AS N,\n      arrayZip(N, e.2, cv) AS lt,\n      arrayZip(arrayCumSum(arrayPushFront(arrayPopBack(np), toUInt32(1))), arrayMap((y, l, t) -> if(isNaN(y), l, t - 720000 + 1), e.3, e.2, e.1), P) AS ft,\n      arrayFilter(x -> x.1 > 0, arrayMap((p, x, k) -> if(x < p, (k, p), (toUInt32(0), 0.)), P, cv, N)) AS rs,\n      arrayJoin(if(fingerprint = 0, [((toUInt32(0), toInt64(0), 0.), (toUInt32(0), toInt64(0), 0.), grid_n)], arrayFilter(x -> x.1.1 > 0 AND x.2.1 > x.1.1, arrayZip(\n        arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), ft, arrayPushFront(arrayPopBack(e.6), toUInt32(0)), e.6)),\n                    arrayWithConstant(grid_n - e.6[-1], (toUInt32(0), toInt64(0), 0.))),\n        arrayConcat(arrayWithConstant(e.5[1], (toUInt32(0), toInt64(0), 0.)),\n                    arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), lt, e.5, arrayPushBack(arrayPopFront(e.5), toUInt32(grid_n))))),\n        range(grid_n))))) AS st\n      FROM (\n      SELECT fingerprint, built, e,\n      arrayFirstIndex(y -> NOT isNaN(y), e.3) AS s,\n      arrayCumSum(arrayMap((y, x, i) -> if(i < s, 0., if(i = s, y, x)), e.3, e.4, arrayEnumerate(e.3))) AS c,\n      arrayMap((y, x) -> if(isNaN(y), y, x), e.3, c) AS cv,\n      arrayMap((y, x, i, p, inc) -> if(isNaN(y), x, if(i = s, y - inc, p)), e.3, cv, arrayEnumerate(cv), arrayPushFront(arrayPopBack(c), 0.), e.4) AS P\n      FROM (\nSELECT fingerprint, e, built FROM (\nSELECT fingerprint, e, ifNull(max(b0) OVER (), toInt64(1764983940000)) AS built FROM (\nSELECT fingerprint, arraySort(groupArrayIf((t_end, t_last, last, inc,\n    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),\n    toUInt32(if(t_end <= grid_start - 720000, 0, least(intDiv(t_end - (grid_start - 720000) + grid_step - 1, grid_step), grid_n)))), t_last > 0)) AS e,\n  if(length(maxMapIf([shard], [t_end], fingerprint = 0).1) < 1, toInt64(1764983940000), arrayMin(maxMapIf([shard], [t_end], fingerprint = 0).2)) AS b0\nFROM (\n  SELECT fingerprint, t_end, t_last, last, inc, toUInt32(1) AS shard\n  FROM metric_samples_720s\n  WHERE kind = 0 AND org_id = '' AND t_end > 1764983940000 AND t_end <= 1764999360000 AND fingerprint IN (SELECT fp FROM ids_lhs) AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1764983940000 AND t_last < 1764999360000 AND hist_n = 0\n)\nGROUP BY fingerprint\n)\n)\nWHERE fingerprint = 0 OR notEmpty(e)\n      )\n      )\n    )\n  )\n  WHERE gi = grid_n OR grid_start + gi * grid_step <= built\n)\n  )\n  GROUP BY g, gi\n)\n)\nGROUP BY g\nUNION ALL\nSELECT toUInt32(0) AS sn, CAST([(grid_n + 1, hist_n), (grid_n + 2, hist_n)], 'Array(Tuple(UInt32, Float64))') AS points\nWHERE hist_n > 0";

    /// C1 case 22b's detail: `[a--b]` does not compile.
    const BAD_RANGE: &str =
        "^(?:[a--b])$, error: invalid character class range, the start must be <= the end";

    /// **S3-12**: each route takes its series at its turn: a concrete name,
    /// an excluded name, an index read and the cache's groups; a bad name
    /// regex is refused.
    #[tokio::test]
    async fn s3_12_each_route_takes_its_series() {
        use super::super::series::{ByIndex, Taken};
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let mut cfg = metrics_config();
        cfg.cache_max_series = 1_000;
        let engine = engine_over(
            &server,
            cache_of(&cache_server, &[("m", 0), ("n", 1)], 1_000).await,
            cfg,
        )
        .await;
        let tenant = tenant(None);
        let params = range(NOW_MS - HOUR, NOW_MS);
        let window = DataWindow {
            start_ms: NOW_MS - HOUR,
            end_ms: NOW_MS,
        };
        let query = r#"m + {__name__="m",__name__!="m"} + {i="1"} + {__name__=~"m|n"}"#;
        let expr = pulsus_promql::parse(query).expect("parses");
        let (plan, mut series) = engine
            .series_for_plan(&tenant, &expr, &params)
            .await
            .expect("stage S");
        let mut got = Vec::new();
        for (id, sel) in plan.selectors.iter().enumerate() {
            got.push(
                match engine.take_series(
                    &crate::metrics::compiled::tests::compiled_for(
                        &crate::metrics::compiled::tests::TEST_GRID,
                        &tenant,
                    ),
                    &mut series,
                    id,
                    sel,
                    window,
                ) {
                    Ok(Taken::Concrete { series }) => {
                        let listed = match series.naming_ref() {
                            super::super::series::NamingRef::Listed(pairs) => Some(pairs.len()),
                            _ => None,
                        };
                        let name = sel.metric_name.as_deref().unwrap_or_default();
                        format!("concrete {name} {listed:?}")
                    }
                    Ok(Taken::Excluded) => "excluded".to_string(),
                    Ok(Taken::ByIndex(ByIndex { ids_sql, cap, .. })) => {
                        format!("index {cap} {}", ids_sql == S3_12_IDS)
                    }
                    Ok(Taken::Groups(groups) | Taken::LookedUp(groups)) => {
                        let ids: Vec<(String, Vec<String>)> = groups
                            .groups()
                            .iter()
                            .map(|grp| {
                                let fps = grp
                                    .series
                                    .iter()
                                    .map(|(fp, _)| fp.sql_literal().to_string())
                                    .collect();
                                (grp.metric_name.clone(), fps)
                            })
                            .collect();
                        format!(
                            "groups {} {} {ids:?}",
                            groups.series_len(),
                            groups.names_len()
                        )
                    }
                    Err(err) => format!("error {err:?}"),
                },
            );
        }
        assert_eq!(
            got,
            [
                "concrete m Some(1)".to_string(),
                "excluded".to_string(),
                "index 1000 true".to_string(),
                r#"groups 2 2 [("m", ["toUInt128('9060001')"]), ("n", ["toUInt128('9060002')"])]"#
                    .to_string(),
            ]
        );
        let bad = pulsus_promql::parse(r#"{__name__="m",__name__=~"[a--b]"}"#).expect("parses");
        let (plan, mut series) = engine
            .series_for_plan(&tenant, &bad, &params)
            .await
            .expect("stage S");
        match engine.take_series(
            &crate::metrics::compiled::tests::compiled_for(
                &crate::metrics::compiled::tests::TEST_GRID,
                &tenant,
            ),
            &mut series,
            0,
            &plan.selectors[0],
            window,
        ) {
            Err(crate::ReadError::Promql(pulsus_promql::PromqlError::InvalidRegexMatcher {
                detail,
            })) => assert_eq!(detail, BAD_RANGE),
            Err(err) => panic!("want the bad regex, got {err:?}"),
            Ok(_) => panic!("want the bad regex, got a take"),
        }
    }

    /// S3-12: statement 1 of `{i="1"}` over `[NOW_MS − 1 h, NOW_MS]`, from the base's
    /// `nameless_ids_query` (1502b23a).
    const S3_12_IDS: &str = "SELECT fingerprint\nFROM metric_series\nWHERE org_id = ''\n  AND day BETWEEN '2025-12-06' AND '2025-12-06'\n  AND bitAnd(hours, multiIf(day = '2025-12-06' AND day = '2025-12-06', 48, day = '2025-12-06', 16777200, day = '2025-12-06', 63, 16777215)) != 0\n  AND fingerprint IN (\n    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (\n      SELECT fingerprint FROM metric_label_index WHERE org_id = '' AND key = 'i' AND value = '1'\n    ))) AS fingerprint\n  )";

    /// **S3-13**: an excluded name answers empty, sends nothing, and says so
    /// in its one resolution stage.
    #[tokio::test]
    async fn s3_13_an_excluded_name_answers_empty() {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let before = server.answered();
        let engine = engine_over(
            &server,
            cache_of(&cache_server, &[("m", 0)], 1_000).await,
            metrics_config(),
        )
        .await;
        let expr = pulsus_promql::parse(r#"{__name__="m",__name__!="m"}"#).expect("parses");
        let (result, _, explain) = engine
            .query_explained(&tenant(None), &expr, &range(NOW_MS - HOUR, NOW_MS))
            .await
            .expect("answers");
        assert!(
            matches!(&result, crate::QueryResult::Matrix(v) if v.is_empty()),
            "{result:?}"
        );
        assert_eq!(server.answered(), before, "no statement");
        let stages: Vec<&str> = explain
            .stages
            .iter()
            .filter(|s| s.name == "series_resolution")
            .map(|s| s.sql.as_str())
            .collect();
        assert_eq!(
            stages,
            ["name matchers exclude the selector's concrete metric name (empty result)"]
        );
    }

    /// **S3-14**: refusals keep their selector order: a fan-out refusal
    /// before a bad name regex, and the other way round.
    #[tokio::test]
    async fn s3_14_refusals_keep_their_selector_order() {
        let fan = r#"{__name__=~"m|n"}"#;
        let bad = r#"{__name__="m",__name__=~"[a--b]"}"#;
        for (query, fan_first) in [
            (format!("{fan} + {bad}"), true),
            (format!("{bad} + {fan}"), false),
        ] {
            let server = StubServer::start(Mode::Code(60));
            let cache_server = StubServer::start(Mode::Code(60));
            let before = server.answered();
            let mut cfg = metrics_config();
            cfg.max_metric_fanout = 1;
            let engine = engine_over(
                &server,
                cache_of(&cache_server, &[("m", 0), ("n", 1)], 1_000).await,
                cfg,
            )
            .await;
            let expr = pulsus_promql::parse(&query).expect("parses");
            let got = engine
                .query(&tenant(None), &expr, &range(NOW_MS - HOUR, NOW_MS))
                .await;
            let ok = if fan_first {
                matches!(
                    &got,
                    Err(crate::ReadError::QueryTooBroad(
                        crate::logql::TooBroadReason::MetricFanout { matched: 2, cap: 1 }
                    ))
                )
            } else {
                matches!(
                    &got,
                    Err(crate::ReadError::Promql(pulsus_promql::PromqlError::InvalidRegexMatcher {
                        detail
                    })) if detail == BAD_RANGE
                )
            };
            assert!(ok, "{query}: {got:?}");
            assert_eq!(server.answered(), before, "{query}: no statement");
        }
    }

    /// **S3-6**: a completed lookup under explain has one resolution
    /// stage: the lookup's.
    #[tokio::test(flavor = "multi_thread")]
    async fn s3_6_a_looked_up_selector_has_one_resolution_stage() {
        let server = StubServer::start(Mode::Script(vec![
            series_rows(&n_series(2)),
            Reply::Empty(paired_header()),
        ]));
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let engine = engine_over(
            &server,
            cache(&cache_server, None, &tenant).await,
            metrics_config(),
        )
        .await;
        let expr = pulsus_promql::parse(r#"m{job="x"}"#).expect("parses");
        let (_, _, explain) = engine
            .query_explained(&tenant, &expr, &thirty_hours())
            .await
            .expect("answers");
        let notes = resolution_notes(&explain);
        assert_eq!(notes.len(), 1, "{notes:#?}");
        assert!(notes[0].ends_with("label lookup: 2 series"), "{notes:#?}");
    }

    // -- issue #989 step 2.1: one evaluation plans once -------------------

    /// The planner calls on this thread since the last reset.
    fn calls() -> u64 {
        super::super::compiled::plan_probe::CALLS.with(|c| c.get())
    }

    /// A memory route over a store started at `started_ms`: one slot, no
    /// peers.
    fn memory_route(started_ms: i64) -> Arc<RecentRoute> {
        let store = Arc::new(PromqlStore::new(StoreConfig {
            budget_bytes: 1 << 20,
            started_ms,
        }));
        Arc::new(RecentRoute::new(store, 1, 1 << 20, 1 << 20, None))
    }

    fn instant(at: i64) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: at,
            end_ms: at,
            step_ms: 0,
            peer_view: None,
        }
    }

    /// The stubs, the empty tenant's warm cache of three series, the
    /// planner count reset and `server`'s request count, before any engine is
    /// built.
    async fn setup() -> (StubServer, StubServer, Tenant, Arc<LabelCache>, usize) {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let tenant = tenant(None);
        let label_cache = cache(&cache_server, Some(3), &tenant).await;
        super::super::compiled::plan_probe::CALLS.with(|c| c.set(0));
        let before = server.requests().len();
        (server, cache_server, tenant, label_cache, before)
    }

    /// **U2-1 (a)**: an instant query read from storage plans once.
    #[tokio::test]
    async fn u2_1a_a_storage_evaluation_plans_once() {
        let (server, _b, tenant, label_cache, before) = setup().await;
        let metrics_engine = engine_over(&server, label_cache, metrics_config()).await;
        run(&metrics_engine, &tenant, r#"m{job="x"}"#, &instant(NOW_MS)).await;
        assert_eq!(calls(), 1, "planner calls");
        assert!(!since(&server, before).is_empty(), "the storage path ran");
    }

    /// **U2-1 (b)**: an explain-only query with the memory route's
    /// verdict plans once.
    #[tokio::test]
    async fn u2_1b_an_explain_only_query_with_a_verdict_plans_once() {
        let (server, _b, tenant, label_cache, _) = setup().await;
        let route = memory_route(NOW_MS - HOUR);
        let engine = engine_over(&server, label_cache, metrics_config())
            .await
            .explain_only();
        let expr = pulsus_promql::parse(r#"m{job="x"}"#).expect("parses");
        let answer = engine
            .query_explain_only(&tenant, &expr, &instant(NOW_MS), Some(&route), false)
            .await
            .expect("lists");
        assert_eq!(calls(), 1, "planner calls");
        assert!(!answer.statements.is_empty(), "the storage path listed");
    }

    /// **T10-3** (issue #989 step 10): an explained query does not try the
    /// memory route, whose answer has no statements to tell; a plain one
    /// does, and counts what came of it.
    #[tokio::test]
    async fn t10_3_an_explained_query_does_not_try_the_memory_route() {
        for (explained, tried) in [(false, 1), (true, 0)] {
            let (storage, _labels, org, held_series, before) = setup().await;
            let route = memory_route(NOW_MS - HOUR);
            let engine = engine_over(&storage, held_series, metrics_config())
                .await
                .with_recent(Arc::clone(&route));
            let expr = pulsus_promql::parse(r#"{job="x"}"#).expect("parses");
            if explained {
                let _ = engine.query_explained(&org, &expr, &instant(NOW_MS)).await;
            } else {
                let _ = engine.query(&org, &expr, &instant(NOW_MS)).await;
            }
            let got = route.outcome_total(Outcome::Resolution);
            assert_eq!(got, tried, "explained {explained}");
            assert!(!since(&storage, before).is_empty(), "explained {explained}");
        }
    }

    /// **T10-4** (issue #989 step 10): an explain-only query the memory route
    /// may answer says so; one that names no route does not.
    #[tokio::test]
    async fn t10_4_an_explain_only_query_names_the_memory_route() {
        use super::super::exec::MEMORY_ENTRY;
        use super::super::promql_recent::Memory;
        for (named, memory, want) in [
            (true, Memory::Candidate, &[MEMORY_ENTRY][..]),
            (false, Memory::Off, &[][..]),
        ] {
            let storage = StubServer::start(Mode::Code(60));
            let labels = StubServer::start(Mode::Code(60));
            let org = tenant(None);
            // The route judges its store's age by the wall clock.
            let at = now();
            let held_series = cache_at(&labels, held(3), &org, at, cache_config()).await;
            let engine = engine_over(&storage, held_series, metrics_config())
                .await
                .explain_only();
            let route = memory_route(at - HOUR);
            let expr = pulsus_promql::parse(r#"m{job="x"}"#).expect("parses");
            let answer = engine
                .query_explain_only(&org, &expr, &instant(at), named.then_some(&route), false)
                .await
                .expect("lists");
            assert_eq!(answer.memory, memory, "named {named}");
            let said: Vec<&str> = answer
                .explain
                .undetermined
                .iter()
                .map(String::as_str)
                .collect();
            assert_eq!(said, want, "named {named}");
        }
    }

    /// **U2-1 (c)**: a query the memory route declines before its slot,
    /// then read from storage, plans once. No metric name: step 5a declines
    /// `resolution` whatever the clock.
    #[tokio::test]
    async fn u2_1c_a_query_declined_before_the_slot_plans_once() {
        let (server, _b, tenant, label_cache, before) = setup().await;
        let route = memory_route(NOW_MS - HOUR);
        let engine = engine_over(&server, label_cache, metrics_config())
            .await
            .with_recent(Arc::clone(&route));
        run(&engine, &tenant, r#"{job="x"}"#, &instant(NOW_MS)).await;
        assert_eq!(calls(), 1, "planner calls");
        assert_eq!(route.outcome_total(Outcome::Resolution), 1);
        assert!(!since(&server, before).is_empty(), "the storage path ran");
    }

    /// **U2-1 (d)**: a plan error with the memory route on is counted once
    /// under the range kind, and planned once.
    #[tokio::test]
    async fn u2_1d_a_plan_error_is_counted_once() {
        let (server, _b, tenant, label_cache, _) = setup().await;
        let route = memory_route(NOW_MS - HOUR);
        let engine = engine_over(&server, label_cache, metrics_config())
            .await
            .with_recent(Arc::clone(&route));
        let expr = pulsus_promql::parse(r#""s""#).expect("parses");
        let got = engine
            .query(&tenant, &expr, &range(NOW_MS - HOUR, NOW_MS))
            .await;
        assert!(got.is_err(), "{got:?}");
        assert_eq!(route.range_outcome_total(Outcome::Error), 1);
        assert_eq!(route.outcome_total(Outcome::Error), 0);
        assert_eq!(engine.recent_outcome(), Some(Outcome::Error));
        assert_eq!(calls(), 1, "planner calls");
    }

    /// **V2-6** (issue #989 step 2.2): a plan error with the memory route on,
    /// evaluated from its whole request, is counted once and planned once;
    /// the whole request's facts give the planning error as the base did.
    #[tokio::test]
    async fn v2_6_a_plan_error_is_kept_with_the_whole_request() {
        let (server, _b, tenant, label_cache, _) = setup().await;
        let route = memory_route(NOW_MS - HOUR);
        let engine = engine_over(&server, label_cache, metrics_config())
            .await
            .with_recent(Arc::clone(&route));
        let expr = pulsus_promql::parse(r#""s""#).expect("parses");
        let params = range(NOW_MS - HOUR, NOW_MS);
        let whole = engine.compile_whole(&expr, &params);
        let got = engine.query_whole(&tenant, &expr, &whole, &params).await;
        assert!(got.is_err(), "{got:?}");
        assert_eq!(route.range_outcome_total(Outcome::Error), 1);
        assert_eq!(calls(), 1, "planner calls");
        let facts = engine.compile_whole(&expr, &params).facts();
        assert_eq!(
            facts.map_err(|e| e.to_string()),
            Err(V2_6_ERROR.to_string())
        );
    }

    /// V2-6: `plan_facts`' error text for `"s"` on the base (1187979d).
    const V2_6_ERROR: &str =
        "promql: not yet supported: invalid expression type \"string\" for range query";

    /// **U2-1 (e)**: a query that passes the checks before the slot, is
    /// declined by its resolution (the cache's last pass is long before the
    /// request), then read from storage, plans once.
    #[tokio::test]
    async fn u2_1e_a_query_declined_after_the_slot_plans_once() {
        let (server, _b, tenant, label_cache, before) = setup().await;
        let now = now();
        let route = memory_route(now - HOUR);
        let engine = engine_over(&server, label_cache, metrics_config())
            .await
            .with_recent(Arc::clone(&route));
        run(&engine, &tenant, r#"m{job="x"}"#, &instant(now)).await;
        assert_eq!(route.resolutions(), 1, "the memory route resolved");
        assert_eq!(route.outcome_total(Outcome::Resolution), 1);
        assert_eq!(calls(), 1, "planner calls");
        assert!(!since(&server, before).is_empty(), "the storage path ran");
    }

    /// **U2-8 (code review r1, finding 5)**: an evaluation tries the memory
    /// route its compile chose to serve, and no other: an engine with no
    /// route of its own still dispatches the compiled verdict, which counts
    /// the decline on that route.
    #[tokio::test]
    async fn u2_8_the_compiled_route_dispatches_the_memory_verdict() {
        let (server, _b, tenant, label_cache, before) = setup().await;
        let route = memory_route(NOW_MS - HOUR);
        let engine = engine_over(&server, label_cache, metrics_config()).await;
        let expr = pulsus_promql::parse(r#"{job="x"}"#).expect("parses");
        let params = instant(NOW_MS);
        let whole = engine.compile_whole(&expr, &params);
        let front = engine.compile_front(
            &tenant,
            &expr,
            &whole,
            &params,
            super::super::compiled::MemoryMode::Serve(&route),
        );
        let _ = engine.query_inner_facts(front, None, None).await;
        assert_eq!(route.outcome_total(Outcome::Resolution), 1);
        assert_eq!(engine.recent_outcome(), Some(Outcome::Resolution));
        assert!(!since(&server, before).is_empty(), "the storage path ran");
    }

    /// **U2-2**: #987's retry reads the compile's clock: a window ending
    /// after it is listed by the cache, one ending at it sends statement 1.
    #[tokio::test(flavor = "multi_thread")]
    async fn u2_2_the_retry_reads_the_compiled_clock() {
        let params = future(NOW_MS);
        for (now, after) in [(NOW_MS, true), (params.end_ms, false)] {
            let server = StubServer::start(Mode::Code(60));
            let cache_server = StubServer::start(Mode::Code(60));
            let tenant = tenant(None);
            let engine = engine_over(
                &server,
                cache_at(&cache_server, held(3), &tenant, NOW_MS, cache_config()).await,
                metrics_config(),
            )
            .await
            .explain_only()
            .with_now_ms(now);
            let expr = pulsus_promql::parse(r#"m{job="x"}"#).expect("parses");
            let answer = engine
                .query_explain_only(&tenant, &expr, &params, None, false)
                .await
                .expect("lists");
            let sent: Vec<String> = answer.statements.into_iter().map(|s| s.sql).collect();
            assert_eq!(sent.len(), 1, "now {now}: {sent:#?}");
            // The stage's text, where the base writes it: its `sql` field.
            let notes: Vec<String> = answer
                .explain
                .stages
                .iter()
                .filter(|s| s.name == "series_resolution")
                .map(|s| s.sql.clone())
                .collect();
            let noted = notes
                .iter()
                .any(|s| s.contains("3 matching series (end after now)"));
            if after {
                assert!(
                    (0..3).all(|k| sent[0].contains(&held_lit(k))),
                    "now {now}: {}",
                    sent[0]
                );
                assert!(!sent[0].contains("metric_series"), "{}", sent[0]);
                assert!(noted, "now {now}: {notes:#?}");
            } else {
                assert!(is_lookup(&sent[0]), "now {now}: {}", sent[0]);
                assert!(!noted, "now {now}: {notes:#?}");
            }
        }
    }
    // -- #989 P4a, T-P4a-15: the whole request counted, rows answered ------

    /// One T-P4a-15 case: the stub's replies, the cache's residents (metric
    /// `m`, fingerprint `FP + 50,000 + k`, labels per series), whether
    /// shape A is pushed, and the query over `whole_grid()`.
    struct WholeCase {
        stub: Mode,
        residents: Vec<Vec<(&'static str, String)>>,
        push: bool,
        query: &'static str,
    }

    /// `[NOW_MS − 6 h, NOW_MS]` at 60 s: 361 steps, inside the cache's 24 h.
    fn whole_grid() -> MetricQueryParams {
        range(NOW_MS - 6 * HOUR, NOW_MS)
    }

    /// A pushed range statement's header, `RangeAggRow`'s columns.
    fn whole_agg_header() -> Vec<(&'static str, &'static str)> {
        vec![
            ("gid", "Array(Tuple(String, String))"),
            ("gi", "UInt32"),
            ("agg", "Nullable(Float64)"),
        ]
    }

    /// The aggregate's rows: one per `(key value, gi, agg)` under label
    /// `key`; `None` names a group without a value.
    fn range_agg_rows<Agg: Into<Option<f64>>>(
        key: &str,
        rows: impl Iterator<Item = (String, u32, Agg)>,
    ) -> Reply {
        let mut out = Vec::new();
        for (key_value, gi, agg) in rows {
            leb(&mut out, 1);
            string(&mut out, key);
            string(&mut out, &key_value);
            out.extend_from_slice(&gi.to_le_bytes());
            let agg = agg.into();
            out.push(u8::from(agg.is_none()));
            if let Some(agg) = agg {
                out.extend_from_slice(&agg.to_le_bytes());
            }
        }
        Reply::Rows(whole_agg_header(), out)
    }

    /// The value scale of tenant `org`: `t2` reads the same series with
    /// every value doubled.
    fn scale(org: Option<&str>) -> f64 {
        if org.is_some() { 2.0 } else { 1.0 }
    }

    /// Pod `pod`'s first sample: pods start 10.8 s apart over the 6 h.
    fn pod_start(pod: usize) -> i64 {
        NOW_MS - 6 * HOUR + pod as i64 * 10_800
    }

    /// Pod `pod`'s grid indexes with a rate: from its second sample to five
    /// minutes after its fortieth, within the grid.
    fn pod_steps(pod: usize) -> std::ops::RangeInclusive<u32> {
        let off = pod_start(pod) - (NOW_MS - 6 * HOUR);
        let lo = (off + 15_000 + 59_999) / 60_000;
        let hi = ((off + 39 * 15_000 + 300_000 - 1) / 60_000).min(360);
        lo as u32..=hi as u32
    }

    /// A: `sum by (job) (rate(m[5m]))`, shape A pushed: 2,000 series in 200
    /// jobs; the statement answers 200 groups at each of the 361 steps.
    fn whole_a(org: Option<&str>) -> WholeCase {
        let scale = scale(org);
        let rows = (0..200u32).flat_map(move |group| {
            (0..361u32).map(move |gi| {
                (
                    format!("j{group}"),
                    gi,
                    f64::from(gi * 7 + group) / 8.0 * scale,
                )
            })
        });
        WholeCase {
            stub: Mode::Route {
                prefix: "",
                reply: range_agg_rows("job", rows.clone()),
                otherwise: range_agg_rows("job", rows),
            },
            residents: (0..2_000)
                .map(|k| vec![("job", format!("j{}", k % 200)), ("i", k.to_string())])
                .collect(),
            push: true,
            query: "sum by (job) (rate(m[5m]))",
        }
    }

    /// AS: `sum by (pod) (rate(m[5m]))`, shape A pushed: 2,000 pods of ten
    /// minutes each; one group a pod, answered at its own steps only.
    fn whole_as(org: Option<&str>) -> WholeCase {
        let scale = scale(org);
        // Every pod's group is named, the one without a step too: the groups
        // are numbered by them.
        let rows = (0..2_000usize).flat_map(move |pod| {
            let steps = pod_steps(pod).map(move |gi| {
                (
                    format!("p{pod}"),
                    gi,
                    Some((pod as f64 + f64::from(gi)) / 4.0 * scale),
                )
            });
            std::iter::once((format!("p{pod}"), 0, None)).chain(steps)
        });
        WholeCase {
            stub: Mode::Route {
                prefix: "",
                reply: range_agg_rows("pod", rows.clone()),
                otherwise: range_agg_rows("pod", rows),
            },
            residents: (0..2_000).map(|k| vec![("pod", format!("p{k}"))]).collect(),
            push: true,
            query: "sum by (pod) (rate(m[5m]))",
        }
    }

    /// Paired sample rows of residents `FP + 50,000 + k`.
    fn whole_samples(rows: impl Iterator<Item = (usize, i64, f64)>) -> Reply {
        let rows: Vec<(u128, i64, f64)> = rows
            .map(|(k, t, v)| (FP + 50_000 + k as u128, t, v))
            .collect();
        paired_rows(&rows)
    }

    /// SF: `sum by (instance) (rate(m[5m]))`, push off: 300 counters every
    /// 15 s over the grid and its lookback, read as samples and evaluated
    /// in process.
    fn whole_sf(org: Option<&str>) -> WholeCase {
        let scale = scale(org);
        let from = NOW_MS - 6 * HOUR - 300_000;
        let samples = (6 * HOUR + 300_000) / 15_000;
        let rows = (0..300usize).flat_map(move |series| {
            (0..samples).map(move |j| {
                (
                    series,
                    from + 15_000 + j * 15_000,
                    (j * (1 + series as i64 % 7)) as f64 * scale,
                )
            })
        });
        WholeCase {
            stub: Mode::Route {
                prefix: "",
                reply: whole_samples(rows.clone()),
                otherwise: whole_samples(rows),
            },
            residents: (0..300)
                .map(|k| vec![("instance", format!("n{k}"))])
                .collect(),
            push: false,
            query: "sum by (instance) (rate(m[5m]))",
        }
    }

    /// SFS: `sum by (pod) (rate(m[5m]))`, push off: 2,000 pods of 40
    /// samples each.
    fn whole_sfs(org: Option<&str>) -> WholeCase {
        let scale = scale(org);
        let rows = (0..2_000usize).flat_map(move |pod| {
            (0..40i64).map(move |j| {
                (
                    pod,
                    pod_start(pod) + j * 15_000,
                    (j * 3 + pod as i64) as f64 * scale,
                )
            })
        });
        WholeCase {
            stub: Mode::Route {
                prefix: "",
                reply: whole_samples(rows.clone()),
                otherwise: whole_samples(rows),
            },
            residents: (0..2_000).map(|k| vec![("pod", format!("p{k}"))]).collect(),
            push: false,
            query: "sum by (pod) (rate(m[5m]))",
        }
    }

    /// SB: shape B over 2,000 short pods, one series a group, push off
    /// (issue #989 step P4a pushes it when on): the sample read and the
    /// in-process fold, no pushed node.
    fn whole_sb(org: Option<&str>) -> WholeCase {
        WholeCase {
            push: false,
            query: "max by (pod) (m)",
            ..whole_sfs(org)
        }
    }

    /// An answer as one line: its series, points, and a 64-bit FNV-1a over
    /// every label, every point's step and value bits, in order, and the
    /// annotations' text.
    fn whole_answer(
        query: &str,
        got: Result<(crate::QueryResult, pulsus_promql::Annotations), crate::ReadError>,
    ) -> String {
        let (series, annotations) = match got {
            Ok((crate::QueryResult::Matrix(v), a)) if !v.is_empty() => (v, a),
            other => panic!("{query}: want a matrix with series, got {other:?}"),
        };
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        let mut eat = |bytes: &[u8]| {
            for byte in bytes {
                hash = (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3);
            }
        };
        let mut points = 0;
        for one_series in &series {
            for (key, text) in &one_series.labels {
                eat(key.as_bytes());
                eat(&[0]);
                eat(text.as_bytes());
                eat(&[0]);
            }
            for (time_ms, value) in &one_series.points {
                eat(&time_ms.to_le_bytes());
                eat(&value.to_bits().to_le_bytes());
            }
            eat(&[1]);
            points += one_series.points.len();
        }
        eat(format!("{annotations:?}").as_bytes());
        format!("series={} points={points} digest={hash:016x}", series.len())
    }

    /// What one T-P4a-15 case did in one tenant: every metered run's
    /// values, the statements of the last run, and the answer line.
    struct Whole {
        runs: Vec<(Phased, u64)>,
        sent: Vec<String>,
        answer: String,
    }

    /// `case` for tenant `org`, metered from the call into the engine to
    /// the answer returned, on every thread of the request: the test's
    /// thread and its runtime's blocking thread join one meter, the
    /// stub's replies are paced, and the client holds one connection.
    /// Three unmetered runs, then `series` metered runs, every one answering
    /// the same.
    fn whole(case: WholeCase, org: Option<&'static str>, series: usize) -> Whole {
        use super::super::pass_failure_tests::cache_config;
        use super::super::promql_recent::tests::alloc_meter::Shared;
        use super::super::stub_server::Pace;
        use std::sync::atomic::{AtomicI64, Ordering};
        let meter = Shared::leak();
        meter.join();
        let pace = Arc::new(Pace::default());
        let (parks, unparks) = (Arc::clone(&pace), Arc::clone(&pace));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            // One blocking thread, made in the first unmetered run and
            // kept: no metered run starts a thread.
            .max_blocking_threads(1)
            .thread_keep_alive(std::time::Duration::from_secs(3_600))
            .on_thread_start(move || meter.join())
            .on_thread_park(move || parks.before_park())
            .on_thread_unpark(move || unparks.after_unpark())
            .build()
            .expect("a runtime");
        rt.block_on(async move {
            let server = StubServer::start_paced(case.stub, pace);
            let cache_server = StubServer::start(Mode::Code(60));
            let tenant = tenant(org);
            let mut config = cache_config();
            config.cache_max_series = 50_000;
            let label_cache =
                cache_at(&cache_server, Some(case.residents), &tenant, NOW_MS, config).await;
            let cfg = metrics_config();
            let live = Arc::new(AtomicI64::new(0));
            let seen = Arc::clone(&live);
            let client = pulsus_clickhouse::ChClient::new(pulsus_clickhouse::ChConnConfig {
                endpoints: vec![pulsus_clickhouse::ChEndpoint {
                    host: "127.0.0.1".to_string(),
                    http_port: server.addr.port(),
                    zone: None,
                }],
                database: "default".to_string(),
                pool_size: 1,
                query_timeout: std::time::Duration::from_secs(5),
                ..pulsus_clickhouse::ChConnConfig::default()
            })
            .await
            .expect("connect to the stub");
            let engine = MetricsEngine::new(client, label_cache, cfg)
                .with_after_resolution(Arc::new(move || {
                    meter.phase(1);
                    Box::pin(async {})
                }))
                .with_after_split(Arc::new(move || meter.phase(2)))
                .with_after_loop(Arc::new(move || {
                    seen.store(meter.live(), Ordering::Relaxed)
                }));
            let engine = if case.push {
                engine
            } else {
                engine.without_push()
            };
            let expr = pulsus_promql::parse(case.query).expect("parses");
            let params = whole_grid();
            let answer = whole_answer(case.query, engine.query(&tenant, &expr, &params).await);
            for _ in 1..3 {
                assert_eq!(
                    whole_answer(case.query, engine.query(&tenant, &expr, &params).await),
                    answer
                );
            }
            // Each client's pool sweep task (pulsus-clickhouse tls.rs
            // `SweepTimer`: the engine's and the label cache's) allocates
            // once a second by the clock; learned while idle, they are not
            // counted.
            meter.learn(true);
            tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
            meter.learn(false);
            assert_eq!(
                meter.background(),
                2,
                "{}: the two pools' sweep tasks",
                case.query
            );
            let mut runs = Vec::new();
            let mut sent = Vec::new();
            for _ in 0..series {
                let from = server.answered();
                live.store(i64::MIN, Ordering::Relaxed);
                meter.watch();
                let got = engine.query(&tenant, &expr, &params).await;
                let count = meter.count();
                let bytes = meter.bytes();
                let phases = meter.phase_peaks();
                let peak = meter.stop();
                assert_eq!(
                    whole_answer(case.query, got),
                    answer,
                    "{}: the same answer",
                    case.query
                );
                runs.push((
                    Phased {
                        count,
                        peak,
                        phases,
                        after_loop: live.load(Ordering::Relaxed),
                    },
                    bytes,
                ));
                sent = since(&server, from);
            }
            Whole { runs, sent, answer }
        })
    }

    /// One tenant's T-P4a-15 values on main (5395d7e3): every metered
    /// run's, and the answer line.
    struct WholeWant {
        org: Option<&'static str>,
        run: (Phased, u64),
        answer: &'static str,
    }

    /// `name` in both tenants: every metered run equal to main's, to the
    /// allocation and the byte; the answer main's; one statement, of the
    /// case's form, in the tenant.
    fn whole_check(name: &str, make: fn(Option<&str>) -> WholeCase, want: [WholeWant; 2]) {
        let mut failures = Vec::new();
        for expected in want {
            let case = make(expected.org);
            let form = if case.push && !case.query.starts_with("max") {
                "SELECT grouped[sn] AS g, gi,"
            } else {
                "FROM metric_samples"
            };
            let mut got = whole(case, expected.org, 3);
            let tn = expected.org.unwrap_or("");
            eprintln!("T-P4a-15 {name} '{tn}' {:?} {}", got.runs, got.answer);
            // A run off the row (the reply read in other pieces; seen in 3
            // of some 840 runs, on no fixed case) takes the three metered
            // runs once more; a change of the counted code moves every run.
            if got.runs.iter().any(|r| *r != expected.run) {
                got = whole(make(expected.org), expected.org, 3);
                eprintln!("T-P4a-15 {name} '{tn}' again {:?} {}", got.runs, got.answer);
            }
            for (i, run) in got.runs.iter().enumerate() {
                if *run != expected.run {
                    failures.push(format!(
                        "{name} '{tn}' run {i}: {run:?}, main {:?}",
                        expected.run
                    ));
                }
            }
            if got.answer != expected.answer {
                failures.push(format!(
                    "{name} '{tn}': {}, main {}",
                    got.answer, expected.answer
                ));
            }
            let tenant = format!("org_id = '{tn}'");
            if got.sent.len() != 1
                || !got
                    .sent
                    .iter()
                    .all(|s| s.contains(form) && s.contains(&tenant))
            {
                failures.push(format!("{name} '{tn}': statements {:#?}", got.sent));
            }
        }
        assert!(failures.is_empty(), "T-P4a-15:\n{}", failures.join("\n"));
    }

    /// **T-P4a-15** (A): a pushed range aggregate, 200 groups at 361 steps.
    #[test]
    fn t_p4a_15_a_dense_pushed_aggregate_allocates_as_main() {
        whole_check("A", whole_a, WHOLE_A);
    }

    /// **T-P4a-15** (AS): a pushed range aggregate over 2,000 short pods.
    #[test]
    fn t_p4a_15_as_sparse_pushed_aggregate_allocates_as_main() {
        whole_check("AS", whole_as, WHOLE_AS);
    }

    /// **T-P4a-15** (SF): series-first over 300 dense counters, push off.
    #[test]
    fn t_p4a_15_sf_dense_series_first_allocates_as_main() {
        whole_check("SF", whole_sf, WHOLE_SF);
    }

    /// **T-P4a-15** (SFS): series-first over 2,000 short pods, push off.
    #[test]
    fn t_p4a_15_sfs_sparse_series_first_allocates_as_main() {
        whole_check("SFS", whole_sfs, WHOLE_SFS);
    }

    /// **T-P4a-15** (SB): shape B in process (push off), one series a group.
    #[test]
    fn t_p4a_15_sb_shape_b_in_process_allocates_as_main() {
        whole_check("SB", whole_sb, WHOLE_SB);
    }

    const WHOLE_SB: [WholeWant; 2] = [
        want(
            None,
            45_454,
            20_451_525,
            6_389_990,
            [216_630, 208_746, 6_389_990],
            358_712,
            "series=2000 points=28963 digest=0df9e3d13dfe2b84",
        ),
        want(
            Some("t2"),
            45_454,
            20_451_539,
            6_389_990,
            [216_630, 208_746, 6_389_990],
            358_716,
            "series=2000 points=28963 digest=0f21e3071f7d40c4",
        ),
    ];

    const fn want(
        org: Option<&'static str>,
        count: u64,
        bytes: u64,
        peak: i64,
        phases: [i64; 3],
        after_loop: i64,
        answer: &'static str,
    ) -> WholeWant {
        WholeWant {
            org,
            run: (
                Phased {
                    count,
                    peak,
                    phases,
                    after_loop,
                },
                bytes,
            ),
            answer,
        }
    }

    /// T-P4a-15: the base's values (P4r, 11161be2): allocations, their bytes, the
    /// peak, each phase's peak, the live bytes after the loop; every
    /// metered run of every process agreeing, alone and beside the P4a
    /// build.
    /// Issue #989 step 7: A and AS name their 2,000 whole-listed series in
    /// the statement and write no fallback until it is sent: peaks
    /// unchanged; A count 242,893 → 242,897, bytes 30,032,281 → 30,783,772,
    /// live after the loop 470,926 → 376,512; AS count 114,727 → 118,731,
    /// bytes 13,137,317 → 14,013,598, live 368,026 → 275,602 (tenant `''`;
    /// `t2` the same shift).
    /// Issue #989 step 9a: a staged push and its result 8 bytes smaller (a
    /// node's continuations and its match join in place of its level-side
    /// list): A and AS bytes −72, live after the loop −32, in both tenants.
    /// Issue #989 step 9b-2: a series list sized before it is written, and a
    /// staged push that holds no written fallback: A and AS count −12,
    /// bytes −43,586, live after the loop −56, in both tenants.
    /// Issue #989 step 9b-4: a staged push holds no match join, 8 bytes
    /// smaller, and its dispatch 32: A and AS bytes −64, live after the loop
    /// −32, in both tenants.
    /// Issue #989 step 9b-6: a staged push's statement holds its set, 8 bytes
    /// smaller: A and AS bytes −32, live after the loop −32, in both tenants.
    /// Issue #989 step 9c: a statement's settings are built once, not copied
    /// to be sent: A and AS count −57, bytes −2,500; SF, SFS and SB count
    /// −54, bytes −2,402; SF's and SB's peak −2,602.
    /// Issue #989 step P5a: a staged node has room for its selector's unsent
    /// read: A and AS bytes +16, in both tenants; count and peak unchanged.
    /// Issue #989 step P7b: a node's join is boxed: A and AS bytes −544, the
    /// first two phases −704, live after the loop −640, in both tenants;
    /// count and peak unchanged.
    /// Issue #989 step P8a: A's and AS's series are numbered and sent as a
    /// table beside the statement, and their rows are read a run at a time
    /// under a number: A count 242,827 → 15,830, bytes 30,736,981 →
    /// 25,840,228, peak 7,182,122 → 3,864,317; AS 118,661 → 26,560,
    /// 13,966,807 → 12,357,028, 3,557,146 → 2,289,990, and live after the
    /// loop, the numbers held, 274,917 → 334,719. The drain's meter 32 bytes
    /// smaller: SF's, SFS's and SB's bytes −64, SF's and SB's peak −48.
    /// Issue #989 step P8a, second part: a verdict holds its place once: A and
    /// AS bytes, the first two phases and live after the loop −32, A's peak
    /// too, in both tenants; count unchanged.
    /// Step P7a: a pushed function holds its number: the list of verdicts +96,
    /// the first two phases with it; three allocations more, of a statement's
    /// parts; A's peak +80, live after the loop +64, in both tenants. AS's
    /// peak is where it was.
    /// Issue #989 step P8b: a node has room for a pair's match and its
    /// statement is put together from parts: A and AS count +11, bytes +204,
    /// the first two phases +64, live after the loop +20, in both tenants;
    /// A's peak −372, AS's where it was.
    /// Issue #989 step P8a2: every aggregate's explain entry begins with its
    /// stages: A and AS count +10, bytes +10,562 (+10,568 in `t2`); a node is
    /// smaller: the first two phases −32, live after the loop −352, A's peak
    /// −1,896.
    /// Issue #989 step P8b2: A and AS bytes +72 over the whole request, in both
    /// tenants; count, phases, peak and live after the loop unchanged.
    /// Issue #990: a sample is held once, in its series, as its row arrives:
    /// SF's peak 61,637,860 → 33,949,128, SFS's 23,585,408 → 22,427,072,
    /// SB's 13,828,642 → 6,389,350, and the bytes allocated less than half
    /// for SF and SB; each series' list grows on its own, 563 to 3,967
    /// allocations more. A and AS read no sample here: bytes +520, A's peak
    /// +136.
    /// Issue #1120, in cursors ([`Phased`]): each allocates 10 more, a fetch's
    /// 8 and its statement's 2. SF's and SB's peak holds all 10, A's the
    /// pushed node's 2, AS's and SFS's none.
    /// Issue #873: A and AS allocate one more, 707 bytes in all, A's peak is
    /// 128 higher and both hold 224 more after the loop: what a comparison
    /// tells of each argument.
    /// Issue #873: a node's staged record is 8 bytes smaller and its rows'
    /// reader 16 larger, for a comparison's two arguments: A and AS bytes +240,
    /// live after the loop −32, in both tenants.
    const WHOLE_A: [WholeWant; 2] = [
        want(
            None,
            15_871,
            25_856_940,
            3_862_561,
            [320_550, 312_666, 3_862_561],
            365_872,
            "series=200 points=72200 digest=c650259d1e065f02",
        ),
        want(
            Some("t2"),
            15_871,
            25_856_982,
            3_862_561,
            [320_550, 312_666, 3_862_561],
            365_876,
            "series=200 points=72200 digest=7bdb0f8dbbab9988",
        ),
    ];
    const WHOLE_AS: [WholeWant; 2] = [
        want(
            None,
            26_601,
            12_373_740,
            2_290_006,
            [217_650, 209_766, 2_290_006],
            334_172,
            "series=1999 points=28443 digest=b1e99c826a630e31",
        ),
        want(
            Some("t2"),
            26_601,
            12_373_782,
            2_290_006,
            [217_650, 209_766, 2_290_006],
            334_176,
            "series=1999 points=28443 digest=88bef2e16714bddd",
        ),
    ];
    const WHOLE_SF: [WholeWant; 2] = [
        want(
            None,
            11_549,
            96_204_674,
            33_949_768,
            [35_240, 34_156, 33_949_768],
            52_706,
            "series=300 points=108300 digest=51ff48849a7e36c0",
        ),
        want(
            Some("t2"),
            11_549,
            96_204_688,
            33_949_768,
            [35_240, 34_156, 33_949_768],
            52_710,
            "series=300 points=108300 digest=6729fcd5ea42fc60",
        ),
    ];
    const WHOLE_SFS: [WholeWant; 2] = [
        want(
            None,
            47_168,
            39_395_657,
            22_427_072,
            [216_630, 208_746, 22_427_072],
            358_712,
            "series=1999 points=27944 digest=f0ca643b8c66ed01",
        ),
        want(
            Some("t2"),
            47_168,
            39_395_671,
            22_427_072,
            [216_630, 208_746, 22_427_072],
            358_716,
            "series=1999 points=27944 digest=a92d30db73cafce1",
        ),
    ];

    // ---- Issue #989 step 6.4a: a breach refuses its phase, nothing sent ----

    /// `case` run once through the engine with the test alteration
    /// `(needles, from, to)` set on this thread; its result and every
    /// statement sent, counted from before the engine is built.
    async fn altered_run(
        case: MeterCase,
        needles: &[&str],
        from: &str,
        to: &str,
    ) -> (Result<(), crate::ReadError>, Vec<String>) {
        let server = StubServer::start(case.stub);
        let before = server.answered();
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache =
            cache_labelled(&cache_server, &case.residents, case.cap, case.labels).await;
        let mut engine = engine_over(&server, label_cache, metrics_config()).await;
        if let Some(levels) = case.levels {
            let slot = LevelSlot::new();
            slot.set(levels);
            engine = engine.with_rollup_levels(Arc::new(slot));
        }
        let expr = pulsus_promql::parse(case.query).expect("parses");
        super::super::render::alteration::set(needles, from, to);
        let got = engine
            .query(&tenant(None), &expr, &case.params)
            .await
            .map(|_| ());
        super::super::render::alteration::clear();
        (got, since(&server, before))
    }

    fn tenancy_breach(got: &Result<(), crate::ReadError>) -> bool {
        use super::super::render::check::{Breach, Rule};
        matches!(
            got,
            Err(crate::ReadError::Contract(Breach {
                rule: Rule::Tenancy,
                ..
            }))
        )
    }

    /// A series' literal, as the cache lists resident `resident`.
    fn resident_lit(resident: usize) -> String {
        format!("'{}'", FP + 60_000 + resident as u128)
    }

    /// The shape A sentinel row that counts one histogram sample (F6).
    fn one_histogram_sample() -> Reply {
        let mut rows = vec![1u8, 0, 0];
        rows.extend_from_slice(&0u32.to_le_bytes());
        rows.push(0);
        rows.extend_from_slice(&1.0f64.to_le_bytes());
        Reply::Rows(
            vec![
                ("gid", "Array(Tuple(String, String))"),
                ("gi", "UInt32"),
                ("agg", "Nullable(Float64)"),
            ],
            rows,
        )
    }

    /// **T64-3** (issue #989 step 6.4a): a breach refuses its phase before
    /// anything of it is sent. (a) S3-3's fixture, `n`'s listed chunk given
    /// another tenant: the merged read is not sent. (b) T4-3 (b)'s two raw
    /// join sides, the node's statement counting a histogram sample (F6),
    /// `n`'s fallback given another tenant: the node's statement is sent and
    /// neither fallback is (issue #989 step 7: a raw side's fallback is
    /// written, and its phase checked, when it is sent).
    #[tokio::test]
    async fn t64_3_a_read_phase_breach_sends_nothing() {
        let mut failures = Vec::new();
        let id = resident_lit(1);
        let (got, sent) = altered_run(
            hit_case(),
            &[&id, "fingerprint IN ("],
            "org_id = ''",
            "org_id = 't9'",
        )
        .await;
        if !tenancy_breach(&got) || !sent.is_empty() {
            failures.push(format!("(a): {got:?}, {} sent", sent.len()));
        }
        let (_, shape_b) = push_cases()
            .into_iter()
            .find(|(k, _)| *k == "b")
            .expect("T4-3 (b)");
        let histogram_case = MeterCase {
            stub: Mode::Script(vec![
                one_histogram_sample(),
                Reply::Empty(paired_header()),
                Reply::Empty(paired_header()),
            ]),
            ..shape_b
        };
        let id = resident_lit(200);
        let (got, sent) = altered_run(
            histogram_case,
            &[&id, "fingerprint IN ("],
            "org_id = ''",
            "org_id = 't9'",
        )
        .await;
        if !tenancy_breach(&got) || sent.len() != 1 || !sent[0].contains(PAIR_TEXT) {
            failures.push(format!("(b): {got:?}, {} sent", sent.len()));
        }
        assert!(failures.is_empty(), "T64-3:\n{}", failures.join("\n"));
    }

    /// **T9a-4** (issue #989 step 9a): T4-3 (b)'s raw join node, its own
    /// statement given another tenant, is refused with the read phase:
    /// nothing is sent (`Phase::Read` checks every staged node's
    /// statements).
    #[tokio::test]
    async fn t9a_4_a_pushed_statement_breach_sends_nothing() {
        let (_, shape_b) = push_cases()
            .into_iter()
            .find(|(k, _)| *k == "b")
            .expect("T4-3 (b)");
        let (got, sent) = altered_run(shape_b, &[PAIR_TEXT], "org_id = ''", "org_id = 't9'").await;
        assert!(
            tenancy_breach(&got) && sent.is_empty(),
            "T9a-4: {got:?}, {} sent",
            sent.len()
        );
    }

    /// **U7-8** (issue #989 step 7): T4-3 (a)'s raw range node, its
    /// statement counting a histogram sample (F6), sends its fallback,
    /// written then: byte for byte the read `rate(m[5m])` sends.
    #[tokio::test]
    async fn u7_8_a_raw_fallback_is_written_when_it_is_sent() {
        let shape_a = || {
            push_cases()
                .into_iter()
                .find(|(k, _)| *k == "a")
                .expect("T4-3 (a)")
                .1
        };
        let pushed = MeterCase {
            stub: Mode::Script(vec![one_histogram_sample(), Reply::Empty(paired_header())]),
            ..shape_a()
        };
        let (got, sent) = altered_run(pushed, &[], "\u{1}", "\u{1}").await;
        assert!(got.is_ok(), "{got:?}");
        assert_eq!(sent.len(), 2, "the node, then its fallback: {sent:#?}");
        assert!(sent[0].contains(" AS grouped"), "{}", sent[0]);
        let plain = MeterCase {
            stub: Mode::Script(vec![Reply::Empty(paired_header())]),
            query: "rate(m[5m])",
            ..shape_a()
        };
        let (got, want) = altered_run(plain, &[], "\u{1}", "\u{1}").await;
        assert!(got.is_ok(), "{got:?}");
        assert_eq!(want.len(), 1, "{want:#?}");
        assert_eq!(sent[1], want[0], "the fallback is today's read");
    }

    /// **T64-7**: S3-5 (b)'s fixture, `n`'s split lookup given another
    /// tenant: refused before the lookup is sent, and no read with the
    /// lookup inside follows.
    #[tokio::test]
    async fn t64_7_a_lookup_phase_breach_sends_nothing() {
        // The needles hold only in the split lookup's own text (its
        // `LIMIT` is the cap plus one), not in the read that nests the
        // lookup when it fails, so only the lookup phase sees the breach.
        let (got, sent) = altered_run(
            mixed_case(),
            &["SELECT fingerprint, any(name)", "LIMIT 257"],
            "org_id = ''",
            "org_id = 't9'",
        )
        .await;
        assert!(
            tenancy_breach(&got) && sent.is_empty(),
            "T64-7: {got:?}, sent {sent:#?}"
        );
    }

    /// **T64b-3** (issue #989 step 6.4b): a window breach in the read phase
    /// refuses the phase before anything of it is sent: S3-3's fixture,
    /// `n`'s listed chunk without its lower bound (the bound and the ` AND `
    /// after it, so the text stays valid and the window rule is the only
    /// breach); the merged read is not sent.
    #[tokio::test]
    async fn t64b_3_a_read_without_its_window_sends_nothing() {
        use super::super::render::check::{Breach, Rule};
        let id = resident_lit(1);
        let (got, sent) = altered_run(
            hit_case(),
            &[&id, "fingerprint IN ("],
            "unix_milli > 1764995800000 AND ",
            "",
        )
        .await;
        assert!(
            matches!(
                got,
                Err(crate::ReadError::Contract(Breach {
                    rule: Rule::Window,
                    ..
                }))
            ) && sent.is_empty(),
            "T64b-3: {got:?}, {} sent",
            sent.len()
        );
    }

    /// One `hist_n` row (arm 4, `t` the count), as a routed statement
    /// answers it.
    fn rr_hist_reply(now: i64) -> Reply {
        let mut out = Vec::new();
        out.push(4u8);
        out.extend_from_slice(&0u128.to_le_bytes());
        out.extend_from_slice(&now.to_le_bytes());
        out.extend_from_slice(&0i64.to_le_bytes());
        for aggregate in [0f64; 4] {
            out.extend_from_slice(&aggregate.to_le_bytes());
        }
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&0f64.to_le_bytes());
        out.push(0);
        leb(&mut out, 0);
        string(&mut out, "");
        out.extend_from_slice(&0u32.to_le_bytes());
        Reply::Rows(routed_header(), out)
    }

    /// The raw re-read fixture (T64-11, T64-13): three routed selectors at
    /// the 720 s level; `h`'s routed statement answers a histogram count of
    /// 1, every other statement no rows, so `m` and `o` (200 listed series
    /// each) are read again raw: two re-read statements.
    const RR_Q: &str = "max_over_time(m[12m]) + max_over_time(o[12m]) + max_over_time(h[12m])";

    /// `h`'s routed statement's opening.
    const RR_PREFIX: &str = "WITH ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = '' AND ((fingerprint IN ('9060401')";

    fn rr_case() -> MeterCase {
        MeterCase {
            stub: Mode::Route {
                prefix: RR_PREFIX,
                reply: rr_hist_reply(1),
                otherwise: Reply::Empty(routed_header()),
            },
            residents: (0..200)
                .map(|k| ("m", k))
                .chain((200..400).map(|k| ("o", k)))
                .chain([("h", 400)])
                .collect(),
            labels: &[],
            cap: 1_000,
            levels: Some(Levels {
                levels: vec![Level {
                    res_ms: 720_000,
                    table: "metric_samples_720s".to_string(),
                    from_ms: 0,
                }],
                shards: 1,
                counter_buckets: 0,
            }),
            query: RR_Q,
            params: MetricQueryParams {
                start_ms: ROUTED_END - 4 * HOUR,
                end_ms: ROUTED_END,
                step_ms: 720_000,
                peer_view: None,
            },
        }
    }

    /// A raw re-read statement: its opening.
    fn is_reread(text: &str) -> bool {
        text.starts_with("SELECT arm")
    }

    /// **T64-11**: `o`'s raw re-read given another tenant: refused before
    /// any re-read is sent; `m`'s, built first and valid, is not sent
    /// either.
    #[tokio::test]
    async fn t64_11_a_raw_reread_breach_sends_no_reread() {
        let id = resident_lit(200);
        let (got, sent) = altered_run(
            rr_case(),
            &["FROM (\n  SELECT toUInt8(3)", &id],
            "org_id = ''",
            "org_id = 't9'",
        )
        .await;
        let rereads = sent.iter().filter(|s| is_reread(s)).count();
        assert!(
            tenancy_breach(&got) && rereads == 0,
            "T64-11: {got:?}, {rereads} re-reads sent"
        );
    }

    /// T64-13: the raw re-read stage's peak and allocations on the base
    /// (9255c818 with the seam only, plan-6.4.md.r13 §3: five rounds, the
    /// most of three runs' peaks and the least of their counts, plain and
    /// explained alike).
    const RR_BASE_PEAK: i64 = 58_857;
    const RR_BASE_COUNT: u64 = 796;

    /// How many times `BEFORE_AGAIN` fired on this thread.
    fn rr_fired() -> &'static std::sync::atomic::AtomicUsize {
        static FIRED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        &FIRED
    }

    /// **T64-13**: the raw re-read stage, metered from `BEFORE_AGAIN` to the
    /// query's end, holds no more than the base: each re-read is built,
    /// checked and dropped before the join, never held in a list.
    #[tokio::test]
    async fn t64_13_the_reread_stage_holds_what_the_base_holds() {
        use super::super::promql_recent::tests::alloc_meter;
        use std::sync::atomic::Ordering;
        let case = rr_case();
        let server = StubServer::start(case.stub);
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache =
            cache_labelled(&cache_server, &case.residents, case.cap, case.labels).await;
        let slot = LevelSlot::new();
        slot.set(case.levels.expect("levels"));
        let engine = engine_over(&server, label_cache, metrics_config())
            .await
            .with_rollup_levels(Arc::new(slot));
        super::super::exec::BEFORE_AGAIN.with(|hook| {
            *hook.borrow_mut() = Some(Arc::new(|| {
                rr_fired().fetch_add(1, Ordering::SeqCst);
                alloc_meter::watch();
            }))
        });
        let tenant = tenant(None);
        let expr = pulsus_promql::parse(RR_Q).expect("parses");
        let mut failures = Vec::new();
        for explained in [false, true] {
            let run = || async {
                if explained {
                    engine
                        .query_explained(&tenant, &expr, &case.params)
                        .await
                        .map(|(r, _, _)| r)
                } else {
                    engine
                        .query(&tenant, &expr, &case.params)
                        .await
                        .map(|(r, _)| r)
                }
            };
            run().await.expect("answers");
            let _ = alloc_meter::stop();
            let mut best: Option<(i64, u64)> = None;
            for _ in 0..3 {
                let from = server.answered();
                let fired = rr_fired().load(Ordering::SeqCst);
                let got = run().await;
                let count = alloc_meter::count();
                let peak = alloc_meter::stop();
                got.expect("answers");
                let rereads = since(&server, from).iter().filter(|s| is_reread(s)).count();
                if rr_fired().load(Ordering::SeqCst) != fired + 1 || rereads != 2 {
                    failures.push(format!(
                        "explained {explained}: the hook fired {} times, {rereads} re-reads",
                        rr_fired().load(Ordering::SeqCst) - fired
                    ));
                }
                best = Some(best.map_or((peak, count), |(p, c)| (p.max(peak), c.min(count))));
            }
            let (peak, count) = best.expect("three runs");
            eprintln!("T64-13 explained {explained}: peak {peak}, allocations {count}");
            if peak > RR_BASE_PEAK || count > RR_BASE_COUNT + COUNT_NOISE {
                failures.push(format!(
                    "explained {explained}: peak {peak} (base {RR_BASE_PEAK}), allocations {count} (base {RR_BASE_COUNT})"
                ));
            }
        }
        super::super::exec::BEFORE_AGAIN.with(|h| *h.borrow_mut() = None);
        assert!(failures.is_empty(), "T64-13:\n{}", failures.join("\n"));
    }

    // -- P3-cut: a pushed level node whose sides list no series ------------

    /// The label cache of T4-3's residents (`m` 0–199, `n` 200–399, each
    /// `job="x"`) for both tenants.
    async fn p3cut_cache(cache_server: &StubServer) -> Arc<LabelCache> {
        let residents: Vec<(&str, usize)> = (0..200)
            .map(|k| ("m", k))
            .chain((200..400).map(|k| ("n", k)))
            .collect();
        let cache = cache_labelled(cache_server, &residents, 1_000, &[("job", "x")]).await;
        *cache.tenant_cache(&tenant(Some("t2"))).write_index() =
            labelled_index(&residents, &[("job", "x")]);
        cache
    }

    /// One explain-only run of `query` at the 720 s level over four hours, in
    /// `org`: the answer, and the pushed nodes it rendered.
    async fn p3cut_explain_only(
        query: &str,
        org: Option<&'static str>,
    ) -> (super::super::exec::ExplainOnly, usize) {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let slot = LevelSlot::new();
        slot.set(routed_case().levels.expect("a level"));
        let engine = engine_over(&server, p3cut_cache(&cache_server).await, metrics_config())
            .await
            .with_rollup_levels(Arc::new(slot))
            .explain_only();
        let params = MetricQueryParams {
            start_ms: ROUTED_END - 4 * HOUR,
            end_ms: ROUTED_END,
            step_ms: 720_000,
            peer_view: None,
        };
        let expr = pulsus_promql::parse(query).expect("parses");
        super::super::exec::NODE_RENDERS.with(|n| n.set(0));
        let answer = engine
            .query_explain_only(&tenant(org), &expr, &params, None, false)
            .await
            .expect("lists");
        let rendered = super::super::exec::NODE_RENDERS.with(|n| n.get());
        assert_eq!(
            server.answered() + cache_server.answered(),
            0,
            "{query}: explain-only sends nothing"
        );
        (answer, rendered)
    }

    /// **T-Pcut-7** (exec.rs): a level node on a range grid whose side lists
    /// no series is declined at staging, `declined: NoSeriesListed`, its
    /// statement never rendered; its side takes its routed read.
    #[tokio::test(flavor = "current_thread")]
    async fn t_pcut_7_an_empty_level_node_is_declined_at_staging() {
        let query = r#"sum(rate(m{job="missing"}[12m])) or vector(0)"#;
        let (answer, rendered) = p3cut_explain_only(query, None).await;
        let stages: Vec<(&str, &str)> = answer
            .explain
            .stages
            .iter()
            .map(|s| (s.name, s.sql.as_str()))
            .collect();
        assert!(
            stages.contains(&("pushed_aggregate", "declined: NoSeriesListed")),
            "{stages:#?}"
        );
        assert_eq!(rendered, 0, "the empty node's statement is never rendered");
    }

    /// **T-Pcut-10**: explain-only lists an empty level node's routed reads:
    /// c12miss and cee, both tenants. The stages: `pushed_aggregate`
    /// `declined: NoSeriesListed`, then one `rollup_piece` per side holding
    /// its routed statement; `undetermined` holds each side's selector entry
    /// and no node entry; one statement a side.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_pcut_10_explain_only_lists_an_empty_level_nodes_routed_reads() {
        let mut failures = Vec::new();
        for (id, query, sides) in [
            (
                "c12miss",
                r#"sum(rate(m{job="missing"}[12m])) or vector(0)"#,
                1usize,
            ),
            (
                "cee",
                r#"sum(rate(m{job="nope"}[12m]) / rate(n{job="nope"}[12m])) or vector(0)"#,
                2,
            ),
        ] {
            for org in [None, Some("t2")] {
                let head = format!("{id} {org:?}");
                let (answer, _) = p3cut_explain_only(query, org).await;
                let names: Vec<&str> = answer.explain.stages.iter().map(|s| s.name).collect();
                let declined = answer.explain.stages.iter().position(|s| {
                    s.name == "pushed_aggregate" && s.sql == "declined: NoSeriesListed"
                });
                let pieces: Vec<&str> = answer
                    .explain
                    .stages
                    .iter()
                    .filter(|s| s.name == "rollup_piece")
                    .map(|s| s.sql.as_str())
                    .collect();
                let first_piece = names.iter().position(|n| *n == "rollup_piece");
                if declined.is_none() || first_piece.is_none() || first_piece < declined {
                    failures.push(format!("{head}: stages {names:?}"));
                }
                if pieces.len() != sides || answer.statements.len() != sides {
                    failures.push(format!(
                        "{head}: {} pieces, {} statements, want {sides}",
                        pieces.len(),
                        answer.statements.len()
                    ));
                }
                for st in &answer.statements {
                    if !pieces.contains(&st.sql.as_str()) {
                        failures.push(format!("{head}: a statement no piece holds"));
                    }
                }
                let want: Vec<String> = (0..sides)
                    .map(super::super::explain::selector_entry)
                    .collect();
                let got = &answer.explain.undetermined;
                if want.iter().any(|w| !got.contains(w))
                    || got.iter().any(|u| u.starts_with("node "))
                {
                    failures.push(format!("{head}: undetermined {got:?}"));
                }
            }
        }
        assert!(failures.is_empty(), "T-Pcut-10:\n{}", failures.join("\n"));
    }

    /// Issue #989 step P9: a kept level node in a query found raw is
    /// pushed again on the raw route.
    mod p9 {
        use super::*;

        /// The 720 s level of T64-13's fixture.
        fn levels() -> Levels {
            Levels {
                levels: vec![Level {
                    res_ms: 720_000,
                    table: "metric_samples_720s".to_string(),
                    from_ms: 0,
                }],
                shards: 1,
                counter_buckets: 0,
            }
        }

        fn grid() -> MetricQueryParams {
            MetricQueryParams {
                start_ms: ROUTED_END - 4 * HOUR,
                end_ms: ROUTED_END,
                step_ms: 720_000,
                peer_view: None,
            }
        }

        /// A shape A row: `gid` one pair, `gi` 0, `agg` as given.
        fn sentinel(key: &str, value: &str, agg: f64) -> Vec<u8> {
            let mut out = Vec::new();
            leb(&mut out, 1);
            string(&mut out, key);
            string(&mut out, value);
            out.extend_from_slice(&0u32.to_le_bytes());
            out.push(0);
            out.extend_from_slice(&agg.to_le_bytes());
            out
        }

        fn range_header() -> Vec<(&'static str, &'static str)> {
            vec![
                ("gid", "Array(Tuple(String, String))"),
                ("gi", "UInt32"),
                ("agg", "Nullable(Float64)"),
            ]
        }

        /// A level node's reply whose `hist_n` row counts `count`.
        fn node_hist_n(count: f64) -> Reply {
            Reply::Rows(range_header(), sentinel("", "hist_n", count))
        }

        /// A raw node's reply whose histogram sentinel counts `count` (F6).
        fn node_histograms(count: f64) -> Reply {
            Reply::Rows(range_header(), sentinel("", "", count))
        }

        /// `m` 0–199 and `h` 400, each `job="x"`, in both tenants, at the
        /// cache cap `cap`.
        async fn cache(cache_server: &StubServer, cap: u64, series: usize) -> Arc<LabelCache> {
            let residents: Vec<(&str, usize)> = (0..series)
                .map(|k| ("m", k))
                .chain((200..200 + series).map(|k| ("n", k)))
                .chain([("h", 400)])
                .collect();
            let label_cache = cache_labelled(cache_server, &residents, cap, &[("job", "x")]).await;
            *label_cache.tenant_cache(&tenant(Some("t2"))).write_index() =
                labelled_index(&residents, &[("job", "x")]);
            label_cache
        }

        /// `query` over [`grid`] in `org`, on an engine over `mode` with the
        /// level when `routed`: its answer and every statement sent.
        async fn run(
            mode: Mode,
            query: &str,
            org: Option<&'static str>,
            routed: bool,
            cap: u64,
        ) -> (Result<(), crate::ReadError>, Vec<String>) {
            run_with(mode, query, org, routed, cap, 200, None).await
        }

        /// [`run`] with `series` series of `m` and, when given, the statement
        /// cap `text`.
        async fn run_with(
            mode: Mode,
            query: &str,
            org: Option<&'static str>,
            routed: bool,
            cap: u64,
            series: usize,
            text: Option<u64>,
        ) -> (Result<(), crate::ReadError>, Vec<String>) {
            let server = StubServer::start(mode);
            let cache_server = StubServer::start(Mode::Code(60));
            let mut engine = engine_over(
                &server,
                cache(&cache_server, cap, series).await,
                metrics_config(),
            )
            .await;
            if let Some(note) = text {
                engine = engine.with_statement_cap(note);
            }
            if routed {
                let slot = LevelSlot::new();
                slot.set(levels());
                engine = engine.with_rollup_levels(Arc::new(slot));
            }
            let from = server.answered();
            let expr = pulsus_promql::parse(query).expect("parses");
            let got = engine.query(&tenant(org), &expr, &grid()).await.map(|_| ());
            (got, since(&server, from))
        }

        fn paired_header() -> Vec<(&'static str, &'static str)> {
            let hist_type: &'static str = Box::leak(
                format!("Array({})", super::super::super::render::routed::HIST_TUPLE)
                    .into_boxed_str(),
            );
            vec![
                ("arm", "UInt8"),
                ("fingerprint", "UInt128"),
                ("t", "Int64"),
                ("v", "Float64"),
                ("h", hist_type),
            ]
        }

        /// The replies of T-P9-1: `h`'s routed statement counts one
        /// histogram; every node and read answers no rows.
        fn p9_1_mode() -> Mode {
            Mode::Needles {
                routes: vec![
                    ("WITH ifNull((SELECT count()", rr_hist_reply(1)),
                    ("SELECT arm", Reply::Empty(routed_header())),
                    ("(SELECT toUInt8(3) AS arm", Reply::Empty(paired_header())),
                ],
                otherwise: Reply::Empty(range_header()),
            }
        }

        const P9_1_Q: &str = "sum(rate(m[12m])) + max_over_time(h[12m])";

        /// `h`'s ID, 9060401, as the table sent beside a statement holds it.
        const H_ROW: &str = "1@\u{fffd}\0\0";

        fn is_raw_push(text: &str) -> bool {
            text.contains(" AS grid_start") && !text.contains("_720s")
        }

        fn is_level_node(text: &str) -> bool {
            text.contains(" AS grid_start") && text.contains("FROM metric_samples_720s")
        }

        fn is_reread(text: &str) -> bool {
            text.starts_with("SELECT arm")
        }

        /// **T-P9-1**: `m`'s kept level node, and the kept level join of `m`
        /// and `n`, in a query `h`'s histograms make raw, are pushed again
        /// raw: three statements, none a re-read; the raw push byte for byte
        /// the statement the routing-off request sends with the same warm
        /// cache (each side's list, as its routed read named it).
        #[tokio::test]
        async fn t_p9_1_a_kept_level_node_is_pushed_again_raw() {
            let mut failures = Vec::new();
            for (org, query) in [None, Some("t2")]
                .into_iter()
                .flat_map(|org| [(org, P9_1_Q), (org, P9_4_Q)])
            {
                let (got, sent) = run(p9_1_mode(), query, org, true, 1_000).await;
                let (off, off_sent) = run(p9_1_mode(), query, org, false, 1_000).await;
                let pushes: Vec<&String> = sent.iter().filter(|s| is_raw_push(s)).collect();
                let want: Vec<&String> = off_sent.iter().filter(|s| is_raw_push(s)).collect();
                if got.is_err()
                    || off.is_err()
                    || sent.len() != 3
                    || sent.iter().filter(|s| is_level_node(s)).count() != 1
                    || sent.iter().any(|s| is_reread(s))
                    || want.len() != 1
                    || pushes != want
                {
                    failures.push(format!(
                        "{org:?} {query}: {got:?} {off:?}, {} sent, {} pushes, {} routing-off pushes, equal {}",
                        sent.len(),
                        pushes.len(),
                        want.len(),
                        pushes == want
                    ));
                }
            }
            assert!(failures.is_empty(), "T-P9-1:\n{}", failures.join("\n"));
        }

        /// **T-P8b-5** (issue #989 step P8b), told by the raw push of a pair
        /// kept at a level: its sides are read for that step alone too, and
        /// over readings that are not wrong the request gives no answer.
        #[tokio::test]
        async fn t_p8b_5_a_raw_pushs_wrong_match_reads_one_step() {
            let mode = Mode::Needles {
                routes: vec![
                    ("WITH ifNull((SELECT count()", rr_hist_reply(1)),
                    ("(SELECT toUInt8(3) AS arm", Reply::Empty(paired_header())),
                    (
                        "FROM metric_samples\n",
                        fold_rows(&[(0, &[(7, 3.0), (3, 3.0)])]),
                    ),
                ],
                otherwise: Reply::Empty(range_header()),
            };
            let query = "sum(rate(m[12m]) / on (job) rate(n[12m])) + max_over_time(h[12m])";
            let (got, sent) = run_with(mode, query, None, true, 1_000, 2, None).await;
            assert!(matches!(got, Err(crate::ReadError::Contract(_))), "{got:?}");
            // Step 3, and the five minutes any read reaches back.
            let step = grid().start_ms + 3 * grid().step_ms;
            let window =
                super::super::super::render::sample::window_predicate(step - 1_020_000, step);
            let sides = sent
                .iter()
                .filter(|text| text.starts_with("(SELECT toUInt8(3) AS arm"));
            let read: Vec<bool> = sides.map(|text| text.contains(&window)).collect();
            assert_eq!((sent.len(), &read[..]), (5, &[true, true][..]), "{sent:#?}");
        }

        /// **T-P8b-5**, told by a pair of a level beside raw: both sides are
        /// read whole. The query may turn raw after it, and be right there,
        /// where the raw side is not read again.
        #[tokio::test]
        async fn t_p8b_5_a_level_beside_raw_is_read_whole() {
            let mode = Mode::Needles {
                routes: vec![
                    (
                        " AS grid_start",
                        fold_rows(&[(0, &[(3, 3.0), (21, ROUTED_END as f64)])]),
                    ),
                    ("WITH ifNull((SELECT count()", Reply::Empty(routed_header())),
                ],
                otherwise: Reply::Empty(paired_header()),
            };
            let query = "sum(rate(m[12m]) / on (job) irate(n[12m]))";
            let (got, sent) = run_with(mode, query, None, true, 1_000, 2, None).await;
            assert!(got.is_ok(), "{got:?}");
            let (from, until) = (grid().start_ms - 1_020_000, grid().end_ms);
            let whole = super::super::super::render::sample::window_predicate(from, until);
            let raw_side = sent
                .iter()
                .filter(|text| text.starts_with("(SELECT toUInt8(3) AS arm"));
            let read: Vec<bool> = raw_side.map(|text| text.contains(&whole)).collect();
            assert_eq!((sent.len(), &read[..]), (3, &[true][..]), "{sent:#?}");
        }

        /// **T-P9-2**: a level node whose own histogram sentinel counts one
        /// declines (F6) before the query is found raw, and is not pushed
        /// again: the node, then its routed fallback; no raw push, no
        /// re-read.
        #[tokio::test]
        async fn t_p9_2_a_node_over_its_own_histograms_falls_back() {
            let mode = Mode::Needles {
                routes: vec![
                    ("WITH ifNull((SELECT count()", Reply::Empty(routed_header())),
                    ("SELECT arm", Reply::Empty(routed_header())),
                ],
                otherwise: node_histograms(1.0),
            };
            let mut failures = Vec::new();
            for org in [None, Some("t2")] {
                let (got, sent) = run(mode.clone(), "sum(rate(h[12m]))", org, true, 1_000).await;
                let routed: Vec<&String> = sent
                    .iter()
                    .filter(|s| s.starts_with("WITH ifNull((SELECT count()"))
                    .collect();
                if got.is_err()
                    || sent.len() != 2
                    || routed.len() != 1
                    || !routed[0].contains("'9060401'")
                    || sent.iter().any(|s| is_raw_push(s) || is_reread(s))
                {
                    failures.push(format!("{org:?}: {got:?}, {} sent: {sent:#?}", sent.len()));
                }
            }
            assert!(failures.is_empty(), "T-P9-2:\n{}", failures.join("\n"));
        }

        /// **T-P9-3**: two kept level nodes, each counting the other's list
        /// (`hist_n` 1, no own sentinel), are pushed again raw; `h`'s raw
        /// push counts its own histograms (its wider raw window, or a sample
        /// landed between the statements) and declines, and `h` is read by
        /// its fallback: five statements.
        #[tokio::test]
        async fn t_p9_3_a_raw_push_over_histograms_reads_its_side() {
            let mode = Mode::Needles {
                routes: vec![
                    ("FROM metric_samples_720s", node_hist_n(1.0)),
                    ("(SELECT toUInt8(3) AS arm", Reply::Empty(paired_header())),
                    (H_ROW, node_histograms(1.0)),
                ],
                otherwise: Reply::Empty(range_header()),
            };
            let mut failures = Vec::new();
            for org in [None, Some("t2")] {
                let (got, sent) = run(
                    mode.clone(),
                    "sum(rate(m[12m])) + sum(rate(h[12m]))",
                    org,
                    true,
                    1_000,
                )
                .await;
                let kinds: Vec<&str> = sent
                    .iter()
                    .map(|sql| {
                        if is_level_node(sql) {
                            "node"
                        } else if is_raw_push(sql) && sql.contains(H_ROW) {
                            "push h"
                        } else if is_raw_push(sql) {
                            "push m"
                        } else if is_reread(sql) {
                            "reread"
                        } else {
                            "other"
                        }
                    })
                    .collect();
                let mut sorted = kinds.clone();
                sorted.sort_unstable();
                if got.is_err() || sorted != ["node", "node", "other", "push h", "push m"] {
                    failures.push(format!("{org:?}: {got:?}, {kinds:?}: {sent:#?}"));
                }
                // Explained: `h`'s raw push stage, then its decline, then its
                // fallback's stage (`decline_node`), as the first round
                // writes a range decline.
                let server = StubServer::start(mode.clone());
                let cache_server = StubServer::start(Mode::Code(60));
                let slot = LevelSlot::new();
                slot.set(levels());
                let engine = engine_over(
                    &server,
                    cache(&cache_server, 1_000, 200).await,
                    metrics_config(),
                )
                .await
                .with_rollup_levels(Arc::new(slot));
                let expr =
                    pulsus_promql::parse("sum(rate(m[12m])) + sum(rate(h[12m]))").expect("parses");
                match engine.query_explained(&tenant(org), &expr, &grid()).await {
                    Ok((_, _, explain)) => {
                        let raw = "native histograms in the query: pushed again raw";
                        let at = explain.stages.windows(2).position(|two| {
                            two[0]
                                .note
                                .as_deref()
                                .is_some_and(|note| note.contains(raw))
                                && two[1].sql.starts_with("declined")
                        });
                        let next: Vec<(&str, &str)> = at
                            .map(|i| {
                                explain.stages[i + 1..]
                                    .iter()
                                    .take(2)
                                    .map(|s| (s.name, s.sql.as_str()))
                                    .collect()
                            })
                            .unwrap_or_default();
                        let ok = matches!(next.as_slice(),
                            [("pushed_aggregate", reason), (next_stage, read)]
                                if *reason == "declined: HistogramSamples"
                                    && *next_stage == "sample_fetch"
                                    && read.contains("'9060401'"));
                        if !ok {
                            let names: Vec<_> = explain
                                .stages
                                .iter()
                                .map(|s| (s.name, s.sql.chars().take(40).collect::<String>()))
                                .collect();
                            failures.push(format!("{org:?}: explained stages {names:?}"));
                        }
                    }
                    Err(err) => failures.push(format!("{org:?}: explained {err:?}")),
                }
            }
            assert!(failures.is_empty(), "T-P9-3:\n{}", failures.join("\n"));
        }

        const P9_4_Q: &str = "sum(rate(m[12m]) / on(job) rate(n[12m])) + max_over_time(h[12m])";
        /// **T-P9-4**: a kept level join whose raw join is longer than a
        /// text sent beside a table may be declines at staging, and its sides
        /// are read by their fallbacks in the same round: the node, `h`'s
        /// statement and one fallback read a side; no raw push and no
        /// re-read. Explained, no stage carries the P9 note.
        #[tokio::test]
        async fn t_p9_4_a_raw_join_past_the_text_limit_reads_its_sides() {
            use super::super::super::render::alteration;
            // The raw join alone holds this line, here with 8 MiB of blanks.
            const RAW: &str = "\nFROM metric_samples\n";
            let padded = format!("{RAW}{}", " ".repeat(8 << 20));
            let mut failures = Vec::new();
            for org in [None, Some("t2")] {
                alteration::set(&[PAIR_TEXT, RAW], RAW, &padded);
                let (got, sent) = run(p9_1_mode(), P9_4_Q, org, true, 1_000).await;
                let fallbacks = sent
                    .iter()
                    .filter(|s| s.starts_with("(SELECT toUInt8(3) AS arm"))
                    .count();
                if got.is_err()
                    || sent.len() != 4
                    || fallbacks != 2
                    || sent.iter().any(|s| is_raw_push(s) || is_reread(s))
                {
                    failures.push(format!("{org:?}: {got:?}, {} sent", sent.len()));
                }
                // Explained: no stage is marked pushed again, the fallback
                // reads' stages included (no raw join was sent).
                let server = StubServer::start(p9_1_mode());
                let cache_server = StubServer::start(Mode::Code(60));
                let slot = LevelSlot::new();
                slot.set(levels());
                let engine = engine_over(
                    &server,
                    cache(&cache_server, 1_000, 2).await,
                    metrics_config(),
                )
                .await
                .with_rollup_levels(Arc::new(slot));
                let expr = pulsus_promql::parse(P9_4_Q).expect("parses");
                match engine.query_explained(&tenant(org), &expr, &grid()).await {
                    Ok((_, _, explain)) => {
                        let has =
                            |start: &str| explain.stages.iter().any(|s| s.sql.starts_with(start));
                        let noted = explain.stages.iter().any(|s| {
                            s.note.as_deref()
                                == Some("native histograms in the query: pushed again raw")
                        });
                        if noted || !has("declined: StatementTooLarge") {
                            failures.push(format!("{org:?}: explained, noted {noted}"));
                        }
                    }
                    Err(err) => failures.push(format!("{org:?}: explained {err:?}")),
                }
                alteration::clear();
            }
            assert!(failures.is_empty(), "T-P9-4:\n{}", failures.join("\n"));
        }

        /// **T-P9-5**: the raw push given another tenant is refused before
        /// it is sent (step 6.4a's check on the raw re-read phase).
        #[tokio::test]
        async fn t_p9_5_a_raw_push_breach_is_refused_before_it_is_sent() {
            let mut failures = Vec::new();
            for (org, own) in [(None, "org_id = ''"), (Some("t2"), "org_id = 't2'")] {
                let server = StubServer::start(p9_1_mode());
                let cache_server = StubServer::start(Mode::Code(60));
                let slot = LevelSlot::new();
                slot.set(levels());
                let engine = engine_over(
                    &server,
                    cache(&cache_server, 1_000, 200).await,
                    metrics_config(),
                )
                .await
                .with_rollup_levels(Arc::new(slot));
                let from = server.answered();
                let expr = pulsus_promql::parse(P9_1_Q).expect("parses");
                super::super::super::render::alteration::set(
                    &[" AS grouped", "FROM metric_samples\n"],
                    own,
                    "org_id = 't9'",
                );
                let got = engine.query(&tenant(org), &expr, &grid()).await.map(|_| ());
                super::super::super::render::alteration::clear();
                let sent = since(&server, from);
                if !(tenancy_breach(&got)
                    && !sent.iter().any(|s| is_raw_push(s))
                    && sent.len() == 2)
                {
                    failures.push(format!("{org:?}: {got:?}, {} sent", sent.len()));
                }
            }
            assert!(failures.is_empty(), "T-P9-5:\n{}", failures.join("\n"));
        }

        /// **T-P8a-12**: a range node's statement counts the query's other
        /// listed selectors' histograms while it stays within what a request
        /// with tables carries; past that it is sent without them, and is
        /// never declined for its own series.
        #[tokio::test]
        async fn t_p8a_12_other_selectors_are_dropped_before_the_node_is_declined() {
            let limit = pulsus_clickhouse::TABLE_QUERY_TEXT_MAX;
            for (others, counted) in [(0, true), (40, true), (80, false)] {
                let others: String = (1..=others)
                    .map(|back| format!(" + count(rate(m[12m] offset {}m))", 12 * back))
                    .collect();
                let query = format!("sum(rate(m[12m])){others}");
                let server = StubServer::start(Mode::Code(60));
                let cache_server = StubServer::start(Mode::Code(60));
                let slot = LevelSlot::new();
                slot.set(levels());
                let engine = engine_over(
                    &server,
                    cache(&cache_server, 1_000, 200).await,
                    metrics_config(),
                )
                .await
                .with_rollup_levels(Arc::new(slot))
                .explain_only();
                let expr = pulsus_promql::parse(&query).expect("parses");
                let answer = engine
                    .query_explain_only(&tenant(None), &expr, &grid(), None, false)
                    .await
                    .expect("lists");
                let sums: Vec<&str> = answer
                    .statements
                    .iter()
                    .map(|stmt| stmt.sql.as_str())
                    .filter(|sql| is_level_node(sql))
                    .collect();
                assert!(!sums.is_empty(), "{}", answer.statements.len());
                for sql in sums {
                    assert!(sql.contains("FROM ids_lhs"), "{sql}");
                    assert!(sql.len() <= limit, "{}", sql.len());
                    let listed = others.is_empty() || sql.contains(") OR (fingerprint IN (");
                    assert_eq!(listed, counted, "{}", sql.len());
                }
            }
        }

        /// **T-P8a-13**: past what a request with tables carries, a level
        /// node is sent without the other selectors' histogram conditions, so
        /// it answers where one of them has a histogram: the runs it sends are
        /// charged on top of those of its raw reading, whether that has as
        /// many or, the older raw samples gone, fewer.
        #[tokio::test]
        async fn t_p8a_13_a_dropped_histogram_condition_adds_the_levels_runs() {
            use crate::logql::error::TooBroadReason;
            let points =
                |from: u32| (from..21).map(|gi| ("a".to_string(), gi, f64::from(gi) + 0.5));
            let mode = |raw_from: u32| Mode::Needles {
                routes: vec![
                    // `h`'s own read, then the node with `h`'s condition.
                    ("WITH ifNull((SELECT count()", rr_hist_reply(1)),
                    (") OR (fingerprint IN (", node_hist_n(1.0)),
                    ("_720s", range_agg_rows("i", points(0))),
                    (" AS grid_start", range_agg_rows("i", points(raw_from))),
                    ("SELECT arm", Reply::Empty(routed_header())),
                ],
                otherwise: Reply::Empty(range_header()),
            };
            // The node answers 21 steps at the level; raw, all 21 or the last 3.
            for (raw_from, others, counted, charge) in [
                (0, 25, true, 21),
                (0, 13_000, false, 42),
                (18, 25, true, 3),
                (18, 13_000, false, 24),
            ] {
                let residents: Vec<(&str, usize)> = [("m", 0), ("m", 1)]
                    .into_iter()
                    .chain((0..others).map(|k| ("h", 1_000 + k)))
                    .collect();
                // An aggregate over a range function, and over a plain metric.
                for (node, cap, passes) in ["rate(m[12m])", "m"]
                    .into_iter()
                    .flat_map(|node| [(node, charge, true), (node, charge - 1, false)])
                {
                    let server = StubServer::start(mode(raw_from));
                    let cache_server = StubServer::start(Mode::Code(60));
                    let cache = cache_labelled(&cache_server, &residents, 20_000, &[]).await;
                    let mut config = metrics_config();
                    config.max_samples = cap;
                    let slot = LevelSlot::new();
                    slot.set(levels());
                    let engine = engine_over(&server, cache, config)
                        .await
                        .with_rollup_levels(Arc::new(slot));
                    let query =
                        format!("sum by (i) ({node}) + on() group_left() max_over_time(h[12m])");
                    let expr = pulsus_promql::parse(&query).expect("parses");
                    let from = server.answered();
                    let got = engine.query(&tenant(None), &expr, &grid()).await;
                    let sent = since(&server, from);
                    let node = sent.iter().find(|sql| is_level_node(sql)).expect("a node");
                    assert_eq!(node.contains(") OR (fingerprint IN ("), counted, "{others}");
                    assert_eq!(sent.iter().filter(|sql| is_raw_push(sql)).count(), 1);
                    match got {
                        Ok(_) => assert!(passes, "{others}, raw from {raw_from}, at {cap}"),
                        Err(crate::ReadError::QueryTooBroad(TooBroadReason::MetricSamples {
                            ..
                        })) => assert!(!passes, "{others}, raw from {raw_from}, at {cap}"),
                        Err(other) => panic!("{others}, raw from {raw_from}, at {cap}: {other:?}"),
                    }
                }
            }
        }

        /// **T-P8b-9** (issue #989 step P8b): what a pair at a level is
        /// charged where a histogram is met, or is one that matches nothing.
        /// A sibling's, its condition sent: the raw reading's runs. The same,
        /// too long to send: the level's runs too. One in a series of the
        /// pair that matches nothing: the level's runs, and no raw reading.
        #[tokio::test]
        async fn t_p8b_9_a_pairs_charge_where_a_histogram_is_met() {
            use crate::logql::error::TooBroadReason;
            let runs = |from: u32| {
                let points: Vec<(u32, f64)> =
                    (from..21).map(|gi| (gi, f64::from(gi) + 0.5)).collect();
                fold_rows(&[(1, &points)])
            };
            let mode = |raw_from: u32| Mode::Needles {
                routes: vec![
                    ("WITH ifNull((SELECT count()", rr_hist_reply(1)),
                    // The series that matches nothing, were it sent.
                    (H_ROW, fold_rows(&[(0, &[(22, 1.0)])])),
                    (
                        ") OR (fingerprint IN (",
                        fold_rows(&[(0, &[(22, 0.0), (23, 1.0)])]),
                    ),
                    ("_720s", runs(0)),
                    (" AS grid_start", runs(raw_from)),
                    ("SELECT arm", Reply::Empty(routed_header())),
                ],
                otherwise: Reply::Empty(range_header()),
            };
            let pair = r#"sum(rate(m[12m]) / rate(m{i="0"}[12m]))"#;
            let beside = format!("{pair} + on() group_left() max_over_time(h[12m])");
            // Raw, all 21 steps are there or, the older samples gone, 3.
            for (query, others, raw_from, raw_pushes, charge) in [
                (&*beside, 25, 0, 1, 21),
                (&*beside, 13_000, 0, 1, 42),
                (&*beside, 25, 18, 1, 3),
                (&*beside, 13_000, 18, 1, 24),
                (pair, 0, 18, 0, 21),
            ] {
                // `m` 401 matches nothing.
                let residents: Vec<(&str, usize)> = [("m", 0), ("m", 401)]
                    .into_iter()
                    .chain((0..others).map(|k| ("h", 1_000 + k)))
                    .collect();
                for (cap, passes) in [(charge, true), (charge - 1, false)] {
                    let server = StubServer::start(mode(raw_from));
                    let cache_server = StubServer::start(Mode::Code(60));
                    let cache = cache_labelled(&cache_server, &residents, 20_000, &[]).await;
                    let mut config = metrics_config();
                    config.max_samples = cap;
                    let slot = LevelSlot::new();
                    slot.set(levels());
                    let engine = engine_over(&server, cache, config)
                        .await
                        .with_rollup_levels(Arc::new(slot));
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let from = server.answered();
                    let got = engine.query(&tenant(None), &expr, &grid()).await;
                    let sent = since(&server, from);
                    let at = format!("{others}, raw from {raw_from}, at {cap}");
                    let pushed = sent.iter().filter(|sql| is_raw_push(sql)).count();
                    assert_eq!(
                        pushed,
                        raw_pushes,
                        "{at}: {:?} {sent:#?}",
                        got.as_ref().map(|_| ())
                    );
                    match got {
                        Ok(_) => assert!(passes, "{at}"),
                        Err(crate::ReadError::QueryTooBroad(TooBroadReason::MetricSamples {
                            ..
                        })) => assert!(!passes, "{at}"),
                        Err(other) => panic!("{at}: {other:?}"),
                    }
                }
            }
        }

        /// **T-P8s-4**: every aggregate read in has an entry that says why, in
        /// written order and before the stages of the read made in its place;
        /// one the database works out has none.
        #[tokio::test]
        async fn t_p8s_4_an_aggregate_read_in_says_why() {
            let instant = || MetricQueryParams {
                start_ms: ROUTED_END,
                step_ms: 0,
                ..grid()
            };
            // The cache holds series of `m`; this window begins before what it
            // covers, so it lists none.
            let early = || MetricQueryParams {
                start_ms: ROUTED_END + 720_000 - 30 * HOUR,
                end_ms: ROUTED_END + 720_000,
                ..grid()
            };
            // Whether the metric is read at a level, the series of `m` held,
            // the text limit, and the entries.
            let of = |why: &str| format!("pushed_aggregate declined: {why}");
            for (query, params, level, held, text_cap, want) in [
                (
                    "sum by (job) (exp(m))",
                    grid(),
                    true,
                    200,
                    None,
                    vec![of("Function")],
                ),
                (
                    "topk(5, sum by (job) (m or on (i) n))",
                    grid(),
                    true,
                    200,
                    None,
                    vec![of("Aggregation"), of("Matching")],
                ),
                (
                    "max_over_time(sum(m @ end())[1h:12m])",
                    grid(),
                    true,
                    200,
                    None,
                    vec![of("Selector")],
                ),
                (
                    r#"count_values("v", m)"#,
                    grid(),
                    false,
                    200,
                    None,
                    vec![of("Aggregation")],
                ),
                // No series: the entry stands, though nothing is read.
                (
                    "sum(exp(none))",
                    grid(),
                    false,
                    200,
                    None,
                    vec![of("Function")],
                ),
                // Worked out in the database.
                ("sum(m)", grid(), true, 200, Some(1), vec![]),
                ("sum(m)", grid(), false, 200, Some(1), vec![]),
                ("sum(m)", early(), true, 200, None, vec![]),
                ("sum(m)", instant(), false, 200, None, vec![]),
                ("sum(m)", instant(), true, 200, None, vec![]),
                ("sum(rate(m[12m]))", early(), true, 200, None, vec![]),
                ("sum(none)", grid(), false, 200, None, vec![]),
                // Explain only stops at a lookup, and shows it alone.
                ("sum(exp(m))", early(), true, 100, None, vec![]),
                ("sum(delta(m[12m]))", early(), true, 100, None, vec![]),
            ] {
                for org in [None, Some("t2")] {
                    let server = StubServer::start(Mode::Code(60));
                    let cache_server = StubServer::start(Mode::Code(60));
                    let mut engine = engine_over(
                        &server,
                        cache(&cache_server, 1_000, held).await,
                        metrics_config(),
                    )
                    .await
                    .explain_only();
                    if level {
                        let slot = LevelSlot::new();
                        slot.set(levels());
                        engine = engine.with_rollup_levels(Arc::new(slot));
                    }
                    if let Some(cap) = text_cap {
                        engine = engine.with_statement_cap(cap);
                    }
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let answer = engine
                        .query_explain_only(&tenant(org), &expr, &params, None, false)
                        .await
                        .expect("lists");
                    let stages = &answer.explain.stages;
                    let told: Vec<String> = stages
                        .iter()
                        .map(|stage| format!("{} {}", stage.name, stage.sql))
                        .collect();
                    let declined: Vec<&String> = told
                        .iter()
                        .filter(|one| one.contains(" declined: "))
                        .collect();
                    assert_eq!(
                        declined,
                        want.iter().collect::<Vec<_>>(),
                        "{query} {org:?}: {stages:#?}"
                    );
                    // Before every stage but the lattice's.
                    let names = |upto: usize| -> Vec<&str> {
                        let before = stages[..upto].iter();
                        before
                            .filter(|stage| !stage.sql.starts_with("declined: "))
                            .map(|stage| stage.name)
                            .filter(|name| *name != "rollup_lattice")
                            .collect()
                    };
                    for (at, stage) in stages.iter().enumerate() {
                        if !stage.sql.starts_with("declined: ") {
                            continue;
                        }
                        assert!(names(at).is_empty(), "{query}: {stages:#?}");
                        assert_eq!(
                            stage.note.as_deref(),
                            Some("issue #579: this node is evaluated over the sample fetch"),
                            "{query}"
                        );
                    }
                }
            }
        }

        /// **T-P8s-6**: where a selector is looked up first and the lookup
        /// answers, the entry stands between it and the read; however many
        /// series it finds, an aggregate over a plain metric is worked out.
        #[tokio::test]
        async fn t_p8s_6_an_entry_stands_between_the_lookup_and_the_read() {
            let early = MetricQueryParams {
                start_ms: ROUTED_END - 30 * HOUR,
                ..grid()
            };
            for (query, level, found, reads, want) in [
                (
                    "sum(exp(m))",
                    false,
                    2,
                    paired_header(),
                    vec![
                        ("series_resolution", "SELECT fingerprint"),
                        ("pushed_aggregate", "declined: Function"),
                        ("sample_fetch", "(SELECT toUInt8(3) AS arm"),
                    ],
                ),
                (
                    "sum(m)",
                    true,
                    257,
                    vec![
                        ("sn", "UInt32"),
                        ("points", "Array(Tuple(UInt32, Float64))"),
                    ],
                    vec![
                        ("rollup_lattice", ""),
                        ("series_resolution", "SELECT fingerprint"),
                        ("rollup_route", ""),
                        ("pushed_aggregate", "WITH 1764891360000 AS grid_start"),
                    ],
                ),
            ] {
                for org in [None, Some("t2")] {
                    let server = StubServer::start(Mode::Needles {
                        routes: vec![
                            (" AS grid_start", Reply::Empty(reads.clone())),
                            (" AS arm", Reply::Empty(reads.clone())),
                            ("SELECT fingerprint, any(name)", lookup_rows(0..found, 0)),
                        ],
                        otherwise: Reply::Empty(paired_header()),
                    });
                    let cache_server = StubServer::start(Mode::Code(60));
                    let label_cache = cache(&cache_server, 1_000, 0).await;
                    let mut engine = engine_over(&server, label_cache, metrics_config()).await;
                    if level {
                        let slot = LevelSlot::new();
                        slot.set(levels());
                        engine = engine.with_rollup_levels(Arc::new(slot));
                    }
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let (_, _, explain) = engine
                        .query_explained(&tenant(org), &expr, &early)
                        .await
                        .expect("answers");
                    let told: Vec<(&str, &str)> = explain
                        .stages
                        .iter()
                        .map(|stage| {
                            let starts = stage.sql.split(',').next().unwrap_or_default();
                            (
                                stage.name,
                                starts.split(" FROM ").next().unwrap_or_default(),
                            )
                        })
                        .collect();
                    assert_eq!(told, want, "{query} {org:?}");
                }
            }
        }

        /// **T-P9-7**: the explained run of T-P9-1's range case: the raw
        /// push's `pushed_aggregate` stage, its statement the one sent and
        /// its note P9's, after the read stages; no `rollup_piece` stage
        /// reads `m` again; the answer the plain run's.
        #[tokio::test]
        async fn t_p9_7_the_raw_push_is_explained() {
            let mut failures = Vec::new();
            for org in [None, Some("t2")] {
                let server = StubServer::start(p9_1_mode());
                let cache_server = StubServer::start(Mode::Code(60));
                let slot = LevelSlot::new();
                slot.set(levels());
                let engine = engine_over(
                    &server,
                    cache(&cache_server, 1_000, 200).await,
                    metrics_config(),
                )
                .await
                .with_rollup_levels(Arc::new(slot));
                let expr = pulsus_promql::parse(P9_1_Q).expect("parses");
                let from = server.answered();
                let got = engine.query_explained(&tenant(org), &expr, &grid()).await;
                let sent = since(&server, from);
                let Ok((_, _, explain)) = got else {
                    failures.push(format!("{org:?}: {got:?}"));
                    continue;
                };
                let push: Vec<&String> = sent.iter().filter(|s| is_raw_push(s)).collect();
                let last = explain.stages.last();
                let names: Vec<&str> = explain.stages.iter().map(|s| s.name).collect();
                if push.len() != 1
                    || !last.is_some_and(|stage| {
                        let note = stage.note.as_deref().unwrap_or_default();
                        stage.name == "pushed_aggregate"
                            && push[0].contains(&stage.sql)
                            && note.contains("native histograms in the query: pushed again raw")
                    })
                    || explain.stages.iter().any(|s| {
                        s.note
                            .as_deref()
                            .is_some_and(|n| n.contains("read again raw"))
                    })
                {
                    failures.push(format!("{org:?}: stages {names:?}"));
                }
            }
            assert!(failures.is_empty(), "T-P9-7:\n{}", failures.join("\n"));
        }

        /// **T-P8s-8**: a node worked out at the level, asked again raw for
        /// `h`'s histograms, whose raw times the database cannot count: read
        /// in, and it says why. The level's last bucket ends before the
        /// request does, 500 s before the last time there is.
        #[tokio::test]
        async fn t_p8s_8_a_level_node_refused_on_the_raw_grid_says_why() {
            let step_ms = 3_000_000;
            let end_ms = i64::MAX - 500_000;
            let late = MetricQueryParams {
                start_ms: end_ms - 5 * step_ms - 2_900_000,
                end_ms,
                step_ms,
                peer_view: None,
            };
            for org in [None, Some("t2")] {
                let server = StubServer::start(p9_1_mode());
                let cache_server = StubServer::start(Mode::Code(60));
                let slot = LevelSlot::new();
                slot.set(levels());
                let label_cache = cache(&cache_server, 1_000, 200).await;
                let engine = engine_over(&server, label_cache, metrics_config())
                    .await
                    .with_rollup_levels(Arc::new(slot));
                let expr = pulsus_promql::parse(P9_1_Q).expect("parses");
                let (_, _, explain) = engine
                    .query_explained(&tenant(org), &expr, &late)
                    .await
                    .expect("answers");
                let nodes: Vec<(usize, &str)> = explain
                    .stages
                    .iter()
                    .enumerate()
                    .filter(|(_, stage)| stage.name == "pushed_aggregate")
                    .map(|(at, stage)| (at, stage.sql.as_ref()))
                    .collect();
                let [(_, level), (refused, why)] = nodes[..] else {
                    panic!("{org:?}: {:#?}", explain.stages);
                };
                assert!(level.contains("FROM metric_samples_720s"), "{org:?}");
                assert_eq!(why, "declined: GridOverflow", "{org:?}");
                // `h`'s read, whose histogram is counted, then the refusal,
                // then the one raw read.
                let read = |at: usize, starts: &str, says: &str| {
                    let stage = &explain.stages[at];
                    assert_eq!(stage.name, "rollup_piece", "{org:?}");
                    assert!(stage.sql.starts_with(starts), "{org:?}: {}", stage.sql);
                    let note = stage.note.as_deref().unwrap_or_default();
                    assert!(note.starts_with(says), "{org:?}: {note}");
                };
                read(
                    refused - 1,
                    "WITH ifNull((SELECT count() FROM metric_hist_samples",
                    "native histograms: read raw",
                );
                read(
                    refused + 1,
                    "SELECT arm,",
                    "native histograms: read again raw",
                );
                let raw = &explain.stages[refused + 1].sql;
                assert!(raw.contains("FROM metric_samples"), "{org:?}: {raw}");
                assert!(!raw.contains("_720s"), "{org:?}: {raw}");
                assert_eq!(explain.stages.len(), refused + 2, "{org:?}");
            }
        }

        fn level_runs_header() -> Vec<(&'static str, &'static str)> {
            vec![
                ("arm", "UInt8"),
                ("gid", "UInt32"),
                ("gi_start", "UInt32"),
                ("gi_end", "UInt32"),
                ("agg", "Float64"),
                ("flags", "UInt8"),
                ("t", "Int64"),
            ]
        }

        /// A level instant node's `hist_n` row (arm 4, `t` the count).
        fn level_hist_n(now: i64) -> Reply {
            let mut out = vec![4u8];
            out.extend_from_slice(&0u32.to_le_bytes());
            out.extend_from_slice(&0u32.to_le_bytes());
            out.extend_from_slice(&0u32.to_le_bytes());
            out.extend_from_slice(&0f64.to_le_bytes());
            out.push(0);
            out.extend_from_slice(&now.to_le_bytes());
            Reply::Rows(level_runs_header(), out)
        }

        const P9_8_Q: &str = "max by (job) (m) + max_over_time(h[12m])";

        /// **T-P9-8**: P4b's level instant node `max by (job) (m)`, (a) kept
        /// on its level answer in a query `h`'s histograms make raw, (b) its
        /// count, which offered `h`'s condition, seeing one, and (c) alone,
        /// its own count seeing one, is pushed again raw: no re-read and no
        /// routed fallback.
        #[tokio::test]
        async fn t_p9_8_a_level_instant_node_is_pushed_again_raw() {
            let mut failures = Vec::new();
            for (case, query, node, want) in [
                ("a", P9_8_Q, Reply::Empty(level_runs_header()), 3),
                ("b", P9_8_Q, level_hist_n(1), 3),
                ("c", "max by (job) (m)", level_hist_n(1), 2),
            ] {
                let mode = Mode::Needles {
                    routes: vec![
                        ("WITH ifNull((SELECT count()", rr_hist_reply(1)),
                        ("metric_samples_720s", node.clone()),
                        ("SELECT arm", Reply::Empty(routed_header())),
                    ],
                    otherwise: Reply::Empty(vec![
                        ("gid", "UInt32"),
                        ("gi_start", "UInt32"),
                        ("gi_end", "UInt32"),
                        ("agg", "Float64"),
                        ("flags", "UInt8"),
                    ]),
                };
                for org in [None, Some("t2")] {
                    let (got, sent) = run(mode.clone(), query, org, true, 1_000).await;
                    let routed = sent
                        .iter()
                        .filter(|s| s.starts_with("WITH ifNull((SELECT count()"))
                        .count();
                    let pushes = sent.iter().filter(|s| is_raw_push(s)).count();
                    if got.is_err()
                        || sent.len() != want
                        || routed != want - 2
                        || pushes != 1
                        || sent.iter().any(|s| is_reread(s))
                    {
                        failures.push(format!("({case}) {org:?}: {got:?}, {sent:#?}"));
                    }
                }
            }
            assert!(failures.is_empty(), "T-P9-8:\n{}", failures.join("\n"));
        }

        /// **T9b3-7** (issue #989 step 9b-3): a node staged again raw is the
        /// node the routing-off request stages first, byte for byte: a range,
        /// a join and an instant, each grouped, over 2 series, 257 and
        /// 501, in both tenants.
        #[tokio::test]
        async fn t9b3_7_a_node_staged_again_is_the_node_staged_first() {
            let mut failures = Vec::new();
            // The distinct texts: each count of series and tenant its own.
            for (kind, query, distinct) in [
                (
                    "range",
                    "sum by (job) (rate(m[12m])) or max_over_time(h[12m])",
                    6,
                ),
                (
                    "join",
                    "sum by (job) (rate(m[12m]) / on(job) rate(n[12m])) or max_over_time(h[12m])",
                    6,
                ),
                ("instant", "max by (job) (m) or max_over_time(h[12m])", 6),
            ] {
                let expr = pulsus_promql::parse(query).expect("parses");
                let mut texts = std::collections::BTreeSet::new();
                for series in [2, 257, 501] {
                    for org in [None, Some("t2")] {
                        let residents: Vec<(&str, usize)> = (0..series)
                            .map(|k| ("m", k))
                            .chain((1_000..1_000 + series).map(|k| ("n", k)))
                            .chain([("h", 5_000)])
                            .collect();
                        let mut pushes = Vec::new();
                        for routed in [true, false] {
                            let mode = if kind == "instant" {
                                Mode::Needles {
                                    routes: vec![
                                        ("WITH ifNull((SELECT count()", rr_hist_reply(1)),
                                        ("metric_samples_720s", Reply::Empty(level_runs_header())),
                                        (
                                            "(SELECT toUInt8(3) AS arm",
                                            Reply::Empty(paired_header()),
                                        ),
                                    ],
                                    otherwise: Reply::Empty(vec![
                                        ("gid", "UInt32"),
                                        ("gi_start", "UInt32"),
                                        ("gi_end", "UInt32"),
                                        ("agg", "Float64"),
                                        ("flags", "UInt8"),
                                    ]),
                                }
                            } else {
                                p9_1_mode()
                            };
                            let server = StubServer::start(mode);
                            let cache_server = StubServer::start(Mode::Code(60));
                            let label_cache =
                                cache_labelled(&cache_server, &residents, 1_000, &[("job", "x")])
                                    .await;
                            *label_cache.tenant_cache(&tenant(Some("t2"))).write_index() =
                                labelled_index(&residents, &[("job", "x")]);
                            let mut engine =
                                engine_over(&server, label_cache, metrics_config()).await;
                            if routed {
                                let slot = LevelSlot::new();
                                slot.set(levels());
                                engine = engine.with_rollup_levels(Arc::new(slot));
                            }
                            let from = server.answered();
                            let got = engine.query(&tenant(org), &expr, &grid()).await;
                            let sent = since(&server, from);
                            if got.is_err()
                                || sent.iter().filter(|s| is_level_node(s)).count()
                                    != usize::from(routed)
                            {
                                failures.push(format!("{kind} {series} {org:?} {routed}: {got:?}"));
                            }
                            pushes.push(
                                sent.into_iter()
                                    .filter(|s| is_raw_push(s))
                                    .collect::<Vec<_>>(),
                            );
                        }
                        if pushes[0].len() != 1 || pushes[0] != pushes[1] {
                            failures.push(format!("{kind} {series} {org:?}: {pushes:#?}"));
                        }
                        texts.extend(pushes.swap_remove(1));
                    }
                }
                if texts.len() != distinct {
                    failures.push(format!("{kind}: {} texts, want {distinct}", texts.len()));
                }
            }
            assert!(failures.is_empty(), "T9b3-7:\n{}", failures.join("\n"));
        }

        /// A raw instant's one run, value 7 over grid indexes 2 to 5.
        fn raw_instant_run(flags: u8) -> Reply {
            let mut row = Vec::new();
            for cell in [0u32, 2, 5] {
                row.extend_from_slice(&cell.to_le_bytes());
            }
            row.extend_from_slice(&7f64.to_le_bytes());
            row.push(flags);
            Reply::Rows(level_runs_header()[1..6].to_vec(), row)
        }

        /// **T-P5a-3**, and P6a's three: a fold read raw whose rows show a
        /// histogram member is declined and its selector read in, one more
        /// statement; one whose rows show none is one statement, as `max` is
        /// either way. At a level, its own count seeing one pushes it again
        /// raw first: three statements.
        #[tokio::test]
        async fn t_p5a_3_a_fold_over_histograms_reads_its_selector_in() {
            let paired = "(SELECT toUInt8(3) AS arm";
            let mut failures = Vec::new();
            for (case, op, routed, flags, want) in [
                ("float", "sum", false, 1u8, 1usize),
                ("float", "avg", false, 1, 1),
                ("float", "max", false, 1, 1),
                ("histogram", "sum", false, 2, 2),
                ("histogram", "avg", false, 2, 2),
                ("histogram", "max", false, 2, 1),
                ("mixed", "sum", false, 3, 2),
                ("mixed", "avg", false, 3, 2),
                ("mixed", "max", false, 3, 1),
                ("level", "sum", true, 2, 3),
                ("level", "avg", true, 2, 3),
                ("level", "max", true, 2, 2),
                ("float", "stddev", false, 1, 1),
                ("float", "stdvar", false, 1, 1),
                ("float", "quantile", false, 1, 1),
                ("histogram", "stddev", false, 2, 2),
                ("histogram", "stdvar", false, 2, 2),
                ("histogram", "quantile", false, 2, 2),
                ("mixed", "stddev", false, 3, 2),
                ("mixed", "stdvar", false, 3, 2),
                ("mixed", "quantile", false, 3, 2),
                ("level", "stddev", true, 2, 3),
                ("level", "stdvar", true, 2, 3),
                ("level", "quantile", true, 2, 3),
            ] {
                let mode = Mode::Needles {
                    routes: vec![
                        ("metric_samples_720s", level_hist_n(1)),
                        (paired, Reply::Empty(paired_header())),
                    ],
                    otherwise: raw_instant_run(flags),
                };
                for org in [None, Some("t2")] {
                    let param = if op == "quantile" { "0.9, " } else { "" };
                    let query = format!("{op} by (job) ({param}m)");
                    let (got, sent) = run(mode.clone(), &query, org, routed, 1_000).await;
                    let read_in = sent.iter().filter(|sql| sql.contains(paired)).count();
                    let pushes = sent.iter().filter(|sql| is_raw_push(sql)).count();
                    let falls_back = usize::from(op != "max" && flags != 1);
                    if got.is_err() || (sent.len(), read_in, pushes) != (want, falls_back, 1) {
                        failures.push(format!(
                            "{case} {op} {org:?}: {got:?}, {} sent, {read_in} read in, {pushes} pushed",
                            sent.len()
                        ));
                    }
                }
            }
            assert!(failures.is_empty(), "T-P5a-3:\n{}", failures.join("\n"));
        }

        /// **T-P5a-4**: what an explain-only run says may follow a node of
        /// each op, raw: the selector's read for a fold, nothing for `max`.
        #[tokio::test]
        async fn t_p5a_4_explain_only_says_a_fold_may_read_in() {
            for (op, param, want) in [
                ("sum", "", 1),
                ("avg", "", 1),
                ("stddev", "", 1),
                ("stdvar", "", 1),
                ("quantile", "0.9, ", 1),
                ("max", "", 0),
                ("count", "", 0),
            ] {
                let answering = StubServer::start(Mode::Code(60));
                let labels = StubServer::start(Mode::Code(60));
                let engine = engine_over(
                    &answering,
                    cache(&labels, 1_000, 200).await,
                    metrics_config(),
                )
                .await
                .explain_only();
                let expr =
                    pulsus_promql::parse(&format!("{op} by (job) ({param}m)")).expect("parses");
                let answer = engine
                    .query_explain_only(&tenant(None), &expr, &grid(), None, false)
                    .await
                    .expect("explains");
                let of_node = answer
                    .explain
                    .undetermined
                    .iter()
                    .filter(|entry| entry.starts_with("node "))
                    .count();
                assert_eq!(of_node, want, "{op}: {:?}", answer.explain.undetermined);
                assert_eq!(answer.statements.len(), 1, "{op}");
                assert_eq!(answering.answered(), 0, "{op}: a statement was sent");
            }
        }

        /// **T-P5c-4**: any aggregation with a number inside, whose rows show a
        /// histogram member, is declined and its selector read in, for a
        /// number may drop, scale or annotate it; raw one more statement, at
        /// a level pushed again raw first. Over floats it is one statement.
        #[tokio::test]
        async fn t_p5c_4_a_number_over_histograms_reads_its_selector_in() {
            let paired = "(SELECT toUInt8(3) AS arm";
            let mut failures = Vec::new();
            for op in [
                "sum", "avg", "min", "max", "count", "group", "stddev", "stdvar", "quantile",
            ] {
                let param = if op == "quantile" { "0.9, " } else { "" };
                for inside in [
                    "m * 8",
                    "m > 0.01",
                    "-m",
                    "m offset 24m * 8",
                    "m @ end() * 8",
                ] {
                    for (case, routed, flags, want) in [
                        ("float", false, 1u8, 1usize),
                        ("histogram", false, 2, 2),
                        ("mixed", false, 3, 2),
                        ("level", true, 2, 3),
                    ] {
                        let mode = Mode::Needles {
                            routes: vec![
                                ("metric_samples_720s", level_hist_n(1)),
                                (paired, Reply::Empty(paired_header())),
                            ],
                            otherwise: raw_instant_run(flags),
                        };
                        for org in [None, Some("t2")] {
                            let query = format!("{op} by (job) ({param}{inside})");
                            let (got, sent) = run(mode.clone(), &query, org, routed, 1_000).await;
                            let read_in = sent.iter().filter(|sql| sql.contains(paired)).count();
                            let falls_back = usize::from(flags != 1);
                            if got.is_err() || (sent.len(), read_in) != (want, falls_back) {
                                failures.push(format!(
                                    "{case} {query} {org:?}: {got:?}, {} sent, {read_in} read in",
                                    sent.len()
                                ));
                            }
                        }
                    }
                }
            }
            assert!(failures.is_empty(), "T-P5c-4:\n{}", failures.join("\n"));
        }

        /// **T-P5c-5**: an explain-only run names a node with a number inside
        /// as one whose selector may be read in, whatever its aggregation,
        /// sends nothing, and names the decline of an operator no statement
        /// computes.
        #[tokio::test]
        async fn t_p5c_5_explain_only_names_a_number_inside() {
            for (query, undetermined, declined) in [
                ("max by (job) (m)", 0, None),
                ("max by (job) (m * 8)", 1, None),
                ("count by (job) (m > 0.01)", 1, None),
                ("count by (job) (m offset 24m)", 0, None),
                ("count by (job) (m offset 24m * 8)", 1, None),
                ("sum by (job) (-m)", 1, None),
                ("sum by (job) (m % 2)", 0, Some("declined: Operator")),
                ("sum by (job) (m * time())", 0, Some("declined: Parameter")),
            ] {
                let answering = StubServer::start(Mode::Code(60));
                let labels = StubServer::start(Mode::Code(60));
                let engine = engine_over(
                    &answering,
                    cache(&labels, 1_000, 200).await,
                    metrics_config(),
                )
                .await
                .explain_only();
                let expr = pulsus_promql::parse(query).expect("parses");
                let answer = engine
                    .query_explain_only(&tenant(None), &expr, &grid(), None, false)
                    .await
                    .expect("explains");
                let of_node = answer
                    .explain
                    .undetermined
                    .iter()
                    .filter(|entry| entry.starts_with("node "))
                    .count();
                assert_eq!(of_node, undetermined, "{query}: {:?}", answer.explain);
                let stage = answer
                    .explain
                    .stages
                    .iter()
                    .map(|stage| stage.sql.as_str())
                    .find(|sql| sql.starts_with("declined"));
                assert_eq!(stage, declined, "{query}");
                assert_eq!(answer.statements.len(), 1, "{query}");
                assert_eq!(answering.answered(), 0, "{query}: a statement was sent");
            }
        }

        /// **T-P9-10**: an instant whose level node lists no series (kept with
        /// no statement, P3-cut) in a query `h` makes raw: the recorded empty
        /// list stays empty, so its raw push sends nothing, as the routing-off
        /// stager does for `Some(0)`; `h`'s statement alone is sent, and,
        /// explained, no stage is marked pushed again.
        #[tokio::test]
        async fn t_p9_10_an_empty_recorded_list_sends_nothing() {
            let mut failures = Vec::new();
            for org in [None, Some("t2")] {
                let server = StubServer::start(p9_1_mode());
                let cache_server = StubServer::start(Mode::Code(60));
                let slot = LevelSlot::new();
                slot.set(levels());
                let engine = engine_over(
                    &server,
                    cache(&cache_server, 1_000, 200).await,
                    metrics_config(),
                )
                .await
                .with_rollup_levels(Arc::new(slot));
                let params = MetricQueryParams {
                    start_ms: ROUTED_END,
                    end_ms: ROUTED_END,
                    step_ms: 0,
                    peer_view: None,
                };
                let from = server.answered();
                let expr =
                    pulsus_promql::parse(r#"sum(rate(m{i="none"}[12m])) + max_over_time(h[12m])"#)
                        .expect("parses");
                let got = engine.query(&tenant(org), &expr, &params).await.map(|_| ());
                let sent = since(&server, from);
                if got.is_err()
                    || sent.len() != 1
                    || !sent[0].starts_with("WITH ifNull((SELECT count()")
                {
                    failures.push(format!("{org:?}: {got:?}, {sent:#?}"));
                }
                // Explained: no stage says "pushed again raw", so `h`'s read
                // keeps its own note.
                let Ok((_, _, explain)) =
                    engine.query_explained(&tenant(org), &expr, &params).await
                else {
                    failures.push(format!("{org:?}: explained refused"));
                    continue;
                };
                let notes: Vec<_> = explain
                    .stages
                    .iter()
                    .map(|s| (s.name, s.note.clone()))
                    .collect();
                if notes.iter().any(|(_, n)| {
                    n.as_deref() == Some("native histograms in the query: pushed again raw")
                }) {
                    failures.push(format!("{org:?}: explained {notes:?}"));
                }
            }
            assert!(failures.is_empty(), "T-P9-10:\n{}", failures.join("\n"));
        }

        /// T-P9-6's pins, `(series of m, explained, peak, raw round's peak,
        /// allocations)`, metered from the query's start, each the least of
        /// four runs (a connection's timing can raise one); the raw round
        /// begins at `BEFORE_AGAIN`. Step 9b-2 moved the meter's start from
        /// there to the query's: a kept node's series list, no longer held
        /// before that point, is written after it. The values are step
        /// 9b-1's.
        const P9_METER: [(usize, bool, i64, i64, u64); 3] = [
            (200, false, 156_654, 79_870, 4_205),
            (200, true, 182_512, 115_073, 4_253),
            (2, false, 68_208, 36_828, 1_594),
        ];

        /// **T-P9-6**: T-P9-1's raw re-read stage holds no more than
        /// [`P9_METER`].
        #[tokio::test]
        async fn t_p9_6_the_raw_stage_holds_what_it_declares() {
            use super::super::super::promql_recent::tests::alloc_meter;
            let mut failures = Vec::new();
            for (series, explained, peak_pin, raw_pin, count_pin) in P9_METER {
                let server = StubServer::start(p9_1_mode());
                let cache_server = StubServer::start(Mode::Code(60));
                let slot = LevelSlot::new();
                slot.set(levels());
                let engine = engine_over(
                    &server,
                    cache(&cache_server, 1_000, series).await,
                    metrics_config(),
                )
                .await
                .with_rollup_levels(Arc::new(slot));
                // Each run's raw round is met: a missed one would read 0.
                let met = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let at = Arc::clone(&met);
                super::super::super::exec::BEFORE_AGAIN.with(|hook| {
                    *hook.borrow_mut() = Some(Arc::new(move || {
                        at.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        alloc_meter::phase(1);
                    }))
                });
                let expr = pulsus_promql::parse(P9_1_Q).expect("parses");
                let tenant = tenant(None);
                let mut best: Option<(i64, i64, u64)> = None;
                for _ in 0..4 {
                    alloc_meter::watch();
                    if explained {
                        engine
                            .query_explained(&tenant, &expr, &grid())
                            .await
                            .expect("answers");
                    } else {
                        engine
                            .query(&tenant, &expr, &grid())
                            .await
                            .expect("answers");
                    }
                    let count = alloc_meter::count();
                    let raw = alloc_meter::phase_peaks()[1];
                    let peak = alloc_meter::stop();
                    best = Some(best.map_or(
                        (peak, raw, count),
                        |(least_peak, least_raw, least_count)| {
                            (
                                least_peak.min(peak),
                                least_raw.min(raw),
                                least_count.min(count),
                            )
                        },
                    ));
                }
                super::super::super::exec::BEFORE_AGAIN.with(|h| *h.borrow_mut() = None);
                assert_eq!(met.load(std::sync::atomic::Ordering::Relaxed), 4, "T-P9-6");
                let (peak, raw, count) = best.expect("four runs");
                if peak > peak_pin || raw > raw_pin || count > count_pin + COUNT_NOISE {
                    failures.push(format!(
                        "{series} series, explained {explained}: peak {peak} ({peak_pin}), raw round {raw} ({raw_pin}), allocations {count} ({count_pin})"
                    ));
                }
            }
            assert!(failures.is_empty(), "T-P9-6:\n{}", failures.join("\n"));
        }

        /// Issue #989 step 9b-2: every statement a fallback's inputs may be
        /// written into, and what a request that sends it, or never does,
        /// answers, charges and explains.
        mod s9b2 {
            use super::*;
            use crate::QueryResult;

            const ENDS: [i64; 3] = [ROUTED_END - 1_440_000, ROUTED_END - 720_000, ROUTED_END];

            /// The routed rows of series `ks`: a level row a step end of
            /// [`ENDS`], its increase `k + 1`; the level built to the last.
            fn level_rows(ks: std::ops::Range<usize>) -> Reply {
                level_rows_to(ks, ENDS[2])
            }

            /// [`level_rows`], the level built to `built`.
            fn level_rows_to(ks: std::ops::Range<usize>, built: i64) -> Reply {
                let mut out = Vec::new();
                let mut row = |arm: u8,
                               fp: u128,
                               at_ms: i64,
                               value: f64,
                               count: u32,
                               labels: &str,
                               shard: u32| {
                    out.push(arm);
                    out.extend_from_slice(&fp.to_le_bytes());
                    out.extend_from_slice(&at_ms.to_le_bytes());
                    out.extend_from_slice(&at_ms.to_le_bytes());
                    for aggregate in [value, value, value, value] {
                        out.extend_from_slice(&aggregate.to_le_bytes());
                    }
                    out.extend_from_slice(&count.to_le_bytes());
                    out.extend_from_slice(&value.to_le_bytes());
                    out.push(0);
                    leb(&mut out, 0);
                    string(&mut out, labels);
                    out.extend_from_slice(&shard.to_le_bytes());
                };
                row(0, 0, built, 0., 0, "", 1);
                for key in ks.clone() {
                    for end_ms in ENDS {
                        row(
                            0,
                            FP + 60_000 + key as u128,
                            end_ms,
                            key as f64 + 1.,
                            12,
                            "",
                            0,
                        );
                    }
                }
                for key in ks {
                    let text = label_text(&[("i", &key.to_string()), ("job", "x")]);
                    row(2, FP + 60_000 + key as u128, 0, 0., 0, &text, 0);
                }
                Reply::Rows(routed_header(), out)
            }

            /// Paired float rows of series `ks`: 20 samples a minute apart
            /// up to `end`, rising by `k + 1`.
            fn float_rows(
                header: Vec<(&'static str, &'static str)>,
                ks: std::ops::Range<usize>,
                end: i64,
            ) -> Reply {
                let mut out = Vec::new();
                for series in ks {
                    for j in 0..20i64 {
                        out.push(3);
                        out.extend_from_slice(&(FP + 60_000 + series as u128).to_le_bytes());
                        out.extend_from_slice(&(end - (19 - j) * 60_000).to_le_bytes());
                        out.extend_from_slice(&((j as f64) * (series as f64 + 1.)).to_le_bytes());
                        leb(&mut out, 0);
                    }
                }
                Reply::Rows(header, out)
            }

            /// [`float_rows`] in a fan-out's own float statement's columns.
            fn multi_rows(ks: std::ops::Range<usize>, end: i64) -> Reply {
                let mut out = Vec::new();
                for series in ks {
                    for j in 0..20i64 {
                        out.extend_from_slice(&(FP + 60_000 + series as u128).to_le_bytes());
                        out.extend_from_slice(&(end - (19 - j) * 60_000).to_le_bytes());
                        out.extend_from_slice(&((j as f64) * (series as f64 + 1.)).to_le_bytes());
                    }
                }
                Reply::Rows(
                    vec![
                        ("fingerprint", "UInt128"),
                        ("unix_milli", "Int64"),
                        ("value", "Float64"),
                    ],
                    out,
                )
            }

            fn hist_header() -> Vec<(&'static str, &'static str)> {
                vec![
                    ("fingerprint", "UInt128"),
                    ("unix_milli", "Int64"),
                    ("schema", "Int8"),
                    ("zero_threshold", "Float64"),
                    ("zero_count", "UInt64"),
                    ("count", "UInt64"),
                    ("sum", "Float64"),
                    ("pos_span_offsets", "Array(Int32)"),
                    ("pos_span_lengths", "Array(UInt32)"),
                    ("pos_bucket_deltas", "Array(Int64)"),
                    ("neg_span_offsets", "Array(Int32)"),
                    ("neg_span_lengths", "Array(UInt32)"),
                    ("neg_bucket_deltas", "Array(Int64)"),
                    ("custom_values", "Array(Float64)"),
                    ("counter_reset_hint", "UInt8"),
                ]
            }

            /// A pushed range node's rows: value 7 at grid index 3, and the
            /// level built to the grid's end.
            fn kept_row() -> Reply {
                kept_row_at(3)
            }

            /// [`kept_row`], at grid index `gi`.
            fn kept_row_at(gi: u32) -> Reply {
                let mut out = sentinel("", "built", ROUTED_END as f64);
                leb(&mut out, 0);
                out.extend_from_slice(&gi.to_le_bytes());
                out.push(0);
                out.extend_from_slice(&7f64.to_le_bytes());
                Reply::Rows(range_header(), out)
            }

            /// A join's rows: its match is wrong at steps 7 and 3.
            fn told_wrong() -> Reply {
                fold_rows(&[(0, &[(7, 3.0), (3, 3.0)])])
            }

            /// A name-less range node's rows: its series count, then F6's
            /// sentinel.
            fn nameless_histograms() -> Reply {
                let mut out = sentinel("", "series", 1.);
                out.extend(sentinel("", "", 1.));
                Reply::Rows(range_header(), out)
            }

            /// A level instant node's rows: the level built to the grid's
            /// end, and group 0 at 7 over grid indexes 2 to 5.
            fn level_run() -> Reply {
                let mut out = Vec::new();
                for (arm, lo, hi, agg) in [(0u8, 0u32, 0u32, ROUTED_END as f64), (5, 2, 5, 7.)] {
                    out.push(arm);
                    out.extend_from_slice(&0u32.to_le_bytes());
                    out.extend_from_slice(&lo.to_le_bytes());
                    out.extend_from_slice(&hi.to_le_bytes());
                    out.extend_from_slice(&agg.to_le_bytes());
                    out.push(1);
                    out.extend_from_slice(&0i64.to_le_bytes());
                }
                Reply::Rows(level_runs_header(), out)
            }

            /// The same instant's answer, pushed again raw.
            fn raw_run() -> Reply {
                let mut out = Vec::new();
                for word in [0u32, 2, 5] {
                    out.extend_from_slice(&word.to_le_bytes());
                }
                out.extend_from_slice(&8f64.to_le_bytes());
                out.push(1);
                Reply::Rows(level_runs_header()[1..6].to_vec(), out)
            }

            /// A name-less read's rows: series `ks` as [`float_rows`], and
            /// each one's labels beside its name.
            fn nameless_rows(ks: std::ops::Range<usize>, end: i64) -> Reply {
                let Reply::Rows(header, mut out) = float_rows(labelled_header(), ks.clone(), end)
                else {
                    unreachable!("rows")
                };
                for series in ks {
                    out.push(2);
                    out.extend_from_slice(&(FP + 60_000 + series as u128).to_le_bytes());
                    out.extend_from_slice(&0i64.to_le_bytes());
                    out.extend_from_slice(&0f64.to_le_bytes());
                    leb(&mut out, 1);
                    out.push(0);
                    out.extend_from_slice(&0f64.to_le_bytes());
                    out.extend_from_slice(&0u64.to_le_bytes());
                    out.extend_from_slice(&0u64.to_le_bytes());
                    out.extend_from_slice(&0f64.to_le_bytes());
                    for _ in 0..7 {
                        leb(&mut out, 0);
                    }
                    out.push(0);
                    let labels = label_text(&[("i", &series.to_string()), ("job", "x")]);
                    string(&mut out, &format!("{labels}\nm"));
                }
                Reply::Rows(header, out)
            }

            const ROUTED: &str = "WITH ifNull((SELECT count()";
            const PAIRED: &str = "(SELECT toUInt8(3) AS arm";
            const ROUTED_READ: &str = "max, sum, count, inc, flags, h, labels, shard FROM (";
            const LEVEL: &str = "FROM metric_samples_720s";

            fn grid_past(past: i64) -> MetricQueryParams {
                let params = grid();
                MetricQueryParams {
                    start_ms: params.start_ms + past,
                    end_ms: params.end_ms + past,
                    ..params
                }
            }

            #[derive(Clone)]
            struct Case {
                name: &'static str,
                query: &'static str,
                /// Series of `m` and of `n`.
                series: usize,
                /// The label cache's series cap: 1 sends every lookup.
                cache: u64,
                routes: Vec<(&'static str, Reply)>,
                /// The levels offered; the grid is [`grid`] either way.
                levels: bool,
                /// The statement cap, when not the default.
                cap: Option<u64>,
                /// How far past [`grid`]'s, whose ends are the level's
                /// bucket ends, the request's start and end are: off them, a
                /// read's raw window and its level window differ.
                past: i64,
                /// How many statements each round sends, the last round's
                /// left out: a round starts when the one before has
                /// answered.
                rounds: &'static [usize],
                /// How many bytes of label text each series has beside its own
                /// label. Where any, `n` has one series and `m` the others.
                text: usize,
            }

            fn case(
                name: &'static str,
                query: &'static str,
                routes: Vec<(&'static str, Reply)>,
            ) -> Case {
                Case {
                    name,
                    query,
                    series: 2,
                    cache: 1_000,
                    routes,
                    levels: true,
                    cap: None,
                    past: 0,
                    rounds: match name {
                        "looked up, range F6" => &[1, 1],
                        "looked up and kept, the query raw"
                        | "level instant looked up, the query raw" => &[1, 2],
                        n if n.ends_with("the query raw") || query.contains(" or ") => &[2],
                        _ => &[1],
                    },
                    text: 0,
                }
            }

            fn cases() -> Vec<Case> {
                let end = ROUTED_END;
                let f6 = || node_histograms(1.);
                let level_reply = || level_rows(0..2);
                // Both sides' rows: a read keeps the series it named.
                let joined = || level_rows(0..1);
                let float_reply = || float_rows(paired_header(), 200..201, end);
                let looked = || {
                    vec![
                        // The read holds the lookup too: its series are named
                        // by it.
                        (ROUTED, level_reply()),
                        ("SELECT fingerprint, any(name)", lookup_rows(0..2, 0)),
                        (" AS grid_start", f6()),
                    ]
                };
                vec![
                    case(
                        "range kept",
                        "sum(rate(m[12m]))",
                        vec![(" AS grid_start", kept_row())],
                    ),
                    case(
                        "mixed join kept",
                        "sum(rate(m[12m]) / on(job) irate(n[12m]))",
                        vec![(" AS grid_start", kept_row())],
                    ),
                    case(
                        "no name kept",
                        r#"sum(rate({job="x"}[5m]))"#,
                        vec![(" AS grid_start", kept_by_name_less())],
                    ),
                    case(
                        "names by regex kept",
                        r#"sum(rate({__name__=~"m|n"}[5m]))"#,
                        vec![(" AS grid_start", kept_row())],
                    ),
                    case(
                        "range F6",
                        "sum(rate(m[12m]))",
                        vec![(ROUTED, level_reply()), (" AS grid_start", f6())],
                    ),
                    case(
                        "range F6 beside a routed read",
                        "sum(rate(m[12m])) or max_over_time(n[12m])",
                        vec![
                            (
                                "max, sum, count, inc, flags, h, labels, shard FROM (",
                                level_rows(0..2),
                            ),
                            (" AS grid_start", f6()),
                        ],
                    ),
                    Case {
                        series: 1,
                        ..case(
                            "mixed join F6",
                            "sum(rate(m[12m]) / on(job) irate(n[12m]))",
                            vec![
                                (ROUTED, joined()),
                                (" AS grid_start", f6()),
                                (PAIRED, float_reply()),
                            ],
                        )
                    },
                    Case {
                        series: 1,
                        ..case(
                            "level join F6",
                            "sum(rate(m[12m]) / on(job) rate(n[12m]))",
                            vec![
                                (" AS grid_start", f6()),
                                ("AND fingerprint IN ('9060201')", level_rows(200..201)),
                                (ROUTED, joined()),
                            ],
                        )
                    },
                    Case {
                        series: 1,
                        ..case(
                            "level join, told of a wrong match",
                            "sum(rate(m[12m]) / on(job) rate(n[12m]))",
                            vec![
                                (" AS grid_start", told_wrong()),
                                ("AND fingerprint IN ('9060201')", level_rows(200..201)),
                                (ROUTED, joined()),
                            ],
                        )
                    },
                    Case {
                        levels: false,
                        ..case(
                            "no name F6",
                            r#"sum(rate({job="x"}[5m]))"#,
                            vec![
                                (" AS grid_start", nameless_histograms()),
                                ("SELECT", nameless_rows(0..2, end)),
                            ],
                        )
                    },
                    Case {
                        levels: false,
                        ..case(
                            "names by regex F6",
                            r#"sum(rate({__name__=~"m|n"}[5m]))"#,
                            vec![
                                (" AS grid_start", f6()),
                                (PAIRED, float_rows(paired_header(), 0..2, end)),
                                ("FROM metric_hist_samples", Reply::Empty(hist_header())),
                                (
                                    "SELECT fingerprint, unix_milli, value",
                                    multi_rows(0..2, end),
                                ),
                            ],
                        )
                    },
                    Case {
                        cache: 1,
                        ..case("looked up, range F6", "sum(rate(m[12m]))", looked())
                    },
                    case(
                        "kept, the query raw",
                        "sum(rate(m[12m])) or max_over_time(h[12m])",
                        vec![
                            (ROUTED, rr_hist_reply(1)),
                            ("SELECT arm", Reply::Empty(routed_header())),
                            (LEVEL, kept_row()),
                            (" AS grid_start", kept_row()),
                        ],
                    ),
                    Case {
                        series: 1,
                        ..case(
                            "mixed join kept, the query raw",
                            "sum(rate(m[12m]) / on(job) irate(n[12m])) or max_over_time(h[12m])",
                            vec![
                                (ROUTED, rr_hist_reply(1)),
                                ("SELECT arm", Reply::Empty(routed_header())),
                                (LEVEL, kept_row()),
                                (" AS grid_start", kept_row()),
                            ],
                        )
                    },
                    Case {
                        cache: 1,
                        ..case(
                            "looked up and kept, the query raw",
                            "sum(rate(m[12m])) or max_over_time(h[12m])",
                            vec![
                                (ROUTED, rr_hist_reply(1)),
                                ("SELECT arm", Reply::Empty(routed_header())),
                                ("SELECT fingerprint, any(name)", lookup_rows(0..2, 0)),
                                (LEVEL, kept_row()),
                                (" AS grid_start", kept_row()),
                            ],
                        )
                    },
                    Case {
                        past: 80_000,
                        ..case(
                            "range F6, off the level's buckets",
                            "sum(rate(m[12m])) or max_over_time(n[12m])",
                            vec![(ROUTED, level_reply()), (" AS grid_start", f6())],
                        )
                    },
                    Case {
                        past: 80_000,
                        ..case(
                            "kept off the level's buckets, the query raw",
                            "sum(rate(m[12m])) or max_over_time(h[12m])",
                            vec![
                                (ROUTED, rr_hist_reply(1)),
                                ("SELECT arm", Reply::Empty(routed_header())),
                                (LEVEL, kept_row()),
                                (" AS grid_start", kept_row()),
                            ],
                        )
                    },
                    Case {
                        past: 80_000,
                        ..case(
                            "level instant kept off the level's buckets, the query raw",
                            "max by (job) (m) or max_over_time(h[12m])",
                            vec![
                                (ROUTED, rr_hist_reply(1)),
                                (LEVEL, level_run()),
                                ("SELECT arm", Reply::Empty(routed_header())),
                                (" AS grid_start", raw_run()),
                            ],
                        )
                    },
                    case(
                        "level instant kept",
                        "max by (job) (m)",
                        vec![(LEVEL, level_run())],
                    ),
                    case(
                        "level instant kept, the query raw",
                        "max by (job) (m) or max_over_time(h[12m])",
                        vec![
                            (ROUTED, rr_hist_reply(1)),
                            (LEVEL, level_run()),
                            ("SELECT arm", Reply::Empty(routed_header())),
                            (" AS grid_start", raw_run()),
                        ],
                    ),
                    Case {
                        cache: 1,
                        ..case(
                            "level instant looked up, the query raw",
                            "max by (job) (m) or max_over_time(h[12m])",
                            vec![
                                ("SELECT fingerprint, any(name)", lookup_rows(0..2, 0)),
                                (ROUTED, rr_hist_reply(1)),
                                (LEVEL, level_run()),
                                ("SELECT arm", Reply::Empty(routed_header())),
                                (" AS grid_start", raw_run()),
                            ],
                        )
                    },
                    // Its read's list form passes the cap, its node does not:
                    // the record names the lookup.
                    Case {
                        series: 200,
                        cap: Some(9_000),
                        ..case(
                            "level instant kept, its lookup recorded, the query raw",
                            "max by (job) (m) or max_over_time(h[12m])",
                            vec![
                                (ROUTED, rr_hist_reply(1)),
                                (LEVEL, level_run()),
                                ("SELECT arm", Reply::Empty(routed_header())),
                                (" AS grid_start", raw_run()),
                            ],
                        )
                    },
                    case(
                        "level instant F6",
                        "max by (job) (m)",
                        vec![(LEVEL, level_hist_n(1)), (" AS grid_start", raw_run())],
                    ),
                    case(
                        "no series",
                        r#"sum(rate(m{i="none"}[12m]))"#,
                        vec![(ROUTED, level_rows(0..0))],
                    ),
                    Case {
                        cap: Some(1),
                        ..case(
                            "range, a small text limit",
                            "sum(rate(m[12m]))",
                            vec![(ROUTED, level_reply()), (" AS grid_start", f6())],
                        )
                    },
                    Case {
                        series: 1,
                        cap: Some(1),
                        ..case(
                            "join, a small text limit",
                            "sum(rate(m[12m]) / on(job) irate(n[12m]))",
                            vec![
                                (ROUTED, joined()),
                                (" AS grid_start", f6()),
                                (PAIRED, float_reply()),
                            ],
                        )
                    },
                    Case {
                        series: 1,
                        levels: false,
                        cap: Some(4_000),
                        ..case(
                            "raw join F6",
                            "sum(rate(m[5m]) / on(job) rate(n[5m]))",
                            vec![
                                (" AS grid_start", f6()),
                                ("'9060201'", float_reply()),
                                (PAIRED, float_rows(paired_header(), 0..1, end)),
                            ],
                        )
                    },
                    Case {
                        cap: Some(1),
                        ..case(
                            "level instant, a small text limit",
                            "max by (job) (m)",
                            vec![(LEVEL, level_run())],
                        )
                    },
                ]
            }

            fn digest(text: &str) -> String {
                use sha2::Digest;
                sha2::Sha256::digest(text.as_bytes())
                    .iter()
                    .take(8)
                    .map(|b| format!("{b:02x}"))
                    .collect()
            }

            /// `text`, or past 400 bytes its length and digest.
            fn short(text: String) -> String {
                if text.len() <= 400 {
                    return text;
                }
                format!("{} bytes #{}", text.len(), digest(&text))
            }

            /// An answer whole: series in order, each value by its bits, and
            /// the annotations.
            fn answer(got: &QueryResult, notes: &pulsus_promql::Annotations) -> String {
                let points = match got {
                    QueryResult::Matrix(matrix) => matrix
                        .iter()
                        .map(|series| {
                            let bits: Vec<(i64, u64)> =
                                series.points.iter().map(|p| (p.0, p.1.to_bits())).collect();
                            format!("{:?} {bits:x?}", series.labels)
                        })
                        .collect::<Vec<_>>(),
                    other => vec![format!("{other:?}")],
                };
                short(format!("{points:?} {notes:?}"))
            }

            /// One statement as a line: its escaped length and the digest of
            /// its text and its settings, sorted, all but `query_id`.
            fn line(sql: &str, params: impl Iterator<Item = (String, String)>) -> String {
                let mut settings: Vec<String> = params
                    .filter(|(k, _)| k != "query_id" && k != "query")
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect();
                settings.sort();
                let head: String = sql.chars().take(28).collect();
                format!(
                    "{} {} {:?}",
                    sql.replace('?', "??").len(),
                    digest(&format!("{sql}\n{}", settings.join("&"))),
                    head
                )
            }

            /// An explain whole, a statement in it as its digest.
            fn explained(explain: &crate::logql::PlanExplain) -> Vec<String> {
                let mut out: Vec<String> = explain
                    .stages
                    .iter()
                    .map(|stage| {
                        let sql = ["SELECT", "WITH", "("]
                            .iter()
                            .any(|p| stage.sql.starts_with(p));
                        let text = if sql {
                            digest(&stage.sql)
                        } else {
                            stage.sql.clone()
                        };
                        format!("  stage {} [{text}] {:?}", stage.name, stage.note)
                    })
                    .collect();
                out.push(format!(
                    "  {} {:?} rollup {} started {} plans {}",
                    explain.result_type,
                    explain.routing,
                    explain.rollup,
                    explain.fetch_started,
                    digest(&format!("{:?} {:?}", explain.plan, explain.plans))
                ));
                out.extend(
                    explain
                        .undetermined
                        .iter()
                        .map(|u| format!("  undetermined {u}")),
                );
                out
            }

            async fn engine_for(
                server: &StubServer,
                cache_server: &StubServer,
                case: &Case,
                max_samples: Option<u64>,
            ) -> MetricsEngine {
                engine_with(
                    stub_client(&[server]).await,
                    cache_server,
                    case,
                    max_samples,
                )
                .await
            }

            /// [`engine_for`], over `client`.
            async fn engine_with(
                client: pulsus_clickhouse::ChClient,
                cache_server: &StubServer,
                case: &Case,
                max_samples: Option<u64>,
            ) -> MetricsEngine {
                let mut config = metrics_config();
                if let Some(cap) = max_samples {
                    config.max_samples = cap;
                }
                let label_cache = match case.text {
                    0 => cache(cache_server, case.cache, case.series).await,
                    text => {
                        let value = "v".repeat(text / 12);
                        let names: Vec<String> =
                            (0..12).map(|at| format!("label_{at:02}")).collect();
                        let labels: Vec<(&str, &str)> = names
                            .iter()
                            .map(|name| (name.as_str(), value.as_str()))
                            .collect();
                        let residents: Vec<(&str, usize)> = (0..case.series)
                            .map(|series| ("m", series))
                            .chain([("n", case.series)])
                            .collect();
                        cache_labelled(cache_server, &residents, case.cache, &labels).await
                    }
                };
                let mut engine = MetricsEngine::new(client, label_cache, config);
                if let Some(cap) = case.cap {
                    engine = engine.with_statement_cap(cap);
                }
                if case.levels {
                    let slot = LevelSlot::new();
                    slot.set(levels());
                    engine = engine.with_rollup_levels(Arc::new(slot));
                }
                engine
            }

            /// The statements that reached `server` since `from`, as [`line`]s in
            /// the order they arrived, but sorted within each round: a
            /// round's reads are sent together.
            fn sent(server: &StubServer, from: usize, rounds: &[usize]) -> Vec<String> {
                let mut out: Vec<String> = server.recorded()[from..]
                    .iter()
                    .map(|request| {
                        let mut params = request.url_pairs();
                        // A body with tables: its bytes, which `text` holds
                        // lossily.
                        if request.body.contains('\u{fffd}') {
                            let bytes: String =
                                request.raw.iter().map(|b| format!("{b:02x}")).collect();
                            params.push(("body".to_string(), digest(&bytes)));
                        }
                        line(&request.text(), params.into_iter())
                    })
                    .collect();
                let mut rest = out.as_mut_slice();
                for round_len in rounds {
                    let (round, after) = rest.split_at_mut((*round_len).min(rest.len()));
                    round.sort();
                    rest = after;
                }
                rest.sort();
                out
            }

            fn stub(case: &Case) -> StubServer {
                StubServer::start(Mode::Needles {
                    routes: case.routes.clone(),
                    otherwise: Reply::Code(60),
                })
            }

            /// What each of [`held`]'s runs sent, and the least they held.
            struct Held {
                statements: usize,
                /// The least peak over a run's start, in bytes.
                peak: i64,
                /// The least number of allocations.
                count: u64,
                /// Where the query is found raw, the least held then and the
                /// least peak from then on, over the run's start.
                raw: Option<(i64, i64)>,
            }

            /// `case`'s query over `params`, one run to open the connection, then five
            /// measured. The replies are paced ([`Pace`]), so each is read
            /// whole, and the client has one connection: an idle one keeps its
            /// last statement's address, so with more, what a run frees before
            /// its peak depends on which it takes first.
            ///
            /// [`Pace`]: super::super::super::super::stub_server::Pace
            fn held(case: &Case, params: &MetricQueryParams) -> Held {
                held_as(case, params, false)
            }

            /// [`held`], the query explained when `explained`.
            fn held_as(case: &Case, params: &MetricQueryParams, explained: bool) -> Held {
                use super::super::super::super::pass_failure_tests::stub_client_of;
                use super::super::super::super::promql_recent::tests::alloc_meter;
                use super::super::super::super::stub_server::Pace;
                let pace = Arc::new(Pace::default());
                let (parks, unparks) = (Arc::clone(&pace), Arc::clone(&pace));
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .on_thread_park(move || parks.before_park())
                    .on_thread_unpark(move || unparks.after_unpark())
                    .build()
                    .expect("a runtime");
                rt.block_on(async {
                    let mode = Mode::Needles {
                        routes: case.routes.clone(),
                        otherwise: Reply::Code(60),
                    };
                    let server = StubServer::start_paced(mode, pace);
                    let cache_server = StubServer::start(Mode::Code(60));
                    let client = stub_client_of(&[&server], 1).await;
                    let engine = engine_with(client, &cache_server, case, None).await;
                    let expr = pulsus_promql::parse(case.query).expect("parses");
                    let mut out = Held {
                        statements: 0,
                        peak: i64::MAX,
                        count: u64::MAX,
                        raw: None,
                    };
                    let found_raw = Arc::new(std::sync::Mutex::new(None));
                    let at = Arc::clone(&found_raw);
                    super::super::super::super::exec::BEFORE_AGAIN.with(|hook| {
                        *hook.borrow_mut() = Some(Arc::new(move || {
                            *at.lock().expect("not poisoned") = Some(alloc_meter::live());
                            alloc_meter::phase(1);
                        }));
                    });
                    for run in 0..6 {
                        let from = server.answered();
                        alloc_meter::watch();
                        let got = if explained {
                            let got = engine.query_explained(&tenant(None), &expr, params).await;
                            got.map(|_| ())
                        } else {
                            engine.query(&tenant(None), &expr, params).await.map(|_| ())
                        };
                        let count = alloc_meter::count();
                        let after = alloc_meter::phase_peaks()[1];
                        let peak = alloc_meter::stop();
                        assert!(got.is_ok(), "{}: {got:?}", case.name);
                        let sent = server.answered() - from;
                        let live = found_raw.lock().expect("not poisoned").take();
                        if run > 0 {
                            assert!(run == 1 || sent == out.statements, "{}: {sent}", case.name);
                            assert!(run == 1 || live.is_some() == out.raw.is_some());
                            out.statements = sent;
                            out.peak = out.peak.min(peak);
                            out.count = out.count.min(count);
                            let raw = live.map(|live| (live, after));
                            out.raw = raw.map(|(live, after)| {
                                let least = out.raw.unwrap_or((live, after));
                                (least.0.min(live), least.1.min(after))
                            });
                        }
                    }
                    super::super::super::super::exec::BEFORE_AGAIN
                        .with(|hook| *hook.borrow_mut() = None);
                    out
                })
            }

            /// One case in one tenant: plain, explained and explain-only,
            /// then plain and explained at a budget one below the charge.
            async fn record(case: &Case, org: Option<&'static str>) -> String {
                let (server, cache_server) = (stub(case), StubServer::start(Mode::Code(60)));
                let tenant = tenant(org);
                let expr = pulsus_promql::parse(case.query).expect("parses");
                let params = grid_past(case.past);
                let mut out = vec![format!("=== {} | {org:?} | {}", case.name, case.query)];
                let engine = engine_for(&server, &cache_server, case, None).await;
                // Every request that arrives counts, to the database and to
                // the label cache's, `SELECT 1` included.
                let arrived = |from: (usize, usize)| {
                    (server.arrived() - from.0, cache_server.arrived() - from.1)
                };
                let start = (server.arrived(), cache_server.arrived());
                let from = server.recorded().len();
                let charge = match engine.query_with_facts(&tenant, &expr, &params).await {
                    Ok((got, notes, facts)) => {
                        out.push(format!("plain {}", answer(&got, &notes)));
                        out.push(format!("charge {}", facts.charged_samples));
                        Some(facts.charged_samples)
                    }
                    Err(err) => {
                        out.push(format!("plain {err:?}"));
                        None
                    }
                };
                out.push(format!("  requests {:?}", arrived(start)));
                let plain = sent(&server, from, case.rounds);
                out.extend(plain.iter().map(|l| format!("  sent {l}")));
                let from = server.recorded().len();
                let start = (server.arrived(), cache_server.arrived());
                match engine.query_explained(&tenant, &expr, &params).await {
                    Ok((got, notes, explain)) => {
                        out.push(format!("explained {}", answer(&got, &notes)));
                        out.extend(explained(&explain));
                    }
                    Err(err) => out.push(format!("explained {err:?}")),
                }
                out.push(format!("  requests {:?}", arrived(start)));
                let again = sent(&server, from, case.rounds);
                out.push(format!("  sent as plain: {}", again == plain));
                // At the charge, and one below it: plain; explained.
                for budget in charge.into_iter().flat_map(|n| [Some(n), n.checked_sub(1)]) {
                    let Some(budget) = budget else { continue };
                    let explained_engine =
                        engine_for(&server, &cache_server, case, Some(budget)).await;
                    let got = explained_engine
                        .query(&tenant, &expr, &params)
                        .await
                        .map(|_| ());
                    let explained_run = explained_engine
                        .query_explained(&tenant, &expr, &params)
                        .await
                        .map(|_| ());
                    out.push(format!("budget {budget}: {got:?}; {explained_run:?}"));
                }
                let engine = engine_for(&server, &cache_server, case, None)
                    .await
                    .explain_only();
                let from = (server.arrived(), cache_server.arrived());
                match engine
                    .query_explain_only(&tenant, &expr, &params, None, false)
                    .await
                {
                    Ok(got) => {
                        out.push("explain-only".to_string());
                        // In the order it lists them.
                        out.extend(got.statements.iter().map(|statement| {
                            let listed_text =
                                line(&statement.sql, statement.params.iter().cloned());
                            format!("  listed {listed_text}")
                        }));
                        out.extend(explained(&got.explain));
                    }
                    Err(err) => out.push(format!("explain-only {err:?}")),
                }
                out.push(format!("  requests {:?}", arrived(from)));
                out.push(String::new());
                out.join("\n")
            }

            /// `got` against the committed file `want`: the first line that
            /// differs, or, regenerating, the file written.
            fn compare(name: &str, got: &str, want: &str) {
                if let Ok(dir) = std::env::var("PULSUS_WRITE_9B2") {
                    std::fs::write(std::path::Path::new(&dir).join(name), got).expect("write");
                    return;
                }
                let differ: Vec<String> = got
                    .lines()
                    .zip(want.lines())
                    .enumerate()
                    .filter(|(_, (g, w))| g != w)
                    .take(6)
                    .map(|(i, (g, w))| format!("line {}:\n got {g}\nwant {w}", i + 1))
                    .collect();
                assert!(got == want, "{name}: {}", differ.join("\n"));
            }

            /// **T9b2-1**: each case of [`cases`] in both tenants, whole, as
            /// recorded on step 9b-1: what is sent, by length, text and
            /// settings; the answer, its order and bits; the charge; the
            /// refusal one sample below it; the explain; and what
            /// explain-only lists.
            #[tokio::test(flavor = "multi_thread")]
            async fn t9b2_1_every_fallback_is_what_the_base_sends() {
                let mut got = String::new();
                for case in cases() {
                    for org in [None, Some("t2")] {
                        got.push_str(&record(&case, org).await);
                        got.push('\n');
                    }
                }
                compare(
                    "p9b2_sent.txt",
                    &got,
                    include_str!("../../tests/golden/promql_compiler/p9b2_sent.txt"),
                );
            }

            /// A name-less range node's rows with no histogram: 7 at one step.
            fn kept_by_name_less() -> Reply {
                let mut out = sentinel("", "series", 1.);
                leb(&mut out, 0);
                out.extend_from_slice(&3u32.to_le_bytes());
                out.push(0);
                out.extend_from_slice(&7f64.to_le_bytes());
                Reply::Rows(range_header(), out)
            }

            /// What `case` sends at each statement cap from 1 to `top`, one
            /// entry a cap at which it changes.
            async fn forms_of(case: Case, org: Option<&'static str>, top: u64) -> String {
                const STEP: u64 = 61;
                let cache_server = StubServer::start(Mode::Code(60));
                let expr = pulsus_promql::parse(case.query).expect("parses");
                let labels = cache(&cache_server, case.cache, case.series).await;
                let tenant = tenant(org);
                let at = async |cap: u64| -> String {
                    let server = stub(&case);
                    let mut engine = engine_over(&server, Arc::clone(&labels), metrics_config())
                        .await
                        .with_statement_cap(cap);
                    if case.levels {
                        let slot = LevelSlot::new();
                        slot.set(levels());
                        engine = engine.with_rollup_levels(Arc::new(slot));
                    }
                    let got = match engine.query_with_facts(&tenant, &expr, &grid()).await {
                        Ok((_, _, facts)) => format!("answers, charge {}", facts.charged_samples),
                        Err(err) => format!("{err:?}"),
                    };
                    format!("{got}\n    {}", sent(&server, 0, &[]).join("\n    "))
                };
                // The other two modes at a cap: explained, its answer,
                // whether it sent what plain does, settings included, and
                // its explain whole; explain-only, that it sent nothing,
                // what it lists, in its order, and its explain whole; and
                // whether plain's first round is what it lists.
                let modes_at = async |cap: u64| -> String {
                    let server = stub(&case);
                    let case = Case {
                        cap: Some(cap),
                        ..case.clone()
                    };
                    let engine = engine_for(&server, &cache_server, &case, None)
                        .await
                        .explain_only();
                    let before = (server.arrived(), cache_server.arrived());
                    let only = engine
                        .query_explain_only(&tenant, &expr, &grid(), None, false)
                        .await
                        .unwrap_or_else(|err| panic!("{}: {err:?}", case.name));
                    let after = (
                        server.arrived() - before.0,
                        cache_server.arrived() - before.1,
                    );
                    let listed: Vec<String> = only
                        .statements
                        .iter()
                        .map(|w| line(&w.sql, w.params.iter().cloned()))
                        .collect();
                    let engine = engine_for(&server, &cache_server, &case, None).await;
                    let start = (server.arrived(), cache_server.arrived());
                    let (plain_answer, charge) = match engine
                        .query_with_facts(&tenant, &expr, &grid())
                        .await
                    {
                        Ok((got, notes, facts)) => (answer(&got, &notes), facts.charged_samples),
                        Err(err) => (format!("{err:?}"), 0),
                    };
                    let rounds = [listed.len()];
                    let plain = sent(&server, 0, &rounds);
                    let middle = (server.arrived(), cache_server.arrived());
                    let from = server.recorded().len();
                    let mut out = match engine.query_explained(&tenant, &expr, &grid()).await {
                        Ok((got, notes, explain)) => {
                            let mut out = vec![format!("explained {}", answer(&got, &notes))];
                            out.extend(explained(&explain));
                            out
                        }
                        Err(err) => vec![format!("explained {err:?}")],
                    };
                    let end = (server.arrived(), cache_server.arrived());
                    out.push(format!(
                        "  requests, plain and explained: {:?} {:?}",
                        (middle.0 - start.0, middle.1 - start.1),
                        (end.0 - middle.0, end.1 - middle.1)
                    ));
                    out.push(format!(
                        "  plain answers the same: {}",
                        out[0].strip_prefix("explained ") == Some(plain_answer.as_str())
                    ));
                    out.push(format!(
                        "  sent as plain: {}",
                        sent(&server, from, &rounds) == plain
                    ));
                    // By digest, a table node's of its whole body: the
                    // first round, then what follows it.
                    let digests: Vec<&str> = plain
                        .iter()
                        .map(|l| l.split(' ').nth(1).expect("a digest"))
                        .collect();
                    let (first_round, after_it) = digests.split_at(listed.len().min(digests.len()));
                    out.push(format!(
                        "  plain's rounds: {} | {}",
                        first_round.join(" "),
                        after_it.join(" ")
                    ));
                    let mut first = listed.clone();
                    first.sort();
                    out.push(format!(
                        "  plain's first round is the listing: {}",
                        plain.starts_with(&first)
                    ));
                    // At the charge, and one below it: plain; explained.
                    for budget in [charge, charge.saturating_sub(1)] {
                        let explained_engine =
                            engine_for(&server, &cache_server, &case, Some(budget)).await;
                        let got = explained_engine
                            .query(&tenant, &expr, &grid())
                            .await
                            .map(|_| ());
                        let explained_run = explained_engine
                            .query_explained(&tenant, &expr, &grid())
                            .await
                            .map(|_| ());
                        out.push(format!("  budget {budget}: {got:?}; {explained_run:?}"));
                    }
                    out.push(format!("explain-only requests {after:?}"));
                    out.extend(listed.iter().map(|l| format!("  listed {l}")));
                    out.extend(explained(&only.explain));
                    out.join("\n  ")
                };
                let mut got = format!("=== {} | {org:?} | {}\n", case.name, case.query);
                let mut low = 1;
                let mut now = at(low).await;
                let mut modes = modes_at(low).await;
                got.push_str(&format!("  from {low}: {now}\n  {modes}\n"));
                while low < top {
                    let high = low + STEP;
                    if at(high).await == now {
                        low = high;
                        continue;
                    }
                    let (mut lo, mut hi) = (low, high);
                    while hi - lo > 1 {
                        let mid = lo + (hi - lo) / 2;
                        if at(mid).await == now {
                            lo = mid;
                        } else {
                            hi = mid;
                        }
                    }
                    // The modes at the last cap of the outcome that ends.
                    got.push_str(&format!(
                        "  to {}: the modes as at its first: {}\n",
                        hi - 1,
                        modes_at(hi - 1).await == modes
                    ));
                    now = at(hi).await;
                    modes = modes_at(hi).await;
                    got.push_str(&format!("  from {hi}: {now}\n  {modes}\n"));
                    low = hi;
                }
                // Nothing changes past `top`: the last outcome is what a
                // request under no cap has.
                assert_eq!(now, at(1 << 20).await, "{}: past {top}", case.name);
                got
            }

            /// **T9b2-2**: the statements a request sends as a function of
            /// the statement cap: every cap at which they change, to the
            /// byte (scanned each 61 bytes, then bisected; a change undone
            /// within 61 bytes would be missed), from 1 to past the longest,
            /// both tenants; at each of those caps the explained and
            /// explain-only runs; and those again at the cap below it. The routed read's four forms, the
            /// name-regex fan-out's one statement and two, and a table node
            /// are each a row.
            #[tokio::test(flavor = "multi_thread")]
            async fn t9b2_2_the_form_of_each_fallback_changes_at_the_same_byte() {
                let mut runs = Vec::new();
                for (name, query, series, top) in [
                    (
                        "range F6 beside a routed read",
                        "sum(rate(m[12m])) or max_over_time(n[12m])",
                        20,
                        8_600,
                    ),
                    (
                        "range F6 beside a routed read",
                        r#"sum(rate(m{i=~"[0-9]?[0-9]"}[12m])) or max_over_time(h[12m])"#,
                        100,
                        25_000,
                    ),
                    ("range F6", "sum by (i) (rate(m[12m]))", 20, 8_600),
                    ("mixed join F6", "", 20, 15_000),
                    ("level join F6", "", 20, 15_000),
                    (
                        "level join F6",
                        "sum(rate(m[12m]) / on(job) rate(n[12m])) or max_over_time(h[12m])",
                        20,
                        15_000,
                    ),
                    ("names by regex F6", "", 20, 8_600),
                    ("kept, the query raw", "", 20, 8_600),
                    ("level instant kept, the query raw", "", 20, 8_600),
                ] {
                    let mut case = cases()
                        .into_iter()
                        .find(|c| c.name == name)
                        .expect("a case");
                    case.series = series;
                    if !query.is_empty() {
                        case.query = query;
                    }
                    for org in [None, Some("t2")] {
                        runs.push(tokio::spawn(forms_of(case.clone(), org, top)));
                    }
                }
                let mut got = String::new();
                for run in runs {
                    got.push_str(&run.await.expect("a run"));
                }
                compare(
                    "p9b2_forms.txt",
                    &got,
                    include_str!("../../tests/golden/promql_compiler/p9b2_forms.txt"),
                );
            }

            /// **T9b2-3** (declared change): a fallback of each of the three
            /// range stagers given another tenant. (a) Its node answers: the
            /// fallback is never written, the request answers with the one
            /// statement (step 9b-1 refused it, nothing sent), after the
            /// lookup where its selector has no name. (b) The node
            /// counts a histogram: the fallback is refused in its own round,
            /// after the node's statement and before anything of that round
            /// is sent.
            #[tokio::test]
            async fn t9b2_3_a_fallback_is_checked_in_the_round_that_sends_it() {
                use super::super::super::super::render::alteration;
                let mut failures = Vec::new();
                for (name, needle, kept) in [
                    ("range F6", "SELECT arm, fingerprint, t, t_last", kept_row()),
                    (
                        "mixed join F6",
                        "SELECT arm, fingerprint, t, t_last",
                        kept_row(),
                    ),
                    (
                        "no name F6",
                        "SELECT toUInt8(2), fingerprint",
                        kept_by_name_less(),
                    ),
                    ("names by regex F6", PAIRED, kept_row()),
                ] {
                    for (org, own) in [(None, "org_id = ''"), (Some("t2"), "org_id = 't2'")] {
                        for sent_fallback in [false, true] {
                            let mut case = cases()
                                .into_iter()
                                .find(|c| c.name == name)
                                .expect("a case");
                            if !sent_fallback {
                                case.routes.insert(0, (" AS grid_start", kept.clone()));
                            }
                            let (server, cache_server) =
                                (stub(&case), StubServer::start(Mode::Code(60)));
                            let engine = engine_for(&server, &cache_server, &case, None).await;
                            let expr = pulsus_promql::parse(case.query).expect("parses");
                            let before = (server.arrived(), cache_server.arrived());
                            alteration::set(&[needle], own, "org_id = 't9'");
                            let got = engine
                                .query(&tenant(org), &expr, &grid())
                                .await
                                .map(|(r, _)| r);
                            alteration::clear();
                            // `SELECT 1` and the label cache's included.
                            let lookups = usize::from(name == "no name F6");
                            let requests = server.requests();
                            let node_only = (
                                server.arrived() - before.0,
                                cache_server.arrived() - before.1,
                            ) == (lookups + 1, 0)
                                && requests.len() == lookups + 1
                                && requests[lookups].contains(" AS grid_start");
                            let ok = match (&got, sent_fallback) {
                                (Ok(QueryResult::Matrix(matrix)), false) => {
                                    matrix.len() == 1
                                        && matrix[0].points.len() == 1
                                        && matrix[0].points[0].1.to_bits() == 7f64.to_bits()
                                }
                                (Err(crate::ReadError::Contract(breach)), true) => matches!(
                                    breach.rule,
                                    super::super::super::super::render::check::Rule::Tenancy
                                ),
                                _ => false,
                            };
                            if !(ok && node_only) {
                                failures.push(format!(
                                    "{name} {org:?} sent {sent_fallback}: {got:?}, {} sent",
                                    server.requests().len()
                                ));
                            }
                        }
                    }
                }
                assert!(failures.is_empty(), "T9b2-3:\n{}", failures.join("\n"));
            }

            /// **T9b2-4**: the name-regex node's 8 MiB refusal stays at
            /// staging. Its series' IDs have 39 digits: 195,084 of them are
            /// 8,388,610 bytes, refused with no request to the database or the
            /// label cache's; 195,083 fit, and a statement is sent. Both
            /// tenants.
            #[tokio::test]
            async fn t9b2_4_too_many_ids_are_refused_before_anything_is_sent() {
                const WANT: &str = "QueryTextBytes { rendered_bytes: 8388610, cap: 8388608 }";
                let expr =
                    pulsus_promql::parse(r#"sum(rate({__name__=~"m|n"}[5m]))"#).expect("parses");
                for (org, count, refused) in [
                    (None, 195_084u128, true),
                    (Some("t2"), 195_084, true),
                    (None, 195_083, false),
                    (Some("t2"), 195_083, false),
                ] {
                    let tenant = tenant(org);
                    let mut index = LabelIndex::default();
                    for series in 0..count {
                        index.apply(
                            Fingerprint::from_raw(u128::MAX - series),
                            if series % 2 == 0 { "m" } else { "n" },
                            ROUTED_END - HOUR,
                            0,
                            LabelSet::default,
                        );
                    }
                    index.sweep_time_ms = ROUTED_END;
                    index.covered_from_ms = ROUTED_END - 24 * HOUR;
                    index.generation = 1;
                    let server = StubServer::start(Mode::Code(60));
                    let cache_server = StubServer::start(Mode::Code(60));
                    let mut config = cache_config();
                    config.cache_max_series = 1_000_000;
                    let labels =
                        Arc::new(LabelCache::new(stub_client(&[&cache_server]).await, config));
                    *labels.tenant_cache(&tenant).write_index() = index;
                    let mut cfg = metrics_config();
                    cfg.max_metric_fanout = 1_000_000;
                    cfg.max_cache_scan = 1_000_000;
                    cfg.cache_max_series = 1_000_000;
                    let engine = engine_over(&server, labels, cfg).await;
                    let before = (server.arrived(), cache_server.arrived());
                    let got = engine.query(&tenant, &expr, &grid()).await.map(|_| ());
                    let sent = (
                        server.arrived() - before.0,
                        cache_server.arrived() - before.1,
                    );
                    let reason = match &got {
                        Err(crate::ReadError::QueryTooBroad(why)) => format!("{why:?}"),
                        _ => String::new(),
                    };
                    let node = server
                        .requests()
                        .iter()
                        .any(|r| r.contains(" AS grid_start"));
                    if refused {
                        assert_eq!((reason.as_str(), sent), (WANT, (0, 0)), "{org:?} {count}");
                    } else {
                        // The node's statement went out; the label cache's
                        // was not asked.
                        assert_eq!(
                            (reason.as_str(), node, sent.1),
                            ("", true, 0),
                            "{org:?} {count}"
                        );
                    }
                }
            }

            /// **T-P8a-6**: and **T-P8a2-7**: what an aggregate over a range
            /// function, and over a plain metric, sends, by where its series
            /// come from, however many the lookup finds: one statement where the label cache
            /// lists them, a whole metric or a part of one, and the lookup
            /// before it where it does not. Where the lookup finds none there
            /// is no node, and at a level the built time is read for more than
            /// one point. A lookup that fails is the request's error. The
            /// charge is the runs; the explain has one stage for the lookup.
            #[tokio::test]
            async fn t_p8a_6_the_statements_the_charge_and_the_stages() {
                // Each group: 1 over five steps, then 2 over two.
                let node = |groups: usize| {
                    let rows = (0..groups).flat_map(|group| {
                        (0..7).map(move |gi| (group.to_string(), gi, if gi < 5 { 1. } else { 2. }))
                    });
                    (" AS grid_start", range_agg_rows("i", rows))
                };
                let looked =
                    |series: usize| ("SELECT fingerprint, any(name)", lookup_rows(0..series, 0));
                let built = || (ROUTED, Reply::Empty(routed_header()));
                let (listed, missed) = (1_000, 1);
                let point = MetricQueryParams {
                    start_ms: ROUTED_END,
                    ..grid()
                };
                let cached = "label cache: 2 matching series";
                let part = "label cache: 1 matching series";
                let found = "OverCardinality { matched: 2, cap: 1 }; label lookup: 2 series";
                let none = "OverCardinality { matched: 2, cap: 1 }; label lookup: 0 series";
                let sent = |stages: &str, series: usize| {
                    format!(
                        "{stages}; the series are sent beside the statement as an external table: \
                         ids_lhs ({series} rows)"
                    )
                };
                let many = "OverCardinality { matched: 2, cap: 1 }; label lookup: 300 series";
                let mut failures = Vec::new();
                for (whole, a_part, stages, read) in [
                    (
                        "sum by (i) (rate(m[12m]))",
                        r#"sum by (i) (rate(m{i="0"}[12m]))"#,
                        "sum by (i); rate[12m]",
                        "metric_samples_720s.last, inc served (1764983940000, 1764999360000], built to 1764983940000",
                    ),
                    (
                        "max by (i) (m)",
                        r#"max by (i) (m{i="0"})"#,
                        "max by (i); the last reading within 5m",
                        "metric_samples_720s.last served (1764984660000, 1764999360000], built to 1764984660000",
                    ),
                    // Step P6b: the members kept, one a group.
                    (
                        "topk by (i) (3, rate(m[12m]))",
                        r#"topk by (i) (3, rate(m{i="0"}[12m]))"#,
                        "topk 3 by (i); rate[12m]",
                        "metric_samples_720s.last, inc served (1764983940000, 1764999360000], built to 1764983940000",
                    ),
                    (
                        "bottomk by (i) (3, m)",
                        r#"bottomk by (i) (3, m{i="0"})"#,
                        "bottomk 3 by (i); the last reading within 5m",
                        "metric_samples_720s.last served (1764984660000, 1764999360000], built to 1764984660000",
                    ),
                ] {
                    let (two, one) = (sent(stages, 2), sent(stages, 1));
                    let level = |series: usize| format!("{}; {read}", sent(stages, series));
                    let (two_level, one_level, many_level) = (level(2), level(1), level(300));
                    let failed = Mode::Code(60);
                    let answers = |routes: Vec<(&'static str, Reply)>| Mode::Needles {
                        routes,
                        otherwise: Reply::Code(60),
                    };
                    for (name, query, params, cache, levels, mode, want) in [
                        (
                            "listed, raw",
                            whole,
                            grid(),
                            listed,
                            false,
                            answers(vec![node(2)]),
                            Ok((1, 4, vec![cached, two.as_str()])),
                        ),
                        (
                            "listed, level",
                            whole,
                            grid(),
                            listed,
                            true,
                            answers(vec![node(2)]),
                            Ok((1, 4, vec![cached, two_level.as_str()])),
                        ),
                        // What the level is read over ends at the last step.
                        (
                            "listed, level, 17 s past the last step",
                            whole,
                            MetricQueryParams {
                                end_ms: grid().end_ms + 17_000,
                                ..grid()
                            },
                            listed,
                            true,
                            answers(vec![node(2)]),
                            Ok((1, 4, vec![cached, two_level.as_str()])),
                        ),
                        (
                            "a part, raw",
                            a_part,
                            grid(),
                            listed,
                            false,
                            answers(vec![node(1)]),
                            Ok((1, 2, vec![part, one.as_str()])),
                        ),
                        (
                            "a part, level",
                            a_part,
                            grid(),
                            listed,
                            true,
                            answers(vec![node(1)]),
                            Ok((1, 2, vec![part, one_level.as_str()])),
                        ),
                        (
                            "looked up, raw",
                            whole,
                            grid(),
                            missed,
                            false,
                            answers(vec![looked(2), node(2)]),
                            Ok((2, 4, vec![found, two.as_str()])),
                        ),
                        (
                            "looked up, level",
                            whole,
                            grid(),
                            missed,
                            true,
                            answers(vec![looked(2), node(2)]),
                            Ok((2, 4, vec![found, two_level.as_str()])),
                        ),
                        (
                            "300 looked up, level",
                            whole,
                            grid(),
                            missed,
                            true,
                            answers(vec![looked(300), node(2)]),
                            Ok((2, 4, vec![many, many_level.as_str()])),
                        ),
                        (
                            "none found, raw",
                            whole,
                            grid(),
                            missed,
                            false,
                            answers(vec![looked(0)]),
                            Ok((1, 0, vec![none])),
                        ),
                        (
                            "none found, level",
                            whole,
                            grid(),
                            missed,
                            true,
                            answers(vec![built(), looked(0)]),
                            Ok((2, 0, vec![none, "declined: NoSeriesListed"])),
                        ),
                        (
                            "none found, level, one point",
                            whole,
                            point.clone(),
                            missed,
                            true,
                            answers(vec![built(), looked(0)]),
                            Ok((2, 0, vec![none, "declined: NoSeriesListed"])),
                        ),
                        (
                            "the lookup fails",
                            whole,
                            grid(),
                            missed,
                            true,
                            failed,
                            Err(1),
                        ),
                    ] {
                        let server = StubServer::start(mode);
                        let cache_server = StubServer::start(Mode::Code(60));
                        let case = Case {
                            cache,
                            levels,
                            ..case(name, query, Vec::new())
                        };
                        let engine = engine_for(&server, &cache_server, &case, None).await;
                        let expr = pulsus_promql::parse(query).expect("parses");
                        let tenant = tenant(None);
                        let from = server.answered();
                        let plain = engine.query_with_facts(&tenant, &expr, &params).await;
                        let statements = server.answered() - from;
                        let explained = engine.query_explained(&tenant, &expr, &params).await;
                        let got = match (plain, explained) {
                            (Ok((_, _, facts)), Ok((_, _, explain))) => {
                                let stages = explain
                                    .stages
                                    .iter()
                                    .filter(|stage| {
                                        ["series_resolution", "pushed_aggregate"]
                                            .contains(&stage.name)
                                    })
                                    .map(|stage| match &stage.note {
                                        Some(note) if !stage.sql.starts_with("declined") => note,
                                        _ => &stage.sql,
                                    })
                                    .cloned()
                                    .collect::<Vec<_>>();
                                Ok((statements, facts.charged_samples, stages))
                            }
                            (Err(crate::ReadError::Clickhouse(_)), Err(_)) => Err(statements),
                            (plain, explained) => panic!("{name}: {plain:?} {explained:?}"),
                        };
                        let want = want.map(|(statements, charge, stages)| {
                            let stages = stages.into_iter().map(str::to_string).collect();
                            (statements, charge, stages)
                        });
                        if got != want {
                            failures.push(format!("{name}: {got:#?}, want {want:#?}"));
                        }
                    }
                }
                assert!(failures.is_empty(), "T-P8a-6:\n{}", failures.join("\n"));
            }

            /// What a request sent, or would send: a lookup of a node's series,
            /// an aggregate, or a read of samples.
            fn kind_of(sql: &str) -> &'static str {
                match sql {
                    sql if sql.starts_with("SELECT fingerprint") => "lookup",
                    sql if sql.contains(" AS grid_start") => "aggregate",
                    _ => "read",
                }
            }

            /// **T-P8a2-7**: what follows an aggregate over a plain metric, by
            /// what a native histogram does to it, and what a listing says of
            /// it unsent, beside an aggregate over a range function: raw,
            /// `max` answers with the histogram left out and `sum` is read in;
            /// at a level `max` is asked again raw, by the numbers it has.
            /// Each is named in `undetermined` where its rows may decide a
            /// read. `plans` says the statement works it out where it is read
            /// raw, and at a level has no entry.
            #[tokio::test]
            async fn t_p8a2_7_what_follows_a_histogram_and_what_is_listed() {
                // One group, 1 over two steps, then 2; with a histogram met.
                const POINTS: &[(u32, f64)] = &[(0, 1.), (1, 1.), (2, 2.)];
                let node = || (" AS grid_start", fold_rows(&[(1, POINTS)]));
                let met = |points| {
                    (
                        " AS grid_start",
                        fold_rows(&[(1, points), (0, &[(22, 1.)])]),
                    )
                };
                // At a level nothing is read where a histogram is counted, by
                // the node and by the request, whose only selector it reads.
                let met_level = || {
                    (
                        "FROM metric_samples_720s",
                        fold_rows(&[(0, &[(22, 1.), (23, 1.)])]),
                    )
                };
                let samples = || ("(SELECT toUInt8(3) AS arm", Reply::Empty(paired_header()));
                let routed = || (ROUTED, rr_hist_reply(1));
                let looked = || ("SELECT fingerprint", lookup_rows(0..2, 0));
                let (max, sum, rate) = (
                    "max by (i) (m)",
                    "sum by (i) (m)",
                    "sum by (i) (rate(m[12m]))",
                );
                let no_name = r#"max by (i) ({job="x"})"#;
                let (listed, missed) = (1_000, 1);
                let mut failures = Vec::new();
                for (query, cache, levels, routes, want) in [
                    (
                        max,
                        listed,
                        false,
                        vec![node()],
                        ("aggregate", 2, "aggregate", 0, 1),
                    ),
                    (
                        max,
                        listed,
                        false,
                        vec![met(POINTS)],
                        ("aggregate", 2, "aggregate", 0, 1),
                    ),
                    (
                        max,
                        listed,
                        true,
                        vec![node()],
                        ("aggregate", 2, "aggregate", 1, 0),
                    ),
                    (
                        max,
                        listed,
                        true,
                        vec![met_level(), met(POINTS)],
                        ("aggregate, aggregate", 2, "aggregate", 1, 0),
                    ),
                    (
                        max,
                        missed,
                        true,
                        vec![met_level(), met(POINTS), looked()],
                        ("lookup, aggregate, aggregate", 2, "lookup", 0, 0),
                    ),
                    (
                        max,
                        missed,
                        false,
                        vec![node(), looked()],
                        ("lookup, aggregate", 2, "lookup", 0, 0),
                    ),
                    (
                        no_name,
                        listed,
                        false,
                        vec![node(), looked()],
                        ("lookup, aggregate", 2, "lookup", 0, 0),
                    ),
                    (
                        sum,
                        listed,
                        false,
                        vec![met(POINTS), samples()],
                        ("aggregate, read", 2, "aggregate", 1, 1),
                    ),
                    (
                        sum,
                        listed,
                        true,
                        vec![routed(), met_level(), samples()],
                        ("aggregate, read", 0, "aggregate", 1, 0),
                    ),
                    (
                        sum,
                        missed,
                        false,
                        vec![met(POINTS), samples(), looked()],
                        ("lookup, aggregate, read", 2, "lookup", 0, 0),
                    ),
                    (
                        rate,
                        listed,
                        false,
                        vec![met(&[]), samples()],
                        ("aggregate, read", 0, "aggregate", 1, 1),
                    ),
                    (
                        rate,
                        listed,
                        true,
                        vec![routed(), met_level(), samples()],
                        ("aggregate, read", 0, "aggregate", 1, 0),
                    ),
                    (
                        rate,
                        missed,
                        false,
                        vec![node(), looked()],
                        ("lookup, aggregate", 2, "lookup", 0, 0),
                    ),
                ] {
                    for org in [None, Some("t2")] {
                        let name = format!("{query} cache {cache} levels {levels} {org:?}");
                        let server = StubServer::start(Mode::Needles {
                            routes: routes.clone(),
                            otherwise: Reply::Code(60),
                        });
                        let cache_server = StubServer::start(Mode::Code(60));
                        let case = Case {
                            cache,
                            levels,
                            ..case("a node", query, Vec::new())
                        };
                        let engine = engine_for(&server, &cache_server, &case, None).await;
                        let expr = pulsus_promql::parse(query).expect("parses");
                        let from = server.answered();
                        let answer = engine.query_with_facts(&tenant(org), &expr, &grid()).await;
                        let charged = answer.map(|(_, _, facts)| facts.charged_samples);
                        let sent: Vec<&str> = since(&server, from)
                            .iter()
                            .map(|sql| kind_of(sql))
                            .collect();
                        let unsent = engine_for(&server, &cache_server, &case, None)
                            .await
                            .explain_only()
                            .query_explain_only(&tenant(org), &expr, &grid(), None, false)
                            .await
                            .expect("lists");
                        let listed: Vec<&str> = unsent
                            .statements
                            .iter()
                            .map(|statement| kind_of(&statement.sql))
                            .collect();
                        let open = unsent
                            .explain
                            .undetermined
                            .iter()
                            .filter(|entry| entry.starts_with("node "))
                            .count();
                        // The plans whose statement works the aggregate out.
                        let worked_out = unsent
                            .explain
                            .plans
                            .iter()
                            .map(|plan| serde_json::to_value(plan).expect("serialize"))
                            .filter(|plan| {
                                plan["parts"]
                                    .as_array()
                                    .is_some_and(|parts| parts.len() == 1)
                            })
                            .count();
                        let got = (
                            &*sent.join(", "),
                            charged.unwrap_or(u64::MAX),
                            &*listed.join(", "),
                            open,
                            worked_out,
                        );
                        if got != want {
                            failures.push(format!(
                                "{name}: {got:?}, want {want:?}; {:?} {:?}",
                                unsent.explain.undetermined, unsent.explain.plans
                            ));
                        }
                    }
                }
                assert!(failures.is_empty(), "T-P8a2-7:\n{}", failures.join("\n"));
            }

            /// **T-P8a2-7**: the entry of an aggregate begins with its stages, a
            /// range function's number with them.
            #[tokio::test]
            async fn t_p8a2_7_an_entry_begins_with_its_stages() {
                for (query, stages) in [
                    ("sum(rate(m[12m]))", "sum; rate[12m]"),
                    ("sum by (i) (m)", "sum by (i); the last reading within 5m"),
                    (
                        "sum without (i) (m * 8 > 1)",
                        "sum without (i); numbers applied: 2; the last reading within 5m",
                    ),
                    (
                        "sum(quantile_over_time(0.1, m[5m]))",
                        "sum; quantile_over_time(0.1)[5m]",
                    ),
                    (
                        "sum(quantile_over_time(0.9, m[5m]))",
                        "sum; quantile_over_time(0.9)[5m]",
                    ),
                ] {
                    let server = StubServer::start(Mode::Needles {
                        routes: vec![(" AS grid_start", fold_rows(&[(1, &[(0, 1.)])]))],
                        otherwise: Reply::Code(60),
                    });
                    let cache_server = StubServer::start(Mode::Code(60));
                    let case = Case {
                        levels: false,
                        ..case("an entry", query, Vec::new())
                    };
                    let engine = engine_for(&server, &cache_server, &case, None).await;
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let (_, _, explain) = engine
                        .query_explained(&tenant(None), &expr, &grid())
                        .await
                        .expect("answers");
                    let told = explain
                        .stages
                        .iter()
                        .find(|stage| stage.name == "pushed_aggregate")
                        .and_then(|stage| stage.note.as_deref());
                    let table = "the series are sent beside the statement as an external table: \
                                 ids_lhs (2 rows)";
                    assert_eq!(told, Some(&*format!("{stages}; {table}")), "{query}");
                }
            }

            /// **T-P8a2-7**: `count` over 300 series looked up at a level, two of
            /// them with readings, so that its steps hold 1, 2 and 1: three
            /// runs, where the level's samples were read in. A limit of 2
            /// refuses it.
            #[tokio::test]
            async fn t_p8a2_7_a_count_at_a_level_is_charged_its_runs() {
                for (limit, answered) in [(3, true), (2, false)] {
                    let server = StubServer::start(Mode::Needles {
                        routes: vec![
                            ("SELECT fingerprint, any(name)", lookup_rows(0..300, 0)),
                            (
                                " AS grid_start",
                                fold_rows(&[(1, &[(0, 1.), (1, 2.), (2, 1.)])]),
                            ),
                        ],
                        otherwise: Reply::Code(60),
                    });
                    let cache_server = StubServer::start(Mode::Code(60));
                    let case = Case {
                        cache: 1,
                        ..case("a count", "count(m)", Vec::new())
                    };
                    let engine = engine_for(&server, &cache_server, &case, Some(limit)).await;
                    let expr = pulsus_promql::parse("count(m)").expect("parses");
                    let got = engine.query_with_facts(&tenant(None), &expr, &grid()).await;
                    match got {
                        Ok((_, _, facts)) => {
                            assert!(answered, "a limit of {limit}");
                            assert_eq!(facts.charged_samples, 3);
                        }
                        Err(crate::ReadError::QueryTooBroad(_)) => {
                            assert!(!answered, "a limit of {limit}")
                        }
                        Err(error) => panic!("a limit of {limit}: {error:?}"),
                    }
                }
            }

            /// **T-P8a2-7**: off the level's rows a node's lookup asks from
            /// where its raw read starts, which is before the level's start, so
            /// a series heard of only between is numbered, and is in the table
            /// of the raw statement that a histogram of another selector brings.
            #[tokio::test]
            async fn t_p8a2_7_the_lookup_covers_the_raw_read() {
                let query = "max(m) + on () count(h * 2)";
                let asked = grid_past(25 * 60_000);
                let server = StubServer::start(Mode::Needles {
                    routes: vec![
                        ("SELECT fingerprint, any(name)", lookup_rows(0..2, 0)),
                        (" AS grid_start", fold_rows(&[(0, &[(23, 1.)])])),
                        (ROUTED, Reply::Empty(routed_header())),
                        ("(SELECT toUInt8(3) AS arm", Reply::Empty(paired_header())),
                    ],
                    otherwise: Reply::Code(60),
                });
                let cache_server = StubServer::start(Mode::Code(60));
                let case = Case {
                    cache: 1,
                    ..case("off the rows", query, Vec::new())
                };
                let engine = engine_for(&server, &cache_server, &case, None).await;
                let expr = pulsus_promql::parse(query).expect("parses");
                let from = server.answered();
                engine
                    .query(&tenant(None), &expr, &asked)
                    .await
                    .expect("answers");
                let sent = since(&server, from);
                let lookup = sent
                    .iter()
                    .find(|sql| kind_of(sql) == "lookup")
                    .unwrap_or_else(|| panic!("no lookup: {sent:#?}"));
                // The hours of the day are looked up from the one the raw read
                // starts in; the level's rows start in the next.
                let raw_start = asked.start_ms - 300_000;
                let hour_of_day = |at_ms: i64| at_ms / HOUR % 24;
                let hours: u32 = (hour_of_day(raw_start)..=hour_of_day(asked.end_ms))
                    .map(|hour| 1 << hour)
                    .sum();
                assert!(lookup.contains(&format!("', {hours}, day")), "{lookup}");
                let raw = sent
                    .iter()
                    .find(|sql| kind_of(sql) == "aggregate" && !sql.contains("metric_samples_720s"))
                    .expect("the node again, raw");
                assert!(raw.contains(&format!("unix_milli > {raw_start}")), "{raw}");
                assert!(raw.contains("FROM ids_lhs"), "{raw}");
            }

            /// **T-P8a2-7**: `by (__name__)` over a metric that is looked up
            /// answers with the metric's name.
            #[tokio::test]
            async fn t_p8a2_7_a_group_by_name_has_the_name() {
                let query = "max by (__name__) (m)";
                let server = StubServer::start(Mode::Needles {
                    routes: vec![
                        ("SELECT fingerprint, any(name)", lookup_rows(0..2, 0)),
                        (" AS grid_start", fold_rows(&[(1, &[(0, 1.)])])),
                    ],
                    otherwise: Reply::Code(60),
                });
                let cache_server = StubServer::start(Mode::Code(60));
                let case = Case {
                    cache: 1,
                    levels: false,
                    ..case("by name", query, Vec::new())
                };
                let engine = engine_for(&server, &cache_server, &case, None).await;
                let expr = pulsus_promql::parse(query).expect("parses");
                let got = engine.query(&tenant(None), &expr, &grid()).await;
                let (answer, _) = got.expect("answers");
                let QueryResult::Matrix(series) = answer else {
                    panic!("a range answers a matrix: {answer:?}");
                };
                let names: Vec<_> = series.iter().map(|one| &one.labels[..]).collect();
                let name = ("__name__".to_string(), "m".to_string());
                assert_eq!(names, [&[name][..]]);
            }

            /// **T-P8a2-7**: the histograms of a node's own series are counted
            /// over the window they are read again raw, in the statement as in
            /// the request's condition: once, for one selector or a pair at a
            /// level off its rows; and once more with another selector's.
            #[tokio::test]
            async fn t_p8a2_7_a_nodes_histograms_have_one_window() {
                let one = "sum(rate(m[12m]))";
                let pair = "sum(rate(m[12m]) / rate(n[24m]))";
                let plain = "sum(m)";
                let beside = |query: &str| format!("{query} + scalar(max_over_time(h[12m]))");
                for (query, counts) in [
                    (plain.to_string(), 1),
                    (one.to_string(), 1),
                    (pair.to_string(), 1),
                    (beside(plain), 2),
                    (beside(one), 2),
                    (beside(pair), 2),
                ] {
                    let server = StubServer::start(Mode::Code(60));
                    let cache_server = StubServer::start(Mode::Code(60));
                    let case = case("one window", "sum(m)", Vec::new());
                    let engine = engine_for(&server, &cache_server, &case, None)
                        .await
                        .explain_only();
                    let expr = pulsus_promql::parse(&query).expect("parses");
                    let asked = grid_past(5 * 60_000);
                    let listed = engine
                        .query_explain_only(&tenant(None), &expr, &asked, None, false)
                        .await
                        .expect("lists");
                    let node = listed
                        .statements
                        .iter()
                        .find(|statement| kind_of(&statement.sql) == "aggregate")
                        .unwrap_or_else(|| panic!("{query}: no aggregate"));
                    let have = node
                        .sql
                        .matches("SELECT count() FROM metric_hist_samples")
                        .count();
                    assert_eq!(have, counts, "{query}: {}", node.sql);
                }
            }

            /// [`grid`]'s steps, ending past the cache's tolerance after now.
            fn ahead() -> MetricQueryParams {
                let step = grid().step_ms;
                let end_ms = ((now() + tolerance() + HOUR) / step + 1) * step;
                MetricQueryParams {
                    start_ms: end_ms - 4 * HOUR,
                    end_ms,
                    ..grid()
                }
            }

            /// `engine`'s label cache, [`cache`]'s two series each of `m`
            /// and `n` and one of `h`, last swept now.
            fn sweep_now(engine: &MetricsEngine, org: Option<&'static str>) {
                let residents = [("m", 0), ("m", 1), ("n", 200), ("n", 201), ("h", 400)];
                *engine.resolver.tenant_cache(&tenant(org)).write_index() =
                    labelled_index_at(&residents, &[("job", "x")], now());
            }

            /// How the series of a request's selectors are found.
            #[derive(Clone, Copy, PartialEq)]
            enum Found {
                Listed,
                LookedUp,
                Ahead,
            }

            /// What a request did at the limit that is its charge.
            struct AtItsCharge {
                /// Each statement's kind, in the order they were sent; `*` is
                /// kept off a replica that lags.
                sent: String,
                charge: u64,
                /// The explain entry of the aggregate asked about.
                note: Option<String>,
                /// What is listed where nothing is run.
                listed: String,
                wrong: Vec<String>,
            }

            /// `case` asked at `charge` samples, where it must answer, and at one
            /// fewer, where it must not, its one aggregate asked about being the
            /// first whose statement `is_it` holds of.
            async fn at_its_charge(
                case: &Case,
                found: Found,
                asked: &MetricQueryParams,
                charge: u64,
                org: Option<&'static str>,
                is_it: impl Fn(&str) -> bool,
            ) -> AtItsCharge {
                let mut failures = Vec::new();
                let (name, query) = (case.name, case.query);
                let server = stub(case);
                let cache_server = StubServer::start(Mode::Code(60));
                let engine_at = async |max_samples: Option<u64>| {
                    let engine = engine_for(&server, &cache_server, case, max_samples).await;
                    if found == Found::Ahead {
                        sweep_now(&engine, org);
                    }
                    engine
                };
                let engine = engine_at(Some(charge.max(1))).await;
                let expr = pulsus_promql::parse(query).expect("parses");
                let kind = |sql: &str| match sql {
                    sql if sql.starts_with("SELECT fingerprint") => "lookup",
                    sql if sql.contains(" AS grid_start") => "aggregate",
                    _ => "read",
                };
                let from = server.recorded().len();
                let (_, _, facts) = engine
                    .query_with_facts(&tenant(org), &expr, asked)
                    .await
                    .unwrap_or_else(|err| {
                        panic!("{name} {org:?}: {err:?} {:#?}", server.requests())
                    });
                let mut sent: Vec<String> = server.recorded()[from..]
                    .iter()
                    .map(|request| {
                        let guarded = request
                            .url_pairs()
                            .iter()
                            .any(|(key, _)| key == "max_replica_delay_for_distributed_queries");
                        let mark = if guarded { "*" } else { "" };
                        // Asked for where it is called, and nowhere else.
                        let asks = request.url_pairs().iter().any(|(key, _)| {
                            key == "allow_experimental_ts_to_grid_aggregate_function"
                        });
                        let text = request.text();
                        if asks != text.contains("ToGrid") {
                            failures.push(format!("{name} {org:?}: asks {asks}: {text}"));
                        }
                        format!("{}{mark}", kind(&text))
                    })
                    .collect();
                // The reads go in one round, so they arrive in any
                // order.
                let before = sent
                    .iter()
                    .take_while(|sent| !sent.starts_with("read"))
                    .count();
                sent[before..].sort();
                let sent = sent.join(", ");
                // One below it is refused.
                if charge > 1 {
                    let under = engine_at(Some(charge - 1)).await;
                    let got = under.query(&tenant(org), &expr, asked).await.map(|_| ());
                    if !matches!(got, Err(crate::ReadError::QueryTooBroad(_))) {
                        failures.push(format!("{name} {org:?}: {} allowed: {got:?}", charge - 1));
                    }
                }
                let (_, _, explain) = engine
                    .query_explained(&tenant(org), &expr, asked)
                    .await
                    .expect("answers");
                let note = explain
                    .stages
                    .iter()
                    .find(|stage| {
                        stage.name == "pushed_aggregate"
                            && is_it(&stage.sql)
                            && !stage.sql.starts_with("declined")
                    })
                    .and_then(|stage| stage.note.clone());
                let without = engine_at(None)
                    .await
                    .explain_only()
                    .query_explain_only(&tenant(org), &expr, asked, None, false)
                    .await
                    .expect("lists");
                let listed: Vec<&str> = without
                    .statements
                    .iter()
                    .map(|stmt| kind(&stmt.sql))
                    .collect();
                AtItsCharge {
                    sent,
                    charge: facts.charged_samples,
                    note,
                    listed: listed.join(", "),
                    wrong: failures,
                }
            }

            /// **T-P8b-6** (issue #989 steps P8b and P8b2): what an aggregate
            /// over a pair of range functions or plain metrics sends, by where each side's series come from:
            /// one statement with both sides' numbers beside it, and before
            /// it a lookup for each side the label cache does not list, both
            /// sent together. A side with no series: no statement, but at a
            /// level the same statement over an empty table, for the built
            /// time; neither side with one: each side's read of it. A
            /// histogram met: two reads more. Without a run, a request whose
            /// series are not listed names its lookups alone. A statement
            /// over a table sent beside it keeps off a replica that lags (`*`);
            /// one that finds its series itself does not. Its explain entry begins
            /// with its stages.
            #[tokio::test]
            async fn t_p8b_6_a_pairs_statements_charge_and_stages() {
                // Two groups, each 1 over five steps, then 2 over two: four
                // runs.
                const POINTS: &[(u32, f64)] = &[
                    (0, 1.),
                    (1, 1.),
                    (2, 1.),
                    (3, 1.),
                    (4, 1.),
                    (5, 2.),
                    (6, 2.),
                ];
                // A histogram met.
                let met = || (" AS grid_start", fold_rows(&[(0, &[(22, 1.0)])]));
                let raw_read = || ("(SELECT toUInt8(3) AS arm", Reply::Empty(paired_header()));
                // `n`'s read at the level, which finds its series itself and
                // so counts no histogram of `m`'s; and one that counts one.
                const N_READ: &str = "AND metric_name = 'n'\n    ))) AS fingerprint";
                const M_READ: &str = "AND metric_name = 'm'\n    ))) AS fingerprint";
                let counted = || (ROUTED, rr_hist_reply(1));
                const LOOKUP: &str = "SELECT fingerprint, any(name)";
                let node = || (" AS grid_start", fold_rows(&[(1, POINTS), (2, POINTS)]));
                let built = || (ROUTED, Reply::Empty(routed_header()));
                // The built time alone.
                let empty = || {
                    (
                        " AS grid_start",
                        fold_rows(&[(0, &[(21, ROUTED_END as f64)])]),
                    )
                };
                // `m` finds two series and `n` two or none.
                let looked = |right: usize| {
                    vec![
                        ("AND metric_name = 'n'", lookup_rows(200..200 + right, 0)),
                        (LOOKUP, lookup_rows(0..2, 0)),
                    ]
                };
                let neither = || {
                    vec![
                        ("AND metric_name = 'n'", lookup_rows(200..200, 0)),
                        (LOOKUP, lookup_rows(0..0, 0)),
                    ]
                };
                let one_read = "sum by (i) (rate(m[12m]) * on (job) group_left () rate(n[12m]))";
                let two_reads = "sum by (i) (rate(m[24m]) * on (job) group_left () rate(n[12m]))";
                let beside_raw = "sum by (i) (rate(m[12m]) * on (job) group_left () irate(n[12m]))";
                let uneven =
                    r#"sum by (i) (rate(m[24m]) * on (job) group_left () rate(n{i="200"}[12m]))"#;
                let one_right =
                    r#"sum by (i) (rate(m[12m]) * on (zone) group_left () rate(n{i="200"}[12m]))"#;
                let no_right =
                    r#"sum by (i) (rate(m[12m]) * on (job) group_left () rate(n{i="9"}[12m]))"#;
                let none = r#"sum by (i) (rate(m{i="9"}[12m]) * on (job) group_left () rate(n{i="9"}[12m]))"#;
                // Step P8b2: plain metrics, one beside a range function, and
                // numbers on a side and on the result.
                let plain = "sum by (i) (m * on (job) group_left () n)";
                let pinned = "sum by (i) (m @ end() * on (job) group_left () n @ end())";
                let beside_a_sum =
                    "sum by (i) (m offset 1h) + sum by (i) (m * on (job) group_left () n)";
                let beside_two = "sum by (i) (m * on (job) group_left () n) + on (i) group_left () (m offset 1h + n offset 2h)";
                let mixed = "sum by (i) (rate(m[12m]) * on (job) group_left () n)";
                let of_grid = "sum by (i) (max_over_time(m[12m]) * on (job) group_left () n)";
                let numbers = "sum by (i) (2 * m * on (job) group_left () (n > 0) * 100)";
                let headings = [
                    (one_read, "* on (job) group_left (); rate[12m]; rate[12m]"),
                    (two_reads, "* on (job) group_left (); rate[24m]; rate[12m]"),
                    (
                        beside_raw,
                        "* on (job) group_left (); rate[12m]; irate[12m]",
                    ),
                    (uneven, "* on (job) group_left (); rate[24m]; rate[12m]"),
                    (one_right, "* on (zone) group_left (); rate[12m]; rate[12m]"),
                    (no_right, "* on (job) group_left (); rate[12m]; rate[12m]"),
                    (none, "* on (job) group_left (); rate[12m]; rate[12m]"),
                    (
                        plain,
                        "* on (job) group_left (); the last reading within 5m; the last reading within 5m",
                    ),
                    (
                        pinned,
                        "* on (job) group_left (); the last reading within 5m; the last reading within 5m",
                    ),
                    (
                        beside_a_sum,
                        "* on (job) group_left (); the last reading within 5m; the last reading within 5m",
                    ),
                    (
                        beside_two,
                        "* on (job) group_left (); the last reading within 5m; the last reading within 5m",
                    ),
                    (
                        mixed,
                        "* on (job) group_left (); rate[12m]; the last reading within 5m",
                    ),
                    (
                        of_grid,
                        "* on (job) group_left (); max_over_time[12m]; the last reading within 5m",
                    ),
                    (
                        numbers,
                        "numbers applied: 1; * on (job) group_left (); numbers applied: 1; the last reading within 5m; numbers applied: 1; the last reading within 5m",
                    ),
                ];
                let mut failures = Vec::new();
                for (name, query, found, levels, routes, want) in [
                    (
                        "listed",
                        one_read,
                        Found::Listed,
                        false,
                        vec![node()],
                        ("aggregate*", 4, Some("ids_lhs (4 rows)"), "aggregate"),
                    ),
                    (
                        "listed, level",
                        one_read,
                        Found::Listed,
                        true,
                        vec![node()],
                        ("aggregate*", 4, Some("ids_lhs (4 rows)"), "aggregate"),
                    ),
                    (
                        "two reads",
                        two_reads,
                        Found::Listed,
                        false,
                        vec![node()],
                        (
                            "aggregate*",
                            4,
                            Some("ids_lhs (2 rows), ids_rhs (2 rows)"),
                            "aggregate",
                        ),
                    ),
                    (
                        "two reads, level",
                        two_reads,
                        Found::Listed,
                        true,
                        vec![node()],
                        (
                            "aggregate*",
                            4,
                            Some("ids_lhs (2 rows), ids_rhs (2 rows)"),
                            "aggregate",
                        ),
                    ),
                    (
                        "plain",
                        plain,
                        Found::Listed,
                        false,
                        vec![node()],
                        ("aggregate*", 4, Some("ids_lhs (4 rows)"), "aggregate"),
                    ),
                    (
                        "plain, level",
                        plain,
                        Found::Listed,
                        true,
                        vec![node()],
                        ("aggregate*", 4, Some("ids_lhs (4 rows)"), "aggregate"),
                    ),
                    (
                        "plain, looked up",
                        plain,
                        Found::LookedUp,
                        false,
                        [vec![node()], looked(2)].concat(),
                        (
                            "lookup, lookup, aggregate*",
                            4,
                            Some("ids_lhs (4 rows)"),
                            "lookup, lookup",
                        ),
                    ),
                    (
                        "plain, a histogram",
                        plain,
                        Found::Listed,
                        false,
                        vec![met(), raw_read()],
                        (
                            "aggregate*, read*, read*",
                            0,
                            Some("ids_lhs (4 rows)"),
                            "aggregate",
                        ),
                    ),
                    (
                        "plain, nothing found",
                        plain,
                        Found::LookedUp,
                        false,
                        neither(),
                        ("lookup, lookup", 0, None, "lookup, lookup"),
                    ),
                    (
                        "plain, nothing found, level",
                        plain,
                        Found::LookedUp,
                        true,
                        [vec![built()], neither()].concat(),
                        ("lookup, lookup, read, read", 0, None, "lookup, lookup"),
                    ),
                    // Neither side tells what is built.
                    (
                        "plain, pinned, nothing found, level",
                        pinned,
                        Found::LookedUp,
                        true,
                        neither(),
                        ("lookup, lookup", 0, None, "lookup, lookup"),
                    ),
                    // Each aggregate is one statement.
                    (
                        "plain, beside a sum",
                        beside_a_sum,
                        Found::Listed,
                        false,
                        vec![node()],
                        (
                            "aggregate*, aggregate*",
                            8,
                            Some("ids_lhs (4 rows)"),
                            "aggregate, aggregate",
                        ),
                    ),
                    (
                        "plain, beside two selectors",
                        beside_two,
                        Found::Listed,
                        false,
                        vec![node(), raw_read()],
                        (
                            "aggregate*, read*, read*",
                            4,
                            Some("ids_lhs (4 rows)"),
                            "read, read, aggregate",
                        ),
                    ),
                    (
                        "a range function beside a plain metric",
                        mixed,
                        Found::Listed,
                        false,
                        vec![node()],
                        (
                            "aggregate*",
                            4,
                            Some("ids_lhs (2 rows), ids_rhs (2 rows)"),
                            "aggregate",
                        ),
                    ),
                    (
                        "a range function beside a plain metric, level",
                        mixed,
                        Found::Listed,
                        true,
                        vec![node()],
                        (
                            "aggregate*",
                            4,
                            Some("ids_lhs (2 rows), ids_rhs (2 rows)"),
                            "aggregate",
                        ),
                    ),
                    (
                        "a function of the server's beside a plain metric",
                        of_grid,
                        Found::Listed,
                        false,
                        vec![node()],
                        (
                            "aggregate*",
                            4,
                            Some("ids_lhs (2 rows), ids_rhs (2 rows)"),
                            "aggregate",
                        ),
                    ),
                    (
                        "numbers",
                        numbers,
                        Found::Listed,
                        false,
                        vec![node()],
                        ("aggregate*", 4, Some("ids_lhs (4 rows)"), "aggregate"),
                    ),
                    // Both of `m`, beside `n` 200 alone.
                    (
                        "two reads, unequal",
                        uneven,
                        Found::Listed,
                        false,
                        vec![node()],
                        (
                            "aggregate*",
                            4,
                            Some("ids_lhs (2 rows), ids_rhs (1 rows)"),
                            "aggregate",
                        ),
                    ),
                    (
                        "looked up",
                        one_read,
                        Found::LookedUp,
                        false,
                        [vec![node()], looked(2)].concat(),
                        (
                            "lookup, lookup, aggregate*",
                            4,
                            Some("ids_lhs (4 rows)"),
                            "lookup, lookup",
                        ),
                    ),
                    (
                        "looked up, level",
                        one_read,
                        Found::LookedUp,
                        true,
                        [vec![node()], looked(2)].concat(),
                        (
                            "lookup, lookup, aggregate*",
                            4,
                            Some("ids_lhs (4 rows)"),
                            "lookup, lookup",
                        ),
                    ),
                    (
                        "no right series",
                        no_right,
                        Found::Listed,
                        false,
                        Vec::new(),
                        ("", 0, None, ""),
                    ),
                    (
                        "no right series, level",
                        no_right,
                        Found::Listed,
                        true,
                        vec![empty()],
                        ("aggregate*", 0, Some("ids_lhs (0 rows)"), "aggregate"),
                    ),
                    // Step P8d: so has one step alone.
                    (
                        "no right series, level, one step",
                        no_right,
                        Found::Listed,
                        true,
                        vec![(
                            " AS grid_start",
                            fold_rows(&[(0, &[(1, ROUTED_END as f64)])]),
                        )],
                        ("aggregate*", 0, Some("ids_lhs (0 rows)"), "aggregate"),
                    ),
                    (
                        "no series, level",
                        none,
                        Found::Listed,
                        true,
                        vec![built()],
                        ("read*, read*", 0, None, "read, read"),
                    ),
                    (
                        "no right series found",
                        one_read,
                        Found::LookedUp,
                        false,
                        looked(0),
                        ("lookup, lookup", 0, None, "lookup, lookup"),
                    ),
                    (
                        "a histogram",
                        one_read,
                        Found::Listed,
                        false,
                        vec![met(), raw_read()],
                        (
                            "aggregate*, read*, read*",
                            0,
                            Some("ids_lhs (4 rows)"),
                            "aggregate",
                        ),
                    ),
                    (
                        "both at a level, a histogram on the left alone",
                        one_read,
                        Found::LookedUp,
                        true,
                        [
                            vec![met(), (N_READ, built().1), counted(), raw_read()],
                            looked(2),
                        ]
                        .concat(),
                        (
                            "lookup, lookup, aggregate*, read, read, read",
                            0,
                            Some("ids_lhs (4 rows)"),
                            "lookup, lookup",
                        ),
                    ),
                    // Numbered, the window ending ahead of now: neither side's
                    // read counts the other's histograms.
                    (
                        "both ahead of now at a level, a histogram on the left alone",
                        one_read,
                        Found::Ahead,
                        true,
                        vec![met(), (N_READ, built().1), counted(), raw_read()],
                        (
                            "aggregate*, read, read, read",
                            0,
                            Some("ids_lhs (4 rows)"),
                            "aggregate",
                        ),
                    ),
                    // `m`, two series, is over the cache's limit of one; `n`
                    // is not, and its read counts no histogram of `m`'s.
                    (
                        "one looked up at a level, a histogram there alone",
                        one_right,
                        Found::LookedUp,
                        true,
                        [
                            vec![met(), (M_READ, counted().1), built()],
                            vec![
                                (" AS arm", Reply::Empty(routed_header())),
                                (LOOKUP, lookup_rows(0..2, 0)),
                            ],
                        ]
                        .concat(),
                        (
                            "lookup, aggregate*, read, read*, read*",
                            0,
                            Some("ids_lhs (3 rows)"),
                            "lookup",
                        ),
                    ),
                    (
                        "a level beside raw, a histogram",
                        beside_raw,
                        Found::LookedUp,
                        true,
                        [vec![met(), raw_read(), built()], looked(2)].concat(),
                        (
                            "lookup, lookup, aggregate*, read, read",
                            0,
                            Some("ids_lhs (2 rows), ids_rhs (2 rows)"),
                            "lookup, lookup",
                        ),
                    ),
                ] {
                    for org in [None, Some("t2")] {
                        let case = Case {
                            cache: if found == Found::LookedUp { 1 } else { 1_000 },
                            levels,
                            ..case(name, query, routes.clone())
                        };
                        // Its charge is the limit it answers at.
                        let (statements, charge, tables, unsent) = want;
                        let asked = match found {
                            Found::Ahead => ahead(),
                            Found::Listed if name.ends_with("one step") => MetricQueryParams {
                                start_ms: ROUTED_END,
                                ..grid()
                            },
                            Found::Listed | Found::LookedUp => grid(),
                        };
                        // The pair's, of a query with another aggregate.
                        let of_pair =
                            |sql: &str| query != beside_a_sum || sql.contains(" AS matched");
                        let got = at_its_charge(&case, found, &asked, charge, org, of_pair).await;
                        failures.extend(got.wrong);
                        let heading = headings.iter().find(|(of, _)| *of == query);
                        let heading = heading.expect("a heading").1;
                        let told = tables.map(|names| {
                            let table = if names.contains(',') {
                                "external tables"
                            } else {
                                "an external table"
                            };
                            format!("sum by (i); {heading}; the series are sent beside the statement as {table}: {names}")
                        });
                        let got = (&*got.sent, got.charge, &got.note, &*got.listed);
                        if got != (statements, charge, &told, unsent) {
                            failures.push(format!("{name} {org:?}: {got:?}; want {want:?}"));
                        }
                    }
                }
                assert!(failures.is_empty(), "T-P8b-6:\n{}", failures.join("\n"));
            }

            /// The numbers of series of the metrics [`t_p8c_6_each_way`] asks
            /// of: none, both sides of the 128 the cache may hold of a selector
            /// it does not list, and of the 256 one lookup lists.
            const COUNTS: [usize; 6] = [0, 2, 128, 129, 256, 257];

            /// What is sent for each query: where the label cache lists the
            /// window, where the window ends later than the cache can tell, the
            /// cache empty, the window beginning before the cache's hours, and
            /// one long over for metrics that ended with it; each raw and at a
            /// level. `l` is a lookup, `P` a statement that gives the aggregate,
            /// `s` a read of samples, `-` nothing and `!` a refusal. `s<n>` and
            /// `t<n>` have n series.
            const EACH_WAY: &str = r#"
sum(abs(s0))    | - s | l ls | l ls | l ls | l ls
sum(abs(s2))    | P P | P P | lP lP | lP lP | lP lP
sum(abs(s128))  | P P | P P | lP lP | lP lP | lP lP
sum(abs(s129))  | P P | P P | lP lP | lP lP | lP lP
sum(abs(s256))  | P P | P P | lP lP | lP lP | lP lP
sum(abs(s257))  | P P | P P | lP lP | lP lP | lP lP
sum(s0 or t0)     | - ss | ll llss | ll llss | ll llss | ll llss
sum(s0 or t2)     | P P | lP lP | llP llP | llP llP | llP llP
sum(s0 or t128)   | P P | lP lP | llP llP | llP llP | llP llP
sum(s0 or t129)   | P P | lP lP | llP llP | llP llP | llP llP
sum(s0 or t256)   | P P | lP lP | llP llP | llP llP | llP llP
sum(s0 or t257)   | P P | lP lP | llP llP | llP llP | llP llP
sum(s2 or t2)     | P P | P P | llP llP | llP llP | llP llP
sum(s2 or t128)   | P P | P P | llP llP | llP llP | llP llP
sum(s2 or t129)   | P P | P P | llP llP | llP llP | llP llP
sum(s2 or t256)   | P P | P P | llP llP | llP llP | llP llP
sum(s2 or t257)   | P P | P P | llP llP | llP llP | llP llP
sum(s128 or t128) | P P | P P | llP llP | llP llP | llP llP
sum(s128 or t129) | P P | P P | llP llP | llP llP | llP llP
sum(s128 or t256) | P P | P P | llP llP | llP llP | llP llP
sum(s128 or t257) | P P | P P | llP llP | llP llP | llP llP
sum(s129 or t129) | P P | P P | llP llP | llP llP | llP llP
sum(s129 or t256) | P P | P P | llP llP | llP llP | llP llP
sum(s129 or t257) | P P | P P | llP llP | llP llP | llP llP
sum(s256 or t256) | P P | P P | llP llP | llP llP | llP llP
sum(s256 or t257) | P P | P P | llP llP | llP llP | llP llP
sum(s257 or t257) | P P | P P | llP llP | llP llP | llP llP
sum(abs({__name__=~"s0"}))   | - - | - - | l l | l l | l l
sum(abs({__name__=~"s2"}))   | P P | P P | lP lP | lP lP | lP lP
sum(abs({__name__=~"s257"})) | P P | P P | lP lP | lP lP | lP lP
sum(abs({set="s0"}))   | l l | l l | l l | l l | l l
sum(abs({set="s2"}))   | lP lP | lP lP | lP lP | lP lP | lP lP
sum(abs({set="s257"})) | lP lP | lP lP | lP lP | lP lP | lP lP
at most 256: sum(abs(s256)) | P P | P P | lP lP | lP lP | lP lP
at most 256: sum(abs(s257)) | lP lP | lP lP | lP lP | lP lP | lP lP
at most 256: sum(abs({__name__=~"s256"})) | P P | P P | lP lP | lP lP | lP lP
at most 256: sum(abs({__name__=~"s257"})) | -! -! | -! -! | l! l! | l! l! | l! l!
at most 256: sum(abs({set="s256"})) | lP lP | lP lP | lP lP | lP lP | lP lP
at most 256: sum(abs({set="s257"})) | l! l! | l! l! | l! l! | l! l! | l! l!
"#;

            /// **T-P8c-6a** (issue #1125): what `sum(abs(a))` and `sum(a or b)`
            /// send by every way their series are found: a lookup for each
            /// selector the label cache cannot list, and one statement for the
            /// aggregate.
            #[tokio::test(flavor = "multi_thread")]
            async fn t_p8c_6_each_way_the_series_are_found() {
                const STEP: i64 = 720_000;
                let now = now();
                let end = now.div_euclid(STEP) * STEP;
                let ends = end - 2 * HOUR;
                // The window of each state, and the last hour its series have.
                let states = [
                    (Some(now - HOUR), end - 3 * HOUR, end - STEP),
                    (
                        Some(now - HOUR),
                        end - 2 * HOUR,
                        end + (tolerance() / STEP + 6) * STEP,
                    ),
                    (None, end - 3 * HOUR, end - STEP),
                    (Some(now - HOUR), end - 30 * HOUR, end),
                    (Some(ends.div_euclid(HOUR) * HOUR), ends - 30 * HOUR, ends),
                ];
                let index = |active: i64| {
                    let mut index = LabelIndex::default();
                    let mut id = FP + 70_000;
                    for (letter, series) in ["s", "t"]
                        .iter()
                        .flat_map(|of| COUNTS.map(|count| (of, count)))
                    {
                        let name = format!("{letter}{series}");
                        for at in 0..series {
                            let labels = [("i", at.to_string()), ("set", name.clone())];
                            index.apply(Fingerprint::from_raw(id), &name, active, 0, || {
                                let labels = labels.iter();
                                let labels =
                                    labels.map(|(key, value)| (key.to_string(), value.clone()));
                                LabelSet::from_normalized(labels).0
                            });
                            id += 1;
                        }
                    }
                    index.sweep_time_ms = now;
                    index.covered_from_ms = now - 24 * HOUR;
                    index.generation = 1;
                    index
                };
                let mut failures = Vec::new();
                for line in EACH_WAY.lines().filter(|line| !line.is_empty()) {
                    let mut told = line.split(" | ").map(str::trim);
                    let asked = told.next().expect("a query");
                    let (most, query) = match asked.strip_prefix("at most 256: ") {
                        Some(query) => (256, query),
                        None => (10_000, asked),
                    };
                    let expr = pulsus_promql::parse(query).expect(query);
                    for (state, want) in told.enumerate() {
                        let (active, start_ms, end_ms) = states[state];
                        let params = MetricQueryParams {
                            start_ms,
                            end_ms,
                            step_ms: STEP,
                            peer_view: None,
                        };
                        let steps = ((end_ms - start_ms) / STEP + 1) as u32;
                        for (level, want) in [false, true].into_iter().zip(want.split(' ')) {
                            let given: &[(u32, f64)] = match level {
                                true => &[(steps, end_ms as f64)],
                                false => &[],
                            };
                            let mut routes = vec![
                                (" AS grid_start", fold_rows(&[(0, given)])),
                                (ROUTED, Reply::Empty(routed_header())),
                                ("(SELECT toUInt8(2)", Reply::Empty(labelled_header())),
                                ("(SELECT toUInt8(3) AS arm", Reply::Empty(paired_header())),
                            ];
                            // The longer names first: `s2` begins `s256`.
                            for (needle, series) in [
                                ("s257", 257),
                                ("t257", 257),
                                ("s256", 256),
                                ("t256", 256),
                                ("s129", 129),
                                ("t129", 129),
                                ("s128", 128),
                                ("t128", 128),
                                ("s2", 2),
                                ("t2", 2),
                                ("s0", 0),
                                ("t0", 0),
                            ] {
                                let from = if needle.starts_with('s') { 0 } else { 300 };
                                routes.push((needle, lookup_rows(from..from + series, 0)));
                            }
                            let server = StubServer::start(Mode::Needles {
                                routes,
                                otherwise: Reply::Code(60),
                            });
                            let cache_server = StubServer::start(Mode::Code(60));
                            let cache = Arc::new(LabelCache::new(
                                stub_client(&[&cache_server]).await,
                                super::super::super::super::labels::LabelCacheConfig {
                                    cache_max_series: most,
                                    ..cache_config()
                                },
                            ));
                            if let Some(active) = active {
                                *cache.tenant_cache(&tenant(None)).write_index() = index(active);
                            }
                            let config = MetricsConfig {
                                cache_max_series: most,
                                ..metrics_config()
                            };
                            let mut engine = engine_over(&server, cache, config).await;
                            if level {
                                let slot = LevelSlot::new();
                                slot.set(levels());
                                engine = engine.with_rollup_levels(Arc::new(slot));
                            }
                            let from = server.requests().len();
                            let answer = engine.query(&tenant(None), &expr, &params).await;
                            let mut sent: Vec<char> = since(&server, from)
                                .iter()
                                .map(|sql| match sql {
                                    sql if sql.starts_with("SELECT fingerprint, ") => 'l',
                                    sql if sql.contains(" AS grid_start") => 'P',
                                    _ => 's',
                                })
                                .collect();
                            if sent.is_empty() {
                                sent.push('-');
                            }
                            match answer {
                                Ok(_) => {}
                                Err(crate::ReadError::NamelessSelectorUnresolvable { .. }) => {
                                    sent.push('!')
                                }
                                Err(other) => failures.push(format!("{asked}: {other:?}")),
                            }
                            let sent: String = sent.into_iter().collect();
                            if sent != want {
                                failures.push(format!(
                                    "{asked}, state {state}, level {level}: {sent}, want {want}"
                                ));
                            }
                        }
                    }
                }
                assert!(failures.is_empty(), "T-P8c-6a:\n{}", failures.join("\n"));
            }

            /// **T-P8c-6b** (issue #1125): what an aggregate over functions, over
            /// several inputs and over a set operator sends, is charged and tells,
            /// each raw and at a level: an input without a series, several
            /// aggregates in a request, selectors beside one, a histogram met, a
            /// type that an operator inside takes away, and eight reads. It is
            /// charged the runs of equal values the reply has: at one fewer it is
            /// refused.
            #[tokio::test]
            async fn t_p8c_6_what_is_sent_charged_and_told() {
                const LAST: &str = "the last reading within 5m";
                // One group: 1, then 3, then 2: three runs.
                const THREE: &[(u32, f64)] = &[(0, 1.), (1, 3.), (2, 2.), (3, 2.)];
                let node = || (" AS grid_start", fold_rows(&[(1, THREE)]));
                let built = || {
                    (
                        " AS grid_start",
                        fold_rows(&[(0, &[(21, ROUTED_END as f64)])]),
                    )
                };
                let raw = || ("(SELECT toUInt8(3) AS arm", Reply::Empty(paired_header()));
                let routed = || (ROUTED, Reply::Empty(routed_header()));
                // A histogram met beside the runs, then samples.
                let met = || {
                    (
                        " AS grid_start",
                        fold_rows(&[(0, &[(22, 1.0)]), (1, THREE)]),
                    )
                };
                let samples = || {
                    let rows = float_rows(paired_header(), 0..1, ROUTED_END);
                    ("(SELECT toUInt8(3) AS arm", rows)
                };
                // `m`, `n` and `o`, two series each, `n`'s with a type.
                let typed = || {
                    let rows = |from: usize, kind: &str| {
                        let rows: Vec<(u128, String)> = (from..from + 2)
                            .map(|series| {
                                let number = series.to_string();
                                let mut labels = vec![("i", number.as_str())];
                                if !kind.is_empty() {
                                    labels.insert(0, ("__type__", kind));
                                }
                                (FP + 60_000 + series as u128, label_text(&labels))
                            })
                            .collect();
                        series_rows(&rows)
                    };
                    vec![
                        ("AND metric_name = 'n'", rows(200, "gauge")),
                        ("SELECT fingerprint, any(name)", rows(0, "")),
                    ]
                };
                let dense: Vec<(u32, f64)> = (0..21).map(|step| (step, f64::from(step))).collect();
                let dense = || {
                    (
                        " AS grid_start",
                        fold_rows(&[(1, dense.as_slice()), (2, dense.as_slice())]),
                    )
                };
                let kept = || {
                    (
                        " AS grid_start",
                        fold_rows(&[(1, &[(0, 3.)]), (2, &[(0, 2.)]), (3, &[(0, 1.)])]),
                    )
                };
                let one_table = |rows: usize| {
                    format!(
                        "the series are sent beside the statement as an external table: ids_lhs ({rows} rows)"
                    )
                };
                let served = "metric_samples_720s.last served (1764984660000, 1764999360000], built to 1764984660000";
                let (listed, looked_up) = (Found::Listed, Found::LookedUp);
                let eight = "sum(m + m offset 12m + m offset 24m + m offset 36m + m offset 48m + m offset 60m + m offset 72m + m offset 84m)";
                let eight_told = format!(
                    "sum; ((((((1 + 2) + 3) + 4) + 5) + 6) + 7) + 8; {}the series are sent beside the statement as external tables: \
                     ids_lhs (2 rows), ids_rhs (2 rows), ids_third (2 rows), ids_fourth (2 rows), ids_fifth (2 rows), \
                     ids_sixth (2 rows), ids_seventh (2 rows), ids_eighth (2 rows)",
                    format!("{LAST}; ").repeat(8)
                );
                let mut failures = Vec::new();
                for (name, query, found, levels, routes, statements, charge, told) in [
                    (
                        "a function",
                        "sum(abs(m))",
                        listed,
                        false,
                        vec![node()],
                        "aggregate*",
                        3,
                        Some(format!(
                            "sum; functions applied: abs; {LAST}; {}",
                            one_table(2)
                        )),
                    ),
                    (
                        "a function, level",
                        "sum(abs(m))",
                        listed,
                        true,
                        vec![node()],
                        "aggregate*",
                        3,
                        Some(format!(
                            "sum; functions applied: abs; {LAST}; {}; {served}",
                            one_table(2)
                        )),
                    ),
                    (
                        "three inputs",
                        "sum(rate(m[12m]) or rate(n[12m]) or rate(h[12m]))",
                        listed,
                        false,
                        vec![node()],
                        "aggregate*",
                        3,
                        Some(format!(
                            "sum; (1 or 2) or 3; rate[12m]; rate[12m]; rate[12m]; {}",
                            one_table(5)
                        )),
                    ),
                    // An input without a series.
                    (
                        "none of one input",
                        "sum(m + none + n)",
                        listed,
                        false,
                        vec![],
                        "",
                        0,
                        None,
                    ),
                    (
                        "none of one input, level",
                        "sum(m + none + n)",
                        listed,
                        true,
                        vec![built()],
                        "aggregate*",
                        0,
                        Some(format!(
                            "sum; (1 + 2) + 3; {LAST}; {LAST}; {LAST}; {}",
                            one_table(0)
                        )),
                    ),
                    (
                        "none of any",
                        "sum(none + nor + nil)",
                        listed,
                        false,
                        vec![],
                        "",
                        0,
                        None,
                    ),
                    (
                        "none of any, level",
                        "sum(none + nor + nil)",
                        listed,
                        true,
                        vec![routed()],
                        "read*, read*, read*",
                        0,
                        None,
                    ),
                    // Two aggregates, and what each is charged.
                    (
                        "two aggregates",
                        "sum(abs(m)) / count(abs(m))",
                        listed,
                        false,
                        vec![node()],
                        "aggregate*, aggregate*",
                        6,
                        Some(format!(
                            "sum; functions applied: abs; {LAST}; {}",
                            one_table(2)
                        )),
                    ),
                    (
                        "two aggregates, level",
                        "sum(abs(m)) / count(abs(m))",
                        listed,
                        true,
                        vec![node()],
                        "aggregate*, aggregate*",
                        6,
                        Some(format!(
                            "sum; functions applied: abs; {LAST}; {}; {served}",
                            one_table(2)
                        )),
                    ),
                    // Selectors beside one.
                    (
                        "beside a selector",
                        "sum(m - m + m) + h",
                        listed,
                        false,
                        vec![node(), raw()],
                        "aggregate*, read*",
                        3,
                        Some(format!(
                            "sum; (1 - 2) + 3; {LAST}; {LAST}; {LAST}; {}",
                            one_table(2)
                        )),
                    ),
                    (
                        "beside two selectors",
                        "sum(m or n) + m + h",
                        listed,
                        false,
                        vec![node(), raw()],
                        "aggregate*, read*, read*",
                        3,
                        Some(format!("sum; 1 or 2; {LAST}; {LAST}; {}", one_table(4))),
                    ),
                    (
                        "beside two selectors, level",
                        "sum(m or n) + m + h",
                        listed,
                        true,
                        vec![node(), routed()],
                        "aggregate*, read*, read*",
                        3,
                        Some(format!("sum; 1 or 2; {LAST}; {LAST}; {}", one_table(4))),
                    ),
                    // A histogram met: the runs, then the samples.
                    (
                        "a histogram",
                        "sum(m or n)",
                        listed,
                        false,
                        vec![met(), samples()],
                        "aggregate*, read*, read*",
                        43,
                        Some(format!("sum; 1 or 2; {LAST}; {LAST}; {}", one_table(4))),
                    ),
                    // Three lookups, then each selector's own read.
                    (
                        "a type taken away inside",
                        "sum(m + n + m offset 12m)",
                        looked_up,
                        false,
                        [vec![raw()], typed()].concat(),
                        "lookup, lookup, lookup, read, read, read",
                        0,
                        None,
                    ),
                    (
                        "a type no operator takes",
                        "sum(m or n)",
                        looked_up,
                        false,
                        [vec![node()], typed()].concat(),
                        "lookup, lookup, aggregate*",
                        3,
                        Some(format!("sum; 1 or 2; {LAST}; {LAST}; {}", one_table(4))),
                    ),
                    // A run a group a step, closer than the samples were.
                    (
                        "every step another value",
                        "sum by (i) (abs(rate(m[12m])))",
                        listed,
                        false,
                        vec![dense()],
                        "aggregate*",
                        42,
                        Some(format!(
                            "sum by (i); functions applied: abs; rate[12m]; {}",
                            one_table(2)
                        )),
                    ),
                    (
                        "members kept",
                        "topk(3, abs({job=\"x\"}))",
                        looked_up,
                        false,
                        vec![
                            kept(),
                            ("SELECT fingerprint, any(name)", lookup_rows(0..3, 0)),
                        ],
                        "lookup, aggregate*",
                        3,
                        Some(format!(
                            "topk 3; functions applied: abs; {LAST}; {}",
                            one_table(3)
                        )),
                    ),
                    (
                        "eight reads",
                        eight,
                        listed,
                        false,
                        vec![node()],
                        "aggregate*",
                        3,
                        Some(eight_told.clone()),
                    ),
                    (
                        "eight reads, level",
                        eight,
                        listed,
                        true,
                        vec![node()],
                        "aggregate*",
                        3,
                        Some(eight_told.clone()),
                    ),
                ] {
                    for org in [None, Some("t2")] {
                        let case = Case {
                            cache: if found == looked_up { 1 } else { 1_000 },
                            levels,
                            ..case(name, query, routes.clone())
                        };
                        let got = at_its_charge(&case, found, &grid(), charge, org, |_| true).await;
                        failures.extend(got.wrong);
                        if (&*got.sent, got.charge, &got.note) != (statements, charge, &told) {
                            failures.push(format!(
                                "{name} {org:?}: {:?}, {}, {:?}; want {statements:?}, {charge}, {told:?}",
                                got.sent, got.charge, got.note
                            ));
                        }
                    }
                }
                assert!(failures.is_empty(), "T-P8c-6b:\n{}", failures.join("\n"));
            }

            /// **T9b2-5**: a request over 200 series (2 where a lookup finds
            /// them) holds no more than recorded: its allocations, its peak
            /// from its start and the raw round's peak, and so what it holds
            /// once the query is found raw. No allowance is needed: [`held`]
            /// reads each reply whole over one connection, and then every run
            /// gives the same figures. Until issue #1147 a reply came in
            /// pieces, over four connections, and a count moved by 2 to 4
            /// with nothing changed; the figures told below are from then.
            /// Step 9b-1 reads, in the
            /// same order: 3,248 allocations, 123,054 bytes; 3,667, 123,054;
            /// 4,219, 156,670, 79,886, held 45,283; 9,212, 128,883, 79,651,
            /// 45,009; 3,332, 137,317; 973, 38,174; 3,279, 77,708; 1,495, 39,433; 2,027,
            /// 69,032, 40,518, 7,123; 1,868, 64,732, 32,019, 6,849; and
            /// 5,892, 89,240, 38,390, 8,129. Step P8a's series are numbered:
            /// each range case recorded again, all less but two: what is held
            /// where the node is kept (38,227), its series' numbers among it,
            /// and the allocations without a name (971), a lookup more. Step
            /// P8b: a range case 17 to 32 allocations more, its statement's
            /// parts joined, and at most 40 bytes at its peak. Step P8a2: each
            /// recorded again, 5 allocations more a pushed node; a level
            /// instant's series are numbered: 9,175 and 1,853 allocations
            /// before, and 37,953 bytes held where it is kept. Issue #990: a
            /// read's grouping, 520 or 1,040 bytes more at the peak, 272 held;
            /// a list of samples for each series, 9 allocations more in one.
            /// Issue #1120, in cursors ([`Phased`]): 2 where a pushed node's
            /// statement is the peak and in each raw round's peak, 8 where a
            /// fetch is, 18 for a node beside two fetches. "no name F6": its
            /// peak is now a fetch's, 8 bytes below the one before: 504.
            /// Issue #873: one allocation more a node, 128 bytes more at its
            /// peak and up to 224 held while others follow: what a comparison
            /// tells of each argument.
            #[test]
            fn t9b2_5_an_unsent_fallback_holds_no_text() {
                let mut failures = Vec::new();
                for (name, statements, count, peak, raw) in [
                    ("range kept", 1, 1_523, 75_943, None),
                    ("range F6", 2, 1_899, 89_557, None),
                    (
                        "kept, the query raw",
                        3,
                        2_349,
                        89_542,
                        Some((41_783, 76_782)),
                    ),
                    (
                        "level instant kept, the query raw",
                        3,
                        2_347,
                        88_031,
                        Some((41_876, 74_032)),
                    ),
                    ("names by regex F6", 2, 3_191, 124_786, None),
                    ("no name F6", 3, 1_162, 33_333, None),
                    ("range, a small text limit", 2, 1_886, 47_024, None),
                    ("looked up, range F6", 3, 1_186, 38_893, None),
                    (
                        "looked up and kept, the query raw",
                        4,
                        1_659,
                        49_114,
                        Some((6_187, 36_038)),
                    ),
                    (
                        "level instant looked up, the query raw",
                        4,
                        1_658,
                        47_591,
                        Some((6_268, 33_276)),
                    ),
                    (
                        "level instant kept, its lookup recorded, the query raw",
                        3,
                        2_362,
                        58_207,
                        Some((12_052, 44_208)),
                    ),
                ] {
                    let mut case = cases()
                        .into_iter()
                        .find(|case| case.name == name)
                        .expect("a case");
                    case.series = 200;
                    let got = held(&case, &grid());
                    let got = (got.statements, got.count, got.peak, got.raw);
                    println!("T9b2-5 {name}: {got:?}");
                    let raw_fits = match (got.3, raw) {
                        (Some(got), Some(most)) => got.0 <= most.0 && got.1 <= most.1,
                        (got, most) => got == most,
                    };
                    if got.0 != statements || got.1 > count || got.2 > peak || !raw_fits {
                        let want = (statements, count, peak, raw);
                        failures.push(format!("{name}: {got:?}, want {want:?}"));
                    }
                }
                assert!(failures.is_empty(), "T9b2-5:\n{}", failures.join("\n"));
            }

            /// **T9b2-8**: a routed read sent now, whose form is counted and
            /// then written, holds and allocates no more than step 9b-1's,
            /// which wrote each form it tried: a list, and a lookup with and
            /// without the other selectors' conditions. The least of five
            /// runs, as T9b2-5. Step 9b-1 reads, in the same order: 1,553
            /// allocations, 102,084 bytes; 2,056, 118,099; 986, 35,910; 1,488,
            /// 58,650; 2,082, 72,608; 2,110, 65,566.
            #[tokio::test]
            async fn t9b2_8_a_routed_read_sent_now_holds_no_more() {
                use super::super::super::super::promql_recent::tests::alloc_meter;
                const ONE: &str = "max_over_time(m[12m])";
                const TWO: &str = "max_over_time(m[12m]) or max_over_time(h[12m])";
                let mut failures = Vec::new();
                // Each with the length of every statement it sends, which
                // tells its reads' forms apart.
                for (name, query, cache, cap, form, count, peak) in [
                    ("listed", ONE, 1_000, None, &[11_589][..], 1_534, 100_186),
                    (
                        "listed, two selectors",
                        TWO,
                        1_000,
                        None,
                        &[5_117, 11_684],
                        2_036,
                        116_194,
                    ),
                    ("looked up", ONE, 1, None, &[777, 2_877], 983, 35_898),
                    (
                        "looked up, two selectors",
                        TWO,
                        100,
                        None,
                        &[777, 2_833, 2_972],
                        1_483,
                        58_631,
                    ),
                    (
                        "list too long, two selectors",
                        TWO,
                        1_000,
                        Some(9_000),
                        &[5_117, 5_961],
                        2_056,
                        72_601,
                    ),
                    (
                        "list too long, two selectors' conditions too long",
                        TWO,
                        1_000,
                        Some(2_990),
                        &[2_833, 5_866],
                        2_060,
                        65_559,
                    ),
                ] {
                    let routes = vec![
                        (ROUTED, level_rows(0..2)),
                        ("SELECT fingerprint, any(name)", lookup_rows(0..2, 0)),
                    ];
                    let case = Case {
                        series: 200,
                        cache,
                        cap,
                        ..case(name, query, routes)
                    };
                    let (server, cache_server) = (stub(&case), StubServer::start(Mode::Code(60)));
                    let engine = engine_for(&server, &cache_server, &case, None).await;
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let mut got = (u64::MAX, i64::MAX);
                    for _ in 0..5 {
                        alloc_meter::watch();
                        let run = engine.query(&tenant(None), &expr, &grid()).await;
                        let count = alloc_meter::count();
                        let peak = alloc_meter::stop();
                        assert!(run.is_ok(), "{name}: {run:?}");
                        got = (got.0.min(count), got.1.min(peak));
                    }
                    println!("T9b2-8 {name}: {got:?}");
                    let mut sent: Vec<usize> =
                        server.recorded().iter().map(|r| r.text().len()).collect();
                    sent.sort_unstable();
                    sent.dedup();
                    assert_eq!(sent, form, "{name}: the forms sent");
                    if got.0 > count + 8 || got.1 > peak + 512 {
                        failures.push(format!("{name}: {got:?}, want {:?}", (count, peak)));
                    }
                }
                assert!(failures.is_empty(), "T9b2-8:\n{}", failures.join("\n"));
            }

            /// **T9b2-9**: a request ends at the least point its levels are
            /// built to, whether a kept node or a routed read brings it: a
            /// range node, then a level instant, each beside a routed read,
            /// with the least from the node and then from the read. Every
            /// reply has a value at each of the last three steps.
            #[tokio::test]
            async fn t9b2_9_a_request_ends_at_the_least_built_point() {
                const RANGE: &str = "sum(rate(m[12m])) or max_over_time(n[12m])";
                const INSTANT: &str = "max by (job) (m) or max_over_time(n[12m])";
                fn range_node(built: i64) -> Reply {
                    let mut out = sentinel("", "built", built as f64);
                    for gi in 18..=20u32 {
                        leb(&mut out, 0);
                        out.extend_from_slice(&gi.to_le_bytes());
                        out.push(0);
                        out.extend_from_slice(&7f64.to_le_bytes());
                    }
                    Reply::Rows(range_header(), out)
                }
                fn instant_node(built: i64) -> Reply {
                    let mut out = Vec::new();
                    for (arm, lo, hi, agg) in [(0u8, 0u32, 0u32, built as f64), (5, 18, 20, 7.)] {
                        out.push(arm);
                        out.extend_from_slice(&0u32.to_le_bytes());
                        out.extend_from_slice(&lo.to_le_bytes());
                        out.extend_from_slice(&hi.to_le_bytes());
                        out.extend_from_slice(&agg.to_le_bytes());
                        out.push(1);
                        out.extend_from_slice(&0i64.to_le_bytes());
                    }
                    Reply::Rows(level_runs_header(), out)
                }
                type Node = fn(i64) -> Reply;
                let nodes: [(&str, Node); 2] = [(RANGE, range_node), (INSTANT, instant_node)];
                for org in [None, Some("t2")] {
                    for (query, node) in nodes {
                        for (by_node, by_read, last) in
                            [(1, 2, 1), (2, 1, 1), (0, 1, 0), (1, 0, 0), (2, 2, 2)]
                        {
                            let case = case(
                                "built",
                                query,
                                vec![
                                    (ROUTED_READ, level_rows_to(200..201, ENDS[by_read])),
                                    (LEVEL, node(ENDS[by_node])),
                                ],
                            );
                            let (server, cache_server) =
                                (stub(&case), StubServer::start(Mode::Code(60)));
                            let engine = engine_for(&server, &cache_server, &case, None).await;
                            let expr = pulsus_promql::parse(query).expect("parses");
                            let (got, _) = engine
                                .query(&tenant(org), &expr, &grid())
                                .await
                                .expect("answers");
                            let QueryResult::Matrix(series) = got else {
                                panic!("a matrix")
                            };
                            let at: Vec<Vec<i64>> = series
                                .iter()
                                .map(|s| s.points.iter().map(|p| p.0).collect())
                                .collect();
                            let want = ENDS[..=last].to_vec();
                            assert_eq!(
                                at,
                                [want.clone(), want],
                                "{query}, {org:?}: node built to step {by_node}, read to {by_read}"
                            );
                        }
                    }
                }
            }

            /// **T-P7b-8** (issue #989 step P7b): the last step of a request
            /// whose shifted node is read at a level, beside a routed read
            /// that has every step. The node's built point is a data time, so
            /// it stands `offset` later; a join whose scan saw no run row is
            /// built to its sides' least window start, each side's taken to
            /// the node's data time, which leaves no step of the request.
            #[tokio::test]
            async fn t_p7b_8_a_shifted_nodes_built_point_is_in_the_requests_time() {
                const NODE: &str = "sum(rate(m[12m] offset 24m)) or max_over_time(n[12m])";
                const PINNED: &str = "sum(rate(m[12m] @ end())) or max_over_time(n[12m])";
                const JOIN: &str =
                    "sum(rate(m[12m] offset 48m) / rate(k[12m])) or max_over_time(n[12m])";
                // The node's own side is raw, so the level side's start is told.
                const RAW_AND_LEVEL: &str =
                    "sum(irate(m[12m]) / rate(k[12m] offset -4h)) or max_over_time(n[12m])";
                let built = |to: i64| Reply::Rows(range_header(), sentinel("", "built", to as f64));
                let nothing = || Reply::Empty(range_header());
                for org in [None, Some("t2")] {
                    for (query, node, last) in [
                        (NODE, built(ENDS[0] - 24 * 60_000), Some(ENDS[0])),
                        (NODE, built(ENDS[1] - 24 * 60_000), Some(ENDS[1])),
                        (PINNED, nothing(), Some(ENDS[2])),
                        (JOIN, nothing(), None),
                        (RAW_AND_LEVEL, built(ENDS[1]), Some(ENDS[1])),
                        (RAW_AND_LEVEL, nothing(), None),
                    ] {
                        let case = case(
                            "built",
                            query,
                            vec![
                                (ROUTED_READ, level_rows_to(200..201, ENDS[2])),
                                (LEVEL, node),
                            ],
                        );
                        let (server, cache_server) =
                            (stub(&case), StubServer::start(Mode::Code(60)));
                        let engine = engine_for(&server, &cache_server, &case, None).await;
                        let expr = pulsus_promql::parse(query).expect("parses");
                        let (got, _) = engine
                            .query(&tenant(org), &expr, &grid())
                            .await
                            .expect("answers");
                        let QueryResult::Matrix(series) = got else {
                            panic!("a matrix")
                        };
                        let end = series
                            .iter()
                            .flat_map(|one| one.points.iter().map(|point| point.0))
                            .max();
                        assert_eq!(end, last, "{query}, {org:?}");
                    }
                }
            }

            /// **T-P7b-11** (issue #989 step P7b): explain's stages of a
            /// shifted node: the statement's, by its own name, and no
            /// decline; one read at a level reports what it was built to, in
            /// data time, but under an `@`, whose one step is not cut.
            #[tokio::test]
            async fn t_p7b_11_a_shifted_nodes_explain_names_its_statement() {
                for (query, levels, want, noted) in [
                    ("sum(m offset 24m)", false, "pushed_aggregate", false),
                    ("sum(m @ end())", false, "pushed_aggregate", false),
                    (
                        "sum(rate(m[5m] offset 24m))",
                        false,
                        "pushed_aggregate",
                        false,
                    ),
                    ("sum(rate(m[5m] @ end()))", false, "pushed_aggregate", false),
                    ("sum(m offset 24m)", true, "pushed_aggregate", true),
                    ("sum(m @ end())", true, "pushed_aggregate", false),
                    (
                        "sum(rate(m[12m] offset 24m))",
                        true,
                        "pushed_aggregate",
                        true,
                    ),
                    ("sum(rate(m[12m] @ end()))", true, "pushed_aggregate", false),
                    // Step P6a's aggregates, one in each form.
                    ("stddev(m offset 24m)", false, "pushed_aggregate", false),
                    (
                        "stdvar(rate(m[5m] @ end()))",
                        false,
                        "pushed_aggregate",
                        false,
                    ),
                    ("quantile(0.9, m @ end())", true, "pushed_aggregate", false),
                    (
                        "quantile(0.9, rate(m[12m] offset 24m))",
                        true,
                        "pushed_aggregate",
                        true,
                    ),
                ] {
                    let routes = vec![
                        (" AS row_shard", level_run()),
                        (LEVEL, kept_row()),
                        (LAST_TEXT, raw_run()),
                        (" AS grouped", kept_row()),
                    ];
                    let case = Case {
                        levels,
                        ..case("explain", query, routes)
                    };
                    let (server, cache_server) = (stub(&case), StubServer::start(Mode::Code(60)));
                    let engine = engine_for(&server, &cache_server, &case, None).await;
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let (_, _, explain) = engine
                        .query_explained(&tenant(None), &expr, &grid())
                        .await
                        .unwrap_or_else(|error| panic!("{query}, {levels}: {error:?}"));
                    let told: Vec<(&str, bool)> = explain
                        .stages
                        .iter()
                        .filter(|stage| stage.sql.starts_with("WITH"))
                        .map(|stage| {
                            let note = stage.note.as_deref().unwrap_or_default();
                            (stage.name, note.contains("built to 1764999360000"))
                        })
                        .collect();
                    assert_eq!(
                        told,
                        [(want, noted)],
                        "{query}, {levels}: {:?}",
                        explain.stages
                    );
                    let declined = explain
                        .stages
                        .iter()
                        .any(|stage| stage.sql.starts_with("declined"));
                    assert!(!declined, "{query}, {levels}: {:?}", explain.stages);
                }
            }

            /// Issue #989 step 9b-3: the one node stager, against what the
            /// base's stagers send.
            mod s9b3 {
                use super::*;

                fn raw(
                    name: &'static str,
                    query: &'static str,
                    routes: Vec<(&'static str, Reply)>,
                ) -> Case {
                    Case {
                        levels: false,
                        ..case(name, query, routes)
                    }
                }

                /// Every form with every outcome its staging has, by each
                /// caller, but for those [`super::cases`] holds.
                pub(super) fn cases() -> Vec<Case> {
                    let run = || vec![(" AS grid_start", raw_run())];
                    let kept = || vec![(" AS grid_start", kept_row())];
                    let looked_up = || {
                        vec![
                            (" AS grid_start", raw_run()),
                            ("SELECT fingerprint", lookup_rows(0..2, 0)),
                        ]
                    };
                    vec![
                        raw("listed instant", "max by (job) (m)", run()),
                        Case {
                            cap: Some(1),
                            ..raw(
                                "listed instant, a small text limit",
                                "max by (job) (m)",
                                run(),
                            )
                        },
                        raw(
                            "listed instant, no series",
                            r#"max by (job) (m{i="none"})"#,
                            run(),
                        ),
                        raw(
                            "groups instant",
                            r#"max by (job) ({__name__=~"m|n"})"#,
                            run(),
                        ),
                        Case {
                            cap: Some(1),
                            ..raw(
                                "groups instant, a small text limit",
                                r#"max by (job) ({__name__=~"m|n"})"#,
                                run(),
                            )
                        },
                        Case {
                            rounds: &[1, 1],
                            ..raw(
                                "no-name instant",
                                r#"max by (job) ({job="x"})"#,
                                looked_up(),
                            )
                        },
                        Case {
                            cache: 1,
                            rounds: &[1, 1],
                            ..raw("looked-up instant", "max by (job) (m)", looked_up())
                        },
                        raw("raw range", "sum(rate(m[5m]))", kept()),
                        Case {
                            cap: Some(1),
                            ..raw("raw range, a small text limit", "sum(rate(m[5m]))", kept())
                        },
                        raw(
                            "raw range, no series",
                            r#"sum(rate(m{i="none"}[5m]))"#,
                            kept(),
                        ),
                        Case {
                            cache: 1,
                            rounds: &[1, 1],
                            ..raw("raw range looked up", "sum(rate(m[5m]))", kept())
                        },
                        raw("raw join", "sum(rate(m[5m]) / on(job) rate(n[5m]))", kept()),
                        raw(
                            "raw join, no series",
                            r#"sum(rate(m{i="none"}[5m]) / on(job) rate(n{i="none"}[5m]))"#,
                            kept(),
                        ),
                        case(
                            "level join kept",
                            "sum(rate(m[12m]) / on(job) rate(n[12m]))",
                            kept(),
                        ),
                        // The level's 12 m range, scaled to the 10 m asked.
                        case(
                            "level range, a rounded increase",
                            "sum(increase(m[10m]))",
                            kept(),
                        ),
                        Case {
                            rounds: &[],
                            ..case(
                                "level join, no series",
                                r#"sum(rate(m{i="none"}[12m]) / on(job) rate(n{i="none"}[12m]))"#,
                                vec![(ROUTED, level_rows(0..0))],
                            )
                        },
                        case(
                            "level instant, no series",
                            r#"max by (job) (m{i="none"})"#,
                            vec![(ROUTED, level_rows(0..0))],
                        ),
                        // A join is staged after every other node, wherever
                        // it is written: the order of the explain stages, and
                        // of the statements listed.
                        raw(
                            "a join before an instant",
                            "sum(rate(m[5m]) / on(job) rate(n[5m])) or max by (i) (n)",
                            vec![(LAST_TEXT, raw_run()), (" AS grid_start", kept_row())],
                        ),
                        Case {
                            cap: Some(1),
                            ..raw(
                                "a join before an instant, a small text limit",
                                "sum(rate(m[5m]) / on(job) rate(n[5m])) or max by (i) (n)",
                                vec![(LAST_TEXT, raw_run()), (" AS grid_start", kept_row())],
                            )
                        },
                        // Both fail: the first staged is the one named.
                        raw(
                            "a join before an instant, both failing",
                            "sum(rate(m[5m]) / on(job) rate(n[5m])) or max by (i) (n)",
                            vec![
                                (LAST_TEXT, Reply::Code(62)),
                                (" AS grid_start", Reply::Code(47)),
                            ],
                        ),
                        Case {
                            rounds: &[],
                            ..raw(
                                "two joins and a range",
                                "sum(rate(m[5m]) / on(job) rate(n[5m])) or sum(rate(m[5m])) \
                             or sum(irate(n[5m]) * on(job) rate(m[5m]))",
                                kept(),
                            )
                        },
                    ]
                }

                /// **T9b3-1**: each case of [`cases`] in both tenants, whole,
                /// as step 9b-2 recorded it: what [`super::record`] holds.
                #[tokio::test(flavor = "multi_thread")]
                async fn t9b3_1_every_form_is_staged_as_the_base_stages_it() {
                    let mut got = String::new();
                    for case in cases() {
                        for org in [None, Some("t2")] {
                            got.push_str(&record(&case, org).await);
                            got.push('\n');
                        }
                    }
                    compare(
                        "p9b3_staged.txt",
                        &got,
                        include_str!("../../tests/golden/promql_compiler/p9b3_staged.txt"),
                    );
                }

                /// **T9b3-2**: the caps at which a form of [`cases`] changes
                /// what it sends, to the byte, as [`super::forms_of`] finds
                /// them; both tenants.
                #[tokio::test(flavor = "multi_thread")]
                async fn t9b3_2_each_form_is_declined_at_the_same_byte() {
                    let mut runs = Vec::new();
                    for (name, series, top) in [
                        ("listed instant, a small text limit", 20, 4_000),
                        ("groups instant, a small text limit", 20, 5_000),
                        ("raw range, a small text limit", 20, 6_000),
                        ("a join before an instant, a small text limit", 20, 14_000),
                    ] {
                        let mut case = cases()
                            .into_iter()
                            .find(|c| c.name == name)
                            .expect("a case");
                        case.series = series;
                        // An instant's statement, then a range's or a join's.
                        let sent = [(LAST_TEXT, raw_run()), (" AS grid_start", kept_row())];
                        case.routes.splice(0..0, sent);
                        for org in [None, Some("t2")] {
                            runs.push(tokio::spawn(forms_of(case.clone(), org, top)));
                        }
                    }
                    let mut got = String::new();
                    for step_run in runs {
                        got.push_str(&step_run.await.expect("a run"));
                        got.push('\n');
                    }
                    compare(
                        "p9b3_forms.txt",
                        &got,
                        include_str!("../../tests/golden/promql_compiler/p9b3_forms.txt"),
                    );
                }

                /// Requests of many joins: their sides are held from the first
                /// side staged to the last.
                fn many_joins() -> Vec<Case> {
                    let many = |name, query: &'static str| Case {
                        rounds: &[],
                        ..raw(name, query, vec![(" AS grid_start", kept_row())])
                    };
                    vec![
                        many(
                            "four joins",
                            "sum(rate(m[5m]) / on(job) rate(n[5m])) \
 or sum(rate(m[5m]) * on(job) rate(n[5m])) \
 or sum(rate(m[5m]) + on(job) rate(n[5m])) \
 or sum(irate(m[5m]) / on(job) rate(n[5m]))",
                        ),
                        many(
                            "five joins",
                            "sum(rate(m[5m]) / on(job) rate(n[5m])) \
 or sum(rate(m[5m]) * on(job) rate(n[5m])) \
 or sum(rate(m[5m]) + on(job) rate(n[5m])) \
 or sum(irate(m[5m]) / on(job) rate(n[5m])) \
 or sum(irate(m[5m]) * on(job) rate(n[5m]))",
                        ),
                        many(
                            "nine joins",
                            "sum(rate(m[5m]) / on(job) rate(n[5m])) \
 or sum(rate(m[5m]) * on(job) rate(n[5m])) \
 or sum(rate(m[5m]) + on(job) rate(n[5m])) \
 or sum(irate(m[5m]) / on(job) rate(n[5m])) \
 or sum(irate(m[5m]) * on(job) rate(n[5m])) \
 or sum(rate(m[5m]) / on(job) irate(n[5m])) \
 or sum(rate(m[5m]) * on(job) irate(n[5m])) \
 or sum(irate(m[5m]) / on(job) irate(n[5m])) \
 or sum(irate(m[5m]) * on(job) irate(n[5m]))",
                        ),
                        many(
                            "a join, two ranges, four joins",
                            "sum(rate(m[5m]) / on(job) rate(n[5m])) \
 or sum(rate(m[5m])) \
 or sum(rate(n[5m])) \
 or sum(rate(m[5m]) * on(job) rate(n[5m])) \
 or sum(rate(m[5m]) + on(job) rate(n[5m])) \
 or sum(irate(m[5m]) / on(job) rate(n[5m])) \
 or sum(irate(m[5m]) * on(job) rate(n[5m]))",
                        ),
                    ]
                }

                /// **T9b3-6**: each form over 200 series, staged and declined,
                /// holds no more than recorded ([`held`]), to the byte. A raw
                /// range's statement has one form (step P8a): 74,423 before,
                /// and its lookup's, past the text limit, 66,211. Step P7a: 72,471
                /// on a1f99e27; the list of verdicts, as in S3-10 (e). Step
                /// P8b: a join raw is 8 to 18 % more, its series matched and
                /// numbered, and a level's 33 % less. Step P8a2: every form less;
                /// an instant without a name is looked up first. Step P8b2: 24
                /// bytes more a join, three empty lists of numbers. Issue #990:
                /// room for a selector's grouping, 136 bytes each. Issue #1120:
                /// 2 cursors a node ([`Phased`]).
                /// Issue #873: one allocation more a node, 128 bytes more at
                /// its peak and up to 224 held while others follow: what a
                /// comparison tells of each argument.
                #[test]
                fn t9b3_6_no_form_holds_more() {
                    let mut failures = Vec::new();
                    for (name, statements, peak) in [
                        ("listed instant", 1, 68954),
                        ("listed instant, a small text limit", 1, 68954),
                        ("groups instant", 1, 115504),
                        ("groups instant, a small text limit", 1, 115504),
                        ("no-name instant", 2, 30326),
                        ("looked-up instant", 2, 30214),
                        ("raw range", 1, 71731),
                        ("raw range, a small text limit", 1, 71731),
                        ("raw join", 1, 129457),
                        ("level join kept", 1, 136197),
                        ("a join before an instant", 2, 171564),
                        ("a join before an instant, a small text limit", 2, 171564),
                        ("two joins and a range", 3, 275294),
                        ("four joins", 4, 440056),
                        ("five joins", 5, 555529),
                        ("nine joins", 9, 1001018),
                        ("a join, two ranges, four joins", 7, 657384),
                    ] {
                        let mut case = cases()
                            .into_iter()
                            .chain(super::cases())
                            .chain(many_joins())
                            .find(|c| c.name == name)
                            .expect("a case");
                        case.series = 200;
                        let got = held(&case, &grid());
                        println!("T9b3-6 {name}: {} {}", got.statements, got.peak);
                        if got.statements != statements || got.peak > peak {
                            failures.push(format!(
                                "{name}: {} statements, {} bytes, want {statements}, {peak}",
                                got.statements, got.peak
                            ));
                        }
                    }
                    assert!(failures.is_empty(), "T9b3-6:\n{}", failures.join("\n"));
                }

                /// **T9b3-4**: a join is pushed exactly when each side is a
                /// plain metric name, so both its sides are read by it: each
                /// pair of these selectors, in both orders, on both arms;
                /// what is pushed, and that the request is answered.
                #[tokio::test(flavor = "multi_thread")]
                async fn t9b3_4_a_pushed_join_has_both_its_sides() {
                    let sides = [
                        ("m", true),
                        ("n", true),
                        (r#"{__name__="m"}"#, true),
                        (r#"{job="x"}"#, false),
                        (r#"{__name__=~"m|n"}"#, false),
                        (r#"{__name__="m",__name__!="n"}"#, false),
                        ("m offset 5m", true),
                    ];
                    let range = |selector: &str, window: &str| match selector.split_once(" offset")
                    {
                        Some((name, offset)) => format!("rate({name}[{window}] offset{offset})"),
                        None => format!("rate({selector}[{window}])"),
                    };
                    let cache_server = StubServer::start(Mode::Code(60));
                    let mut failures = Vec::new();
                    for (levels, range_text) in [(false, "5m"), (true, "12m")] {
                        let case = Case {
                            levels,
                            ..case("pairs", "", vec![(" AS grid_start", kept_row())])
                        };
                        let server = stub(&case);
                        let only = engine_for(&server, &cache_server, &case, None)
                            .await
                            .explain_only();
                        for (lhs, left_ok) in sides {
                            for (rhs, r_ok) in sides {
                                let query = format!(
                                    "sum({} / on(job) {})",
                                    range(lhs, range_text),
                                    range(rhs, range_text)
                                );
                                let expr = pulsus_promql::parse(&query).expect("parses");
                                let got = only
                                    .query_explain_only(&tenant(None), &expr, &grid(), None, false)
                                    .await
                                    .expect("explained");
                                let pushed = got
                                    .explain
                                    .stages
                                    .iter()
                                    .filter(|s| {
                                        s.name == "pushed_aggregate"
                                            && !s.sql.starts_with("declined: Selector")
                                    })
                                    .count();
                                if pushed != usize::from(left_ok && r_ok) {
                                    failures.push(format!(
                                        "{query}: {pushed} {:?}",
                                        got.explain.stages
                                    ));
                                }
                            }
                        }
                    }
                    assert!(failures.is_empty(), "T9b3-4:\n{}", failures.join("\n"));
                }

                /// **T9b3-3**: a kept level node the routing-off plan does
                /// not push is read again alone: `m`'s level grid holds the
                /// range, its raw grid, which ends 800 s later, does not.
                #[tokio::test(flavor = "multi_thread")]
                async fn t9b3_3_a_node_with_no_raw_push_is_read_again() {
                    // A bucket end of the 720 s level, the last whose raw
                    // grid's end does not hold a 12 m range.
                    const LAST: i64 = 9_223_372_036_853_340_000;
                    let params = MetricQueryParams {
                        start_ms: LAST - 14_000_000,
                        end_ms: LAST + 800_000,
                        step_ms: 1_000_000,
                        ..grid()
                    };
                    let expr = pulsus_promql::parse("sum(rate(m[12m])) or max_over_time(h[12m])")
                        .expect("parses");
                    for org in [None, Some("t2")] {
                        let case = Case {
                            cache: 1,
                            ..case(
                                "no raw push",
                                "",
                                vec![
                                    (ROUTED, rr_hist_reply(1)),
                                    ("SELECT arm", Reply::Empty(routed_header())),
                                    ("SELECT fingerprint, any(name)", lookup_rows(0..2, 0)),
                                    (LEVEL, kept_row()),
                                ],
                            )
                        };
                        let (server, cache_server) =
                            (stub(&case), StubServer::start(Mode::Code(60)));
                        let engine = engine_for(&server, &cache_server, &case, None).await;
                        let (got, notes, _) = engine
                            .query_with_facts(&tenant(org), &expr, &params)
                            .await
                            .expect("answers");
                        assert_eq!(
                            answer(&got, &notes),
                            "[] Annotations { index: {}, items: [] }"
                        );
                        let sent: Vec<String> =
                            server.recorded().iter().map(|r| r.text()).collect();
                        let again: Vec<&String> = sent
                            .iter()
                            .filter(|s| s.starts_with("SELECT arm"))
                            .collect();
                        assert_eq!((sent.len(), again.len()), (5, 1), "{org:?}: {sent:#?}");
                        let window = format!(
                            "unix_milli > {} AND unix_milli <= {}",
                            // The range, and the lookback a read keeps.
                            params.start_ms - 720_000 - 300_000,
                            params.end_ms
                        );
                        assert!(again[0].contains(&window), "{org:?}: {}", again[0]);
                        assert!(again[0].contains("metric_samples"), "{org:?}: {}", again[0]);
                        assert!(
                            again[0].contains(&format!("org_id = '{}'", org.unwrap_or(""))),
                            "{org:?}: {}",
                            again[0]
                        );
                    }
                }
            }

            /// Issue #989 step 9b-4: each staged node dispatched with the
            /// explicit match of its own candidate, by stage P and by P9.
            mod s9b4 {
                use super::*;

                const GRID: &str = " AS grid_start";
                /// The second join of [`TWO`] or [`MIXED`], over 10 m.
                const SECOND: &str = "- 600000)) / 1000.";
                /// The second join of [`AGAIN`], its operator.
                const TIMES: &str = " * ov";

                /// The step a match is told wrong at, and its time.
                const WRONG_AT: i64 = ROUTED_END - 4 * HOUR + 3 * 720_000;

                /// The first match is on `job`, the second ignores `i`, its
                /// operands the other way round and its range twice as long,
                /// which tells their statements apart. The two series of
                /// each metric differ in `i` alone, so either match is wrong.
                const TWO: &str = "sum(rate(m[5m]) / on(job) rate(n[5m])) \
                     or sum(rate(n[10m]) * ignoring(i) rate(m[10m]))";
                const MIXED: &str = "sum(rate(m[5m]) / on(job) rate(n[5m])) \
                     or sum(rate(n[10m]) * on(job) rate(m[10m])) \
                     or sum(rate(m[5m])) or max by (i) (n)";
                const AGAIN: &str = "sum(rate(m[12m]) / on(job) rate(n[12m])) \
                     or sum(rate(n[12m]) * on(job) rate(m[12m])) \
                     or max_over_time(h[12m])";

                pub(super) fn cases() -> Vec<Case> {
                    let one = |name, query, levels, rounds, routes| Case {
                        levels,
                        rounds,
                        ..case(name, query, routes)
                    };
                    // Both series of each metric at the step told, or none.
                    let sides = |both: bool| {
                        let of = |ks| match both {
                            true => float_rows(paired_header(), ks, WRONG_AT),
                            false => Reply::Empty(paired_header()),
                        };
                        vec![("'9060001'", of(0..2)), (PAIRED, of(200..202))]
                    };
                    let with = |both, mut routes: Vec<(&'static str, Reply)>| {
                        routes.extend(sides(both));
                        routes
                    };
                    vec![
                        one(
                            "two wrong matches, the first is named",
                            TWO,
                            false,
                            &[2],
                            with(true, vec![(GRID, told_wrong())]),
                        ),
                        one(
                            "two joins, the second's match wrong",
                            TWO,
                            false,
                            &[2],
                            with(true, vec![(SECOND, told_wrong()), (GRID, kept_row())]),
                        ),
                        one(
                            "two wrong matches, neither found",
                            TWO,
                            false,
                            &[2],
                            with(false, vec![(GRID, told_wrong())]),
                        ),
                        one(
                            "a wrong match beside three nodes without one",
                            MIXED,
                            false,
                            &[4],
                            with(
                                true,
                                vec![
                                    (LAST_TEXT, raw_run()),
                                    (SECOND, told_wrong()),
                                    (GRID, kept_row()),
                                ],
                            ),
                        ),
                        one(
                            "a wrong match, pushed again raw beside a join without one",
                            AGAIN,
                            true,
                            &[3, 2],
                            with(
                                true,
                                vec![
                                    (ROUTED, rr_hist_reply(1)),
                                    (LEVEL, kept_row()),
                                    (TIMES, told_wrong()),
                                    (GRID, kept_row()),
                                ],
                            ),
                        ),
                    ]
                }

                /// **T9b4-1**: each case of [`cases`] in both tenants, whole,
                /// as step 9b-3 recorded it: what [`super::record`] holds. A
                /// wrong match is told by its join's own statement, its own
                /// sides are read, and its error names its own side.
                #[tokio::test(flavor = "multi_thread")]
                async fn t9b4_1_each_node_keeps_its_own_match() {
                    let mut got = String::new();
                    for case in cases() {
                        for org in [None, Some("t2")] {
                            got.push_str(&record(&case, org).await);
                            got.push('\n');
                        }
                    }
                    compare(
                        "p9b4_match.txt",
                        &got,
                        include_str!("../../tests/golden/promql_compiler/p9b4_match.txt"),
                    );
                }

                /// **T9b4-3**: the staged nodes of a request are sent together:
                /// [`MIXED`]'s four, each kept on its first rows, so nothing
                /// else is sent. The probe holds the first until a second has
                /// entered.
                #[tokio::test(flavor = "multi_thread")]
                async fn t9b4_3_the_staged_nodes_are_sent_together() {
                    let case = Case {
                        levels: false,
                        ..case(
                            "four nodes kept",
                            MIXED,
                            vec![(LAST_TEXT, raw_run()), (GRID, kept_row())],
                        )
                    };
                    let (server, cache_server) = (stub(&case), StubServer::start(Mode::Code(60)));
                    let probe = super::super::super::super::super::exec::StatementProbe::new();
                    let engine = engine_for(&server, &cache_server, &case, None)
                        .await
                        .with_statement_probe(Arc::clone(&probe));
                    let from = server.recorded().len();
                    let expr = pulsus_promql::parse(case.query).expect("parses");
                    let got = engine.query(&tenant(None), &expr, &grid()).await;
                    assert!(got.is_ok(), "{got:?}");
                    assert_eq!(server.recorded().len() - from, 4, "the four nodes alone");
                    assert!(probe.max_in_flight() >= 2, "{}", probe.max_in_flight());
                }

                /// **T9b4-2**: requests of many nodes, over 20 series, hold no
                /// more than recorded ([`held`]), to the byte. Past 30 the
                /// nodes are awaited by another future. Step P8a2: an instant's
                /// series are sent beside it: 193,376 bytes for twelve, 671,048
                /// for forty, before. Step P8b2: 24 more for each join.
                /// Issue #990: room for each selector's grouping, 520 to 530
                /// bytes. Issue #1120, in cursors ([`Phased`]): 8 a selector and
                /// 2 a node, each with one more past 30: twelve 120, forty 410,
                /// twelve joins 216, forty 730, thirty of 40 selectors 388.
                /// Issue #873: one allocation more a node, 128 bytes more at
                /// its peak and up to 224 held while others follow: what a
                /// comparison tells of each argument.
                #[test]
                fn t9b4_2_many_nodes_hold_no_more() {
                    let instant = |k: usize| format!("max by (job) (m) * {}", k + 1);
                    let looked = |k: usize| format!("max by (job) ({{job=\"x\"}}) * {}", k + 1);
                    let range = |k: usize| format!("sum(rate(m[{}m]))", 5 + k);
                    let join =
                        |k: usize| format!("sum(rate(m[{0}m]) / on(job) rate(n[{0}m]))", 5 + k);
                    let of = |count: usize, member: &dyn Fn(usize) -> String| {
                        (0..count).map(member).collect::<Vec<_>>().join(" or ")
                    };
                    let any = |number: usize| match number % 3 {
                        0 => instant(number),
                        1 => range(number),
                        _ => join(number),
                    };
                    let mut failures = Vec::new();
                    for (name, query, statements, peak) in [
                        ("twelve instants", of(12, &instant), 12, 230932),
                        ("forty instants", of(40, &instant), 40, 795032),
                        ("twelve looked up", of(12, &looked), 24, 198844),
                        ("twelve ranges", of(12, &range), 12, 244208),
                        ("forty ranges", of(40, &range), 40, 838700),
                        ("twelve joins", of(12, &join), 12, 430492),
                        ("forty joins", of(40, &join), 40, 1472212),
                        ("thirty of three kinds", of(30, &any), 30, 764042),
                    ] {
                        let case = Case {
                            series: 20,
                            levels: false,
                            ..case(
                                name,
                                Box::leak(query.into_boxed_str()),
                                vec![
                                    (LAST_TEXT, raw_run()),
                                    (GRID, kept_row()),
                                    ("SELECT fingerprint", lookup_rows(0..2, 0)),
                                ],
                            )
                        };
                        let got = held(&case, &grid());
                        println!("T9b4-2 {name}: {} {}", got.statements, got.peak);
                        if got.statements != statements || got.peak > peak {
                            failures.push(format!(
                                "{name}: {} statements, {} bytes, want {statements}, {peak}",
                                got.statements, got.peak
                            ));
                        }
                    }
                    assert!(failures.is_empty(), "T9b4-2:\n{}", failures.join("\n"));
                }
            }

            /// Issue #989 step 9b-5: the staged nodes, held by the compiled
            /// query, in the order they are staged.
            mod s9b5 {
                use super::*;

                /// A join written before a range and an instant, each staged
                /// after it is: the plan's order and the staging order differ.
                /// Beside them `h`, whose histogram turns a request read at a
                /// level raw, so all three are staged, checked and sent again.
                const JOIN_RANGE_INSTANT: &str = "sum(rate(m[12m]) / on(job) rate(n[12m])) \
                     or sum(rate(n[24m])) or max by (i) (m) or max_over_time(h[12m])";

                /// The same without the range.
                const JOIN_INSTANT: &str = "sum(rate(m[12m]) / on(job) rate(n[12m])) \
                     or max by (i) (m) or max_over_time(h[12m])";

                /// The node a statement is, `h`'s own read left out.
                fn node(sql: &str) -> Option<&'static str> {
                    [
                        (PAIR_TEXT, "join"),
                        (LAST_TEXT, "instant"),
                        (" AS grid_start", "range"),
                    ]
                    .into_iter()
                    .find(|(needle, _)| sql.contains(needle))
                    .map(|(_, name)| name)
                }

                /// [`JOIN_RANGE_INSTANT`]'s replies: at a level every node is kept and `h`
                /// holds a histogram; each raw node as given, else its rows.
                fn asked(levels: bool, raw: [Option<i32>; 3]) -> Case {
                    let or = |code: Option<i32>, rows| code.map_or(rows, Reply::Code);
                    let [range, instant, join] = raw;
                    Case {
                        levels,
                        ..case(
                            "a join written first",
                            JOIN_RANGE_INSTANT,
                            vec![
                                (" AS row_shard", level_run()),
                                (ROUTED, rr_hist_reply(1)),
                                (LEVEL, kept_row()),
                                (PAIR_TEXT, or(join, kept_row())),
                                (LAST_TEXT, or(instant, raw_run())),
                                (" AS grouped", or(range, kept_row())),
                                (PAIRED, Reply::Empty(paired_header())),
                            ],
                        )
                    }
                }

                async fn asked_of(case: &Case) -> (StubServer, StubServer, MetricsEngine) {
                    let (storage_server, cache_server) =
                        (stub(case), StubServer::start(Mode::Code(60)));
                    let metrics_engine =
                        engine_for(&storage_server, &cache_server, case, None).await;
                    (storage_server, cache_server, metrics_engine)
                }

                /// The breach that ends `query` when each raw statement
                /// holding all of `needles` names another tenant, and how many
                /// statements were sent before it.
                async fn breach(
                    levels: bool,
                    org: Option<&'static str>,
                    query: &str,
                    needles: &[&str],
                ) -> (String, usize) {
                    let case = asked(levels, [None; 3]);
                    let (server, _b, engine) = asked_of(&case).await;
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let from = server.recorded().len();
                    // Raw statements alone read the samples by this line.
                    let mut held = vec!["FROM metric_samples\n", " AS grid_start"];
                    held.extend(needles);
                    let own = format!("org_id = '{}'", org.unwrap_or(""));
                    super::super::super::super::super::render::alteration::set(
                        &held,
                        &own,
                        "org_id = 't9'",
                    );
                    let got = engine.query(&tenant(org), &expr, &grid()).await.map(|_| ());
                    super::super::super::super::super::render::alteration::clear();
                    assert!(tenancy_breach(&got), "{needles:?}: {got:?}");
                    (format!("{got:?}"), server.recorded().len() - from)
                }

                /// Each surface the staging order decides, read raw or,
                /// `levels`, at a level and then again raw. The stages show
                /// each round. What is left open and the dispatch are the
                /// first round's; the refusals and the errors the last's.
                async fn orders(levels: bool, org: Option<&'static str>) -> Vec<String> {
                    let expr = pulsus_promql::parse(JOIN_RANGE_INSTANT).expect("parses");
                    let tenant = tenant(org);
                    let mut out = Vec::new();

                    let (_a, _b, engine) = asked_of(&asked(levels, [None; 3])).await;
                    let (_, _, explain) = engine
                        .query_explained(&tenant, &expr, &grid())
                        .await
                        .expect("explained");
                    let stages: Vec<String> = explain
                        .stages
                        .iter()
                        .filter(|s| ["pushed_aggregate"].contains(&s.name))
                        .map(|stage| {
                            let again = stage
                                .note
                                .as_deref()
                                .is_some_and(|n| n.contains("again raw"));
                            let again = if again { " again" } else { "" };
                            format!("{}{again}", node(&stage.sql).expect("a node"))
                        })
                        .collect();
                    out.push(format!("stages {}", stages.join(", ")));
                    let open: Vec<&str> = explain
                        .undetermined
                        .iter()
                        .filter_map(|u| u.split(':').next())
                        .filter(|u| u.starts_with("node"))
                        .collect();
                    out.push(format!("open {}", open.join(", ")));

                    // The statements in the order they are dispatched, which
                    // an engine that withholds them keeps.
                    let (_a, _b, engine) = asked_of(&asked(levels, [None; 3])).await;
                    let engine = engine.explain_only();
                    let _ = engine.query(&tenant, &expr, &grid()).await;
                    let sent = engine.take_explain_only().statements;
                    let sent: Vec<&str> = sent.iter().filter_map(|w| node(&w.sql)).collect();
                    out.push(format!("dispatched {}", sent.join(", ")));

                    // The first of the breaching nodes is the one refused,
                    // and nothing of its round is sent.
                    let nodes = [
                        ("range", " AS grouped,\n  ifNull"),
                        ("instant", LAST_TEXT),
                        ("join", PAIR_TEXT),
                    ];
                    for (what, query, nodes) in [
                        ("all three", JOIN_RANGE_INSTANT, &nodes[..]),
                        ("instant and join", JOIN_INSTANT, &nodes[1..]),
                    ] {
                        let mut first = Vec::new();
                        let got = breach(levels, org, query, &[]).await;
                        for (name, needle) in nodes {
                            if breach(levels, org, query, &[needle]).await == got {
                                first.push(*name);
                            }
                        }
                        out.push(format!(
                            "refused of {what}: {}, {} sent",
                            first.join(" or "),
                            got.1
                        ));
                    }

                    // The first of the failing nodes is the error returned.
                    for raw in [
                        [Some(47), Some(62), Some(43)],
                        [None, Some(62), Some(43)],
                        [None, None, Some(43)],
                    ] {
                        let (_a, _b, engine) = asked_of(&asked(levels, raw)).await;
                        let got = engine.query(&tenant, &expr, &grid()).await.map(|_| ());
                        let code = match &got {
                            Err(crate::ReadError::Clickhouse(
                                pulsus_clickhouse::ChError::Server { code, .. },
                            )) => *code,
                            _ => panic!("{raw:?}: {got:?}"),
                        };
                        out.push(format!("failed {raw:?}: {code}"));
                    }
                    out
                }

                /// **T9b5-1**: in the order staged, whatever the plan's: the
                /// explain stages, the entries of what is left open, the
                /// check before sending, the dispatch, and which error is
                /// returned; read raw, and at a level and then again raw
                /// ([`orders`] says which round shows what); both tenants.
                #[tokio::test]
                async fn t9b5_1_the_staged_nodes_keep_their_order() {
                    let rest = |open: &str, sent: usize| {
                        [
                            format!("open {open}"),
                            "dispatched range, instant, join".to_string(),
                            format!("refused of all three: range, {sent} sent"),
                            format!(
                                "refused of instant and join: instant, {} sent",
                                sent.max(1) - 1
                            ),
                            "failed [Some(47), Some(62), Some(43)]: 47".to_string(),
                            "failed [None, Some(62), Some(43)]: 62".to_string(),
                            "failed [None, None, Some(43)]: 43".to_string(),
                        ]
                    };
                    // A raw listed instant leaves nothing open.
                    for (levels, stages, open, sent) in [
                        (false, "stages range, instant, join", "node 44, node 0", 0),
                        (
                            true,
                            "stages range, instant, join, range again, instant again, join again",
                            "node 44, node 65, node 0",
                            4,
                        ),
                    ] {
                        let mut want = vec![stages.to_string()];
                        want.extend(rest(open, sent));
                        for org in [None, Some("t2")] {
                            assert_eq!(orders(levels, org).await, want, "{levels} {org:?}");
                        }
                    }
                }

                /// **T9b5-2**: requests of many nodes read at a level, over 20
                /// series, hold no more than recorded ([`held`]), to the
                /// byte: kept; kept and then pushed again raw; and on steps
                /// that are not bucket ends.
                #[test]
                fn t9b5_2_many_level_nodes_hold_no_more() {
                    let range = |number: usize| format!("sum(rate(m[12m])) * {}", number + 1);
                    let join = |number: usize| {
                        format!("sum(rate(m[12m]) / on(job) rate(n[12m])) * {}", number + 1)
                    };
                    let any = |node: usize| {
                        if node.is_multiple_of(2) {
                            range(node)
                        } else {
                            join(node)
                        }
                    };
                    let read = |k: usize| format!("max_over_time(m[12m]) * {}", k + 1);
                    let of = |count: usize, member: &dyn Fn(usize) -> String| {
                        (0..count).map(member).collect::<Vec<_>>().join(" or ")
                    };
                    let raw = " or max_over_time(h[12m])";
                    let mut failures = Vec::new();
                    for (name, query, past, statements, peak) in [
                        ("one range", range(0), 0, 1, 41544),
                        ("one range, filled", range(0), 80_000, 1, 41544),
                        ("forty ranges", of(40, &range), 0, 40, 1415776),
                        ("forty ranges, filled", of(40, &range), 80_000, 40, 1415776),
                        ("twelve joins", of(12, &join), 0, 12, 590828),
                        ("no node, filled", of(12, &read), 80_000, 12, 405675),
                        ("twelve again raw", of(12, &any) + raw, 0, 25, 538202),
                        ("thirty-two again raw", of(32, &any) + raw, 0, 65, 1535453),
                    ] {
                        let case = Case {
                            series: 20,
                            ..case(
                                name,
                                Box::leak(query.into_boxed_str()),
                                vec![
                                    ("max, sum, count, inc, flags, h, labels, shard FROM (", {
                                        if name.ends_with("again raw") {
                                            rr_hist_reply(1)
                                        } else {
                                            level_rows(0..20)
                                        }
                                    }),
                                    (" AS grid_start", kept_row()),
                                ],
                            )
                        };
                        let params = grid_past(past);
                        let got = held(&case, &params);
                        println!("T9b5-2 {name}: {} {}", got.statements, got.peak);
                        if got.statements != statements || got.peak > peak {
                            failures.push(format!(
                                "{name}: {} statements, {} bytes, want {statements}, {peak}",
                                got.statements, got.peak
                            ));
                        }
                    }
                    assert!(failures.is_empty(), "T9b5-2:\n{}", failures.join("\n"));
                }
            }

            mod s9b6 {
                use super::*;

                /// `query` at one time, over a level, `h`'s read, when `query` has
                /// it, finding a histogram: explained, what is left open,
                /// whether a level answered, how many nodes were pushed again
                /// raw and how many statements were sent; explain-only, what
                /// is left open and how many it lists.
                async fn asked(query: &str, org: Option<&'static str>) -> [String; 2] {
                    // No pushed statement finds a series that does not exist.
                    let rows = if query.contains(r#"i="none""#) {
                        Reply::Empty(range_header())
                    } else {
                        kept_row_at(0)
                    };
                    let case = case(
                        "at one time",
                        "",
                        vec![(ROUTED, rr_hist_reply(1)), (" AS grid_start", rows)],
                    );
                    let (server, cache_server) = (stub(&case), StubServer::start(Mode::Code(60)));
                    let engine = engine_for(&server, &cache_server, &case, None).await;
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let params = MetricQueryParams {
                        start_ms: ROUTED_END,
                        end_ms: ROUTED_END,
                        step_ms: 0,
                        peer_view: None,
                    };
                    let from = server.recorded().len();
                    let (result, _, explain) = engine
                        .query_explained(&tenant(org), &expr, &params)
                        .await
                        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
                    let crate::QueryResult::Vector(samples) = result else {
                        panic!("{query}: {result:?}");
                    };
                    let again = explain
                        .stages
                        .iter()
                        .filter(|s| {
                            s.note
                                .as_deref()
                                .is_some_and(|n| n.contains("pushed again raw"))
                        })
                        .count();
                    let sent = server.recorded().len() - from;
                    let engine = engine_for(&server, &cache_server, &case, None)
                        .await
                        .explain_only();
                    let only = engine
                        .query_explain_only(&tenant(org), &expr, &params, None, false)
                        .await
                        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
                    [
                        format!(
                            "{:?} level {} again {again} sent {sent} series {}",
                            explain.undetermined,
                            explain.rollup,
                            samples.len()
                        ),
                        format!(
                            "{:?} listed {}",
                            only.explain.undetermined,
                            only.statements.len()
                        ),
                    ]
                }

                /// **T9b6-1**: a listed node with no series has no statement
                /// and keeps what its rows would have decided. It leaves
                /// nothing open. Read at a level, its answer is still a
                /// level's; and when `h` turns the query raw it is pushed
                /// again raw, which sends nothing either: no series, no
                /// statement. Each beside the same node over series that
                /// exist; both tenants.
                #[tokio::test]
                async fn t9b6_1_a_node_with_no_statement_keeps_its_continuations() {
                    const NODE: &str = "\"node 0: its selectors are read again if this statement's rows decline it\"";
                    let mut failures = Vec::new();
                    // Whether the node reads a level.
                    for (query, sels, level) in [
                        ("sum(rate(m{@}[12m]))", 1, true),
                        ("sum(rate(m{@}[12m]) / on(job) rate(n{@}[12m]))", 2, true),
                        ("sum(rate(m{@}[12m]) / on(job) irate(n{@}[12m]))", 2, true),
                        ("sum(irate(m{@}[12m]))", 1, false),
                    ] {
                        let depends = format!(
                            "\"selector {sels}: what it sends after this statement depends on its rows\""
                        );
                        let raw = usize::from(level);
                        for (which, want) in [
                            (
                                r#"i="none""#,
                                [
                                    format!("[] level {level} again 0 sent 0 series 0"),
                                    "[] listed 0".to_string(),
                                    format!("[{depends}] level false again 0 sent 1 series 0"),
                                    format!("[{depends}] listed 1"),
                                ],
                            ),
                            (
                                r#"job="x""#,
                                [
                                    format!("[{NODE}] level {level} again 0 sent 1 series 1"),
                                    format!("[{NODE}] listed 1"),
                                    format!(
                                        "[{depends}, {NODE}] level false again {raw} sent {} series 1",
                                        2 + raw
                                    ),
                                    format!("[{depends}, {NODE}] listed 2"),
                                ],
                            ),
                        ] {
                            let query = query.replace('@', which);
                            for org in [None, Some("t2")] {
                                let [alone, alone_listed] = asked(&query, org).await;
                                let [beside, beside_listed] =
                                    asked(&format!("{query} or max_over_time(h[12m])"), org).await;
                                let got = [alone, alone_listed, beside, beside_listed];
                                if got != want {
                                    failures
                                        .push(format!("{query} {org:?}: {got:#?}, want {want:#?}"));
                                }
                            }
                        }
                    }
                    assert!(failures.is_empty(), "T9b6-1:\n{}", failures.join("\n"));
                }

                /// **T9b6-2**: requests of plain reads at a level, over 20
                /// series, hold no more than recorded ([`held`]), to the byte:
                /// their level answers kept, and read again raw.
                #[test]
                fn t9b6_2_many_level_reads_hold_no_more() {
                    let of = |series: usize| {
                        (0..series)
                            .map(|k| format!("max_over_time(m[12m]) * {}", k + 1))
                            .collect::<Vec<_>>()
                            .join(" or ")
                    };
                    let raw = " or max_over_time(h[12m])";
                    let mut failures = Vec::new();
                    for (name, query, series, statements, peak) in [
                        ("one read", of(1), 20, 1, 56931),
                        ("forty reads", of(40), 20, 40, 1952278),
                        ("one, again raw", of(1) + raw, 0, 3, 75872),
                        ("forty, again raw", of(40) + raw, 0, 81, 2002611),
                    ] {
                        let case = Case {
                            series: 20,
                            ..case(
                                name,
                                Box::leak(query.into_boxed_str()),
                                vec![
                                    // `h`'s, which counts its own list first.
                                    ("((fingerprint IN ('9060401')", rr_hist_reply(1)),
                                    (ROUTED, level_rows(0..20)),
                                    // A read again raw, over no samples.
                                    ("SELECT arm", Reply::Empty(routed_header())),
                                ],
                            )
                        };
                        // Kept, the level's rows are the answer.
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .expect("a runtime");
                        let answered = rt.block_on(async {
                            let (server, cache_server) =
                                (stub(&case), StubServer::start(Mode::Code(60)));
                            let engine = engine_for(&server, &cache_server, &case, None).await;
                            let expr = pulsus_promql::parse(case.query).expect("parses");
                            match engine.query(&tenant(None), &expr, &grid()).await {
                                Ok((crate::QueryResult::Matrix(got), _)) => got.len(),
                                got => panic!("{name}: {got:?}"),
                            }
                        });
                        assert_eq!(answered, series, "{name}: series");
                        let got = held(&case, &grid());
                        println!("T9b6-2 {name}: {} {}", got.statements, got.peak);
                        if got.statements != statements || got.peak > peak {
                            failures.push(format!(
                                "{name}: {} statements, {} bytes, want {statements}, {peak}",
                                got.statements, got.peak
                            ));
                        }
                    }
                    assert!(failures.is_empty(), "T9b6-2:\n{}", failures.join("\n"));
                }
            }

            /// Issue #989 step 9b-7: what each node's rows decide, beside
            /// other nodes' in one request.
            mod s9b7 {
                use super::*;

                pub(super) const GRID: &str = " AS grid_start";

                /// A grouped instant's rows, read raw: group 0 at `value`.
                fn run_of(value: f64) -> Reply {
                    let mut out = Vec::new();
                    for word in [0u32, 2, 5] {
                        out.extend_from_slice(&word.to_le_bytes());
                    }
                    out.extend_from_slice(&value.to_le_bytes());
                    out.push(1);
                    Reply::Rows(level_runs_header()[1..6].to_vec(), out)
                }

                /// A level instant's rows: [`level_run`]'s, at `value`, the level
                /// built to `built`.
                fn level_run_of(value: f64, built: i64) -> Reply {
                    let mut out = Vec::new();
                    for (arm, lo, hi, agg) in [(0u8, 0u32, 0u32, built as f64), (5, 2, 5, value)] {
                        out.push(arm);
                        out.extend_from_slice(&0u32.to_le_bytes());
                        out.extend_from_slice(&lo.to_le_bytes());
                        out.extend_from_slice(&hi.to_le_bytes());
                        out.extend_from_slice(&agg.to_le_bytes());
                        out.push(1);
                        out.extend_from_slice(&0i64.to_le_bytes());
                    }
                    Reply::Rows(level_runs_header(), out)
                }

                pub(super) fn cases() -> Vec<Case> {
                    let end = ROUTED_END;
                    let sides = move || {
                        vec![
                            ("'9060001'", float_rows(paired_header(), 0..1, end)),
                            (PAIRED, float_rows(paired_header(), 200..201, end)),
                        ]
                    };
                    let with = move |mut routes: Vec<(&'static str, Reply)>| {
                        routes.extend(sides());
                        routes
                    };
                    vec![
                        // The first round: two level answers kept, built to
                        // different steps; a raw range declined by its
                        // histograms, and a raw join by its own.
                        Case {
                            series: 1,
                            rounds: &[4],
                            ..case(
                                "each outcome in one round",
                                "max by (job) (m) or sum(rate(m[12m])) or sum(irate(n[12m])) \
                                 or sum(irate(m[5m]) / on(job) irate(n[5m]))",
                                with(vec![
                                    (" AS row_shard", level_run_of(7., ENDS[1])),
                                    (LEVEL, kept_row()),
                                    (GRID, node_histograms(1.)),
                                ]),
                            )
                        },
                        Case {
                            rounds: &[2],
                            ..case(
                                "two level instants, each its own stage",
                                "max by (job) (m) or min by (i) (n)",
                                vec![
                                    ("arrayMin(vs)", level_run_of(9., ENDS[1])),
                                    (LEVEL, level_run_of(7., ENDS[2])),
                                ],
                            )
                        },
                        // Every kind kept at a level, then again raw: a range
                        // and a join declined by their histograms, an instant
                        // kept.
                        Case {
                            series: 1,
                            rounds: &[4, 3],
                            ..case(
                                "each outcome in the raw round",
                                "sum(rate(m[12m])) or max by (job) (m) \
                                 or sum(rate(n[12m]) / on(job) irate(m[12m])) \
                                 or max_over_time(h[12m])",
                                with(vec![
                                    (ROUTED, rr_hist_reply(1)),
                                    (" AS row_shard", level_run()),
                                    (LEVEL, kept_row()),
                                    (LAST_TEXT, run_of(8.)),
                                    (GRID, node_histograms(1.)),
                                ]),
                            )
                        },
                    ]
                }

                /// **T9b7-1**: each case of [`cases`] in both tenants, whole,
                /// as step 9b-6 answers it: what [`super::record`] holds.
                #[tokio::test(flavor = "multi_thread")]
                async fn t9b7_1_each_node_has_its_own_outcome() {
                    let mut got = String::new();
                    for case in cases() {
                        for org in [None, Some("t2")] {
                            got.push_str(&record(&case, org).await);
                            got.push('\n');
                        }
                    }
                    compare(
                        "p9b7_rows.txt",
                        &got,
                        include_str!("../../tests/golden/promql_compiler/p9b7_rows.txt"),
                    );
                }

                /// **T9b7-2**: requests of many nodes, over 20 series, hold no
                /// more than recorded ([`held`]), to the byte, whatever their
                /// rows decide: kept at a level; pushed again raw; looked up;
                /// declined; a join kept. Step 10: its level
                /// instants no more than step 9c's. Step P5a: explained, its
                /// twelve and forty level instants +96 and +8 bytes, and forty
                /// again raw +184: a staged node's room for its selector's
                /// unsent read. Step P8b: a join is one statement.
                /// Issue #990: room for each selector's grouping, 456 to 483 bytes.
                /// Issue #1120: cursors as in T9b4-2, where a figure was passed.
                /// Issue #873: one allocation more a node, 128 bytes more at
                /// its peak and up to 224 held while others follow: what a
                /// comparison tells of each argument.
                #[test]
                fn t9b7_2_no_outcome_holds_more() {
                    let instant = |number: usize| format!("max by (job) (m) * {}", number + 1);
                    let looked =
                        |number: usize| format!("max by (job) ({{job=\"x\"}}) * {}", number + 1);
                    let level = |number: usize| format!("sum(rate(m[12m])) * {}", number + 1);
                    let range = |number: usize| format!("sum(rate(m[5m])) * {}", number + 1);
                    let join =
                        |k: usize| format!("sum(rate(m[5m]) / on(job) rate(n[5m])) * {}", k + 1);
                    let of = |count: usize, member: &dyn Fn(usize) -> String| {
                        (0..count).map(member).collect::<Vec<_>>().join(" or ")
                    };
                    let raw = " or max_over_time(h[12m])";
                    let looked_up = || {
                        vec![
                            (GRID, raw_run()),
                            ("SELECT fingerprint", lookup_rows(0..2, 0)),
                        ]
                    };
                    let answered = || vec![(LEVEL, level_run()), (GRID, raw_run())];
                    let again = || {
                        vec![
                            (ROUTED, rr_hist_reply(1)),
                            (LEVEL, level_run()),
                            ("SELECT arm", Reply::Empty(routed_header())),
                            (GRID, raw_run()),
                        ]
                    };
                    let counted = || {
                        vec![
                            (GRID, node_histograms(1.)),
                            (PAIRED, float_rows(paired_header(), 0..20, ROUTED_END)),
                        ]
                    };
                    let mut failures = Vec::new();
                    for (name, query, levels, routes, statements, peaks) in [
                        (
                            "one level instant",
                            of(1, &instant),
                            true,
                            answered(),
                            1,
                            [35863, 40394],
                        ),
                        (
                            "twelve level instants",
                            of(12, &instant),
                            true,
                            answered(),
                            12,
                            [292176, 382066],
                        ),
                        (
                            "forty level instants",
                            of(40, &instant),
                            true,
                            answered(),
                            40,
                            [1323240, 1974502],
                        ),
                        (
                            "forty level ranges",
                            of(40, &level),
                            true,
                            vec![(GRID, kept_row())],
                            40,
                            [1415776, 2189998],
                        ),
                        (
                            "one instant again raw",
                            of(1, &instant) + raw,
                            true,
                            again(),
                            3,
                            [56811, 65384],
                        ),
                        (
                            "forty instants again raw",
                            of(40, &instant) + raw,
                            true,
                            again(),
                            81,
                            [1350957, 2021476],
                        ),
                        (
                            "one looked up",
                            of(1, &looked),
                            false,
                            looked_up(),
                            2,
                            [33629, 41134],
                        ),
                        (
                            "forty looked up",
                            of(40, &looked),
                            false,
                            looked_up(),
                            80,
                            [732208, 1016710],
                        ),
                        (
                            "one range declined",
                            of(1, &range),
                            false,
                            counted(),
                            2,
                            [76847, 87169],
                        ),
                        (
                            "forty ranges declined",
                            of(40, &range),
                            false,
                            counted(),
                            80,
                            [1185370, 1590744],
                        ),
                        (
                            "forty joins",
                            of(40, &join),
                            false,
                            vec![(GRID, kept_row())],
                            40,
                            [1495112, 1819454],
                        ),
                    ] {
                        let case = Case {
                            series: 20,
                            levels,
                            ..case(name, Box::leak(query.into_boxed_str()), routes)
                        };
                        for (explained, peak) in [false, true].into_iter().zip(peaks) {
                            let got = held_as(&case, &grid(), explained);
                            println!("T9b7-2 {name} {explained}: {} {}", got.statements, got.peak);
                            if got.statements != statements || got.peak > peak {
                                failures.push(format!(
                                    "{name}, explained {explained}: {} statements, {} bytes, \
                                     want {statements}, {peak}",
                                    got.statements, got.peak
                                ));
                            }
                        }
                    }
                    assert!(failures.is_empty(), "T9b7-2:\n{}", failures.join("\n"));
                }
            }

            /// Issue #989 step 9c: a statement holds what it is sent with.
            mod s9c {
                use super::*;

                /// Reads no case of the earlier steps makes: a selector's
                /// listed read split at the cap; a fan-out in one statement,
                /// and in two at the cap; a name-less read; a lookup past its
                /// cap and the nested read that follows; pushed nodes
                /// over 600 IDs, listed, nested and declined.
                pub(super) fn more() -> Vec<Case> {
                    let plain = |name, query, series, cap| Case {
                        levels: false,
                        series,
                        cap,
                        rounds: &[],
                        ..case(name, query, vec![])
                    };
                    vec![
                        plain("a listed read", "m", 2, None),
                        plain("a listed read in parts", "m", 600, Some(10_000)),
                        plain("two listed reads merged", "m + n", 2, None),
                        plain("a fan-out", r#"{__name__=~"m|n"}"#, 2, None),
                        plain("a fan-out in two", r#"{__name__=~"m|n"}"#, 20, Some(1_500)),
                        plain("a name-less read", r#"{i="1"}"#, 2, None),
                        Case {
                            cache: 1,
                            routes: vec![("SELECT fingerprint, any(name)", lookup_rows(0..257, 0))],
                            ..plain("a lookup past its cap", r#"m{job="x"}"#, 2, None)
                        },
                        plain("a range over 600", "sum(rate(m[5m]))", 600, None),
                        plain("a range nested", "sum(rate(m[5m]))", 600, Some(11_000)),
                        plain(
                            "a join over 600",
                            "sum(rate(m[5m]) / on(job) rate(n[5m]))",
                            600,
                            None,
                        ),
                        plain(
                            "a join over 600, a small text limit",
                            "sum(rate(m[5m]) / on(job) rate(n[5m]))",
                            600,
                            Some(12_000),
                        ),
                        plain("an instant over 600", "max by (job) (m)", 600, None),
                    ]
                }

                /// Each request's tenant, and whether its engine is clustered:
                /// unclustered with no comment, and clustered with one.
                pub(super) const ENGINES: [(Option<&str>, bool); 2] =
                    [(None, false), (Some("t2"), true)];

                /// The distinct lists of settings sent, in the order first
                /// seen; a statement is written with its list's number.
                #[derive(Default)]
                struct Lists(Vec<String>);

                impl Lists {
                    /// `params`, sorted: the client sends them in the order of
                    /// a hash map. `query_id` and the text are left out.
                    fn of(&mut self, params: &[(String, String)]) -> usize {
                        let mut list: Vec<String> = params
                            .iter()
                            .filter(|(k, _)| k != "query_id" && k != "query")
                            .map(|(k, v)| format!("{k}={v}"))
                            .collect();
                        list.sort();
                        let list = list.join("&");
                        match self.0.iter().position(|l| *l == list) {
                            Some(at) => at,
                            None => {
                                self.0.push(list);
                                self.0.len() - 1
                            }
                        }
                    }

                    fn line(&mut self, sql: &str, params: &[(String, String)]) -> String {
                        let head: String = sql.chars().take(28).collect();
                        let len = sql.replace('?', "??").len();
                        format!("S{} {len} {} {head:?}", self.of(params), digest(sql))
                    }

                    /// What `server` received since `from`, sorted: a round's
                    /// statements are sent together.
                    fn sent(&mut self, server: &StubServer, from: usize) -> Vec<String> {
                        let mut out: Vec<String> = server.recorded()[from..]
                            .iter()
                            .map(|r| self.line(&r.text(), &r.url_pairs()))
                            .collect();
                        out.sort();
                        out
                    }
                }

                /// The engine of [`engine_for`], clustered and with the
                /// request's comment when `clustered`.
                pub(super) async fn engine_as(
                    server: &StubServer,
                    cache_server: &StubServer,
                    case: &Case,
                    clustered: bool,
                ) -> MetricsEngine {
                    let mut config = metrics_config();
                    config.distributed = clustered;
                    let client = stub_client(&[server]).await;
                    let mut engine = MetricsEngine::new(
                        client,
                        cache(cache_server, case.cache, case.series).await,
                        config,
                    );
                    if let Some(cap) = case.cap {
                        engine = engine.with_statement_cap(cap);
                    }
                    if case.levels {
                        let slot = LevelSlot::new();
                        slot.set(levels());
                        engine = engine.with_rollup_levels(Arc::new(slot));
                    }
                    if clustered {
                        engine = engine.with_query_log_comment("request 7");
                    }
                    engine
                }

                /// A range and a join at a level over 600 IDs, at a cap of
                /// their own length, each engine's own: the join's sides are
                /// sent as tables.
                pub(super) async fn at_own_length(
                    org: Option<&'static str>,
                    clustered: bool,
                ) -> Vec<Case> {
                    let mut out = Vec::new();
                    for (name, query) in [
                        ("a range at its own length", "sum(rate(m[12m]))"),
                        (
                            "a join over tables",
                            "sum(rate(m[12m]) / on(job) rate(n[12m]))",
                        ),
                    ] {
                        let mut case = Case {
                            series: 600,
                            rounds: &[],
                            ..case(name, query, vec![])
                        };
                        let (server, cache_server) =
                            (stub(&case), StubServer::start(Mode::Code(60)));
                        let only = engine_as(&server, &cache_server, &case, clustered)
                            .await
                            .explain_only();
                        let expr = pulsus_promql::parse(query).expect("parses");
                        let got = only
                            .query_explain_only(&tenant(org), &expr, &grid(), None, false)
                            .await
                            .expect("explained");
                        case.cap = Some(got.statements[0].sql.len() as u64);
                        out.push(case);
                    }
                    out
                }

                /// What one query of `case` makes the engine do: each text sent
                /// with its settings; then the charge or the error, the
                /// explain, and what explain-only lists.
                async fn whole(
                    case: &Case,
                    query: &str,
                    org: Option<&'static str>,
                    clustered: bool,
                ) -> (Vec<String>, String) {
                    let (server, cache_server) = (stub(case), StubServer::start(Mode::Code(60)));
                    let tenant = tenant(org);
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let grid = grid_past(case.past);
                    let settings = |params: &[(String, String)]| {
                        let mut kept: Vec<String> = params
                            .iter()
                            .filter(|(key, _)| key != "query_id" && key != "query")
                            .map(|(key, value)| format!("{key}={value}"))
                            .collect();
                        kept.sort();
                        kept.join("&")
                    };
                    let engine = engine_as(&server, &cache_server, case, clustered).await;
                    let outcome = engine.query_explained(&tenant, &expr, &grid).await;
                    let mut sent: Vec<String> = server
                        .recorded()
                        .iter()
                        .map(|request| {
                            format!("{}\n{}", request.text(), settings(&request.url_pairs()))
                        })
                        .collect();
                    sent.sort();
                    let charge = match engine.query_with_facts(&tenant, &expr, &grid).await {
                        Ok((_, _, facts)) => facts.charged_samples.to_string(),
                        Err(error) => format!("{error:?}"),
                    };
                    let explain = |explain: &crate::logql::PlanExplain| {
                        format!(
                            "{} {:?} {:?} {:?} {:?} {:?} {}",
                            explain.result_type,
                            explain.routing,
                            explain.stages,
                            explain.plan,
                            explain.plans,
                            explain.undetermined,
                            explain.rollup
                        )
                        .replace("\\n", "\n")
                    };
                    let outcome = match outcome {
                        Ok((_, _, explained)) => explain(&explained),
                        Err(error) => format!("{error:?}"),
                    };
                    let only = engine_as(&server, &cache_server, case, clustered)
                        .await
                        .explain_only()
                        .query_explain_only(&tenant, &expr, &grid, None, false)
                        .await;
                    let listed = match only {
                        Ok(got) => {
                            let texts = got.statements.iter();
                            let texts: Vec<String> = texts
                                .map(|one| format!("{}\n{}", one.sql, settings(&one.params)))
                                .collect();
                            format!("{}\n{}", texts.join("\n"), explain(&got.explain))
                        }
                        Err(error) => format!("{error:?}"),
                    };
                    (sent, format!("{charge}\n{outcome}\n{listed}"))
                }

                /// **T-P5b-2**: `group` over a range function, or over two
                /// joined, is `count`'s request but for one expression, the
                /// value, and the operator's name in the explain: every text
                /// and its settings, the charge, the explain, and what
                /// explain-only lists. Each form a range node is sent in, on
                /// one server in the default tenant and on a cluster in `t2`.
                #[tokio::test]
                async fn t_p5b_2_a_group_is_a_count_with_one_expression_changed() {
                    let mut failures = Vec::new();
                    let mut forms = std::collections::BTreeMap::<(bool, &str), usize>::new();
                    for (org, clustered) in ENGINES {
                        // `sum`'s own length, less than `sum`'s text is longer
                        // than theirs, so theirs do not fit either.
                        let mut own = at_own_length(org, clustered).await;
                        for case in &mut own {
                            case.cap = case.cap.map(|cap| cap - 1_000);
                        }
                        let all = super::cases()
                            .into_iter()
                            .chain(super::s9b3::cases())
                            .chain(super::s9b7::cases())
                            .chain(more())
                            .chain(own);
                        for case in all.filter(|case| {
                            case.query.contains("rate(") && !case.query.contains("sum(m")
                        }) {
                            let count = case.query.replace("sum", "count");
                            let group = case.query.replace("sum", "group");
                            let (sent, rest) = whole(&case, &count, org, clustered).await;
                            let as_group = |text: &str| {
                                text.replace(
                                    "  toFloat64(length(vs)) AS agg",
                                    "  toFloat64(1) AS agg",
                                )
                                .replace("Aggregate(count)", "Aggregate(group)")
                                .replace("note: Some(\"count", "note: Some(\"group")
                            };
                            let want = (
                                sent.iter().map(|text| as_group(text)).collect::<Vec<_>>(),
                                as_group(&rest),
                            );
                            let got = whole(&case, &group, org, clustered).await;
                            let valued = got
                                .0
                                .iter()
                                .filter(|text| text.contains("  toFloat64(1) AS agg"));
                            for text in valued {
                                for (form, marked) in [
                                    ("joined", text.contains(PAIR_TEXT)),
                                    ("level", text.contains("metric_samples_720s")),
                                    ("raw", !text.contains("metric_samples_720s")),
                                    ("tables", text.contains("FROM ids_lhs")),
                                ] {
                                    *forms.entry((clustered, form)).or_default() +=
                                        usize::from(marked);
                                }
                            }
                            if got != want {
                                failures.push(format!("{} {org:?}: {got:?}\n{want:?}", case.name));
                            }
                        }
                    }
                    eprintln!("T-P5b-2 {forms:?}");
                    assert!(
                        forms.len() == 8 && forms.values().all(|sent| *sent > 0),
                        "{forms:?}"
                    );
                    assert!(failures.is_empty(), "T-P5b-2:\n{}", failures.join("\n"));
                }

                /// `query`, whose aggregations are all `sum`, with each one
                /// `op` with `param` before what it is over.
                fn sums_as(query: &str, op: &str, param: &str) -> String {
                    let mut parts = query.split("sum");
                    let mut out = parts.next().unwrap_or("").to_string();
                    for part in parts {
                        let grouped = part.starts_with(" by") || part.starts_with(" without");
                        let opened = if grouped { ") (" } else { "(" };
                        let (before, over) = part.split_once(opened).expect("an aggregation");
                        out.push_str(&format!("{op}{before}{opened}{param}{over}"));
                    }
                    out
                }

                /// **T-P6a-2**: `name` with `param`, over a plain selector, a
                /// range function or two joined, is `sum`'s request but for the
                /// value's own text (`op`'s fold) and the operator's name in the explain: every
                /// text and its settings, the charge, the explain, and what
                /// explain-only lists. Each form a node is sent in, on one
                /// server in the default tenant and on a cluster in `t2`; as
                /// written, and (step P7b) with `offset`.
                async fn is_a_sum_with_its_value_changed(
                    (name, param): (&str, &str),
                    op: super::super::super::super::super::grouped::RangeAggOp,
                ) {
                    use super::super::super::super::super::grouped::RangeAggOp;
                    use super::super::super::super::super::render::grouped::range_agg_expression;
                    let mut failures = Vec::new();
                    let mut forms = std::collections::BTreeMap::<(&str, bool, &str), usize>::new();
                    let selector =
                        regex::Regex::new(r"(?:\b[mnh]\b(?:\{[^}]*\})?|\{[^}]*\})(?:\[[^\]]*\])?")
                            .expect("a selector");
                    // A statement gives its readout a name of its own.
                    let readout = |op| {
                        let text = range_agg_expression(op);
                        text.trim_end_matches(" AS agg").to_string()
                    };
                    let (sum, stage) = (readout(RangeAggOp::Sum), readout(op));
                    let as_op = |text: &str| {
                        text.replace(&sum, &stage)
                            .replace("Aggregate(sum)", &format!("Aggregate({name})"))
                            .replace("note: Some(\"sum", &format!("note: Some(\"{name}"))
                    };
                    // A node is named by its place in the query, which moves
                    // with the length of what is before it.
                    let unplaced = |text: &str| {
                        let mut parts = text.split("\"node ");
                        let mut out = parts.next().unwrap_or("").to_string();
                        for part in parts {
                            out.push_str("\"node ");
                            out.push_str(part.trim_start_matches(|one: char| one.is_ascii_digit()));
                        }
                        out
                    };
                    for (org, clustered) in ENGINES {
                        // Less than the difference between the texts, so that
                        // neither fits.
                        let mut own = at_own_length(org, clustered).await;
                        for case in &mut own {
                            case.cap = case.cap.map(|cap| cap - 1_000);
                        }
                        // Those of one node or two are asked shifted too:
                        // they have every form.
                        let shifted = super::s9b3::cases().into_iter().chain(own);
                        let all = super::cases()
                            .into_iter()
                            .chain(super::s9b7::cases())
                            .chain(more())
                            .map(|case| (case, &[""][..]))
                            .chain(shifted.map(|case| (case, &["", " offset 24m"][..])));
                        for (mut case, shifts) in all {
                            // One case's limit is between the two texts.
                            case.cap = case.cap.map(|cap| if cap == 9_000 { 12_000 } else { cap });
                            let query = case
                                .query
                                .replace("max by (", "sum by (")
                                .replace("max(", "sum(");
                            if !query.contains("sum") || query.contains("sum_over_time") {
                                continue;
                            }
                            for shift in shifts {
                                let query = selector
                                    .replace_all(&query, |found: &regex::Captures<'_>| {
                                        format!("{}{shift}", &found[0])
                                    })
                                    .into_owned();
                                let (sent, rest) = whole(&case, &query, org, clustered).await;
                                let mut sent: Vec<String> =
                                    sent.iter().map(|text| as_op(text)).collect();
                                sent.sort();
                                let want = (sent, unplaced(&as_op(&rest)));
                                let asked = sums_as(&query, name, param);
                                let (texts, told) = whole(&case, &asked, org, clustered).await;
                                let got = (texts, unplaced(&told));
                                for text in &got.0 {
                                    let folds = text.contains(&stage);
                                    let level = text.contains("metric_samples_720s");
                                    let ranged = text.contains("AS factor");
                                    let joined = text.contains(PAIR_TEXT);
                                    for (form, marked) in [
                                        ("selector", folds && !ranged),
                                        ("range raw", folds && ranged && !level),
                                        ("level", folds && level),
                                        ("joined", folds && joined),
                                        ("tables", folds && text.contains("FROM ids_lhs")),
                                    ] {
                                        *forms.entry((*shift, clustered, form)).or_default() +=
                                            usize::from(marked);
                                    }
                                }
                                if got != want {
                                    failures.push(format!(
                                        "{} {org:?}: {asked}: {got:?}\n{want:?}",
                                        case.name
                                    ));
                                }
                            }
                        }
                    }
                    eprintln!("T-P6a-2 {name} {forms:?}");
                    assert!(
                        forms.len() == 20 && forms.values().all(|sent| *sent > 0),
                        "{forms:?}"
                    );
                    assert!(
                        failures.is_empty(),
                        "T-P6a-2 {name}:\n{}",
                        failures.join("\n")
                    );
                }

                #[tokio::test]
                async fn t_p6a_2_a_stddev_is_a_sum_with_its_value_changed() {
                    use super::super::super::super::super::grouped::RangeAggOp;
                    is_a_sum_with_its_value_changed(("stddev", ""), RangeAggOp::Stddev).await;
                }

                #[tokio::test]
                async fn t_p6a_2_a_stdvar_is_a_sum_with_its_value_changed() {
                    use super::super::super::super::super::grouped::RangeAggOp;
                    is_a_sum_with_its_value_changed(("stdvar", ""), RangeAggOp::Stdvar).await;
                }

                #[tokio::test]
                async fn t_p6a_2_a_quantile_is_a_sum_with_its_value_changed() {
                    use super::super::super::super::super::grouped::{Phi, RangeAggOp};
                    let op = RangeAggOp::Quantile(Phi::of(0.9).expect("a quantile"));
                    is_a_sum_with_its_value_changed(("quantile", "0.9, "), op).await;
                }

                /// **T-P6b-5** (issue #989 step P6b): a pick is `sum`'s request
                /// over the same but for its last stage and the labels a
                /// lookup brings: as many statements, each naming the same
                /// tables with the same conditions, under the same settings,
                /// over `rate` and over a function ClickHouse computes.
                #[tokio::test]
                async fn t_p6b_5_a_pick_is_sent_as_a_sum_is() {
                    let told = |sent: &[String]| {
                        let mut told: Vec<(Vec<String>, String)> = sent
                            .iter()
                            .map(|one| {
                                let (text, settings) =
                                    one.rsplit_once('\n').expect("text and settings");
                                let read = |line: &&str| {
                                    line.contains("FROM metric_") || line.contains("org_id = ")
                                };
                                let reads = text.lines().filter(read);
                                let reads = reads.map(|line| line.trim().to_string()).collect();
                                (reads, settings.to_string())
                            })
                            .collect();
                        told.sort();
                        told
                    };
                    let mut failures = Vec::new();
                    let (mut compared, mut picks) = (0, 0);
                    for (org, clustered) in ENGINES {
                        let all = super::cases()
                            .into_iter()
                            .chain(super::s9b3::cases())
                            .chain(super::s9b7::cases())
                            .chain(more());
                        for case in all.filter(|case| {
                            case.cap.is_none()
                                && case.query.contains("sum(rate(")
                                && !case.query.contains("sum(m")
                        }) {
                            for function in ["rate(", "max_over_time("] {
                                let sum =
                                    case.query.replace("sum(rate(", &format!("sum({function}"));
                                let pick = sum.replace(
                                    &format!("sum({function}"),
                                    &format!("topk(5, {function}"),
                                );
                                let (sums, _) = whole(&case, &sum, org, clustered).await;
                                let (sent, _) = whole(&case, &pick, org, clustered).await;
                                compared += 1;
                                picks +=
                                    sent.iter().filter(|one| one.contains(" AS kept,")).count();
                                if told(&sent) != told(&sums) {
                                    failures.push(format!(
                                        "{} {org:?} {pick}: {:?}\n{:?}",
                                        case.name,
                                        told(&sent),
                                        told(&sums)
                                    ));
                                }
                            }
                        }
                    }
                    assert!(
                        failures.is_empty(),
                        "{}\n{}",
                        failures.len(),
                        failures.join("\n")
                    );
                    assert!(
                        compared > 40 && picks > 40,
                        "{compared} requests, {picks} picks"
                    );
                }

                /// **T-P6b-6** (issue #989 step P6b): over more than 128
                /// series the label cache knows of, a pick's lookup is sent
                /// before its statement; read in, it stands inside the read.
                /// A statement with a lookup has none of the three settings
                /// about a replica that lags, any other all three.
                /// Explain-only sends no lookup, so it lists the lookup where
                /// it listed the read.
                #[tokio::test]
                async fn t_p6b_6_the_settings_beside_a_lookup() {
                    const LAG: [&str; 3] = [
                        "fallback_to_stale_replicas_for_distributed_queries=1",
                        "max_replica_delay_for_distributed_queries=5",
                        "prefer_localhost_replica=1",
                    ];
                    let known = Case {
                        series: 300,
                        cache: 1,
                        levels: false,
                        rounds: &[],
                        ..case(
                            "too many known to look up first",
                            "",
                            vec![("SELECT fingerprint, any(name)", lookup_rows(0..2, 0))],
                        )
                    };
                    // Whether it looks series up, whether it reads samples,
                    // whether it keeps members, and how many of the three it
                    // has.
                    let told = |text: &str, settings: &str| {
                        (
                            text.contains("FROM metric_series"),
                            text.contains("FROM metric_samples"),
                            text.contains(" AS kept,"),
                            LAG.iter().filter(|set| settings.contains(**set)).count(),
                        )
                    };
                    let lookup = (true, false, false, 0);
                    let read = (true, true, false, 0);
                    for (org, clustered) in ENGINES {
                        for (query, sent, listed) in [
                            // k of 0 is read in, as every pick was.
                            (r#"topk(0, m{job="x"})"#, vec![read], vec![read]),
                            (
                                r#"topk(3, m{job="x"})"#,
                                vec![lookup, (false, true, true, 3)],
                                vec![lookup],
                            ),
                        ] {
                            let (server, cache_server) =
                                (stub(&known), StubServer::start(Mode::Code(60)));
                            let engine = engine_as(&server, &cache_server, &known, clustered).await;
                            let expr = pulsus_promql::parse(query).expect("parses");
                            // The statement after the lookup fails: it was sent.
                            let _ = engine.query(&tenant(org), &expr, &grid()).await;
                            let settings = |params: &[(String, String)]| {
                                let texts =
                                    params.iter().map(|(key, value)| format!("{key}={value}"));
                                texts.collect::<Vec<_>>().join("&")
                            };
                            let requests = server.recorded();
                            let got: Vec<_> = requests
                                .iter()
                                .map(|one| told(&one.text(), &settings(&one.url_pairs())))
                                .collect();
                            assert_eq!(got, sent, "{org:?} {query}: sent");
                            let only = engine_as(&server, &cache_server, &known, clustered)
                                .await
                                .explain_only()
                                .query_explain_only(&tenant(org), &expr, &grid(), None, false)
                                .await
                                .expect("explained");
                            let got: Vec<_> = only
                                .statements
                                .iter()
                                .map(|one| told(&one.sql, &settings(&one.params)))
                                .collect();
                            assert_eq!(got, listed, "{org:?} {query}: listed");
                        }
                    }
                }

                /// **T-P6b-7** (issue #989 step P6b): what a pick holds where
                /// 10,000 series are asked for and none has a sample: every
                /// series' labels, for any may be kept. Listed by the label
                /// cache they stand beside its list, as they do read in, where
                /// the statement names each series too. Looked up, a read with
                /// its lookup inside holds none. The most a request holds over
                /// what it holds read in (`k` of 0), in bytes a series, by the
                /// length of a series' labels.
                #[test]
                fn t_p6b_7_what_a_pick_holds_where_no_series_has_a_sample() {
                    let rows = vec![
                        ("sn", "UInt32"),
                        ("points", "Array(Tuple(UInt32, Float64))"),
                    ];
                    let mut failures = Vec::new();
                    // `without ()`: each series is a group of its own.
                    for (grouping, inner, limits) in [
                        ("", "m", [300, 660, 1_380]),
                        ("", "rate(m[5m])", [300, 660, 1_380]),
                        ("", "m / on (label_00) group_left () n", [434, 794, 1_514]),
                        ("without ()", "m", [333, 693, 1_413]),
                        (
                            "without ()",
                            "m / on (label_00) group_left () n",
                            [515, 875, 1_595],
                        ),
                    ] {
                        for (text, limit) in [120, 480, 1_200].into_iter().zip(limits) {
                            let asked = |keep: usize| {
                                let query = format!("topk {grouping} ({keep}, {inner})");
                                let case = Case {
                                    series: 10_000,
                                    cache: 100_000,
                                    levels: false,
                                    text,
                                    ..case(
                                        "none has a sample",
                                        Box::leak(query.into_boxed_str()),
                                        vec![
                                            (" AS grid_start", Reply::Empty(rows.clone())),
                                            ("SELECT", Reply::Empty(paired_header())),
                                        ],
                                    )
                                };
                                held(&case, &grid())
                            };
                            let (before, after) = (asked(0), asked(3));
                            let more = (after.peak - before.peak) / 10_000;
                            println!(
                                "T-P6b-7 {grouping} {inner}, {text}: {} → {}, {more} a series; {} → {} statements",
                                before.peak, after.peak, before.statements, after.statements
                            );
                            if more > limit {
                                failures.push(format!("{grouping} {inner}, {text}: {more} bytes a series, want {limit}"));
                            }
                        }
                    }
                    // Not listed: read in, the lookup stands inside the read,
                    // and no series without a sample is answered.
                    let groupings = [
                        ("", [400, 1_150, 2_700]),
                        ("without ()", [480, 1_230, 2_780]),
                    ];
                    for (grouping, text, limit) in
                        groupings.into_iter().flat_map(|(grouping, limits)| {
                            let texts = [120, 480, 1_200].into_iter().zip(limits);
                            texts.map(move |(text, limit)| (grouping, text, limit))
                        })
                    {
                        let asked = |keep: usize| {
                            let query = format!(r#"topk {grouping} ({keep}, m{{job="x"}})"#);
                            let case = Case {
                                series: 10_000,
                                cache: 1,
                                levels: false,
                                ..case(
                                    "none has a sample, looked up",
                                    Box::leak(query.into_boxed_str()),
                                    vec![
                                        (" AS grid_start", Reply::Empty(rows.clone())),
                                        ("FROM metric_samples", Reply::Empty(labelled_header())),
                                        (
                                            "SELECT fingerprint, any(name)",
                                            lookup_rows(0..10_000, text),
                                        ),
                                    ],
                                )
                            };
                            held(&case, &grid())
                        };
                        let (before, after) = (asked(0), asked(3));
                        let more = (after.peak - before.peak) / 10_000;
                        println!(
                            "T-P6b-7 {grouping} looked up, {text}: {} → {}, {more} a series; {} → {} statements",
                            before.peak, after.peak, before.statements, after.statements
                        );
                        if more > limit {
                            failures.push(format!(
                                "{grouping} looked up, {text}: {more} bytes a series, want {limit}"
                            ));
                        }
                    }
                    assert!(failures.is_empty(), "T-P6b-7:\n{}", failures.join("\n"));
                }

                /// **T-P7a-5** (issue #989 step P7a): a function ClickHouse
                /// computes is `rate`'s request but for the stage that works
                /// out a series' steps: as many statements, each naming the
                /// same tables with the same conditions; the charge; the
                /// explain's stages; and the settings, with one more on the
                /// node's statement and on no other. `idelta` stands for
                /// `irate`, which reads raw at any range as it does. Each form
                /// a range node is sent in, as T-P5b-2 has them.
                #[tokio::test]
                async fn t_p7a_5_a_function_of_clickhouse_is_sent_as_a_rate_is() {
                    const ASKED: &str = "allow_experimental_ts_to_grid_aggregate_function=1&";
                    let reads = |text: &str| -> Vec<String> {
                        let read = |line: &&str| {
                            line.contains("FROM metric_") || line.contains("org_id = ")
                        };
                        text.lines()
                            .filter(read)
                            .map(|line| line.trim().to_string())
                            .collect()
                    };
                    let stages = |rest: &str| -> Vec<String> {
                        let names = rest.split("name: \"").skip(1);
                        names
                            .map(|tail| tail.split('"').next().unwrap_or("").to_string())
                            .collect()
                    };
                    let mut failures = Vec::new();
                    let mut asked = 0;
                    for (org, clustered) in ENGINES {
                        // Each function's text is shorter than `rate`'s, so at
                        // its own length theirs is a statement less often
                        // sent as tables.
                        let all = super::cases()
                            .into_iter()
                            .chain(super::s9b3::cases())
                            .chain(super::s9b7::cases())
                            .chain(more());
                        for case in all.filter(|case| {
                            case.cap.is_none()
                                && case.query.contains("rate(")
                                && !case.query.contains("sum(m")
                        }) {
                            let query = case
                                .query
                                .replace("irate(", "idelta(")
                                .replace("rate(", "max_over_time(");
                            let (rates, rate) = whole(&case, case.query, org, clustered).await;
                            let (sent, rest) = whole(&case, &query, org, clustered).await;
                            let told = |sent: &[String]| {
                                let mut told: Vec<(Vec<String>, String)> = sent
                                    .iter()
                                    .map(|one| {
                                        let (text, settings) =
                                            one.rsplit_once('\n').expect("text and settings");
                                        (reads(text), settings.replace(ASKED, ""))
                                    })
                                    .collect();
                                told.sort();
                                told
                            };
                            let charge = |rest: &str| rest.lines().next().map(str::to_string);
                            if (told(&sent), charge(&rest), stages(&rest))
                                != (told(&rates), charge(&rate), stages(&rate))
                            {
                                failures.push(format!(
                                    "{} {org:?} {query}: {:?} {:?} {:?}\n{:?} {:?} {:?}",
                                    case.name,
                                    told(&sent),
                                    charge(&rest),
                                    stages(&rest),
                                    told(&rates),
                                    charge(&rate),
                                    stages(&rate)
                                ));
                            }
                            for one in &sent {
                                let calls = one.contains("ToGrid");
                                asked += usize::from(calls);
                                if calls != one.contains(ASKED) {
                                    failures.push(format!("{} {org:?}: {one}", case.name));
                                }
                            }
                            if rates.iter().any(|one| one.contains(ASKED)) {
                                failures.push(format!("{}: `rate` asks for it", case.name));
                            }
                        }
                    }
                    eprintln!("T-P7a-5 {asked}");
                    assert!(asked > 40, "{asked} statements call one");
                    assert!(failures.is_empty(), "T-P7a-5:\n{}", failures.join("\n"));
                }

                /// **T-P7a-6**: the statements themselves, whole, with their
                /// settings: raw and at a level; alone, by a grouping and
                /// joined; the labels listed and looked up; each parameter; a
                /// rounded range; an instant.
                #[tokio::test]
                async fn t_p7a_6_the_statements() {
                    let at = |name, query, levels, series| Case {
                        levels,
                        series,
                        cap: None,
                        rounds: &[],
                        ..case(name, query, vec![])
                    };
                    let mut got = String::new();
                    for (case, (org, clustered)) in [
                        (
                            at(
                                "raw, listed",
                                "max by (job) (max_over_time(m[5m]))",
                                false,
                                2,
                            ),
                            ENGINES[0],
                        ),
                        (
                            at(
                                "raw, looked up",
                                r#"sum(count_over_time(m{i=~"1.*"}[5m]))"#,
                                false,
                                600,
                            ),
                            ENGINES[1],
                        ),
                        (
                            at(
                                "raw, no name",
                                r#"avg(quantile_over_time(0.9, {i="1"}[5m]))"#,
                                false,
                                2,
                            ),
                            ENGINES[0],
                        ),
                        (
                            at("raw, a join", "sum(delta(m[5m]) / rate(n[5m]))", false, 2),
                            ENGINES[1],
                        ),
                        (
                            at(
                                "raw, a parameter",
                                "min(predict_linear(m[5m], -600))",
                                false,
                                2,
                            ),
                            ENGINES[0],
                        ),
                        (
                            at("raw, the bits compared", "sum(changes(m[5m]))", false, 2),
                            ENGINES[0],
                        ),
                        (
                            at(
                                "raw, a number",
                                "sum((max_over_time(m[5m]) > 0.5) * 8)",
                                false,
                                2,
                            ),
                            ENGINES[0],
                        ),
                        (
                            at(
                                "level, a number",
                                "sum(avg_over_time(m[12m]) / 1024)",
                                true,
                                2,
                            ),
                            ENGINES[0],
                        ),
                        (
                            at("level", "sum by (job) (sum_over_time(m[15m]))", true, 2),
                            ENGINES[1],
                        ),
                        (
                            at(
                                "level, at each reading's time",
                                "count(last_over_time(m[12m]))",
                                true,
                                2,
                            ),
                            ENGINES[0],
                        ),
                        (
                            at(
                                "level, keyed",
                                "max without (i) (min_over_time(m[12m]))",
                                true,
                                600,
                            ),
                            ENGINES[0],
                        ),
                        (
                            at(
                                "level, a join",
                                "sum(avg_over_time(m[12m]) - max_over_time(n[12m]))",
                                true,
                                2,
                            ),
                            ENGINES[0],
                        ),
                    ] {
                        let (sent, _) = whole(&case, case.query, org, clustered).await;
                        let sent = sent.iter().filter(|text| text.contains("ToGrid"));
                        // Its lists are bytes in a part of their own.
                        let texts: Vec<String> = sent
                            .map(|sent| match sent.split_once("name=\"query\"\r\n\r\n") {
                                Some((_, parts)) => {
                                    let (text, _) = parts.split_once("\r\n--").expect("a text");
                                    let (_, settings) = sent.rsplit_once('\n').expect("settings");
                                    format!("{text}\n{settings}")
                                }
                                None => sent.clone(),
                            })
                            .collect();
                        got += &format!(
                            "=== {} | {org:?} | {}\n{}\n",
                            case.name,
                            case.query,
                            texts.join("\n--\n")
                        );
                    }
                    compare(
                        "p7a_statements.txt",
                        &got,
                        include_str!("../../tests/golden/promql_compiler/p7a_statements.txt"),
                    );
                }

                /// One case: what plain sends, whether explained sends the
                /// same, and what explain-only lists.
                async fn one(
                    lists: &mut Lists,
                    case: &Case,
                    org: Option<&'static str>,
                    clustered: bool,
                ) -> String {
                    let (server, cache_server) = (stub(case), StubServer::start(Mode::Code(60)));
                    let tenant = tenant(org);
                    let expr = pulsus_promql::parse(case.query).expect("parses");
                    let grid = grid_past(case.past);
                    let mut out = vec![format!(
                        "=== {} | {org:?} | clustered {clustered} | {}",
                        case.name, case.query
                    )];
                    let engine = engine_as(&server, &cache_server, case, clustered).await;
                    let from = server.recorded().len();
                    let _ = engine.query(&tenant, &expr, &grid).await;
                    let plain = lists.sent(&server, from);
                    out.extend(plain.iter().map(|l| format!("  sent {l}")));
                    let from = server.recorded().len();
                    let _ = engine.query_explained(&tenant, &expr, &grid).await;
                    let same = lists.sent(&server, from) == plain;
                    out.push(format!("  explained sends the same: {same}"));
                    let engine = engine_as(&server, &cache_server, case, clustered)
                        .await
                        .explain_only();
                    let from = server.arrived();
                    match engine
                        .query_explain_only(&tenant, &expr, &grid, None, false)
                        .await
                    {
                        Ok(got) => out.extend(got.statements.iter().map(|statement| {
                            let params: Vec<_> = statement.params.to_vec();
                            format!("  listed {}", lists.line(&statement.sql, &params))
                        })),
                        Err(err) => out.push(format!("  explain-only {err:?}")),
                    }
                    assert_eq!(
                        server.arrived(),
                        from,
                        "{}: explain-only sends nothing",
                        case.name
                    );
                    out.join("\n") + "\n"
                }

                /// The reads outside a compiled query: discovery with and
                /// without a selector, by name and by a regular expression,
                /// its names listed by the label cache, asked and refused, and
                /// asked and answered, alone and beside a selector that names
                /// its metric; metadata; and the exemplar statements, their
                /// rows read, and thinned when a node refuses to read them.
                async fn text_reads(
                    lists: &mut Lists,
                    org: Option<&'static str>,
                    clustered: bool,
                ) -> String {
                    let tenant = tenant(org);
                    let window = DataWindow {
                        start_ms: NOW_MS - HOUR,
                        end_ms: NOW_MS,
                    };
                    let count = |stored: u64| {
                        let mut rows = stored.to_le_bytes().to_vec();
                        rows.extend_from_slice(&(NOW_MS - 1_000).to_le_bytes());
                        rows.extend_from_slice(&(NOW_MS - 500).to_le_bytes());
                        Reply::Rows(
                            vec![("n", "UInt64"), ("lo", "Int64"), ("hi", "Int64")],
                            rows,
                        )
                    };
                    let row = || {
                        let mut row = 9_000_001u128.to_le_bytes().to_vec();
                        row.extend_from_slice(&(NOW_MS - 1_000).to_le_bytes());
                        row.extend_from_slice(&1.0f64.to_le_bytes());
                        row.extend_from_slice(&[1u8; 16]);
                        row.extend_from_slice(&[2u8; 8]);
                        leb(&mut row, 2);
                        row.extend_from_slice(b"{}");
                        Reply::Rows(
                            vec![
                                ("fingerprint", "UInt128"),
                                ("unix_milli", "Int64"),
                                ("value", "Float64"),
                                ("trace_id", "FixedString(16)"),
                                ("span_id", "FixedString(8)"),
                                ("labels", "String"),
                            ],
                            row,
                        )
                    };
                    let names = || {
                        let mut row = Vec::new();
                        leb(&mut row, 1);
                        row.extend_from_slice(b"m");
                        Reply::Rows(vec![("metric_name", "String")], row)
                    };
                    let mut out = String::new();
                    let refused = || vec![Reply::Code(60)];
                    for (name, query, replies) in [
                        ("label_names", "", refused()),
                        ("label_values job", "", refused()),
                        ("label_values __name__", "", refused()),
                        ("label_values __name__", r#"m{job="x"}"#, refused()),
                        ("label_names", r#"m{job="x"}"#, refused()),
                        ("series", r#"m{job="x"}"#, refused()),
                        ("series", r#"{__name__=~"m|n"}"#, refused()),
                        ("series", r#"{__name__=~"what?|n"}"#, refused()),
                        ("series, names asked", r#"{__name__=~"m|n"}"#, refused()),
                        (
                            "series, names answered",
                            r#"{__name__=~"m|n"}"#,
                            vec![names(), Reply::Code(60)],
                        ),
                        (
                            "series, one named and names answered",
                            r#"m{job="x"} or {__name__=~"m|n"}"#,
                            vec![names(), Reply::Code(60)],
                        ),
                        ("metadata", "", refused()),
                        ("exemplars", "m", vec![count(2), row(), Reply::Code(60)]),
                        (
                            "exemplars",
                            "m",
                            vec![count(2), Reply::Code(158), row(), Reply::Code(60)],
                        ),
                    ] {
                        let of = if query.is_empty() {
                            Vec::new()
                        } else {
                            super::super::super::super::filters(query)
                        };
                        // Past the label cache's cap, the names are asked of
                        // the database.
                        let case = Case {
                            cache: if name.starts_with("series, ") {
                                1
                            } else {
                                1_000
                            },
                            ..case("", "", vec![])
                        };
                        let server = StubServer::start(Mode::Script(replies));
                        let cache_server = StubServer::start(Mode::Code(60));
                        out.push_str(&format!(
                            "=== {name} | {org:?} | clustered {clustered} | {query}\n"
                        ));
                        let engine = engine_as(&server, &cache_server, &case, clustered).await;
                        let from = server.recorded().len();
                        let run = async |engine: &MetricsEngine| match name {
                            "label_names" => {
                                engine.label_names(&tenant, &of, window).await.map(|_| ())
                            }
                            "label_values job" => engine
                                .label_values(&tenant, "job", &of, window)
                                .await
                                .map(|_| ()),
                            "label_values __name__" => engine
                                .label_values(&tenant, "__name__", &of, window)
                                .await
                                .map(|_| ()),
                            name if name.starts_with("series") => {
                                engine.series(&tenant, &of, window).await.map(|_| ())
                            }
                            "metadata" => {
                                engine.metadata(&tenant, None, None, None).await.map(|_| ())
                            }
                            _ => engine.exemplars(&tenant, &of, window).await.map(|_| ()),
                        };
                        let _ = run(&engine).await;
                        for line in lists.sent(&server, from) {
                            out.push_str(&format!("  sent {line}\n"));
                        }
                        let only = engine_as(&server, &cache_server, &case, clustered)
                            .await
                            .explain_only();
                        let from = server.arrived();
                        let _ = run(&only).await;
                        assert_eq!(server.arrived(), from, "{name}: explain-only sends nothing");
                        for listed in only.take_explain_only().statements {
                            let line = lists.line(&listed.sql, &listed.params);
                            out.push_str(&format!("  listed {line}\n"));
                        }
                    }
                    out
                }

                /// **T9c-1**: every parameter sent with every statement, as
                /// step 9b-7 sends them: each earlier
                /// step's cases, [`more`], [`at_own_length`] and [`text_reads`],
                /// plain, explained and explain-only, by each of [`ENGINES`].
                #[tokio::test(flavor = "multi_thread")]
                async fn t9c_1_each_statement_is_sent_its_settings() {
                    let mut lists = Lists::default();
                    let mut got = String::new();
                    let all = super::cases()
                        .into_iter()
                        .chain(super::s9b3::cases())
                        .chain(super::s9b7::cases())
                        .chain(more());
                    for case in all {
                        for (org, clustered) in ENGINES {
                            got.push_str(&one(&mut lists, &case, org, clustered).await);
                        }
                    }
                    for (org, clustered) in ENGINES {
                        for case in at_own_length(org, clustered).await {
                            got.push_str(&one(&mut lists, &case, org, clustered).await);
                        }
                    }
                    for (org, clustered) in ENGINES {
                        got.push_str(&text_reads(&mut lists, org, clustered).await);
                    }
                    for (number, list) in lists.0.iter().enumerate() {
                        got.push_str(&format!("S{number} {list}\n"));
                    }
                    compare(
                        "p9c_settings.txt",
                        &got,
                        include_str!("../../tests/golden/promql_compiler/p9c_settings.txt"),
                    );
                }

                /// **T9c-2**: each read that builds its own settings, over
                /// `series` series, holds no more than step 9b-7's, to the byte
                /// ([`held`]). Issue #990: its grouping, 440 bytes for two
                /// statements. Issue #1120: a fetch's 8 cursors ([`Phased`]) for the
                /// same two.
                #[test]
                fn t9c_2_no_read_holds_more() {
                    let empty = || vec![("SELECT", Reply::Empty(paired_header()))];
                    let hists = || {
                        vec![
                            ("FROM metric_hist_samples", Reply::Empty(hist_header())),
                            (
                                "SELECT fingerprint, unix_milli, value",
                                multi_rows(0..2, ROUTED_END),
                            ),
                        ]
                    };
                    let mut failures = Vec::new();
                    for (name, series, cap, routes, statements, peak) in [
                        ("a listed read", 200, None, empty(), 1, 71353),
                        (
                            "a listed read in parts",
                            6_000,
                            Some(100_000),
                            empty(),
                            12,
                            1948854,
                        ),
                        (
                            "a listed read in parts",
                            20_000,
                            Some(330_000),
                            empty(),
                            40,
                            6785078,
                        ),
                        ("two listed reads merged", 200, None, empty(), 1, 125539),
                        ("a fan-out", 200, None, empty(), 1, 123760),
                        ("a fan-out in two", 200, Some(1_500), hists(), 2, 115987),
                        ("a name-less read", 200, None, empty(), 1, 31229),
                    ] {
                        let case = more().into_iter().find(|c| c.name == name);
                        let case = Case {
                            series,
                            // The label cache lists every series.
                            cache: 100_000,
                            cap,
                            routes,
                            ..case.expect("a case")
                        };
                        let got = held(&case, &grid());
                        println!("T9c-2 {name} {series}: {} {}", got.statements, got.peak);
                        if got.statements != statements || got.peak > peak {
                            failures.push(format!(
                                "{name} {series}: {} statements, {} bytes, want {statements}, {peak}",
                                got.statements, got.peak
                            ));
                        }
                    }
                    assert!(failures.is_empty(), "T9c-2:\n{}", failures.join("\n"));
                }
            }

            /// Issue #989 step 10: the explain is written from what was
            /// decided.
            mod s10 {
                use super::s9b7::GRID;
                use super::s9c::{ENGINES, at_own_length, engine_as, more};
                use super::*;

                /// `h`'s own routed read: its series is the first counted.
                const H_READ: &str = "((fingerprint IN ('9060401')";

                /// Explain entries no case of the earlier steps reaches: a
                /// name its own matchers exclude; `info()`, listed, looked up
                /// and with no series; each kind of node the planner declines;
                /// a lookup with no rows, and one refused; a range rounded to
                /// the level's; a request refused before it reads.
                fn cases() -> Vec<Case> {
                    let plain = |name, query, cache, routes| Case {
                        levels: false,
                        cache,
                        rounds: &[],
                        ..case(name, query, routes)
                    };
                    let lookup = "SELECT fingerprint, any(name)";
                    let none = || Reply::Empty(labelled_header());
                    // The count of the series an `info()` read names: arm 4.
                    let one_id = || {
                        let mut out = vec![4u8];
                        out.extend_from_slice(&0u128.to_le_bytes());
                        out.extend_from_slice(&1i64.to_le_bytes());
                        out.extend_from_slice(&0f64.to_le_bytes());
                        leb(&mut out, 0);
                        Reply::Rows(labelled_header(), out)
                    };
                    vec![
                        plain(
                            "an excluded name",
                            r#"{__name__="m",__name__=~"n"}"#,
                            1_000,
                            vec![],
                        ),
                        plain(
                            "info over a list",
                            r#"info(m, {__name__="n"})"#,
                            1_000,
                            vec![("SELECT", Reply::Empty(paired_header()))],
                        ),
                        plain(
                            "info over a lookup",
                            r#"info(m, {__name__="n"})"#,
                            1,
                            vec![(PAIRED, one_id()), (lookup, lookup_rows(0..2, 0))],
                        ),
                        plain(
                            "nodes the planner declines",
                            "quantile by (job) (2, m) or max by (job) ({__name__=\"m\",__name__!=\"n\"}) or topk(0, m) \
                             or sum by (__name__) (rate(m[5m]))",
                            1_000,
                            vec![("WITH CAST([", Reply::Empty(paired_header()))],
                        ),
                        plain(
                            "a lookup with no series",
                            r#"m{job="x"}"#,
                            1,
                            vec![(PAIRED, none()), (lookup, lookup_rows(0..0, 0))],
                        ),
                        plain(
                            "a lookup refused",
                            r#"m{job="x"}"#,
                            1,
                            vec![(PAIRED, none()), (lookup, Reply::Code(47))],
                        ),
                        plain(
                            "a lookup past its cap, answered",
                            r#"m{job="x"}"#,
                            1,
                            vec![(PAIRED, none()), (lookup, lookup_rows(0..257, 0))],
                        ),
                        // More resident series than a lookup may return.
                        Case {
                            series: 300,
                            ..plain(
                                "too many held to look up",
                                r#"m{job="x"}"#,
                                1,
                                vec![(PAIRED, none())],
                            )
                        },
                        // The node is written nested, and its read in parts.
                        Case {
                            series: 600,
                            cap: Some(11_000),
                            ..plain(
                                "a range declined, its read in parts",
                                "sum(rate(m[5m]))",
                                1_000,
                                vec![
                                    (" AS grid_start", node_histograms(1.)),
                                    (PAIRED, Reply::Empty(paired_header())),
                                ],
                            )
                        },
                        plain(
                            "a pushed raw range, not looked up",
                            r#"sum(rate(m{job="x"}[5m]))"#,
                            1,
                            vec![(" AS grid_start", kept_row())],
                        ),
                        plain("no metric of that name", "absent_metric", 1_000, vec![]),
                        plain("no metric matches", r#"{__name__=~"zz.*"}"#, 1_000, vec![]),
                        plain(
                            "a name-less range",
                            r#"sum(rate({job="x"}[5m]))"#,
                            1_000,
                            vec![(" AS grid_start", kept_by_name_less())],
                        ),
                        plain(
                            "a pattern that does not compile",
                            r#"{__name__="m",__name__=~"[a--b]"}"#,
                            1_000,
                            vec![],
                        ),
                        case(
                            "a rounded range read at a level",
                            "max_over_time(m[10m])",
                            vec![(ROUTED, level_rows(0..2))],
                        ),
                        case(
                            "a routed read that counts histograms",
                            "max_over_time(h[12m])",
                            vec![(ROUTED, rr_hist_reply(1))],
                        ),
                        Case {
                            rounds: &[2],
                            ..case(
                                "a routed read, read again raw",
                                "max_over_time(m[12m]) or max_over_time(h[12m])",
                                vec![
                                    (H_READ, rr_hist_reply(1)),
                                    (ROUTED, level_rows(0..2)),
                                    ("SELECT arm", Reply::Empty(routed_header())),
                                ],
                            )
                        },
                    ]
                }

                /// A case of step 9c, which looks at what is sent alone, with
                /// its statements answered, so that it has an explain.
                fn answered(case: Case) -> Case {
                    let read = ("SELECT", Reply::Empty(paired_header()));
                    let routes = match case.name {
                        "a lookup past its cap" => case.routes,
                        "a fan-out in two" => vec![
                            ("FROM metric_hist_samples", Reply::Empty(hist_header())),
                            (
                                "SELECT fingerprint, unix_milli, value",
                                multi_rows(0..2, ROUTED_END),
                            ),
                        ],
                        "an instant over 600" => vec![(GRID, raw_run())],
                        _ => vec![(GRID, kept_row()), (ROUTED, level_rows(0..2)), read],
                    };
                    Case { routes, ..case }
                }

                /// How the explain and what was sent differ: each statement
                /// sent with no stage of its own, and each stage whose
                /// statement was not sent. A stage answers for one statement,
                /// and for as many more as its note counts, alike but for the
                /// series they name.
                fn apart(explain: &crate::logql::PlanExplain, sent: &[String]) -> Vec<String> {
                    let is_sql = |text: &str| {
                        ["SELECT", "WITH", "("]
                            .iter()
                            .any(|start| text.starts_with(start))
                    };
                    // A statement sent beside tables stands inside its body.
                    let same = |sent: &str, stage: &str| {
                        sent == stage || (sent.contains('\u{fffd}') && sent.contains(stage))
                    };
                    let mut stages: Vec<_> =
                        explain.stages.iter().filter(|s| is_sql(&s.sql)).collect();
                    let series = regex::Regex::new(r"'\d+'(?:, '\d+')*").expect("a pattern");
                    let unnamed = |text: &str| series.replace_all(text, "#").into_owned();
                    let mut out = Vec::new();
                    // The further statements each found stage's note counts.
                    let mut more: Vec<(String, usize)> = Vec::new();
                    let mut left = Vec::new();
                    for text in sent {
                        match stages.iter().position(|stage| same(text, &stage.sql)) {
                            Some(at) => {
                                let stage = stages.remove(at);
                                let counted = stage.note.as_deref().and_then(|note| {
                                    note.strip_prefix("(+")?.split(' ').next()?.parse().ok()
                                });
                                more.extend(counted.map(|count| (unnamed(&stage.sql), count)));
                            }
                            None => left.push(text),
                        }
                    }
                    for text in left {
                        let alike = unnamed(text);
                        match more
                            .iter_mut()
                            .find(|(stage, count)| *count > 0 && *stage == alike)
                        {
                            Some((_, count)) => *count -= 1,
                            None => out.push(format!(
                                "  sent, no stage {} {:?}",
                                digest(text),
                                text.chars().take(28).collect::<String>()
                            )),
                        }
                    }
                    for (stage, count) in more.iter().filter(|(_, count)| *count > 0) {
                        out.push(format!("  counted, not sent {count} {}", digest(stage)));
                    }
                    // A lookup said to be inside a statement below is in one.
                    for (at, stage) in explain.stages.iter().enumerate() {
                        let below = &explain.stages[at + 1..];
                        if stage.sql == "label lookup: made inside a statement below"
                            && !below
                                .iter()
                                .any(|next| next.sql.contains("FROM metric_series"))
                        {
                            out.push("  a lookup in no statement, not sent below".to_string());
                        }
                    }
                    out.sort();
                    out.extend(stages.iter().map(|stage| {
                        format!("  stage {}, not sent {}", stage.name, digest(&stage.sql))
                    }));
                    out
                }

                /// One case: its explain whole, explained and explain-only,
                /// or the error; and how the explained one differs from what
                /// it sent.
                async fn one(case: &Case, org: Option<&'static str>, clustered: bool) -> String {
                    let (storage, labels) = (stub(case), StubServer::start(Mode::Code(60)));
                    let org_tenant = tenant(org);
                    let expr = pulsus_promql::parse(case.query).expect("parses");
                    let range = grid_past(case.past);
                    let mut out = vec![format!("=== {} | {org:?} | {}", case.name, case.query)];
                    let engine = engine_as(&storage, &labels, case, clustered).await;
                    let from = storage.recorded().len();
                    match engine.query_explained(&org_tenant, &expr, &range).await {
                        Ok((_, _, explain)) => {
                            let sent: Vec<String> = storage.recorded()[from..]
                                .iter()
                                .map(|r| r.text())
                                .collect();
                            out.push("explained".to_string());
                            out.extend(explained(&explain));
                            out.extend(apart(&explain, &sent));
                        }
                        Err(err) => out.push(format!("explained {err:?}")),
                    }
                    let engine = engine_as(&storage, &labels, case, clustered)
                        .await
                        .explain_only();
                    let from = storage.arrived();
                    match engine
                        .query_explain_only(&org_tenant, &expr, &range, None, false)
                        .await
                    {
                        Ok(got) => {
                            let listed: Vec<String> =
                                got.statements.iter().map(|w| w.sql.clone()).collect();
                            out.push(format!("explain-only, {} listed", listed.len()));
                            out.extend(explained(&got.explain));
                            out.extend(apart(&got.explain, &listed));
                        }
                        Err(err) => out.push(format!("explain-only {err:?}")),
                    }
                    assert_eq!(
                        storage.arrived(),
                        from,
                        "{}: explain-only sends nothing",
                        case.name
                    );
                    out.join("\n") + "\n"
                }

                /// **T10-1**: the explain of every case of the earlier steps
                /// and of [`cases`], whole and in order, explained and
                /// explain-only, by each of [`ENGINES`].
                /// **T10b-1**: in each its stages and the statements sent are
                /// the same set, and a lookup said to be inside a statement
                /// below is in one ([`apart`]).
                #[tokio::test(flavor = "multi_thread")]
                async fn t10_1_the_explain_is_what_the_base_writes() {
                    let mut got = String::new();
                    let all: Vec<Case> = super::cases()
                        .into_iter()
                        .chain(super::s9b3::cases())
                        .chain(super::s9b4::cases())
                        .chain(super::s9b7::cases())
                        .chain(more().into_iter().map(answered))
                        .chain(cases())
                        .collect();
                    for (org, clustered) in ENGINES {
                        let own = at_own_length(org, clustered).await;
                        for case in all
                            .iter()
                            .chain(&own.into_iter().map(answered).collect::<Vec<_>>())
                        {
                            got.push_str(&one(case, org, clustered).await);
                        }
                    }
                    let mut case = "";
                    let mut apart = Vec::new();
                    for line in got.lines() {
                        if line.starts_with("=== ") {
                            case = line;
                        }
                        if ["  sent, no stage", "  counted, not sent"]
                            .iter()
                            .any(|start| line.starts_with(start))
                            || line.contains(", not sent ")
                        {
                            apart.push(format!("{case}:{line}"));
                        }
                    }
                    assert!(apart.is_empty(), "T10b-1:\n{}", apart.join("\n"));
                    compare(
                        "p10_explain.txt",
                        &got,
                        include_str!("../../tests/golden/promql_compiler/p10_explain.txt"),
                    );
                }

                /// Issue #990: what a request holds with no sample read, by
                /// how many selectors one statement reads, and by how many
                /// statements read a level. `today` is the figure before
                /// samples were held once. Issue #1120: 8 cursors of 64 bytes more
                /// for each selector's fetch ([`Phased`]).
                #[test]
                fn a_read_costs_little_for_each_selector_and_statement() {
                    let listed = |k: usize| format!("m offset {}m", k + 1);
                    let level =
                        |k: usize| format!("max_over_time(m[12m] offset {}m)", 12 * (k + 1));
                    let of = |count: usize, member: &dyn Fn(usize) -> String| -> &'static str {
                        let members: Vec<String> = (0..count).map(member).collect();
                        Box::leak(members.join(" + ").into_boxed_str())
                    };
                    let empty = || vec![("SELECT", Reply::Empty(paired_header()))];
                    let level_reply = || vec![(ROUTED, level_rows(0..20))];
                    let mut failures = Vec::new();
                    for (query, levels, routes, selectors, statements, today) in [
                        (of(1, &listed), false, empty(), 1, 1, 31_343),
                        (of(2, &listed), false, empty(), 2, 1, 32_933),
                        (of(8, &listed), false, empty(), 8, 1, 105_000),
                        (of(64, &listed), false, empty(), 64, 1, 855_424),
                        (of(1, &level), true, level_reply(), 1, 1, 50_002),
                        (of(8, &level), true, level_reply(), 8, 8, 212_551),
                        (of(64, &level), true, level_reply(), 64, 64, 2_388_050),
                    ] {
                        let request = Case {
                            series: 20,
                            cache: 100_000,
                            levels,
                            ..case("selectors", query, routes)
                        };
                        let got = held(&request, &grid());
                        let most = today + 1_400 * statements + (550 + 8 * 64) * selectors;
                        println!(
                            "{selectors} selectors, {statements} statements: {}",
                            got.peak
                        );
                        if got.statements as i64 != statements || got.peak > most {
                            failures.push(format!(
                                "{selectors} selectors: {} statements, {} bytes, want \
                                 {statements}, at most {most}",
                                got.statements, got.peak
                            ));
                        }
                    }
                    assert!(failures.is_empty(), "{}", failures.join("\n"));
                }

                /// **T10-2**: requests over many series and many reads hold
                /// no more than recorded here, plain and explained, to the byte
                /// ([`held_as`]). Issue #990: a read's grouping, at most 1,385
                /// bytes a statement; a level's rows and those read again raw
                /// are held as samples, not rows. Issue #1120, in cursors
                /// ([`Phased`]): 8 a selector's fetch, 2 more for a listed read;
                /// 18 for a declined node beside two fetches; 2 for a read made
                /// again. Forty routed: 40 fetches, of 41 one done; and with one
                /// more selector, 41.
                /// Issue #873: one allocation more a node, 128 bytes more at
                /// its peak and up to 224 held while others follow: what a
                /// comparison tells of each argument.
                #[test]
                fn t10_2_no_request_holds_more() {
                    let empty = || vec![("SELECT", Reply::Empty(paired_header()))];
                    let counted = || {
                        let read = ("SELECT toUInt8(3) AS arm", Reply::Empty(paired_header()));
                        vec![read, (GRID, node_histograms(1.))]
                    };
                    let hists = || {
                        vec![
                            ("FROM metric_hist_samples", Reply::Empty(hist_header())),
                            (
                                "SELECT fingerprint, unix_milli, value",
                                multi_rows(0..2, ROUTED_END),
                            ),
                        ]
                    };
                    let level = |series: usize| vec![(ROUTED, level_rows(0..series))];
                    let raw = || {
                        vec![
                            (H_READ, rr_hist_reply(1)),
                            (ROUTED, level_rows(0..20)),
                            ("SELECT arm", Reply::Empty(routed_header())),
                        ]
                    };
                    // The read made again answers with more than the first read
                    // did, so the most is held while its text would be.
                    let raw_answered = || {
                        let mut rows = Vec::new();
                        for series in 0..200 {
                            for step in 1..=50 {
                                rows.push(3u8);
                                rows.extend_from_slice(&(FP + 60_000 + series).to_le_bytes());
                                let at = ROUTED_END - 60_000 * step;
                                rows.extend_from_slice(&at.to_le_bytes());
                                rows.extend_from_slice(&0i64.to_le_bytes());
                                for value in [1f64, 0., 0., 0.] {
                                    rows.extend_from_slice(&value.to_le_bytes());
                                }
                                rows.extend_from_slice(&0u32.to_le_bytes());
                                rows.extend_from_slice(&0f64.to_le_bytes());
                                rows.push(0);
                                leb(&mut rows, 0);
                                string(&mut rows, "");
                                rows.extend_from_slice(&0u32.to_le_bytes());
                            }
                        }
                        vec![
                            (H_READ, rr_hist_reply(1)),
                            (ROUTED, level_rows(0..2)),
                            ("SELECT arm", Reply::Rows(routed_header(), rows)),
                        ]
                    };
                    let forty = |query: &str| -> &'static str {
                        let all: Vec<String> =
                            (0..40).map(|k| format!("{query} * {}", k + 1)).collect();
                        Box::leak(all.join(" or ").into_boxed_str())
                    };
                    let routed = forty("max_over_time(m[12m])");
                    let again: &'static str =
                        Box::leak(format!("{routed} or max_over_time(h[12m])").into_boxed_str());
                    let one = "max_over_time(m[12m])";
                    let fan = r#"{__name__=~"m|n"}"#;
                    let index = r#"{i="1"}"#;
                    let mut failures = Vec::new();
                    for (name, query, levels, series, cap, routes, statements, peaks) in [
                        (
                            "listed",
                            "m",
                            false,
                            200,
                            None,
                            empty(),
                            1,
                            [70_279, 77_138],
                        ),
                        (
                            "in parts",
                            "m",
                            false,
                            6_000,
                            Some(100_000),
                            empty(),
                            12,
                            [1_948_854, 1_949_184],
                        ),
                        (
                            "in parts",
                            "m",
                            false,
                            20_000,
                            Some(330_000),
                            empty(),
                            40,
                            [6_785_078, 6_785_408],
                        ),
                        (
                            "merged",
                            "m + n",
                            false,
                            200,
                            None,
                            empty(),
                            1,
                            [123_769, 142_657],
                        ),
                        (
                            "a pair declined",
                            "sum(rate(m[5m]) / on(job) rate(n[5m]))",
                            false,
                            200,
                            Some(12_000),
                            counted(),
                            3,
                            [129_457, 140_695],
                        ),
                        (
                            "a pair declined",
                            "sum(rate(m[5m]) / on(job) rate(n[5m]))",
                            false,
                            600,
                            Some(12_000),
                            counted(),
                            4,
                            [279_552, 287_430],
                        ),
                        (
                            "fan-out",
                            fan,
                            false,
                            200,
                            None,
                            empty(),
                            1,
                            [122_414, 133_785],
                        ),
                        (
                            "fan-out",
                            fan,
                            false,
                            6_000,
                            None,
                            empty(),
                            1,
                            [1_851_227, 1_851_669],
                        ),
                        (
                            "fan-out in two",
                            fan,
                            false,
                            200,
                            Some(1_500),
                            hists(),
                            2,
                            [115_987, 126_861],
                        ),
                        (
                            "name-less",
                            index,
                            false,
                            200,
                            None,
                            empty(),
                            1,
                            [29_817, 34_341],
                        ),
                        (
                            "routed",
                            one,
                            true,
                            20,
                            None,
                            level(20),
                            1,
                            [45_504, 50_163],
                        ),
                        (
                            "routed",
                            one,
                            true,
                            200,
                            None,
                            level(200),
                            1,
                            [252_829, 265_408],
                        ),
                        (
                            "routed",
                            one,
                            true,
                            6_000,
                            None,
                            level(2),
                            1,
                            [1_866_985, 2_134_764],
                        ),
                        (
                            "forty routed",
                            routed,
                            true,
                            20,
                            None,
                            level(20),
                            40,
                            [1_276_210, 1_921_064],
                        ),
                        (
                            "one routed again raw",
                            "max_over_time(m[12m]) or max_over_time(h[12m])",
                            true,
                            200,
                            None,
                            raw(),
                            3,
                            [101_431, 119_750],
                        ),
                        (
                            "one read again raw, answered",
                            "max_over_time(m[12m]) or max_over_time(h[12m])",
                            true,
                            200,
                            None,
                            raw_answered(),
                            3,
                            [1_304_569, 1_328_791],
                        ),
                        (
                            "forty routed again raw",
                            again,
                            true,
                            20,
                            None,
                            raw(),
                            81,
                            [1_306_338, 1_970_257],
                        ),
                    ] {
                        let request = Case {
                            series,
                            cache: 100_000,
                            cap,
                            levels,
                            ..case(name, query, routes)
                        };
                        for (explained, peak) in [false, true].into_iter().zip(peaks) {
                            let got = held_as(&request, &grid(), explained);
                            println!(
                                "T10-2 {name} {series} {explained}: {} {}",
                                got.statements, got.peak
                            );
                            if got.statements != statements || got.peak > peak {
                                failures.push(format!(
                                    "{name} {series}, explained {explained}: {} statements, {} \
                                     bytes, want {statements}, {peak}",
                                    got.statements, got.peak
                                ));
                            }
                        }
                    }
                    assert!(failures.is_empty(), "T10-2:\n{}", failures.join("\n"));
                }
            }
        }
    }
}

// -- issue #983 part 1: a level statement names its series once ------------

mod series_ids {
    use std::sync::Arc;

    use pulsus_model::{Fingerprint, LabelSet, Tenant};

    use super::super::compiled::WholeRequest;
    use super::super::exec::{MetricQueryParams, MetricsEngine};
    use super::super::labels::LabelCache;
    use super::super::pass_failure_tests::{cache_config, stub_client};
    use super::super::promql_label_index::LabelIndex;
    use super::super::read_cache_stub_tests::metrics_config;
    use super::super::rollup::{Level, LevelSlot, Levels, slot_probe};
    use super::super::stub_server::{Mode, StubServer};
    use super::NOW_MS;

    const HOUR: i64 = 3_600_000;
    /// The first series' ID; series `i` is `FP + i`.
    const FP: u128 = 7_000_000;

    /// A label cache over `cache_server` holding `series` series `m{i="1".."n"}` for the
    /// empty tenant, covering `NOW_MS − 24 h` to `NOW_MS`, as `split_lookup::cache`.
    async fn cache(cache_server: &StubServer, series: usize) -> Arc<LabelCache> {
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let cache = Arc::new(LabelCache::new(
            stub_client(&[cache_server]).await,
            cache_config(),
        ));
        let mut index = LabelIndex::default();
        for i in 1..=series {
            index.apply(
                Fingerprint::from_raw(FP + i as u128),
                "m",
                NOW_MS - HOUR,
                0,
                || LabelSet::from_normalized([("i".to_string(), i.to_string())]).0,
            );
        }
        index.sweep_time_ms = NOW_MS;
        index.covered_from_ms = NOW_MS - 24 * HOUR;
        index.generation = 1;
        *cache.tenant_cache(&tenant).write_index() = index;
        cache
    }

    /// An explain-only engine over the cache, with one 720 s level.
    async fn engine(server: &StubServer, cache: Arc<LabelCache>) -> MetricsEngine {
        engine_at(server, cache, 0).await.0
    }

    /// An explain-only engine over the cache, with one 720 s level that a
    /// span of `from_ms` or more reads, and its level slot.
    async fn engine_at(
        server: &StubServer,
        cache: Arc<LabelCache>,
        from_ms: u64,
    ) -> (MetricsEngine, Arc<LevelSlot>) {
        let slot = Arc::new(LevelSlot::new());
        slot.set(Levels {
            levels: vec![Level {
                res_ms: 720_000,
                table: "metric_samples_720s".to_string(),
                from_ms,
            }],
            shards: 1,
            counter_buckets: 0,
        });
        let metrics_engine =
            MetricsEngine::new(stub_client(&[server]).await, cache, metrics_config())
                .with_rollup_levels(Arc::clone(&slot))
                .explain_only();
        (metrics_engine, slot)
    }

    /// The statements `query` over `[NOW_MS − 20 h, NOW_MS]` at 1440 s would send first.
    async fn listed(engine: &MetricsEngine, query: &str) -> Vec<String> {
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let params = MetricQueryParams {
            start_ms: NOW_MS - 20 * HOUR,
            end_ms: NOW_MS,
            step_ms: 1_440_000,
            peer_view: None,
        };
        let expr = pulsus_promql::parse(query).expect("parses");
        engine
            .query_explain_only(&tenant, &expr, &params, None, false)
            .await
            .unwrap_or_else(|err| panic!("{query}: {err:?}"))
            .statements
            .into_iter()
            .map(|s| s.sql)
            .collect()
    }

    /// **E1**: the listed route at 1, 256 and 257 series: one level statement,
    /// the same whatever their number, which makes one array of the IDs, for
    /// the numbers, reads each set from the table and holds no ID (step P8a).
    #[tokio::test]
    async fn e1_a_level_statement_names_its_ids_once() {
        let mut texts = Vec::new();
        for series in [1usize, 256, 257] {
            let server = StubServer::start(Mode::Code(60));
            let cache_server = StubServer::start(Mode::Code(60));
            let engine = engine(&server, cache(&cache_server, series).await).await;
            let mut sent = listed(&engine, "sum(rate(m[24m]))").await;
            assert_eq!(sent.len(), 1, "{series}: {sent:#?}");
            let sql = sent.remove(0);
            assert!(
                !sql.contains("metric_series"),
                "{series}: the listed route: {sql}"
            );
            assert_eq!(sql.matches("AS series_ids").count(), 1, "{sql}");
            assert_eq!(sql.matches("FROM ids_lhs)").count(), 3, "{sql}");
            let read = sql.matches("IN (SELECT fp FROM ids_lhs)").count();
            assert_eq!(read, 2, "{sql}");
            assert!(!sql.contains("arrayJoin(series_ids)"), "{sql}");
            assert!(!sql.contains(&(FP + 1).to_string()), "{series}: {sql}");
            texts.push(sql);
        }
        assert!(texts.windows(2).all(|two| two[0] == two[1]), "{texts:#?}");
    }

    // -- issue #989 step 2.1: routes decided once -------------------------

    /// On the 720 s grid: `NOW_MS` is not.
    const ON_LEVEL_GRID: i64 = 1_764_999_360_000;

    /// The statements `query` over `params` would send first.
    async fn listed_at(
        engine: &MetricsEngine,
        query: &str,
        params: &MetricQueryParams,
    ) -> Vec<String> {
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let expr = pulsus_promql::parse(query).expect("parses");
        engine
            .query_explain_only(&tenant, &expr, params, None, false)
            .await
            .unwrap_or_else(|err| panic!("{query}: {err:?}"))
            .statements
            .into_iter()
            .map(|s| s.sql)
            .collect()
    }

    /// **U2-5**: an instant query read at a level starts its level window
    /// the level's build age earlier (`2 × 720 s + 150 s`); its raw arms
    /// read the routing-off window.
    #[tokio::test]
    async fn u2_5_an_instant_level_read_leads_by_the_build_age() {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = engine(&server, cache(&cache_server, 3).await).await;
        let params = MetricQueryParams {
            start_ms: ON_LEVEL_GRID,
            end_ms: ON_LEVEL_GRID,
            step_ms: 0,
            peer_view: None,
        };
        let sent = listed_at(&engine, "rate(m[3h])", &params).await;
        assert_eq!(sent.len(), 1, "{sent:#?}");
        let sql = &sent[0];
        assert!(
            sql.contains("t_end > 1764986670000"),
            "the level arm: {sql}"
        );
        assert!(!sql.contains("t_end > 1764988260000"), "no lead: {sql}");
        assert!(
            sql.contains("unix_milli > 1764988260000"),
            "the raw arms: {sql}"
        );
    }

    /// U2-7: the base's first-dispatch statements (d4a72439).
    const U2_7_A: &[&str] = &[
        "(SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h\nFROM metric_samples\nWHERE org_id = '' AND unix_milli > 1764983940000 AND unix_milli <= 1764999360000\n  AND fingerprint IN ('7000001', '7000002', '7000003')\nORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value))\nUNION ALL\n(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')]\nFROM metric_hist_samples AS hs\nWHERE hs.org_id = '' AND hs.unix_milli > 1764983940000 AND hs.unix_milli <= 1764999360000\n  AND hs.fingerprint IN ('7000001', '7000002', '7000003')\nORDER BY hs.fingerprint, hs.unix_milli)",
        "WITH ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = '' AND ((fingerprint IN ('7000001', '7000002', '7000003') AND unix_milli > 1764983940000 AND unix_milli <= 1764999360000))), 0) AS hist_n\nSELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags,\n         CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(1) AS shard\n  FROM metric_samples_720s\n  WHERE kind = 0 AND org_id = '' AND t_end > 1764983940000 AND t_end <= 1764999360000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1764983940000 AND t_last < 1764999360000 AND hist_n = 0\n  UNION ALL\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = '' AND unix_milli > 1764983940000 AND unix_milli <= 1764999360000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = '' AND hs.unix_milli > 1764983940000 AND hs.unix_milli <= 1764999360000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(4) AS arm, toUInt128(0) AS fingerprint, toInt64(hist_n) AS t, toInt64(0) AS t_last, 0. AS last,\n         0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels,\n         toUInt32(0) AS shard\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
    ];
    /// U2-7: the base's first-dispatch statements (d4a72439).
    const U2_7_B: &[&str] = &[
        "WITH ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = '' AND ((fingerprint IN ('7000001', '7000002', '7000003') AND unix_milli > 1764988260000 AND unix_milli <= 1764999360000))), 0) AS hist_n\nSELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags,\n         CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(1) AS shard\n  FROM metric_samples_720s\n  WHERE kind = 0 AND org_id = '' AND t_end > 1764986670000 AND t_end <= 1764999360000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1764986670000 AND t_last < 1764999360000 AND hist_n = 0\n  UNION ALL\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = '' AND unix_milli > 1764988260000 AND unix_milli <= 1764999360000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = '' AND hs.unix_milli > 1764988260000 AND hs.unix_milli <= 1764999360000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(4) AS arm, toUInt128(0) AS fingerprint, toInt64(hist_n) AS t, toInt64(0) AS t_last, 0. AS last,\n         0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels,\n         toUInt32(0) AS shard\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
    ];
    /// U2-7: the base's first-dispatch statements (d4a72439).
    const U2_7_C: &[&str] = &[
        "WITH ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = '' AND ((fingerprint IN ('7000001', '7000002', '7000003') AND unix_milli > 1764926260000 AND unix_milli <= 1765000000000))), 0) AS hist_n\nSELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags,\n         CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(1) AS shard\n  FROM metric_samples_720s\n  WHERE kind = 0 AND org_id = '' AND t_end > 1764926340000 AND t_end <= 1765000000000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1764926340000 AND t_last < 1765000000000 AND hist_n = 0\n  UNION ALL\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = '' AND unix_milli > 1764926260000 AND unix_milli <= 1765000000000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = '' AND hs.unix_milli > 1764926260000 AND hs.unix_milli <= 1765000000000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(4) AS arm, toUInt128(0) AS fingerprint, toInt64(hist_n) AS t, toInt64(0) AS t_last, 0. AS last,\n         0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels,\n         toUInt32(0) AS shard\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
    ];

    /// The `rollup::route` evaluations on this thread since the last reset.
    /// **U2-9** (code review r2, finding 2): a counter that misses its level
    /// on the request grid is read at its rounded range. `rate(m[13m])`
    /// beside `irate` (so no lattice) at 720 s: 13 min is not a whole
    /// number of 720 s buckets, so the serving path rounds it to 24 min
    /// and reads the level from `ON_LEVEL_GRID − 4 h − 24 min − 5 min`. Without the
    /// rounding the side reads raw samples only.
    #[tokio::test]
    async fn u2_9_a_counter_that_misses_reads_its_rounded_range() {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = engine(&server, cache(&cache_server, 3).await).await;
        let params = MetricQueryParams {
            start_ms: ON_LEVEL_GRID - 4 * HOUR,
            end_ms: ON_LEVEL_GRID,
            step_ms: 720_000,
            peer_view: None,
        };
        let sent = listed_at(&engine, "rate(m[13m]) + irate(m[13m])", &params).await;
        assert_eq!(sent.len(), 2, "the `irate` side, then both: {sent:#?}");
        let sql = sent.iter().find(|s| s.contains("FROM metric_samples_720s"));
        let sql = sql.unwrap_or_else(|| panic!("the rounded side reads the level: {sent:#?}"));
        assert!(
            sql.contains("t_end > 1764983220000"),
            "the 24 min range: {sql}"
        );
    }

    fn routes_asked() -> u64 {
        super::super::rollup::route_probe::CALLS.with(|c| c.get())
    }

    /// **U2-7**: each selector's route is evaluated once per evaluation:
    /// (a) a lattice that fails at `irate`, the request grid routing
    /// `rate`'s side; (b) an instant level read; (c) a filled lattice. The
    /// statements are the base's.
    #[tokio::test]
    async fn u2_7_each_route_is_evaluated_once() {
        let cases = [
            (
                "rate(m[12m]) + irate(m[12m])",
                MetricQueryParams {
                    start_ms: ON_LEVEL_GRID - 4 * HOUR,
                    end_ms: ON_LEVEL_GRID,
                    step_ms: 720_000,
                    peer_view: None,
                },
                U2_7_A,
            ),
            (
                "rate(m[3h])",
                MetricQueryParams {
                    start_ms: ON_LEVEL_GRID,
                    end_ms: ON_LEVEL_GRID,
                    step_ms: 0,
                    peer_view: None,
                },
                U2_7_B,
            ),
            (
                "rate(m[24m])",
                MetricQueryParams {
                    start_ms: NOW_MS - 20 * HOUR,
                    end_ms: NOW_MS,
                    step_ms: 1_440_000,
                    peer_view: None,
                },
                U2_7_C,
            ),
        ];
        let mut failures = Vec::new();
        for (query, params, want) in cases {
            let server = StubServer::start(Mode::Code(60));
            let cache_server = StubServer::start(Mode::Code(60));
            let label_cache = cache(&cache_server, 3).await;
            super::super::rollup::route_probe::CALLS.with(|c| c.set(0));
            let engine = engine(&server, label_cache).await;
            let sent = listed_at(&engine, query, &params).await;
            let asked = routes_asked();
            if asked != 1 {
                failures.push(format!("{query}: {asked} route evaluations"));
            }
            if sent != want {
                failures.push(format!("{query}: statements {sent:#?}"));
            }
        }
        assert!(failures.is_empty(), "U2-7:\n{}", failures.join("\n"));
    }

    // -- issue #989 step 2.2: a range request compiles once ---------------

    /// `[A − 4 h, A]` at 720 s.
    fn four_hours() -> MetricQueryParams {
        MetricQueryParams {
            start_ms: ON_LEVEL_GRID - 4 * HOUR,
            end_ms: ON_LEVEL_GRID,
            step_ms: 720_000,
            peer_view: None,
        }
    }

    /// The statements `whole`'s grid `grid` would send first.
    async fn listed_whole(
        engine: &MetricsEngine,
        expr: &pulsus_promql::parser::Expr,
        whole: &WholeRequest,
        grid: &MetricQueryParams,
    ) -> Vec<String> {
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        engine
            .query_explain_only_whole(&tenant, expr, whole, grid, None, false)
            .await
            .expect("lists")
            .statements
            .into_iter()
            .map(|s| s.sql)
            .collect()
    }

    /// **V2-2**: a range request reads the level slot once, from
    /// `compile_whole` through its evaluation.
    #[tokio::test]
    async fn v2_2_a_request_reads_the_level_slot_once() {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let (engine, _slot) = engine_at(&server, cache(&cache_server, 3).await, 0).await;
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let expr = pulsus_promql::parse("rate(m[12m])").expect("parses");
        let params = four_hours();
        slot_probe::GETS.with(|c| c.set(0));
        let whole = engine.compile_whole(&expr, &params);
        let _ = engine.query_whole(&tenant, &expr, &whole, &params).await;
        assert_eq!(slot_probe::GETS.with(|c| c.get()), 1, "level slot reads");
    }

    /// **V2-3**: the evaluation reads the level list `compile_whole` read,
    /// though the slot has changed since; so does the identity.
    #[tokio::test]
    async fn v2_3_the_evaluation_reads_the_compiled_level_list() {
        let expr = pulsus_promql::parse("rate(m[12m])").expect("parses");
        let params = four_hours();
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let (engine, _slot) = engine_at(&server, cache(&cache_server, 3).await, 0).await;
        let whole = engine.compile_whole(&expr, &params);
        let with_level = listed_whole(&engine, &expr, &whole, &params).await;
        assert!(
            with_level
                .iter()
                .any(|s| s.contains("FROM metric_samples_720s")),
            "the level is read: {with_level:#?}"
        );
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let (engine, slot) = engine_at(&server, cache(&cache_server, 3).await, 0).await;
        let whole = engine.compile_whole(&expr, &params);
        let id = whole.levels_id();
        assert_ne!(id, 0, "a level list's identity");
        slot.set(Levels {
            levels: Vec::new(),
            shards: 1,
            counter_buckets: 0,
        });
        let sent = listed_whole(&engine, &expr, &whole, &params).await;
        assert_eq!(sent, with_level, "the statements read with the level");
        assert_eq!(whole.levels_id(), id, "the identity");
    }

    /// **V2-4**: a tail is routed by its whole request's span: the level
    /// switches at 2 h, so the 4 h request reads it and its 1 h tail does
    /// too. The statements are the base's, with `with_request(whole)`.
    #[tokio::test]
    async fn v2_4_a_tail_is_routed_by_its_whole_request() {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let (engine, _slot) = engine_at(&server, cache(&cache_server, 3).await, 7_200_000).await;
        let expr = pulsus_promql::parse("rate(m[12m])").expect("parses");
        let whole = engine.compile_whole(&expr, &four_hours());
        let tail = MetricQueryParams {
            start_ms: ON_LEVEL_GRID - HOUR,
            ..four_hours()
        };
        let sent = listed_whole(&engine, &expr, &whole, &tail).await;
        assert!(
            sent.iter().any(|s| s.contains("FROM metric_samples_720s")),
            "the tail reads the level: {sent:#?}"
        );
        assert_eq!(sent, V2_4, "the base's statements");
    }

    /// V2-4: the tail's statements on the base (1187979d).
    const V2_4: &[&str] = &[
        "WITH ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = '' AND ((fingerprint IN ('7000001', '7000002', '7000003') AND unix_milli > 1764994740000 AND unix_milli <= 1764999360000))), 0) AS hist_n\nSELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (\n  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags,\n         CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(1) AS shard\n  FROM metric_samples_720s\n  WHERE kind = 0 AND org_id = '' AND t_end > 1764994740000 AND t_end <= 1764999360000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1764994740000 AND t_last < 1764999360000 AND hist_n = 0\n  UNION ALL\n  SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, toInt64(0) AS t_last, value AS last, 0. AS min,\n         0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_samples\n  WHERE org_id = '' AND unix_milli > 1764994740000 AND unix_milli <= 1764999360000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(1) AS arm, hs.fingerprint AS fingerprint, hs.unix_milli AS t, toInt64(0) AS t_last,\n         0. AS last, 0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags,\n         [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets,\n                hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths,\n                hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')] AS h, '' AS labels, toUInt32(0) AS shard\n  FROM metric_hist_samples AS hs\n  WHERE hs.org_id = '' AND hs.unix_milli > 1764994740000 AND hs.unix_milli <= 1764999360000 AND fingerprint IN ('7000001', '7000002', '7000003') AND hist_n > 0\n  UNION ALL\n  SELECT toUInt8(4) AS arm, toUInt128(0) AS fingerprint, toInt64(hist_n) AS t, toInt64(0) AS t_last, 0. AS last,\n         0. AS min, 0. AS max, 0. AS sum, toUInt32(0) AS count, 0. AS inc, toUInt8(0) AS flags, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS labels,\n         toUInt32(0) AS shard\n)\nORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)",
    ];
}

// -- issue #983 part 2: no statement 1 whose answer is thrown away ----------

mod trailing_end {
    use std::sync::Arc;

    use pulsus_model::{Fingerprint, LabelSet, Tenant};

    use super::super::exec::{MetricQueryParams, MetricsEngine};
    use super::super::labels::{Access, LabelCache};
    use super::super::matcher::{DataWindow, LabelMatcher, MatchOp};
    use super::super::pass_failure_tests::{cache_config, stub_client};
    use super::super::promql_label_index::LabelIndex;
    use super::super::read_cache_stub_tests::metrics_config;
    use super::super::refresh::now_unix_ms;
    use super::super::stub_server::{Mode, StubServer};

    const HOUR: i64 = 3_600_000;
    const STEP: i64 = 1_440_000;
    /// The note of a selector whose statement 1 is skipped.
    const NOTE: &str = "lookup inside: over 256 resident in the window's hours";

    fn tenant() -> Tenant {
        Tenant::from_header(None, false).expect("the empty tenant")
    }

    /// A label cache over `cache_server`, its last pass at `now` and its covered edge
    /// at `n − 24 h`, holding `m{job="x", i}` for each `(count, newest
    /// activity)` of `groups`, and listing at most `cap` series.
    async fn cache(
        cache_server: &StubServer,
        now: i64,
        groups: &[(usize, i64)],
        cap: usize,
    ) -> Arc<LabelCache> {
        let mut cfg = cache_config();
        cfg.cache_max_series = cap as u64;
        let cache = Arc::new(LabelCache::new(stub_client(&[cache_server]).await, cfg));
        let mut index = LabelIndex::default();
        let mut added = 0u128;
        for &(count, at) in groups {
            for _ in 0..count {
                index.apply(Fingerprint::from_raw(8_000_000 + added), "m", at, 0, || {
                    LabelSet::from_normalized(
                        [("job", "x".to_string()), ("i", added.to_string())]
                            .into_iter()
                            .map(|(k, v)| (k.to_string(), v)),
                    )
                    .0
                });
                added += 1;
            }
        }
        index.sweep_time_ms = now;
        index.covered_from_ms = now - 24 * HOUR;
        index.generation = 1;
        *cache.tenant_cache(&tenant()).write_index() = index;
        cache
    }

    /// `at` floored to its hour.
    fn hour_of(at: i64) -> i64 {
        at.div_euclid(HOUR) * HOUR
    }

    /// What an explain-only engine over `cache` lists for `query` at `params`: the
    /// statements, and the notes of its `series_resolution` stages.
    async fn listed(
        cache: Arc<LabelCache>,
        query: &str,
        params: &MetricQueryParams,
    ) -> (Vec<String>, Vec<String>) {
        let server = StubServer::start(Mode::Code(60));
        let engine = MetricsEngine::new(stub_client(&[&server]).await, cache, metrics_config())
            .explain_only();
        let expr = pulsus_promql::parse(query).expect("parses");
        let got = engine
            .query_explain_only(&tenant(), &expr, params, None, false)
            .await
            .unwrap_or_else(|err| panic!("{query}: {err:?}"));
        let notes = got
            .explain
            .stages
            .iter()
            .filter(|s| s.name == "series_resolution")
            .map(|s| s.note.clone().unwrap_or_default())
            .collect();
        (got.statements.into_iter().map(|s| s.sql).collect(), notes)
    }

    /// 30 h at 24 min ending 2 h before the pass at `now`: out of the
    /// cache's window, its end past the count's tolerance.
    fn trailing(now: i64) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: now - 2 * HOUR - 30 * HOUR,
            end_ms: now - 2 * HOUR,
            step_ms: STEP,
            peer_view: None,
        }
    }

    fn statement_one(sent: &[String]) -> usize {
        sent.iter().filter(|s| s.ends_with("\nLIMIT 257")).count()
    }

    /// **S3-9 (g)**: 300 residents active in the window's last hour keep
    /// the lookup inside, and the note says why.
    #[tokio::test]
    async fn s3_9g_the_note_says_why_the_lookup_stays_inside() {
        let now = now_unix_ms();
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache = cache(&cache_server, now, &[(300, hour_of(now - 2 * HOUR))], 1_000).await;
        let engine =
            MetricsEngine::new(stub_client(&[&server]).await, label_cache, metrics_config());
        let expr = pulsus_promql::parse(r#"m{job="x"}"#).expect("parses");
        let mut plans = engine
            .series_for(&tenant(), &expr, &trailing(now))
            .await
            .expect("stage S");
        let sel = plans.take_for_test(0).expect("a concrete-name selector");
        match sel.note() {
            super::super::series::Note::Fallback { reason, inside, .. } => {
                assert_eq!(
                    (format!("{reason:?}"), inside),
                    (
                        "OutOfWindow".to_string(),
                        Some("over 256 resident in the window's hours")
                    )
                );
            }
            other => panic!("want a fallback, got {other:?}"),
        }
    }

    /// **S3-1 (g)**: 300 residents active in the window's last hour keep
    /// the lookup inside, and say why.
    #[tokio::test]
    async fn s3_1g_a_lookup_certain_to_be_spent_stays_inside() {
        let now = now_unix_ms();
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache = cache(&cache_server, now, &[(300, hour_of(now - 2 * HOUR))], 1_000).await;
        let engine =
            MetricsEngine::new(stub_client(&[&server]).await, label_cache, metrics_config());
        let expr = pulsus_promql::parse(r#"m{job="x"}"#).expect("parses");
        let mut plans = engine
            .series_for(&tenant(), &expr, &trailing(now))
            .await
            .expect("stage S");
        assert!(
            plans.replaced_reason_for_test(0).is_none(),
            "nothing replaced"
        );
        assert!(
            matches!(
                plans.naming_for_test(0),
                Some(super::super::labels::LabelledResolution::SqlFallback { .. })
            ),
            "the miss is read"
        );
        let inside = plans
            .take_for_test(0)
            .and_then(|sel| sel.note().into_inside());
        assert_eq!(
            inside,
            Some("over 256 resident in the window's hours"),
            "inside"
        );
    }

    /// **E1**: 300 residents active in the window's last hour: statement
    /// 1 is not sent, and the stage says why.
    #[tokio::test]
    async fn e1_a_lookup_certain_to_be_spent_is_not_sent() {
        let now = now_unix_ms();
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache = cache(&cache_server, now, &[(300, hour_of(now - 2 * HOUR))], 1_000).await;
        let (sent, notes) = listed(label_cache, r#"m{job="x"}"#, &trailing(now)).await;
        assert_eq!(statement_one(&sent), 0, "{sent:#?}");
        assert!(notes.iter().any(|x| x.contains(NOTE)), "{notes:#?}");
    }

    /// **E2**: the threshold, at routing: 256 residents in the window's
    /// hours (and 50 newer) send statement 1, as today; 257 do not.
    #[tokio::test]
    async fn e2_statement_one_is_sent_up_to_256_in_the_windows_hours() {
        let now = now_unix_ms();
        for (inside, sends) in [(256usize, 1usize), (257, 0)] {
            let cache_server = StubServer::start(Mode::Code(60));
            let label_cache = cache(
                &cache_server,
                now,
                &[(inside, hour_of(now - 2 * HOUR)), (50, hour_of(now))],
                1_000,
            )
            .await;
            let (sent, notes) = listed(label_cache, r#"m{job="x"}"#, &trailing(now)).await;
            assert_eq!(statement_one(&sent), sends, "{inside}: {sent:#?}");
            assert_eq!(
                notes.iter().any(|x| x.contains(NOTE)),
                sends == 0,
                "{inside}: {notes:#?}"
            );
        }
    }

    /// **E3**: an instant query 2 h before the pass, the cache listing at
    /// most 200 series of the 300: no statement 1.
    #[tokio::test]
    async fn e3_an_instant_query_skips_it_too() {
        let now = now_unix_ms();
        let cache_server = StubServer::start(Mode::Code(60));
        let label_cache = cache(&cache_server, now, &[(300, hour_of(now - 2 * HOUR))], 200).await;
        let at = now - 2 * HOUR;
        let params = MetricQueryParams {
            start_ms: at,
            end_ms: at,
            step_ms: 0,
            peer_view: None,
        };
        let (sent, notes) = listed(label_cache, r#"m{job="x"}"#, &params).await;
        assert_eq!(statement_one(&sent), 0, "{sent:#?}");
        assert!(notes.iter().any(|x| x.contains(NOTE)), "{notes:#?}");
    }

    /// **U3**: no count from a cache never built, nor for a matcher that
    /// needs ClickHouse's regex engine.
    #[tokio::test]
    async fn u3_no_count_without_a_built_cache_or_with_a_server_regex() {
        let now = now_unix_ms();
        let window = DataWindow {
            start_ms: now - 32 * HOUR,
            end_ms: now - 2 * HOUR,
        };
        let job = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Eq,
            value: "x".to_string(),
        };
        let cache_server = StubServer::start(Mode::Code(60));
        let cold = Arc::new(LabelCache::new(
            stub_client(&[&cache_server]).await,
            cache_config(),
        ));
        assert_eq!(
            cold.resident_count_in_hours(
                Access::Serve,
                &tenant(),
                "m",
                &[job],
                window,
                10_000,
                256
            ),
            None,
            "never built"
        );
        let warm = cache(&cache_server, now, &[(300, hour_of(now - 2 * HOUR))], 1_000).await;
        let server_regex = LabelMatcher {
            key: "i".to_string(),
            op: MatchOp::Re,
            value: r"[\p{Alphabetic}]".to_string(),
        };
        assert_eq!(
            warm.resident_count_in_hours(
                Access::Serve,
                &tenant(),
                "m",
                &[server_regex],
                window,
                10_000,
                256
            ),
            None,
            "a regex for ClickHouse's engine"
        );
    }

    /// **E4**: where the cache counted the selector (128 held, the
    /// window reaching its pass) statement 1 is sent and the count in the
    /// window's hours is never taken; where it could not (the end 2 h
    /// behind) it is taken once.
    #[tokio::test]
    async fn e4_a_selector_the_cache_counted_is_not_counted_again() {
        use super::super::labels::hours_probe;
        let now = now_unix_ms();
        for (end, calls) in [(now - 60_000, 0u64), (now - 2 * HOUR, 1)] {
            let cache_server = StubServer::start(Mode::Code(60));
            let label_cache =
                cache(&cache_server, now, &[(128, hour_of(now - 2 * HOUR))], 1_000).await;
            let params = MetricQueryParams {
                start_ms: end - 30 * HOUR,
                end_ms: end,
                step_ms: STEP,
                peer_view: None,
            };
            hours_probe::CALLS.with(|x| x.set(0));
            let (sent, _) = listed(label_cache, r#"m{job="x"}"#, &params).await;
            assert_eq!(statement_one(&sent), 1, "{}: {sent:#?}", now - end);
            assert_eq!(
                hours_probe::CALLS.with(|x| x.get()),
                calls,
                "counts in the window's hours, the end {} ms behind",
                now - end
            );
        }
    }
}

// -- issue #989 step 1: a large listed level aggregate is pushed -------------

mod listed_push {
    use std::sync::Arc;

    use pulsus_model::{Fingerprint, LabelSet, Tenant};

    use super::super::exec::{MetricQueryParams, MetricsEngine};
    use super::super::labels::LabelCache;
    use super::super::pass_failure_tests::{cache_config, stub_client};
    use super::super::promql_label_index::LabelIndex;
    use super::super::read_cache_stub_tests::metrics_config;
    use super::super::rollup::{Level, LevelSlot, Levels};
    use super::super::stub_server::{Mode, StubServer};
    use super::NOW_MS;

    const MIN: i64 = 60_000;
    const HOUR: i64 = 3_600_000;

    fn tenant() -> Tenant {
        Tenant::from_header(None, false).expect("the empty tenant")
    }

    /// Series `s`'s labels.
    type Labels<'a> = &'a dyn Fn(usize) -> Vec<(String, String)>;

    /// `w904_land`'s ten labels for series `series`.
    fn w904_labels(series: usize) -> Vec<(String, String)> {
        let mut out = vec![
            ("instance".to_string(), format!("i{series}")),
            ("job".to_string(), "api".to_string()),
        ];
        for (key_index, modulus) in [3, 5, 7, 11, 13, 17, 19, 23].into_iter().enumerate() {
            let key = format!("k{}", key_index + 1);
            let letter = (b'a' + key_index as u8) as char;
            out.push((key, format!("{letter}{}", series % modulus)));
        }
        out
    }

    /// A label cache over `cache_server` holding, for each `(metric, series, labels)`, `series`
    /// series of `metric` labelled by `labels(s)`; its last pass at `NOW_MS`,
    /// covered from `from`.
    async fn cache(
        cache_server: &StubServer,
        metrics: &[(&str, usize, Labels<'_>)],
        from: i64,
    ) -> Arc<LabelCache> {
        // Wide enough to list 4,000 series of a metric.
        let mut cfg = cache_config();
        cfg.cache_max_series = 50_000;
        let cache = Arc::new(LabelCache::new(stub_client(&[cache_server]).await, cfg));
        let mut index = LabelIndex::default();
        for (metric_index, (metric, series, labels)) in metrics.iter().enumerate() {
            for number in 0..*series {
                index.apply(
                    Fingerprint::from_raw(
                        5_000_000 + (metric_index as u128) * 1_000_000 + number as u128,
                    ),
                    metric,
                    NOW_MS - HOUR,
                    0,
                    || LabelSet::from_normalized(labels(number)).0,
                );
            }
        }
        index.sweep_time_ms = NOW_MS;
        index.covered_from_ms = from;
        index.generation = 1;
        *cache.tenant_cache(&tenant()).write_index() = index;
        cache
    }

    /// What an explain-only engine with one 60 s level lists for `query` over
    /// `steps` steps of 60 s ending at `NOW_MS`: the statements, and the
    /// explain's `(stage, statement or note)` pairs.
    async fn listed(
        cache: Arc<LabelCache>,
        query: &str,
        steps: i64,
    ) -> (Vec<String>, Vec<(String, String)>) {
        let got = listed_run(cache, query, steps).await;
        let stages = got
            .explain
            .stages
            .iter()
            .map(|statement| {
                (
                    statement.name.to_string(),
                    format!(
                        "{}\t{}",
                        statement.sql,
                        statement.note.clone().unwrap_or_default()
                    ),
                )
            })
            .collect();
        (got.statements.into_iter().map(|s| s.sql).collect(), stages)
    }

    /// [`listed`]'s explain-only run, whole.
    async fn listed_run(
        cache: Arc<LabelCache>,
        query: &str,
        steps: i64,
    ) -> super::super::exec::ExplainOnly {
        listed_run_with(cache, query, steps, false).await
    }

    /// [`listed_run`], as a clustered engine when `distributed`.
    async fn listed_run_with(
        cache: Arc<LabelCache>,
        query: &str,
        steps: i64,
        distributed: bool,
    ) -> super::super::exec::ExplainOnly {
        let server = StubServer::start(Mode::Code(60));
        let slot = LevelSlot::new();
        slot.set(Levels {
            levels: vec![Level {
                res_ms: MIN,
                table: "metric_samples_60s".to_string(),
                from_ms: 0,
            }],
            shards: 1,
            counter_buckets: 0,
        });
        let cfg = super::super::exec::MetricsConfig {
            distributed,
            ..metrics_config()
        };
        let engine = MetricsEngine::new(stub_client(&[&server]).await, cache, cfg)
            .with_rollup_levels(Arc::new(slot))
            .explain_only();
        let params = MetricQueryParams {
            start_ms: NOW_MS - (steps - 1) * MIN,
            end_ms: NOW_MS,
            step_ms: MIN,
            peer_view: None,
        };
        let expr = pulsus_promql::parse(query).expect("parses");
        engine
            .query_explain_only(&tenant(), &expr, &params, None, false)
            .await
            .unwrap_or_else(|err| panic!("{query}: {err:?}"))
    }

    fn declined(stages: &[(String, String)]) -> bool {
        stages
            .iter()
            .any(|(n, s)| n == "pushed_aggregate" && s.starts_with("declined:"))
    }

    /// The 4,000-series cache of `metrics`, covered through 346 steps and
    /// their lookback.
    async fn four_thousand(cache_server: &StubServer, metrics: &[&str]) -> Arc<LabelCache> {
        let labels_of: Labels<'_> = &w904_labels;
        let specs: Vec<(&str, usize, Labels<'_>)> =
            metrics.iter().map(|m| (*m, 4_000, labels_of)).collect();
        cache(cache_server, &specs, NOW_MS - 346 * MIN - 5 * MIN - HOUR).await
    }

    /// Asserts `query` over 346 steps is pushed in one statement naming its IDs
    /// once, with no members' label text, no decline and no routed read.
    async fn pushed_alone(query: &str) {
        let cache_server = StubServer::start(Mode::Code(60));
        let (sent, stages) = listed(four_thousand(&cache_server, &["m"]).await, query, 346).await;
        assert!(
            stages
                .iter()
                .any(|(n, s)| n == "series_resolution" && s.contains("label cache: 4000")),
            "{query}: {stages:#?}"
        );
        assert!(!declined(&stages), "{query}: {stages:#?}");
        assert!(
            !stages.iter().any(|(n, _)| n == "rollup_piece"),
            "{query}: a routed read: {stages:#?}"
        );
        assert_eq!(sent.len(), 1, "{query}: {sent:#?}");
        assert_eq!(
            sent[0].matches("AS series_ids").count(),
            1,
            "{query}: {}",
            sent[0]
        );
        assert!(
            !sent[0].contains("JSONExtractKeysAndValues(m.3"),
            "{query}: members' label text: {}",
            sent[0]
        );
    }

    /// **U1-1**: 4,000 listed series of ten labels, `sum`, over 346 steps:
    /// one pushed statement.
    #[tokio::test]
    async fn u1_1_a_large_listed_sum_is_pushed() {
        pushed_alone("sum(rate(m[5m]))").await;
    }

    /// **U1-2**: the same with `by` and `without`.
    #[tokio::test]
    async fn u1_2_a_large_listed_grouped_sum_is_pushed() {
        let cache_server = StubServer::start(Mode::Code(60));
        for query in [
            "sum by (k1) (rate(m[5m]))",
            "sum without (instance) (rate(m[5m]))",
        ] {
            let (sent, stages) =
                listed(four_thousand(&cache_server, &["m"]).await, query, 346).await;
            assert!(!declined(&stages), "{query}: {stages:#?}");
            assert_eq!(sent.len(), 1, "{query}: {sent:#?}");
            assert_eq!(
                sent[0].matches("AS series_ids").count(),
                1,
                "{query}: {}",
                sent[0]
            );
        }
        // No label text and no read of the label table: a series' group is
        // its number's in the table beside the statement (step P8a).
        let query = "sum without (instance) (rate(m[5m]))";
        let (sent, _) = listed(four_thousand(&cache_server, &["m"]).await, query, 346).await;
        let sql = &sent[0];
        for (part, times) in [
            ("'{\"", 0),
            ("metric_labels", 0),
            ("FROM ids_lhs", 3),
            ("SELECT grouped[sn] AS g, gi,", 1),
            ("GROUP BY g, gi", 1),
        ] {
            assert_eq!(sql.matches(part).count(), times, "{query}, {part}: {sql}");
        }
    }

    /// **U1-3**, amended by P4c (T-P4c-3): a join of two such sides is
    /// pushed, one statement, no decline; its explain-only `undetermined`
    /// holds the node's entry and none for its two selectors.
    #[tokio::test]
    async fn u1_3_a_large_listed_join_is_pushed() {
        let cache_server = StubServer::start(Mode::Code(60));
        let query = "sum(rate(m[5m]) / rate(m2[5m]))";
        let got = listed_run(four_thousand(&cache_server, &["m", "m2"]).await, query, 346).await;
        let stages = &got.explain.stages;
        let declines: Vec<&str> = stages
            .iter()
            .filter(|s| s.sql.starts_with("declined:"))
            .map(|s| s.sql.as_str())
            .collect();
        let pushed = stages
            .iter()
            .filter(|s| s.name == "pushed_aggregate")
            .count();
        assert!(declines.is_empty(), "{query}: {declines:?}");
        assert_eq!(
            (pushed, got.statements.len()),
            (1, 1),
            "{query}: {stages:#?}"
        );
        let undetermined = &got.explain.undetermined;
        let count = |p: &str| undetermined.iter().filter(|e| e.starts_with(p)).count();
        assert_eq!(
            (count("node "), count("selector ")),
            (1, 0),
            "{query}: {undetermined:?}"
        );
    }

    /// The text inside each `IN (` … `)` of `sql` that opens a sub-select,
    /// to its matching parenthesis.
    fn in_subselects(sql: &str) -> impl Iterator<Item = &str> {
        sql.match_indices(" IN (").filter_map(move |(at, opening)| {
            let start = at + opening.len();
            let rest = &sql[start..];
            if !rest.trim_start().starts_with("SELECT") {
                return None;
            }
            let mut depth = 1usize;
            for (j, character) in rest.char_indices() {
                match character {
                    '(' => depth += 1,
                    ')' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(&rest[..j]);
                        }
                    }
                    _ => {}
                }
            }
            None
        })
    }

    /// **T-P4c-13**: the replica-lag settings each side form sends, per
    /// plan-P4c §3.5 (one owner, `scoped`): every withheld statement holds
    /// the three settings (`5`, `1`, `1`) or none of them, as its row says;
    /// `distributed_product_mode=local` on every statement that nests a
    /// table. A clustered explain-only engine, `m` and `m2` of ten labels a
    /// series, 346 steps of 60 s.
    #[tokio::test]
    async fn t_p4c_13_each_side_form_keeps_mains_settings() {
        const LAG: [(&str, &str); 3] = [
            ("max_replica_delay_for_distributed_queries", "5"),
            ("fallback_to_stale_replicas_for_distributed_queries", "1"),
            ("prefer_localhost_replica", "1"),
        ];
        let first = NOW_MS - 345 * MIN;
        let covered = NOW_MS - 346 * MIN - 5 * MIN - HOUR;
        // `(row, query, series of m, series of m2, covered from)`, and
        // per statement wanted, in sorted order of `(lag guard)`: `true`
        // where it holds all three.
        type Row = (&'static str, &'static str, usize, usize, i64);
        let rows: [(Row, &[bool]); 8] = [
            (
                ("1", "sum(rate(m[5m]) / rate(m2[5m]))", 3, 3, covered),
                &[true],
            ),
            (
                (
                    "2",
                    "sum(rate(m[5m]) / rate(m2[5m]))",
                    4_000,
                    4_000,
                    covered,
                ),
                &[true],
            ),
            (
                (
                    "3",
                    "sum(rate(m[3h]) / rate(m2[6h]))",
                    3,
                    129,
                    first - 4 * HOUR,
                ),
                &[false],
            ),
            (
                (
                    "4",
                    "sum(rate(m[3h]) / rate(m2[6h]))",
                    4_000,
                    4_000,
                    first - 4 * HOUR,
                ),
                &[false],
            ),
            (
                (
                    "5",
                    "sum(rate(m[3h]) / rate(m2[6h]))",
                    129,
                    129,
                    first - HOUR,
                ),
                &[false, false],
            ),
            (
                ("6", "sum(rate(m[5m]) / irate(m2[5m]))", 3, 3, covered),
                // Issue #989 step 8: the raw side's three IDs replace its
                // lookup, so the statement keeps the three.
                &[true],
            ),
            (("7-covered", "sum(rate(m[5m]))", 3, 0, covered), &[true]),
            (
                ("7-uncovered", "sum(rate(m[5m]))", 129, 0, NOW_MS - 30 * MIN),
                &[false],
            ),
        ];
        let label_of: Labels<'_> = &w904_labels;
        let mut failures = Vec::new();
        let mut nested = Vec::new();
        for ((row, query, n_m, n_m2, from), want) in rows {
            let cache_server = StubServer::start(Mode::Code(60));
            let mut specs: Vec<(&str, usize, Labels<'_>)> = vec![("m", n_m, label_of)];
            if n_m2 > 0 {
                specs.push(("m2", n_m2, label_of));
            }
            let label_cache = cache(&cache_server, &specs, from).await;
            let got = listed_run_with(label_cache, query, 346, true).await;
            let declined: Vec<&str> = got
                .explain
                .stages
                .iter()
                .filter(|s| s.sql.starts_with("declined:"))
                .map(|s| s.sql.as_str())
                .collect();
            if !declined.is_empty() {
                failures.push(format!("row {row}: declines {declined:?}"));
            }
            let mut have = Vec::new();
            for st in &got.statements {
                let held: Vec<bool> = LAG
                    .iter()
                    .map(|(k, v)| st.params.iter().any(|(pk, pv)| pk == k && pv == v))
                    .collect();
                let none = LAG
                    .iter()
                    .all(|(k, _)| !st.params.iter().any(|(pk, _)| pk == k));
                if !(held.iter().all(|h| *h) || none) {
                    failures.push(format!("row {row}: some of the three: {:?}", st.params));
                }
                // A statement nests a table where an `IN` opens a sub-select
                // reading a stored table (a supplied `ids_` table is none).
                let nests = in_subselects(&st.sql).any(|sub| sub.contains("FROM metric_"));
                let local = st
                    .params
                    .iter()
                    .any(|(k, v)| k == "distributed_product_mode" && v == "local");
                if nests {
                    nested.push(row);
                }
                if nests && !local {
                    failures.push(format!("row {row}: a nested table without local"));
                }
                have.push(!none);
            }
            have.sort();
            if have != want {
                failures.push(format!(
                    "row {row}: {} statements, lag guard {have:?}, want {want:?}",
                    got.statements.len()
                ));
            }
        }
        // Every row whose statement holds none of the three nests a lookup.
        nested.dedup();
        if nested != ["3", "4", "5", "7-uncovered"] {
            failures.push(format!("the rows nesting a table: {nested:?}"));
        }
        assert!(failures.is_empty(), "T-P4c-13:\n{}", failures.join("\n"));
    }

    /// The node U1-4 and T-P4c-5 read: 256 listed series of 200 labels,
    /// `sum(rate(m[5m]))` over 4,097 steps (the counted members past
    /// 50,000, series × steps past 1,048,576).
    async fn u1_4_run() -> (Vec<String>, Vec<(String, String)>) {
        let cache_server = StubServer::start(Mode::Code(60));
        let wide: Labels<'_> = &|series: usize| {
            (0..200)
                .map(|k| (format!("l{k:03}"), format!("v{series}")))
                .collect()
        };
        let label_cache = cache(
            &cache_server,
            &[("m", 256, wide)],
            NOW_MS - 4_097 * MIN - 5 * MIN - HOUR,
        )
        .await;
        listed(label_cache, "sum(rate(m[5m]))", 4_097).await
    }

    /// **U1-4**, amended by P4c (T-P4c-4): that node, on a range grid of
    /// listed level sides, is pushed: the count no longer declines it.
    #[tokio::test]
    async fn u1_4_a_listed_sum_of_256_is_pushed() {
        let (sent, stages) = u1_4_run().await;
        assert!(
            stages
                .iter()
                .any(|(n, s)| n == "series_resolution" && s.contains("label cache: 256")),
            "{stages:#?}"
        );
        assert!(
            !stages.iter().any(|(_, s)| s.starts_with("declined:")),
            "{stages:#?}"
        );
        assert_eq!(sent.len(), 1, "{sent:#?}");
    }

    /// **T-P4c-5**: U1-4's pushed statement is accepted under ClickHouse's
    /// own syntax-tree limit, `max_ast_elements` 50,000, in under 2,000
    /// lines of `EXPLAIN AST`. Live only.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p4c_5_a_listed_node_is_within_the_syntax_tree_limit() {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
            return;
        }
        // The node's own statement, pushed: not a routed read of a decline.
        let (sent, stages) = u1_4_run().await;
        assert!(
            !stages.iter().any(|(_, s)| s.starts_with("declined:")),
            "{stages:#?}"
        );
        assert_eq!(sent.len(), 1, "{sent:#?}");
        let port: u16 = std::env::var("PULSUS_TEST_CH_HTTP_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(19123);
        let client = pulsus_clickhouse::ChClient::new(pulsus_clickhouse::ChConnConfig {
            endpoints: vec![pulsus_clickhouse::ChEndpoint {
                host: std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
                http_port: port,
                zone: None,
            }],
            database: "default".to_string(),
            ..pulsus_clickhouse::ChConnConfig::default()
        })
        .await
        .expect("connect");
        let settings = pulsus_clickhouse::QuerySettings::new()
            .set("max_ast_elements", "50000")
            .set("max_query_size", "8388608");
        #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
        struct Line {
            explain: String,
        }
        let sql = format!("EXPLAIN AST {}", sent[0]).replace('?', "??");
        use futures::StreamExt;
        let mut stream = client
            .query_stream::<Line>(&sql, &settings)
            .await
            .unwrap_or_else(|e| panic!("EXPLAIN AST refused: {e}"));
        let mut lines = 0usize;
        while let Some(row) = stream.next().await {
            let _ = row.expect("an EXPLAIN line").explain;
            lines += 1;
        }
        assert!(lines > 0 && lines < 2_000, "{lines} EXPLAIN AST lines");
    }
}

// -- issue #989 step 4.1: each selector's shape, chosen once ----------------

mod shapes {
    use std::sync::Arc;

    use pulsus_model::{Fingerprint, LabelSet, Tenant};

    use super::super::exec::{MetricQueryParams, MetricsEngine};
    use super::super::labels::LabelCache;
    use super::super::pass_failure_tests::{cache_config, stub_client};
    use super::super::promql_label_index::LabelIndex;
    use super::super::read_cache_stub_tests::metrics_config;
    use super::super::rollup::{Level, LevelSlot, Levels};
    use super::super::shape::ShapeKind;
    use super::super::stub_server::{Mode, Reply, StubServer};
    use super::NOW_MS;

    const HOUR: i64 = 3_600_000;
    /// The first fixture fingerprint, as `split_lookup`'s.
    const FP: u128 = 9_000_001;
    /// The end of fixture C's grid, on the 720 s lattice.
    const ROUTED_END: i64 = 1_764_999_360_000;

    type Resident = (&'static str, Vec<(&'static str, String)>);

    fn tenant() -> Tenant {
        Tenant::from_header(None, false).expect("the empty tenant")
    }

    /// A label cache over `cache_server` holding `residents`, the k-th as `FP +
    /// 60,000 + k`, each registered an hour before `NOW_MS`: last pass at `NOW_MS`,
    /// covered edge at `NOW_MS − 24 h`, a series cap of 1,000.
    async fn cache(cache_server: &StubServer, residents: Vec<Resident>) -> Arc<LabelCache> {
        cache_in(cache_server, residents, &tenant()).await
    }

    /// [`cache`], in tenant `tenant`.
    async fn cache_in(
        cache_server: &StubServer,
        residents: Vec<Resident>,
        tenant: &Tenant,
    ) -> Arc<LabelCache> {
        let mut config = cache_config();
        config.cache_max_series = 1_000;
        let cache = Arc::new(LabelCache::new(stub_client(&[cache_server]).await, config));
        let mut index = LabelIndex::default();
        for (series, (name, labels)) in residents.into_iter().enumerate() {
            index.apply(
                Fingerprint::from_raw(FP + 60_000 + series as u128),
                name,
                NOW_MS - HOUR,
                0,
                || {
                    LabelSet::from_normalized(
                        labels.iter().map(|(k, v)| (k.to_string(), v.clone())),
                    )
                    .0
                },
            );
        }
        index.sweep_time_ms = NOW_MS;
        index.covered_from_ms = NOW_MS - 24 * HOUR;
        index.generation = 1;
        *cache.tenant_cache(tenant).write_index() = index;
        cache
    }

    /// Fixture D: `m` 0–199 and `n` 200–399, each `{i="<k>", job="x"}`.
    fn fixture_d() -> Vec<Resident> {
        (0..400)
            .map(|number| {
                let name = if number < 200 { "m" } else { "n" };
                (
                    name,
                    vec![("i", number.to_string()), ("job", "x".to_string())],
                )
            })
            .collect()
    }

    /// Fixture A: S3-7 (c)'s 200 `m` series sharing `job="x"`.
    fn fixture_a() -> Vec<Resident> {
        fixture_d().into_iter().take(200).collect()
    }

    /// C1 case 7's `g` series: `{job="x", i="a".."d"}`.
    fn g_series() -> Vec<Resident> {
        ["a", "b", "c", "d"]
            .iter()
            .map(|label| {
                (
                    "g",
                    vec![("job", "x".to_string()), ("i", label.to_string())],
                )
            })
            .collect()
    }

    /// The `e7` split setup's lookup answer: three `m{job="x"}` series.
    fn e7_lookup() -> Reply {
        lookup_n(3)
    }

    /// A split lookup's answer: `series` series `m{job="x", i="s<k>"}`.
    fn lookup_n(series: u128) -> Reply {
        let mut out = Vec::new();
        for series in 0..series {
            out.extend_from_slice(&(FP + series).to_le_bytes());
            let (labels, _) = LabelSet::from_normalized([
                ("job".to_string(), "x".to_string()),
                ("i".to_string(), format!("s{series}")),
            ]);
            for text in ["m", labels.to_canonical_json().as_str()] {
                let mut left = text.len();
                loop {
                    let byte = (left & 0x7f) as u8;
                    left >>= 7;
                    if left == 0 {
                        out.push(byte);
                        break;
                    }
                    out.push(byte | 0x80);
                }
                out.extend_from_slice(text.as_bytes());
            }
        }
        Reply::Rows(
            vec![
                ("fingerprint", "UInt128"),
                ("metric_name", "String"),
                ("labels", "String"),
            ],
            out,
        )
    }

    /// One 720 s level, as S3-5 (c)'s.
    fn level() -> Arc<LevelSlot> {
        let slot = LevelSlot::new();
        slot.set(Levels {
            levels: vec![Level {
                res_ms: 720_000,
                table: "metric_samples_720s".to_string(),
                from_ms: 0,
            }],
            shards: 1,
            counter_buckets: 0,
        });
        Arc::new(slot)
    }

    /// Where a T4-1 query runs: its fixture's cache (or a cold one), its
    /// stub's replies, and the level when fixture C.
    enum Fixture {
        Cached(Vec<Resident>),
        Cold(Reply),
        Level(Vec<Resident>),
        /// A cold cache, with the level (T-P4b-5).
        ColdLevel(Reply),
    }

    async fn engine(
        server: &StubServer,
        cache_server: &StubServer,
        fixture: &Fixture,
    ) -> MetricsEngine {
        let (residents, levels) = match fixture {
            Fixture::Cached(r) => (Some(r.clone()), false),
            Fixture::Level(r) => (Some(r.clone()), true),
            Fixture::Cold(_) => (None, false),
            Fixture::ColdLevel(_) => (None, true),
        };
        let cache = match residents {
            Some(r) => cache(cache_server, r).await,
            None => Arc::new(LabelCache::new(
                stub_client(&[cache_server]).await,
                cache_config(),
            )),
        };
        let engine = MetricsEngine::new(stub_client(&[server]).await, cache, metrics_config());
        if levels {
            engine.with_rollup_levels(level())
        } else {
            engine
        }
    }

    fn hour() -> MetricQueryParams {
        MetricQueryParams {
            start_ms: NOW_MS - HOUR,
            end_ms: NOW_MS,
            step_ms: 60_000,
            peer_view: None,
        }
    }

    fn at(at_ms: i64) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: at_ms,
            end_ms: at_ms,
            step_ms: 0,
            peer_view: None,
        }
    }

    fn four_hours() -> MetricQueryParams {
        MetricQueryParams {
            start_ms: ROUTED_END - 4 * HOUR,
            end_ms: ROUTED_END,
            step_ms: 720_000,
            peer_view: None,
        }
    }

    type Expected = Vec<ShapeKind>;

    /// T4-1's 21 queries, each with its fixture, its grid and its shapes.
    fn t4_1_cases() -> Vec<(u32, &'static str, Fixture, MetricQueryParams, Expected)> {
        use ShapeKind::*;
        vec![
            (1, "m", Fixture::Cached(fixture_d()), hour(), vec![Plain]),
            (
                2,
                "sum(rate(m[5m]))",
                Fixture::Cached(fixture_d()),
                hour(),
                vec![RawLeaf],
            ),
            (
                3,
                r#"count by (job) (m{job="x"})"#,
                Fixture::Cached(fixture_a()),
                at(NOW_MS),
                vec![RawLeaf],
            ),
            (
                4,
                r#"count(m{job="x"})"#,
                Fixture::Cold(e7_lookup()),
                at(NOW_MS),
                vec![RawLeaf],
            ),
            (
                5,
                r#"max by (i) (g{job="x"})"#,
                Fixture::Cached(g_series()),
                at(NOW_MS),
                vec![RawLeaf],
            ),
            (
                6,
                "rate(m[12m])",
                Fixture::Level(fixture_d()),
                four_hours(),
                vec![Routed],
            ),
            (
                7,
                "sum by (i) (rate(m[12m]))",
                Fixture::Level(fixture_d()),
                four_hours(),
                vec![LevelLeaf],
            ),
            (
                8,
                "sum(rate(m[5m]) / on(job) rate(n[5m]))",
                Fixture::Cached(fixture_d()),
                hour(),
                vec![RawLeaf, RawLeaf],
            ),
            (
                9,
                "sum(rate(m[12m]) / on(i) rate(n[12m]))",
                Fixture::Level(fixture_d()),
                four_hours(),
                vec![LevelLeaf, LevelLeaf],
            ),
            (
                10,
                r#"{i="1"}"#,
                Fixture::Cached(fixture_d()),
                hour(),
                vec![IndexRead],
            ),
            (
                11,
                r#"count({i="1"})"#,
                Fixture::Cached(fixture_d()),
                at(NOW_MS),
                vec![IndexFold],
            ),
            (
                12,
                r#"sum(rate({i="1"}[5m]))"#,
                Fixture::Cached(fixture_d()),
                hour(),
                vec![IndexFold],
            ),
            (
                13,
                r#"{__name__=~"m|n"}"#,
                Fixture::Cached(fixture_d()),
                hour(),
                vec![FanOut],
            ),
            (
                14,
                r#"count({__name__=~"m|n"})"#,
                Fixture::Cached(fixture_d()),
                at(NOW_MS),
                vec![GroupsFold],
            ),
            (
                15,
                r#"sum(rate({__name__=~"m|n"}[5m]))"#,
                Fixture::Cached(fixture_d()),
                hour(),
                vec![GroupsFold],
            ),
            (
                16,
                r#"{__name__=~"zz"}"#,
                Fixture::Cached(fixture_d()),
                hour(),
                vec![Empty],
            ),
            (
                17,
                r#"{__name__="m",__name__!="m"}"#,
                Fixture::Cached(fixture_d()),
                hour(),
                vec![Empty],
            ),
            (
                18,
                r#"sum(rate({i="1"}[5m]) / on(i) rate(m[5m]))"#,
                Fixture::Cached(fixture_d()),
                hour(),
                vec![IndexRead, Plain],
            ),
            (
                19,
                "count by (i) (m)",
                Fixture::Level(fixture_d()),
                at(ROUTED_END),
                vec![LevelLeaf],
            ),
            (
                20,
                r#"count by (i) ({__name__=~"m|n"})"#,
                Fixture::Cached(fixture_d()),
                at(NOW_MS),
                vec![GroupsFold],
            ),
            // T-P4a2-12: a split lookup over 256 rows keeps the lookup,
            // read inside the pushed statement.
            (
                21,
                r#"count by (i) (m{job="x"})"#,
                Fixture::Cold(lookup_n(257)),
                hour(),
                vec![RawLeaf],
            ),
        ]
    }

    /// **T4-1**: each selector's shape, chosen once, over the step 3
    /// fixtures: every row of the design's shape table.
    #[tokio::test(flavor = "multi_thread")]
    async fn t4_1_each_selector_has_one_shape() {
        let mut failures = Vec::new();
        for (number, query, fixture, params, want) in t4_1_cases() {
            let stub = match &fixture {
                Fixture::Cold(reply) => Mode::Script(vec![reply.clone()]),
                // A range node's lookup alone is answered.
                _ => Mode::Needles {
                    routes: Vec::new(),
                    otherwise: Reply::Code(60),
                },
            };
            let server = StubServer::start(stub);
            let cache_server = StubServer::start(Mode::Code(60));
            let engine = engine(&server, &cache_server, &fixture).await;
            let expr = pulsus_promql::parse(query).expect("parses");
            match engine.shapes_for(&tenant(), &expr, &params).await {
                Ok(got) if got == want => {}
                other => failures.push(format!("#{number} {query}: {other:?}, want {want:?}")),
            }
        }
        assert!(failures.is_empty(), "T4-1:\n{}", failures.join("\n"));
    }

    /// **T-P4b-5 (allocations)**: `choose` copies no lookup's text: the raw
    /// instant push that reads it (`RawLeaf`) takes it by move (step
    /// 9b-3; one copy before); a plain or routed read, and a listed read,
    /// allocate nothing in it.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p4b_5_choose_copies_no_lookup() {
        use super::super::shape::ChoiceCount;
        use ShapeKind::*;
        let cases = [
            ("m", Fixture::Cached(fixture_d()), hour(), (Plain, false, 0)),
            (
                r#"m{job="x"}"#,
                Fixture::Cold(lookup_n(257)),
                hour(),
                (Plain, true, 0),
            ),
            (
                r#"rate(m{job="x"}[12m])"#,
                Fixture::ColdLevel(lookup_n(257)),
                four_hours(),
                (Routed, true, 0),
            ),
            (
                r#"count by (i) (m{job="x"})"#,
                Fixture::Cold(lookup_n(257)),
                hour(),
                (RawLeaf, true, 0),
            ),
            // The level arm's push costs what the raw arm's costs.
            (
                "max by (i) (m)",
                Fixture::Cached(fixture_d()),
                four_hours(),
                (RawLeaf, false, 0),
            ),
            (
                "max by (i) (m)",
                Fixture::Level(fixture_d()),
                four_hours(),
                (LevelLeaf, false, 0),
            ),
        ];
        let mut failures = Vec::new();
        for (query, fixture, params, (kind, lookup, allocations)) in cases {
            let stub = match &fixture {
                Fixture::Cold(reply) | Fixture::ColdLevel(reply) => {
                    Mode::Script(vec![reply.clone()])
                }
                _ => Mode::Code(60),
            };
            let server = StubServer::start(stub);
            let cache_server = StubServer::start(Mode::Code(60));
            let engine = engine(&server, &cache_server, &fixture).await;
            let expr = pulsus_promql::parse(query).expect("parses");
            let want = vec![ChoiceCount {
                kind,
                lookup,
                allocations,
            }];
            match engine
                .shape_allocations_for(&tenant(), &expr, &params)
                .await
            {
                Ok(got) if got == want => {}
                other => failures.push(format!("{query}: {other:?}, want {want:?}")),
            }
        }
        assert!(failures.is_empty(), "T-P4b-5:\n{}", failures.join("\n"));
    }

    /// **T-P4b-5**: `choose` for a grouped instant read's selector: a level
    /// arm, over the cache's list or a lookup, at many steps or one, is the
    /// level node; the raw arm over a list is the raw push.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p4b_5_a_level_arm_is_the_level_node() {
        use ShapeKind::*;
        let cases = [
            (
                "max by (i) (m)",
                Fixture::Level(fixture_d()),
                four_hours(),
                LevelLeaf,
            ),
            (
                "max by (i) (m)",
                Fixture::Cached(fixture_d()),
                four_hours(),
                RawLeaf,
            ),
            (
                r#"count by (i) (m{job="x"})"#,
                Fixture::ColdLevel(lookup_n(257)),
                four_hours(),
                LevelLeaf,
            ),
            (
                "count by (i) (m)",
                Fixture::Level(fixture_d()),
                at(ROUTED_END),
                LevelLeaf,
            ),
        ];
        let mut failures = Vec::new();
        for (query, fixture, params, kind) in cases {
            let stub = match &fixture {
                Fixture::Cold(reply) | Fixture::ColdLevel(reply) => {
                    Mode::Script(vec![reply.clone()])
                }
                _ => Mode::Code(60),
            };
            let server = StubServer::start(stub);
            let cache_server = StubServer::start(Mode::Code(60));
            let engine = engine(&server, &cache_server, &fixture).await;
            let expr = pulsus_promql::parse(query).expect("parses");
            let want = vec![kind];
            match engine.shapes_for(&tenant(), &expr, &params).await {
                Ok(got) if got == want => {}
                other => failures.push(format!("{query} {params:?}: {other:?}, want {want:?}")),
            }
        }
        assert!(failures.is_empty(), "T-P4b-5:\n{}", failures.join("\n"));
    }

    /// **T-P4b-6**: explain-only over a level-routed list, both tenants: a
    /// grouped instant read (b13's `max by (job)`, b9's `count`) lists the
    /// level node, staged after its `rollup_route` as `pushed_aggregate`, with
    /// the three lag settings, and leaves `node 0` undetermined; a list of
    /// no series (b7e's) declines `NoSeriesListed` and lists the routed
    /// read, `selector 0` undetermined.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p4b_6_explain_only_lists_the_level_node() {
        let lag = [
            "fallback_to_stale_replicas_for_distributed_queries=1",
            "max_replica_delay_for_distributed_queries=5",
            "prefer_localhost_replica=1",
        ];
        let mut failures = Vec::new();
        for org in [None, Some("t2")] {
            let header = org.map(http::HeaderValue::from_static);
            let tenant = Tenant::from_header(header.as_ref(), false).expect("a tenant");
            for (query, node) in [
                ("max by (job) (m)", true),
                ("count(m)", true),
                (r#"count(m{i="nope"}) or vector(1)"#, false),
            ] {
                let head = format!("{query} {org:?}");
                let server = StubServer::start(Mode::Code(60));
                let cache_server = StubServer::start(Mode::Code(60));
                let mut config = cache_config();
                config.cache_max_series = 1_000;
                let cache = Arc::new(LabelCache::new(stub_client(&[&cache_server]).await, config));
                let mut index = LabelIndex::default();
                for (series, (name, labels)) in fixture_d().into_iter().enumerate() {
                    index.apply(
                        Fingerprint::from_raw(FP + 60_000 + series as u128),
                        name,
                        NOW_MS - HOUR,
                        0,
                        || {
                            LabelSet::from_normalized(
                                labels.iter().map(|(k, v)| (k.to_string(), v.clone())),
                            )
                            .0
                        },
                    );
                }
                index.sweep_time_ms = NOW_MS;
                index.covered_from_ms = NOW_MS - 24 * HOUR;
                index.generation = 1;
                *cache.tenant_cache(&tenant).write_index() = index;
                let engine =
                    MetricsEngine::new(stub_client(&[&server]).await, cache, metrics_config())
                        .with_rollup_levels(level())
                        .explain_only();
                let expr = pulsus_promql::parse(query).expect("parses");
                let got = match engine
                    .query_explain_only(&tenant, &expr, &four_hours(), None, false)
                    .await
                {
                    Ok(got) => got,
                    Err(err) => {
                        failures.push(format!("{head}: {err:?}"));
                        continue;
                    }
                };
                let names: Vec<&str> = got.explain.stages.iter().map(|s| s.name).collect();
                let undetermined = &got.explain.undetermined;
                if !server.recorded().is_empty() {
                    failures.push(format!(
                        "{head}: {} statements sent",
                        server.recorded().len()
                    ));
                }
                if node {
                    let route = names.iter().position(|n| *n == "rollup_route");
                    let fetch = got.explain.stages.iter().position(|s| {
                        s.name == "pushed_aggregate" && s.sql.contains(" AS grid_start")
                    });
                    let ok = matches!((route, fetch), (Some(r), Some(f)) if f == r + 1)
                        && !names.contains(&"rollup_piece")
                        && undetermined.len() == 1
                        && undetermined[0].starts_with("node 0: ")
                        && got.statements.len() == 1
                        && fetch
                            .is_some_and(|f| got.explain.stages[f].sql == got.statements[0].sql);
                    if !ok {
                        failures.push(format!(
                            "{head}: stages {names:?}, undetermined {undetermined:?}"
                        ));
                    }
                } else {
                    let declined = got.explain.stages.iter().any(|s| {
                        s.name == "pushed_aggregate" && s.sql == "declined: NoSeriesListed"
                    });
                    let ok = declined
                        && names.contains(&"rollup_piece")
                        && undetermined.len() == 1
                        && undetermined[0].starts_with("selector 0: ")
                        && got.statements.len() == 1;
                    if !ok {
                        failures.push(format!(
                            "{head}: stages {names:?}, undetermined {undetermined:?}"
                        ));
                    }
                }
                for statement in &got.statements {
                    let mut set: Vec<String> = statement
                        .params
                        .iter()
                        .filter(|(k, _)| lag.iter().any(|l| l.starts_with(&format!("{k}="))))
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect();
                    set.sort();
                    if set != lag {
                        failures.push(format!("{head}: settings {set:?}"));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "T-P4b-6:\n{}", failures.join("\n"));
    }

    /// **T-P4b-4 (c)**: past what explain-only reaches, C21's sequence on
    /// the stub: two level nodes (`m`'s and `n`'s), one of which counts a
    /// native histogram and declines, its routed read, then the kept node's
    /// raw re-read by its list. Each carries the three lag settings with the
    /// config's values (the query log records only the delay).
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p4b_4_the_node_and_its_reread_keep_the_lag_settings() {
        let header = vec![
            ("arm", "UInt8"),
            ("gid", "UInt32"),
            ("gi_start", "UInt32"),
            ("gi_end", "UInt32"),
            ("agg", "Float64"),
            ("flags", "UInt8"),
            ("t", "Int64"),
        ];
        let row = |arm: u8, agg: f64, at_ms: i64| {
            let mut out = vec![arm];
            for word in [0u32, 0, 0] {
                out.extend_from_slice(&word.to_le_bytes());
            }
            out.extend_from_slice(&agg.to_le_bytes());
            out.push(0);
            out.extend_from_slice(&at_ms.to_le_bytes());
            out
        };
        let hist: &'static str = Box::leak(
            format!("Array({})", super::super::render::routed::HIST_TUPLE).into_boxed_str(),
        );
        let routed = vec![
            ("arm", "UInt8"),
            ("fingerprint", "UInt128"),
            ("t", "Int64"),
            ("t_last", "Int64"),
            ("last", "Float64"),
            ("min", "Float64"),
            ("max", "Float64"),
            ("sum", "Float64"),
            ("count", "UInt32"),
            ("inc", "Float64"),
            ("flags", "UInt8"),
            ("h", hist),
            ("labels", "String"),
            ("shard", "UInt32"),
        ];
        // Whichever node is answered first is kept; the other declines.
        let kept = Reply::Rows(
            header.clone(),
            [row(0, ROUTED_END as f64, 0), row(4, 0.0, 0)].concat(),
        );
        let declined = Reply::Rows(header, row(4, 0.0, 5));
        // The declined node's routed read counts the histogram too (its
        // `hist_n` row), so it reads raw itself.
        let mut hist_n = vec![4u8];
        hist_n.extend_from_slice(&0u128.to_le_bytes());
        hist_n.extend_from_slice(&5i64.to_le_bytes());
        hist_n.extend_from_slice(&0i64.to_le_bytes());
        for _ in 0..4 {
            hist_n.extend_from_slice(&0f64.to_le_bytes());
        }
        hist_n.extend_from_slice(&0u32.to_le_bytes());
        hist_n.extend_from_slice(&0f64.to_le_bytes());
        hist_n.extend_from_slice(&[0, 0, 0]);
        hist_n.extend_from_slice(&0u32.to_le_bytes());
        let _ = (routed, hist_n, kept);
        // Issue #989 step P9: both nodes' counts see the histogram, and each
        // is pushed again raw from its list; their answers: no run.
        let server = StubServer::start(Mode::Needles {
            routes: vec![
                ("metric_samples_720s", declined),
                (
                    "'9060001'",
                    Reply::Empty(vec![
                        ("gid", "UInt32"),
                        ("gi_start", "UInt32"),
                        ("gi_end", "UInt32"),
                        ("agg", "Float64"),
                        ("flags", "UInt8"),
                    ]),
                ),
            ],
            otherwise: Reply::Empty(vec![
                ("gid", "UInt32"),
                ("gi_start", "UInt32"),
                ("gi_end", "UInt32"),
                ("agg", "UInt32"),
            ]),
        });
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = engine(&server, &cache_server, &Fixture::Level(fixture_d())).await;
        let expr = pulsus_promql::parse("max by (job) (m) or count(n)").expect("parses");
        let got = engine.query(&tenant(), &expr, &four_hours()).await;
        let sent: Vec<(String, Vec<String>)> = server
            .recorded()
            .into_iter()
            .map(|request| {
                let mut set: Vec<String> = request
                    .url_pairs()
                    .into_iter()
                    .filter(|(key, _)| {
                        [
                            "max_replica_delay_for_distributed_queries",
                            "fallback_to_stale_replicas_for_distributed_queries",
                            "prefer_localhost_replica",
                        ]
                        .contains(&key.as_str())
                    })
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect();
                set.sort();
                (request.text(), set)
            })
            .collect();
        let kind = |sql: &str| {
            if sql.contains(" AS grid_start") && !sql.contains("metric_samples_720s") {
                "raw push"
            } else if sql.contains(" AS grid_start") {
                "node"
            } else if sql.contains(") AS hist_n") && sql.contains("metric_samples_720s") {
                "routed list"
            } else if sql.starts_with("SELECT arm, fingerprint, t, t_last") {
                "re-read list"
            } else {
                "other"
            }
        };
        let kinds: Vec<&str> = sent.iter().map(|(q, _)| kind(q)).collect();
        let lag = [
            "fallback_to_stale_replicas_for_distributed_queries=1",
            "max_replica_delay_for_distributed_queries=5",
            "prefer_localhost_replica=1",
        ];
        let mut failures = Vec::new();
        if let Err(err) = &got {
            failures.push(format!("the query: {err:?}"));
        }
        let mut tail = kinds.get(2..).unwrap_or_default().to_vec();
        tail.sort_unstable();
        if kinds.len() != 4 || kinds[..2] != ["node", "node"] || tail != ["raw push", "raw push"] {
            failures.push(format!("sent {kinds:?}"));
        }
        // Each keeps the three: every one names its series as a literal set.
        for (query, set) in &sent {
            if set != &lag {
                failures.push(format!("{}: {set:?}", kind(query)));
            }
        }
        assert!(failures.is_empty(), "T-P4b-4 (c):\n{}", failures.join("\n"));
    }

    /// **T4-7**: a raw range whose naming lists no series sends nothing: no
    /// lookup, and no node statement (the raw side's listed count is 0).
    #[tokio::test(flavor = "multi_thread")]
    async fn t4_7_an_empty_raw_range_sends_no_statement() {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let before = server.answered();
        let engine = engine(&server, &cache_server, &Fixture::Cached(fixture_d())).await;
        let query = r#"sum(rate(m{i="none"}[5m]))"#;
        let expr = pulsus_promql::parse(query).expect("parses");
        let got = engine.query(&tenant(), &expr, &hour()).await;
        assert!(
            matches!(&got, Ok((crate::QueryResult::Matrix(v), _)) if v.is_empty()),
            "{query}: {got:?}"
        );
        assert_eq!(server.answered(), before, "{query}: no statement");
    }

    /// **T5-6 (d)** (issue #989 step 5.1, review note 2): a name-less range
    /// node over one series and one data row answers that row. Its series are
    /// looked up first (step P8a), and their number held to the cap there.
    #[tokio::test(flavor = "multi_thread")]
    async fn t5_6_d_a_name_less_range_node_is_looked_up_and_answers() {
        fn row(out: &mut Vec<u8>, gid: &[(&str, &str)], gi: u32, agg: f64) {
            out.push(gid.len() as u8);
            for (key, text) in gid {
                out.push(key.len() as u8);
                out.extend_from_slice(key.as_bytes());
                out.push(text.len() as u8);
                out.extend_from_slice(text.as_bytes());
            }
            out.extend_from_slice(&gi.to_le_bytes());
            out.push(0); // not NULL
            out.extend_from_slice(&agg.to_le_bytes());
        }
        let mut rows = Vec::new();
        row(&mut rows, &[], 0, 5.0);
        let server = StubServer::start(Mode::Script(vec![Reply::Rows(
            vec![
                ("gid", "Array(Tuple(String, String))"),
                ("gi", "UInt32"),
                ("agg", "Nullable(Float64)"),
            ],
            rows,
        )]));
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = engine(&server, &cache_server, &Fixture::Cached(fixture_d())).await;
        let query = r#"sum(rate({i="1"}[5m]))"#;
        let expr = pulsus_promql::parse(query).expect("parses");
        let got = engine.query(&tenant(), &expr, &hour()).await;
        assert!(
            matches!(&got, Ok((crate::QueryResult::Matrix(v), _)) if v.len() == 1),
            "{query}: {got:?}"
        );
        assert_eq!(
            server.answered(),
            2,
            "{query}: the lookup, then its statement"
        );
    }

    /// Step 9b-1: the two tenants every witness runs in.
    const ORGS: [Option<&str>; 2] = [None, Some("t2")];

    /// Step 9b-1: the first 16 hex digits of `text`'s sha256.
    fn digest(text: &str) -> String {
        use sha2::Digest;
        sha2::Sha256::digest(text.as_bytes())
            .iter()
            .take(8)
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    /// Step 9b-1: an explain, whole, as lines: each stage `name[text]` and
    /// its note (`{:?}`, so none and empty differ) after a tab, a stage
    /// whose text is the k-th of `texts` written `name[=k]`, any other
    /// statement `name[#digest]`; then its result type, its routing, its rollup and
    /// fetch-started flags, a digest of its plan shapes, and each
    /// undetermined entry.
    fn explain_lines(explain: &crate::logql::PlanExplain, texts: &[String]) -> Vec<String> {
        let mut out: Vec<String> = explain
            .stages
            .iter()
            .map(|stage| {
                let text = match texts.iter().position(|t| *t == stage.sql) {
                    Some(k) => format!("={k}"),
                    None if ["SELECT", "WITH", "("]
                        .iter()
                        .any(|p| stage.sql.starts_with(p)) =>
                    {
                        format!("#{}", digest(&stage.sql))
                    }
                    None => stage.sql.clone(),
                };
                format!("{}[{text}]\t{:?}", stage.name, stage.note)
            })
            .collect();
        out.push(format!(
            "result_type {} routing {:?}",
            explain.result_type, explain.routing
        ));
        out.push(format!(
            "rollup {} fetch_started {} plans #{}",
            explain.rollup,
            explain.fetch_started,
            digest(&format!("{:?} {:?}", explain.plan, explain.plans))
        ));
        out.extend(
            explain
                .undetermined
                .iter()
                .map(|u| format!("undetermined\t{u}")),
        );
        out
    }

    /// Step 9b-1: an explain-only run of `query` over `residents` in tenant
    /// `org`, under statement cap `cap` when given. The statements it
    /// lists (sorted by text), each as `(escaped length, digest of its
    /// text and its settings, sorted, all but `query_id`)`; then its
    /// explain whole ([`explain_lines`], against the listed texts). No
    /// request, `SELECT 1` included, reaches either stub during the run
    /// (asserted).
    async fn capped(
        query: &str,
        residents: Vec<Resident>,
        params: &MetricQueryParams,
        org: Option<&'static str>,
        cap: Option<u64>,
    ) -> (Vec<(usize, String)>, Vec<String>) {
        let header = org.map(http::HeaderValue::from_static);
        let tenant = Tenant::from_header(header.as_ref(), false).expect("a tenant");
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = MetricsEngine::new(
            stub_client(&[&server]).await,
            cache_in(&cache_server, residents, &tenant).await,
            metrics_config(),
        )
        .explain_only();
        let engine = match cap {
            Some(c) => engine.with_statement_cap(c),
            None => engine,
        };
        let expr = pulsus_promql::parse(query).expect("parses");
        let before = (server.arrived(), cache_server.arrived());
        let got = engine
            .query_explain_only(&tenant, &expr, params, None, false)
            .await
            .unwrap_or_else(|err| panic!("{query} {org:?} {cap:?}: {err:?}"));
        assert_eq!(
            (server.arrived(), cache_server.arrived()),
            before,
            "{query}: a request reached a stub"
        );
        let statements = got
            .statements
            .iter()
            .map(|statement| {
                // The request's own id is the one parameter a run draws;
                // the parameters' order is a map's, so they are sorted.
                let mut settings: Vec<String> = statement
                    .params
                    .iter()
                    .filter(|(k, _)| k != "query_id")
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect();
                settings.sort();
                let text = format!("{}\n{}", statement.sql, settings.join("&"));
                (statement.sql.replace('?', "??").len(), digest(&text))
            })
            .collect();
        let texts: Vec<String> = got.statements.iter().map(|w| w.sql.clone()).collect();
        (statements, explain_lines(&got.explain, &texts))
    }

    /// Step 9b-1: the statements a run lists, `(escaped length, digest)`.
    type Listed = &'static [(usize, &'static str)];

    /// Step 9b-1: what `capped` gives for `query` in each tenant at each cap:
    /// `(org, cap, statements, stages)`, `None` uncapped.
    type Want = [WantRow];
    type WantRow = (
        Option<&'static str>,
        Option<u64>,
        Listed,
        &'static [&'static str],
    );

    async fn check(
        query: &str,
        residents: fn() -> Vec<Resident>,
        params: &MetricQueryParams,
        want: &Want,
    ) {
        let mut failures = Vec::new();
        for (org, cap, statements, stages) in want {
            let (got, got_stages) = capped(query, residents(), params, *org, *cap).await;
            let want_statements: Vec<(usize, String)> = statements
                .iter()
                .map(|(l, d)| (*l, d.to_string()))
                .collect();
            if got != want_statements || got_stages != *stages {
                failures.push(format!("{org:?} {cap:?}: {got:?} {got_stages:#?}"));
            }
        }
        assert!(failures.is_empty(), "{query}:\n{}", failures.join("\n"));
    }

    const ROUTING: &str = "result_type metrics routing Some(RoutingDecision { chosen: Raw, reason: \"no rollup levels\" })";
    /// **T9b1-1**: a listed grouped instant (C1 case 7's query) has one form,
    /// whose text names no series, accepted at any text length, being sent
    /// beside its table.
    #[tokio::test(flavor = "multi_thread")]
    async fn t9b1_1_a_listed_instant_has_one_form_at_any_length() {
        let stages: &[&str] = &[
            "series_resolution[label cache: 4 matching series]\tNone",
            "pushed_aggregate[=0]\tSome(\"max by (i); the last reading within 5m; the series are sent \
             beside the statement as an external table: ids_lhs (4 rows)\")",
            ROUTING,
            "rollup false fetch_started true plans #023d12d450232d45",
        ];
        let want = one_form(
            &[(1885, "60526d683943a692")],
            &[(1889, "544695420494a01f")],
            stages,
        );
        check(r#"max by (i) (g{job="x"})"#, g_series, &at(NOW_MS), &want).await;
    }

    /// The same `stages` and statement, `sent` in the empty tenant and
    /// `sent_t2` in `t2`, uncapped, at the statement's length and at 1.
    fn one_form(sent: Listed, sent_t2: Listed, stages: &'static [&'static str]) -> [WantRow; 6] {
        let rows = |org, sent: Listed| {
            [None, Some(sent[0].0 as u64), Some(1)].map(|cap| (org, cap, sent, stages))
        };
        let ([a, b, c], [d, e, f]) = (rows(None, sent), rows(Some("t2"), sent_t2));
        [a, b, c, d, e, f]
    }

    const GROUPS: &str = "series_resolution[label cache: 400 matching series across 2 metric names \
         (name-less selector fan-out, cap 1000)]\tNone";
    const GROUPS_DECLINED: &[&str] = &[
        "pushed_aggregate[declined: Function]\t\
         Some(\"issue #579: this node is evaluated over the sample fetch\")",
        GROUPS,
        "sample_fetch[=1]\tNone",
        "hist_sample_fetch[=0]\tNone",
        ROUTING,
        "rollup false fetch_started true plans #7c22f34458ccf78c",
    ];

    /// **T9b1-2**: a name-less grouped instant (T4-1 case 14's query): one
    /// form at any length, as T9b1-1.
    #[tokio::test(flavor = "multi_thread")]
    async fn t9b1_2_a_groups_instant_has_one_form_at_any_length() {
        let stages: &[&str] = &[
            GROUPS,
            "pushed_aggregate[=0]\tSome(\"count; the last reading within 5m; the series are sent \
             beside the statement as an external table: ids_lhs (400 rows)\")",
            ROUTING,
            "rollup false fetch_started true plans #811848fb8e7f3043",
        ];
        let want = one_form(
            &[(1746, "7688fe066e690e3d")],
            &[(1750, "9cdff966715e9759")],
            stages,
        );
        check(r#"count({__name__=~"m|n"})"#, fixture_d, &at(NOW_MS), &want).await;
    }

    /// **T9b1-3**: a listed grouped instant whose list holds no series is
    /// staged with no statement: its shape is the listed instant; no
    /// request (`SELECT 1` included) reaches either stub while its shape
    /// is chosen and while it is answered plain and explained; the answer
    /// is the empty vector and the charge 0; explain-only lists no
    /// statement and the explained explain is fixed whole; both tenants.
    /// Staged, it keeps two listed reads beside it apart, as any staged
    /// node does: `… or m{i="1"} or m{i="2"}` lists two statements where
    /// the same two reads alone list one merged statement.
    #[tokio::test(flavor = "multi_thread")]
    async fn t9b1_3_a_listed_instant_with_no_series_sends_nothing() {
        let query = r#"count(m{i="none"})"#;
        let expr = pulsus_promql::parse(query).expect("parses");
        let only: &[&str] = &[
            "series_resolution[label cache: 0 matching series]\tNone",
            ROUTING,
            "rollup false fetch_started true plans #5319210a0fc63fb6",
        ];
        check(
            query,
            fixture_d,
            &at(NOW_MS),
            &[(None, None, &[], only), (Some("t2"), None, &[], only)],
        )
        .await;
        // Explained, the same explain as explain-only.
        let explained_want = only;
        for org in ORGS {
            let header = org.map(http::HeaderValue::from_static);
            let tenant = Tenant::from_header(header.as_ref(), false).expect("a tenant");
            let server = StubServer::start(Mode::Code(60));
            let cache_server = StubServer::start(Mode::Code(60));
            let engine = MetricsEngine::new(
                stub_client(&[&server]).await,
                cache_in(&cache_server, fixture_d(), &tenant).await,
                metrics_config(),
            );
            let before = (server.arrived(), cache_server.arrived());
            let shapes = engine
                .shapes_for(&tenant, &expr, &at(NOW_MS))
                .await
                .expect("shapes");
            assert_eq!(shapes, vec![ShapeKind::RawLeaf], "{org:?}");
            let (plain, _, facts) = engine
                .query_with_facts(&tenant, &expr, &at(NOW_MS))
                .await
                .expect("plain");
            assert!(
                matches!(&plain, crate::QueryResult::Vector(v) if v.is_empty()),
                "{org:?}: {plain:?}"
            );
            assert_eq!(facts.charged_samples, 0, "{org:?}: the charge");
            let (got, _, explain) = engine
                .query_explained(&tenant, &expr, &at(NOW_MS))
                .await
                .expect("explained");
            assert!(
                matches!(&got, crate::QueryResult::Vector(v) if v.is_empty()),
                "{org:?}: {got:?}"
            );
            assert_eq!(explain_lines(&explain, &[]), explained_want, "{org:?}");
            assert_eq!(
                (server.arrived(), cache_server.arrived()),
                before,
                "{org:?}: a request"
            );
            let merged = |query: &'static str| {
                let tenant = tenant.clone();
                async move {
                    let quiet = StubServer::start(Mode::Code(60));
                    let expr = pulsus_promql::parse(query).expect("parses");
                    let engine = MetricsEngine::new(
                        stub_client(&[&quiet]).await,
                        cache_in(&quiet, fixture_d(), &tenant).await,
                        metrics_config(),
                    )
                    .explain_only();
                    let before = quiet.arrived();
                    let listed = engine
                        .query_explain_only(&tenant, &expr, &at(NOW_MS), None, false)
                        .await
                        .expect("explain-only")
                        .statements
                        .len();
                    assert_eq!(quiet.arrived(), before, "{query}: a request");
                    listed
                }
            };
            assert_eq!(
                (
                    merged(r#"count(m{i="none"}) or m{i="1"} or m{i="2"}"#).await,
                    merged(r#"m{i="1"} or m{i="2"}"#).await
                ),
                (2, 1),
                "{org:?}: a staged node keeps the reads apart"
            );
        }
    }

    /// **T9b1-5**: an aggregate read in, over the fan-out's two statements.
    /// At this cap (7,531; 7,535 in `t2`) `sum(exp({__name__=~"m|n"}))`, whose
    /// node is declined by its function, sends them, each answered by the
    /// stub: the float one with one sample of `m` series 0 and one of `n`
    /// series 200, the histogram one with one sample of `n` series 201, each
    /// at `NOW_MS - 1 min`. Plain and explained, both tenants: the answer is
    /// one sample of value 2 (bits), `exp` having no histogram, no labels; the
    /// charge is 3 (plain: its figure; both: a budget of 3 answers, 2
    /// refuses); the statements sent (sorted) equal, by text and settings
    /// without `query_id`, the ones the same request lists explain-only; the
    /// explained explain is fixed whole; no request reaches the cache's stub
    /// during the request.
    #[tokio::test(flavor = "multi_thread")]
    async fn t9b1_5_the_fan_out_after_a_decline_is_sent_and_answers() {
        let mut floats = Vec::new();
        for series_offset in [0u128, 200] {
            floats.extend_from_slice(&(FP + 60_000 + series_offset).to_le_bytes());
            floats.extend_from_slice(&(NOW_MS - 60_000).to_le_bytes());
            floats.extend_from_slice(&0.0f64.to_le_bytes());
        }
        let floats = Reply::Rows(
            vec![
                ("fingerprint", "UInt128"),
                ("unix_milli", "Int64"),
                ("value", "Float64"),
            ],
            floats,
        );
        // One histogram sample: schema 0, zero threshold 0, zero count 0,
        // count 1, sum 1, six empty span and bucket arrays, no custom
        // values, reset hint 0.
        let mut hist = Vec::new();
        hist.extend_from_slice(&(FP + 60_000 + 201).to_le_bytes());
        hist.extend_from_slice(&(NOW_MS - 60_000).to_le_bytes());
        hist.push(0);
        hist.extend_from_slice(&0f64.to_le_bytes());
        hist.extend_from_slice(&0u64.to_le_bytes());
        hist.extend_from_slice(&1u64.to_le_bytes());
        hist.extend_from_slice(&1f64.to_le_bytes());
        hist.extend_from_slice(&[0; 7]);
        hist.push(0);
        let hists = Reply::Rows(
            vec![
                ("fingerprint", "UInt128"),
                ("unix_milli", "Int64"),
                ("schema", "Int8"),
                ("zero_threshold", "Float64"),
                ("zero_count", "UInt64"),
                ("count", "UInt64"),
                ("sum", "Float64"),
                ("pos_span_offsets", "Array(Int32)"),
                ("pos_span_lengths", "Array(UInt32)"),
                ("pos_bucket_deltas", "Array(Int64)"),
                ("neg_span_offsets", "Array(Int32)"),
                ("neg_span_lengths", "Array(UInt32)"),
                ("neg_bucket_deltas", "Array(Int64)"),
                ("custom_values", "Array(Float64)"),
                ("counter_reset_hint", "UInt8"),
            ],
            hist,
        );
        let query = r#"sum(exp({__name__=~"m|n"}))"#;
        let expr = pulsus_promql::parse(query).expect("parses");
        // A statement's text and its settings, sorted, all but `query_id`.
        let keyed = |sql: &str, params: &mut dyn Iterator<Item = (String, String)>| {
            let mut settings: Vec<String> = params
                .filter(|(k, _)| k != "query_id" && k != "query")
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            settings.sort();
            format!("{sql}\n{}", settings.join("&"))
        };
        let explained_want: &[&str] = GROUPS_DECLINED;
        let mut failures = Vec::new();
        for (org, cap, listed) in [
            (None, 7_531, [4_784, 4_621]),
            (Some("t2"), 7_535, [4_786, 4_623]),
        ] {
            let header = org.map(http::HeaderValue::from_static);
            let tenant = Tenant::from_header(header.as_ref(), false).expect("a tenant");
            // The listing, whole: the statements this request sends.
            let quiet = StubServer::start(Mode::Code(60));
            let engine = MetricsEngine::new(
                stub_client(&[&quiet]).await,
                cache_in(&quiet, fixture_d(), &tenant).await,
                metrics_config(),
            )
            .explain_only()
            .with_statement_cap(cap);
            let before = quiet.arrived();
            let withheld = engine
                .query_explain_only(&tenant, &expr, &at(NOW_MS), None, false)
                .await
                .expect("explain-only");
            assert_eq!(quiet.arrived(), before, "{org:?}: explain-only sent");
            let lens: Vec<usize> = withheld
                .statements
                .iter()
                .map(|w| w.sql.replace('?', "??").len())
                .collect();
            assert_eq!(lens, listed, "{org:?}: the listing");
            let mut texts: Vec<String> =
                withheld.statements.iter().map(|w| w.sql.clone()).collect();
            texts.sort();
            let mut want: Vec<String> = withheld
                .statements
                .iter()
                .map(|w| keyed(&w.sql, &mut w.params.iter().cloned()))
                .collect();
            want.sort();
            for (explained, budget) in [(false, 3), (true, 3), (false, 2), (true, 2)] {
                let server = StubServer::start(Mode::Needles {
                    routes: vec![("metric_hist_samples", hists.clone())],
                    otherwise: floats.clone(),
                });
                let cache_server = StubServer::start(Mode::Code(60));
                let config = super::super::exec::MetricsConfig {
                    max_samples: budget,
                    ..metrics_config()
                };
                let engine = MetricsEngine::new(
                    stub_client(&[&server]).await,
                    cache_in(&cache_server, fixture_d(), &tenant).await,
                    config,
                )
                .with_statement_cap(cap);
                let head = format!("{org:?} explained {explained} budget {budget}");
                let (a_before, b_before) = (server.arrived(), cache_server.arrived());
                let got = if explained {
                    engine
                        .query_explained(&tenant, &expr, &at(NOW_MS))
                        .await
                        .map(|(got, _, explain)| (got, None, Some(explain)))
                } else {
                    engine
                        .query_with_facts(&tenant, &expr, &at(NOW_MS))
                        .await
                        .map(|(got, _, facts)| (got, Some(facts.charged_samples), None))
                };
                if cache_server.arrived() != b_before {
                    failures.push(format!("{head}: the cache's stub was asked"));
                }
                if budget == 2 {
                    if !matches!(
                        &got,
                        Err(crate::ReadError::QueryTooBroad(
                            crate::logql::error::TooBroadReason::MetricSamples { cap: 2 }
                        ))
                    ) {
                        failures.push(format!("{head}: {got:?}, want the sample cap of 2"));
                    }
                    continue;
                }
                // The fan-out's two statements and nothing else, `SELECT 1`
                // included.
                if server.arrived() - a_before != 2 {
                    failures.push(format!("{head}: {} requests", server.arrived() - a_before));
                }
                let (got, charged, explain) = match got {
                    Ok(got) => got,
                    Err(err) => {
                        failures.push(format!("{head}: {err:?}"));
                        continue;
                    }
                };
                let answer: Vec<(usize, u64)> = match &got {
                    crate::QueryResult::Vector(v) => v
                        .iter()
                        .map(|s| (s.labels.len(), s.value.to_bits()))
                        .collect(),
                    other => panic!("{head}: {other:?}"),
                };
                let mut sent: Vec<String> = server
                    .recorded()
                    .into_iter()
                    .map(|r| keyed(&r.text(), &mut r.url_pairs().into_iter()))
                    .collect();
                sent.sort();
                if answer != [(0, 2.0f64.to_bits())] {
                    failures.push(format!("{head}: answer {answer:?}"));
                }
                if sent != want {
                    failures.push(format!("{head}: sent {sent:#?}\nwant {want:#?}"));
                }
                if charged.is_some_and(|c| c != 3) {
                    failures.push(format!("{head}: charged {charged:?}"));
                }
                if let Some(stages) = explain
                    && explain_lines(&stages, &texts) != explained_want
                {
                    failures.push(format!(
                        "{head}: explain {:#?}",
                        explain_lines(&stages, &texts)
                    ));
                }
            }
        }
        assert!(failures.is_empty(), "T9b1-5:\n{}", failures.join("\n"));
    }

    /// **T9b1-4**: a raw range over a listed side (T4-1 case 2's query) has
    /// one form, whose text names no series: 4,315 bytes (4,319 in `t2`),
    /// accepted at any text length, being sent beside its table (step P8a);
    /// no decline recorded; the node's undetermined entry in every row.
    #[tokio::test(flavor = "multi_thread")]
    async fn t9b1_4_a_raw_range_has_one_form_at_any_length() {
        let stages: &[&str] = &[
            "series_resolution[label cache: 200 matching series]\tNone",
            "pushed_aggregate[=0]\tSome(\"sum; rate[5m]; the series are sent beside the statement as an \
             external table: ids_lhs (200 rows)\")",
            ROUTING,
            "rollup false fetch_started true plans #a567a3c5f03c2f8e",
            "undetermined\tnode 0: its selectors are read again if this statement's rows decline it",
        ];
        let sent: Listed = &[(4315, "e583a185139c699d")];
        let sent_t2: Listed = &[(4319, "fedb764126c698c8")];
        let want: &Want = &[
            (None, None, sent, stages),
            (None, Some(4_858), sent, stages),
            (None, Some(1), sent, stages),
            (Some("t2"), None, sent_t2, stages),
            (Some("t2"), Some(4_862), sent_t2, stages),
            (Some("t2"), Some(1), sent_t2, stages),
        ];
        check("sum(rate(m[5m]))", fixture_d, &hour(), want).await;
    }
}

/// Issue #989 step 5.3 (T5-13): the settings each exemplar statement is
/// sent with, as the stub receives them.
mod exemplar_settings {
    use super::*;
    use crate::metrics::stub_server::Reply;

    /// A RowBinary length.
    fn leb(out: &mut Vec<u8>, mut left: usize) {
        loop {
            let byte = (left & 0x7f) as u8;
            left >>= 7;
            if left == 0 {
                out.push(byte);
                return;
            }
            out.push(byte | 0x80);
        }
    }

    /// **T5-13**: a count of 2 sends the rows statement, and its one row
    /// sends the series statement; each is sent the base's settings.
    #[tokio::test(flavor = "multi_thread")]
    async fn t5_13_each_exemplar_statement_is_sent_its_settings() {
        use super::super::matcher::DataWindow;
        let window = DataWindow {
            start_ms: NOW_MS - 3_600_000,
            end_ms: NOW_MS,
        };
        let mut count = Vec::new();
        count.extend_from_slice(&2u64.to_le_bytes());
        count.extend_from_slice(&(NOW_MS - 1_000).to_le_bytes());
        count.extend_from_slice(&(NOW_MS - 500).to_le_bytes());
        let mut row = Vec::new();
        row.extend_from_slice(&9_000_001u128.to_le_bytes());
        row.extend_from_slice(&(NOW_MS - 1_000).to_le_bytes());
        row.extend_from_slice(&1.0f64.to_le_bytes());
        row.extend_from_slice(&[1u8; 16]);
        row.extend_from_slice(&[2u8; 8]);
        leb(&mut row, 2);
        row.extend_from_slice(b"{}");
        let server = StubServer::start(Mode::Script(vec![
            Reply::Rows(
                vec![("n", "UInt64"), ("lo", "Int64"), ("hi", "Int64")],
                count,
            ),
            Reply::Rows(
                vec![
                    ("fingerprint", "UInt128"),
                    ("unix_milli", "Int64"),
                    ("value", "Float64"),
                    ("trace_id", "FixedString(16)"),
                    ("span_id", "FixedString(8)"),
                    ("labels", "String"),
                ],
                row,
            ),
            Reply::Empty(vec![
                ("fingerprint", "UInt128"),
                ("series_name", "String"),
                ("series_labels", "String"),
            ]),
        ]));
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = engine(&server, &cache_server).await;
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let from = server.recorded().len();
        let got = engine.exemplars(&tenant, &filters("m"), window).await;
        assert!(got.is_ok(), "{got:?}");
        let sent: Vec<Vec<(String, String)>> = server.recorded()[from..]
            .iter()
            .map(|request| {
                let mut pairs: Vec<(String, String)> = request
                    .url_pairs()
                    .into_iter()
                    .filter(|(k, _)| k != "query_id" && k != "log_comment")
                    .collect();
                pairs.sort();
                pairs
            })
            .collect();
        let want: Vec<Vec<(String, String)>> = T5_13
            .iter()
            .map(|pairs| {
                let mut text: Vec<(String, String)> = pairs
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
                text.sort();
                text
            })
            .collect();
        assert_eq!(sent, want, "count, rows and series statements");
        let has = |i: usize, k: &str| sent[i].iter().any(|(key, _)| key == k);
        assert!(!has(0, "max_result_bytes"), "the count has no byte ceiling");
        for key in [
            "max_rows_to_group_by",
            "group_by_overflow_mode",
            "max_result_bytes",
            "result_overflow_mode",
            "max_block_size",
        ] {
            assert!(has(1, key), "rows: `{key}`");
        }
        for key in ["max_result_bytes", "result_overflow_mode", "max_block_size"] {
            assert!(has(2, key), "series: `{key}`");
        }
    }

    /// T5-13: the base's settings per statement (b1b47f06, whose settings
    /// are 5395d7e3's), sorted, `query_id` and `log_comment` left out.
    const T5_13: &[&[(&str, &str)]] = &[
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("group_by_overflow_mode", "throw"),
            ("join_algorithm", "hash"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "65409"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("group_by_overflow_mode", "throw"),
            ("join_algorithm", "hash"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "4096"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("max_result_bytes", "268435456"),
            ("max_rows_to_group_by", "100000"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
        &[
            ("compress", "1"),
            ("database", "default"),
            ("default_format", "RowBinaryWithNamesAndTypes"),
            ("distinct_overflow_mode", "throw"),
            ("distributed_group_by_no_merge", "0"),
            ("empty_result_for_aggregation_by_empty_set", "0"),
            ("enable_parallel_replicas", "0"),
            ("group_by_overflow_mode", "throw"),
            ("join_algorithm", "hash"),
            ("join_overflow_mode", "throw"),
            ("max_block_size", "4096"),
            ("max_bytes_before_external_group_by", "0"),
            ("max_execution_time", "5.000"),
            ("max_memory_usage", "8589934592"),
            ("max_parallel_replicas", "1"),
            ("max_query_size", "8388608"),
            ("max_result_bytes", "268435456"),
            ("network_compression_method", "lz4"),
            ("optimize_empty_string_comparisons", "0"),
            ("optimize_skip_unused_shards", "0"),
            ("read_overflow_mode", "throw"),
            ("read_overflow_mode_leaf", "throw"),
            ("result_overflow_mode", "throw"),
            ("set_overflow_mode", "throw"),
            ("skip_unavailable_shards", "0"),
            (
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            ),
            ("sort_overflow_mode", "throw"),
            ("timeout_overflow_mode", "throw"),
            ("timeout_overflow_mode_leaf", "throw"),
            ("transfer_overflow_mode", "throw"),
        ],
    ];
}

/// **T63c-2** (issue #989 step 6.3c): the request's tenant goes from the
/// `Front` to the compiled query, and through the production path every
/// withheld statement of C1 cases 1, 8 (a filled range) and 14 (a lookup,
/// then a level push) in tenant `t2` reads it; case 8 keeps its filled
/// range's read grid (`720000 AS grid_step`, `11 AS grid_n`). The shared
/// build marker's `org_id = ''` is no request data and is left out.
#[tokio::test(flavor = "multi_thread")]
async fn t63c_2_the_compiled_query_carries_the_requests_tenant() {
    use super::compiled::{Front, MemoryMode};
    use super::compiler_baseline_tests::{case_engine, cases, tenant};
    use super::render::tenancy::SHARED_MARKERS;
    let t2 = tenant("t2");
    let org = regex::Regex::new(r"org_id = '([^']*)'").expect("a pattern");
    let mut failures = Vec::new();
    for id in ["1", "8", "14"] {
        let case = cases().into_iter().find(|c| c.id == id).expect("a C1 case");
        let (_a, _b, engine) = case_engine(&case, "t2").await;
        let expr = pulsus_promql::parse(case.query).expect("parses");
        // The handoff: a `Front` for `t2` gives a compiled query for `t2`.
        let whole = engine.compile_whole(&expr, &case.params);
        let front = engine.compile_front(&t2, &expr, &whole, &case.params, MemoryMode::Off);
        let Front {
            grid,
            tenant,
            planned,
            ..
        } = front;
        let cq = engine.compile(grid, tenant, planned.expect("the case plans"));
        if cq.tenant().as_str() != "t2" {
            failures.push(format!(
                "case {id}: the compiled query's tenant is {:?}",
                cq.tenant().as_str()
            ));
        }
        // End to end, through `query_inner_facts`.
        let answer = engine
            .query_explain_only_whole(
                &t2,
                &expr,
                &engine.compile_whole(&expr, &case.params),
                &case.params,
                None,
                false,
            )
            .await
            .expect("an explain-only answer");
        if answer.statements.is_empty() {
            failures.push(format!("case {id}: no statement"));
        }
        for text in &answer.statements {
            let data = text.sql.replace(SHARED_MARKERS, "");
            let orgs: Vec<&str> = org
                .captures_iter(&data)
                .map(|c| c.get(1).expect("the literal").as_str())
                .collect();
            if orgs.is_empty() || orgs.iter().any(|o| *o != "t2") {
                failures.push(format!("case {id}: a statement reads tenants {orgs:?}"));
            }
        }
        if id == "8"
            && !answer
                .statements
                .iter()
                .any(|s| s.sql.contains("720000 AS grid_step") && s.sql.contains("11 AS grid_n"))
        {
            failures.push("case 8: the filled range's read grid is gone".to_string());
        }
    }
    assert!(failures.is_empty(), "T63c-2:\n{}", failures.join("\n"));
}

// -- issue #1171: what stands inside a window is read as a chart ------------

mod inner_charts {
    use std::sync::Arc;
    use std::time::Duration;

    use pulsus_clickhouse::ChError;
    use pulsus_clickhouse::request_memory::{self, RequestMemory, Requests};
    use pulsus_clickhouse::request_record::{self, RequestRecord};
    use pulsus_promql::Annotations;

    use super::super::exec::{MetricQueryParams, MetricsEngine};
    use super::super::explain::STOPPED_ENTRY;
    use super::super::read_cache_stub_tests::metrics_config;
    use super::super::rollup::{Level, LevelSlot, Levels};
    use super::super::stub_server::{Mode, Reply, StubServer};
    use super::split_lookup::{
        FP, cache_of, engine_over, leb, paired_rows, routed_header, since, string, tenant,
    };
    use crate::logql::explain::PlanExplain;
    use crate::logql::plan::RouteChoice;
    use crate::{QueryResult, ReadError};

    const MINUTE: i64 = 60_000;
    const HOUR: i64 = 60 * MINUTE;
    /// 2025-12-06 05:36 UTC, where a bucket of 12 minutes ends.
    const AT: i64 = 1_764_999_360_000;
    /// The last multiple of five minutes before it.
    const LAST: i64 = AT - MINUTE;
    /// So many series of `m`, and one of `k`.
    const SERIES: usize = 200;

    /// The ID of the resident `number`.
    fn id_of(number: usize) -> u128 {
        FP + 60_000 + number as u128
    }

    fn now() -> MetricQueryParams {
        MetricQueryParams {
            start_ms: AT,
            end_ms: AT,
            step_ms: 0,
            peer_view: None,
        }
    }

    /// An engine over `server` whose label cache holds [`SERIES`] series of
    /// `m`, and one each of `n` and `k` after them.
    async fn engine(server: &StubServer, cache_server: &StubServer) -> MetricsEngine {
        let mut residents: Vec<(&str, usize)> = (0..SERIES).map(|number| ("m", number)).collect();
        residents.extend([("n", SERIES), ("k", SERIES + 1)]);
        let cache = cache_of(cache_server, &residents, 10_000).await;
        engine_over(server, cache, metrics_config()).await
    }

    /// [`engine`] with one level, of 60 seconds, for every range.
    async fn engine_with_a_level(server: &StubServer, cache_server: &StubServer) -> MetricsEngine {
        let slot = LevelSlot::new();
        slot.set(Levels {
            levels: vec![Level {
                res_ms: MINUTE,
                table: "metric_samples_60s".to_string(),
                from_ms: 0,
            }],
            shards: 1,
            counter_buckets: 0,
        });
        engine(server, cache_server)
            .await
            .with_rollup_levels(Arc::new(slot))
    }

    /// Rows of a read at a level: `(arm, series, time, value, rows, shard)`.
    fn level_rows(rows: &[(u8, u128, i64, f64, u32, u32)]) -> Reply {
        let mut out = Vec::new();
        for &(arm, id, at_ms, value, count, shard) in rows {
            out.push(arm);
            out.extend_from_slice(&id.to_le_bytes());
            out.extend_from_slice(&at_ms.to_le_bytes());
            out.extend_from_slice(&at_ms.to_le_bytes());
            for column in [value; 4] {
                out.extend_from_slice(&column.to_le_bytes());
            }
            out.extend_from_slice(&count.to_le_bytes());
            out.extend_from_slice(&0_f64.to_le_bytes());
            out.push(0);
            leb(&mut out, 0);
            string(&mut out, "");
            out.extend_from_slice(&shard.to_le_bytes());
        }
        Reply::Rows(routed_header(), out)
    }

    /// The level is built to [`LAST`], and `series` has `value` in its last
    /// bucket.
    fn from_the_level(series: usize, value: f64) -> Reply {
        level_rows(&[
            (0, 0, LAST, 0., 0, 1),
            (0, id_of(series), LAST, value, 1, 0),
        ])
    }

    /// The metric has a histogram, so its samples came: one of `value`.
    fn from_the_samples(series: usize, value: f64) -> Reply {
        level_rows(&[(3, id_of(series), LAST, value, 0, 0), (4, 0, 1, 0., 0, 0)])
    }

    fn names(explain: &PlanExplain) -> Vec<&str> {
        explain.stages.iter().map(|stage| stage.name).collect()
    }

    const OF_M: &str = "max_over_time(max_over_time(m[5m])[4h:5m])";
    const OF_N: &str = "max_over_time(max_over_time(n[5m])[4h:5m])";

    async fn explained(replies: Vec<Reply>, query: &str) -> (f64, PlanExplain) {
        let server = StubServer::start(Mode::Script(replies));
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = engine_with_a_level(&server, &cache_server).await;
        let expr = pulsus_promql::parse(query).expect("parses");
        let (result, _, explain) = engine
            .query_explained(&tenant(None), &expr, &now())
            .await
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        let QueryResult::Vector(vector) = result else {
            panic!("{query}: {result:?}");
        };
        assert_eq!(vector.len(), 1, "{query}: {vector:?}");
        (vector[0].value, explain)
    }

    /// **T14** (issue #1171): each chart tells its own stages, in the order
    /// they were read; the answer is from a rollup if one of them is; and the
    /// routing is one, made from what was planned.
    #[tokio::test]
    async fn charts_in_explain() {
        // One from the level, one that turned to the samples.
        let both = format!("{OF_M} + on () {OF_N}");
        let replies = vec![from_the_level(0, 3.), from_the_samples(SERIES, 4.)];
        let (value, explain) = explained(replies, &both).await;
        assert_eq!(value, 7.);
        let of_one = [
            "inner_chart",
            "series_resolution",
            "rollup_route",
            "rollup_piece",
        ];
        assert_eq!(names(&explain), [of_one, of_one].concat(), "{explain:#?}");
        let (of_m, of_n) = (&explain.stages[0], &explain.stages[4]);
        assert_eq!(of_m.sql, "max_over_time(m[5m])");
        assert_eq!(of_n.sql, "max_over_time(n[5m])");
        // 01:36 is the fourth hour back, and no multiple of five minutes.
        let moments = format!(
            "first {} ms, last {} ms, step 5m",
            AT - 4 * HOUR + 4 * MINUTE,
            LAST
        );
        for stage in [of_m, of_n] {
            assert_eq!(stage.note.as_deref(), Some(moments.as_str()));
        }
        let notes: Vec<&str> = [3, 7]
            .map(|at| explain.stages[at].note.as_deref().expect("a note"))
            .to_vec();
        assert!(
            notes[0].contains("metric_samples_60s.max served"),
            "{notes:?}"
        );
        assert!(
            notes[1].starts_with("native histograms: read raw"),
            "{notes:?}"
        );
        assert!(explain.rollup, "one of them came from the level");
        let routing = explain.routing.as_ref().expect("a routing");
        assert_eq!(routing.chosen, RouteChoice::Rollup);
        assert_eq!(routing.reason, "level 60000 ms for every selector");

        // One alone that turned to the samples: planned at the level, and
        // exact.
        let (value, explain) = explained(vec![from_the_samples(0, 4.)], OF_M).await;
        assert_eq!(value, 4.);
        assert_eq!(names(&explain), of_one, "{explain:#?}");
        assert!(!explain.rollup, "its numbers are the samples'");
        let routing = explain.routing.as_ref().expect("a routing");
        assert_eq!(routing.chosen, RouteChoice::Rollup);
        assert!(routing.reason.contains("60000"), "{routing:?}");

        // Beside a number, which reads nothing.
        let twice = format!("{OF_M} * 2");
        let (value, explain) = explained(vec![from_the_level(0, 3.)], &twice).await;
        assert_eq!(value, 6.);
        assert!(explain.rollup);
        let routing = explain.routing.as_ref().expect("a routing");
        assert_eq!(routing.chosen, RouteChoice::Rollup);
    }

    /// **T14**: explain-only lists the first statement of each chart and of
    /// what stands beside them, and sends none.
    #[tokio::test]
    async fn explain_only_asks_every_chart() {
        let server = StubServer::start(Mode::Code(60));
        let cache_server = StubServer::start(Mode::Code(60));
        let engine = engine_with_a_level(&server, &cache_server)
            .await
            .explain_only();
        let before = server.arrived();
        let query = format!("{OF_M} + on () {OF_N} + on () k");
        let expr = pulsus_promql::parse(&query).expect("parses");
        let told = engine
            .query_explain_only(&tenant(None), &expr, &now(), None, false)
            .await
            .expect("lists");
        assert_eq!(told.statements.len(), 3, "{:#?}", told.statements);
        for number in [0, SERIES, SERIES + 1] {
            let id = format!("'{}'", id_of(number));
            let naming = told.statements.iter().filter(|one| one.sql.contains(&id));
            assert_eq!(naming.count(), 1, "series {number}: {:#?}", told.statements);
        }
        assert_eq!(server.arrived(), before, "none is sent");
        let charts = names(&told.explain);
        let charts = charts.iter().filter(|name| **name == "inner_chart").count();
        assert_eq!(charts, 2, "{:#?}", told.explain);
        let stopped = STOPPED_ENTRY.to_string();
        assert!(
            !told.explain.undetermined.contains(&stopped),
            "{:?}",
            told.explain
        );
    }

    /// The query of T13: two charts over samples and a part beside them.
    const THREE_READS: &str = "max_over_time(m[4h:1m]) + on (i) max_over_time(n[4h:1m]) + on (i) k";

    /// A sample a minute of each series of `m`, for the four hours.
    fn samples_of_m() -> Reply {
        let rows: Vec<(u128, i64, f64)> = (0..SERIES)
            .flat_map(|series| {
                (0..240).map(move |back| (id_of(series), AT - (239 - back) * MINUTE, 1.))
            })
            .collect();
        paired_rows(&rows)
    }

    /// More than the first chart's points take is never held again after a
    /// query has ended; and that much they take at least: 48,000 points.
    const FEWER_THAN_THE_POINTS: i64 = 1 << 20;

    /// What `query` came to, the bytes that its request still holds, and the
    /// statements that the log's line has of it.
    struct Ended {
        answer: Option<Result<(QueryResult, Annotations), ReadError>>,
        held: i64,
        logged: usize,
    }

    /// Runs [`THREE_READS`] until it ends, `limit` passes or its request is
    /// stopped; `meanwhile` is given the request.
    async fn run(
        engine: &MetricsEngine,
        limit: Duration,
        meanwhile: impl AsyncFnOnce(&RequestMemory),
    ) -> Ended {
        let request = Requests::default().enter("/query", "id");
        let record = Arc::new(RequestRecord::new("id".to_string()));
        let expr = pulsus_promql::parse(THREE_READS).expect("parses");
        let (who, grid) = (tenant(None), now());
        let meter = request.handle();
        let work = request_record::scope(Arc::clone(&record), async {
            let query = engine.query(&who, &expr, &grid);
            let query = tokio::time::timeout(limit, query);
            // As the server ends a request: what it does is dropped.
            tokio::select! {
                answer = query => answer.ok(),
                () = request.stopped() => None,
            }
        });
        let work = request_memory::scope(Arc::clone(&request), work);
        let (answer, ()) = tokio::join!(work, meanwhile(&request));
        Ended {
            answer,
            held: meter.signed(),
            logged: record.notes().statements.len(),
        }
    }

    /// Waits until `server` was sent `count` statements after `from`.
    async fn sent(server: &StubServer, from: usize, count: usize) {
        let wait = async {
            while server.answered() < from + count {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        };
        let in_time = tokio::time::timeout(Duration::from_secs(20), wait).await;
        assert!(
            in_time.is_ok(),
            "{count} statements: {:#?}",
            server.requests()
        );
    }

    /// **T13** (issue #1171): a query whose second chart fails, runs out of
    /// time or is stopped for its memory ends there: nothing more is sent,
    /// nothing is held, and the next query passes.
    #[tokio::test(flavor = "multi_thread")]
    async fn charts_end_together() {
        for (what, second) in [
            ("a failure", Reply::Code(60)),
            ("the deadline", Reply::Never),
            ("the memory stop", Reply::Never),
        ] {
            let server = StubServer::start(Mode::Script(vec![
                samples_of_m(),
                second,
                samples_of_m(),
                paired_rows(&[(id_of(SERIES), AT, 2.)]),
                paired_rows(&[(id_of(SERIES + 1), AT, 3.)]),
            ]));
            let cache_server = StubServer::start(Mode::Code(60));
            let engine = engine(&server, &cache_server)
                .await
                .with_eval_gate(Arc::new(crate::eval_gate::EvalGate::new(1)));
            let from = server.answered();
            let limit = match what {
                "the deadline" => Duration::from_millis(1_500),
                _ => Duration::from_secs(60),
            };
            let mut held_at_the_second = 0;
            let ended = run(&engine, limit, async |request: &RequestMemory| {
                sent(&server, from, 2).await;
                if what != "a failure" {
                    held_at_the_second = request.handle().signed();
                }
                if what == "the memory stop" {
                    request.stop();
                }
            })
            .await;
            assert_eq!(
                since(&server, from).len(),
                2,
                "{what}: the third is not sent"
            );
            match (what, &ended.answer) {
                (
                    "a failure",
                    Some(Err(ReadError::Clickhouse(ChError::Server { code: 60, .. }))),
                ) => {}
                ("the deadline" | "the memory stop", None) => {
                    assert!(
                        held_at_the_second > FEWER_THAN_THE_POINTS,
                        "{what}: the first chart's points were held: {held_at_the_second}"
                    );
                }
                (_, answer) => panic!("{what}: {answer:?}"),
            }
            assert!(
                ended.held.abs() < FEWER_THAN_THE_POINTS / 8,
                "{what}: {} bytes are held",
                ended.held
            );
            assert_eq!(ended.logged, 2, "{what}: the log's line");
            assert_eq!(
                engine.eval_gate.snapshot().in_flight,
                0,
                "{what}: the permit"
            );
            // The next query passes.
            let next = run(
                &engine,
                Duration::from_secs(60),
                async |_: &RequestMemory| {},
            )
            .await;
            let passed = matches!(next.answer, Some(Ok(_)));
            assert!(passed, "{what}, the next: {:?}", next.answer);
            assert_eq!(since(&server, from).len(), 5, "{what}, the next");
            assert_eq!(next.logged, 3, "{what}, the next");
        }
    }
}

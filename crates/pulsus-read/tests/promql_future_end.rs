//! Issue #980 part 3: a request whose `end` is in the future is answered as
//! today, and the label cache lists its series when it holds them at now.
//!
//! The fixture is the split-lookup suites' (`m{job="x", i=a…e}`, plus `f`
//! in `t2`; 15 s samples over (T − 2 h, T]; `h` histograms; `T` the hour
//! before the server's clock). The cache covers 24 h with a TTL of 1 h × 3
//! and is refreshed for both tenants. Every request is the future-end
//! request [T − 30 min, T + 6 h] at 60 s, past the tolerance. The expected
//! answers are today's future-end output (`golden/promql_future_end/`),
//! derived on main before the change: points by bits with their step
//! index, annotations, charges and errors. Queries 5 and 6 on the pushed
//! engine carry #989 step P4a-2's charges (a unit a run: 1 and 31 in both
//! tenants); their points are main's. Query 4's lines are query 1's, which
//! selects the same series by its plain name.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   cargo test -p pulsus-read --test promql_future_end
//! ```

mod promql_split_fixture;
#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use std::sync::Arc;
use std::time::Duration;

use promql_split_fixture::*;
use pulsus_clickhouse::{ChClient, QuerySettings};
use pulsus_model::{ACTIVITY_BUCKET_MS, LabelSet};
use pulsus_promql::parser::parse;
use pulsus_read::logql::TooBroadReason;
use pulsus_read::{LabelCache, MetricQueryParams, MetricsEngine, QueryResult, ReadError};
use pulsus_write::{MetricLandingRow, MetricPoint, SeriesRef};

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
            return;
        }
    };
}

/// Query 1–7 of the golden file.
const QUERIES: [(&str, &str); 7] = [
    ("1", r#"m{job="x"}"#),
    ("2", r#"sum(rate(m{job="x"}[5m]))"#),
    ("3", r#"h{job="x"}"#),
    ("4", r#"{__name__=~"m",job="x"}"#),
    ("5", r#"count by (job) (m{job="x"})"#),
    ("6", r#"max(m{job="x"})"#),
    (
        "7",
        r#"sum(rate(m{job="x"}[5m])) + sum(rate(h{job="x"}[5m]))"#,
    ),
];

fn golden(name: &str) -> String {
    std::fs::read_to_string(format!(
        "{}/tests/golden/promql_future_end/{name}",
        env!("CARGO_MANIFEST_DIR")
    ))
    .expect("the golden file")
}

/// The future-end request: [T − 30 min, T + 6 h] at 60 s.
fn future(now: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: now - 30 * MINUTE,
        end_ms: now + 6 * HOUR,
        step_ms: MINUTE,
        peer_view: None,
    }
}

/// A cache over `db`, refreshed for both tenants.
async fn refreshed(db: &str) -> Arc<LabelCache> {
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache_config(db),
    ));
    cache.refresh_tenant(&tenant("")).await.expect("refresh");
    cache
        .refresh_tenant(&tenant("t2"))
        .await
        .expect("refresh t2");
    cache
}

/// An engine over `cache`, its statements under `comment`.
async fn engine_on(
    db: &str,
    cache: &Arc<LabelCache>,
    comment: &str,
    pushed: bool,
    max_samples: u64,
) -> MetricsEngine {
    let cfg = engine_config(db, max_samples);
    let engine = MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        Arc::clone(cache),
        cfg,
    )
    .with_query_log_comment(comment);
    if pushed {
        engine
    } else {
        engine.without_push()
    }
}

/// One answer as the golden file writes it: a line per point (labels, step
/// index, bits and value; a histogram's `Debug` text), the annotations,
/// and the charge with the routing. Every point's time must be the step
/// index's own.
fn lines(
    tag: &str,
    answer: &Result<
        (
            QueryResult,
            pulsus_promql::Annotations,
            pulsus_read::metrics::exec::QueryFacts,
        ),
        ReadError,
    >,
    params: &MetricQueryParams,
) -> Vec<String> {
    let mut out = Vec::new();
    let index = |time: i64| {
        assert_eq!(
            (time - params.start_ms) % params.step_ms,
            0,
            "{tag}: {time} is not on a step"
        );
        (time - params.start_ms) / params.step_ms
    };
    match answer {
        Err(e) => out.push(format!("{tag}\terr\t{e:?}")),
        Ok((res, ann, facts)) => {
            match res {
                QueryResult::Matrix(matrix) => {
                    for series in matrix {
                        for (time, value) in &series.points {
                            out.push(format!(
                                "{tag}\t{:?}\t{}\t{:016x}\t{value:?}",
                                series.labels,
                                index(*time),
                                value.to_bits()
                            ));
                        }
                    }
                }
                QueryResult::MatrixHist(matrix) => {
                    for series in matrix {
                        for (time, value) in &series.points {
                            out.push(format!(
                                "{tag}\t{:?}\t{}\t{value:?}",
                                series.labels,
                                index(*time)
                            ));
                        }
                    }
                }
                other => out.push(format!("{tag}\t{other:?}")),
            }
            out.push(format!(
                "{tag}\tannotations\t{:?}",
                ann.as_strings("", 10, 10)
            ));
            out.push(format!(
                "{tag}\tfacts\tcharged {}\treads {:?}\traw {}",
                facts.charged_samples, facts.reads, facts.raw
            ));
        }
    }
    out
}

/// A stale miss's age is the request's own; the golden's is the
/// derivation's.
fn without_age(line: &str) -> String {
    match line.find("StaleCache { age_ms: ") {
        Some(i) => {
            let rest = &line[i + "StaleCache { age_ms: ".len()..];
            let digits = rest.chars().take_while(char::is_ascii_digit).count();
            format!("{}StaleCache {{ age_ms: _{}", &line[..i], &rest[digits..])
        }
        None => line.to_string(),
    }
}

/// **L1**: queries 1–7, future-end, both engines and both tenants, equal
/// today's answers; query 4, a name regex, answers query 1's points, and
/// queries 1, 3, 5 and 6 send no split lookup: the cache lists their series.
#[tokio::test(flavor = "multi_thread")]
async fn l1_a_future_end_is_answered_as_today() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_future_end_l1");
    let (bootstrap, now) = fixture(db).await;
    let admin = ChClient::new(test_config(db)).await.expect("connect");
    let cache = refreshed(db).await;
    let params = future(now);
    let mut got = Vec::new();
    let mut lookups = Vec::new();
    for org in ["", "t2"] {
        for (route, pushed) in [("pushed", true), ("inproc", false)] {
            for (qn, query) in QUERIES {
                let what = format!("{route}_{qn}_{}", if org.is_empty() { "d" } else { "t2" });
                let sent_as = comment(db, &what);
                let engine = engine_on(db, &cache, &sent_as, pushed, 50_000_000).await;
                let answer = engine
                    .query_with_facts(&tenant(org), &parse(query).expect("parses"), &params)
                    .await;
                let tag = format!("org={org}\troute={route}\tq={qn}");
                got.extend(lines(&tag, &answer, &params));
                if ["1", "3", "5", "6"].contains(&qn) {
                    let sent = initiating(&admin, &sent_as).await;
                    // Queries 5 and 6 (shape B): pushed, exactly one statement,
                    // the grouped read over the listed members (#989 step
                    // P4a-2); in process, exactly the sample read.
                    if ["5", "6"].contains(&qn) {
                        assert_eq!(sent.len(), 1, "{tag}: {sent:#?}");
                        let listed_grouped = sent[0].contains("FROM ids_lhs")
                            && sent[0].contains("AS grouped")
                            && !sent[0].contains("toUInt8(3) AS arm");
                        let sample_read = sent[0].contains("toUInt8(3) AS arm")
                            && sent[0].contains("fingerprint IN ('")
                            && !sent[0].contains("FROM metric_labels")
                            && !sent[0].contains("AS grouped");
                        assert!(
                            if pushed { listed_grouped } else { sample_read },
                            "{tag}: {sent:#?}"
                        );
                    }
                    lookups.push((tag, sent.iter().filter(|s| s.contains("LIMIT 257")).count()));
                }
            }
        }
    }
    let want: Vec<String> = golden("p3_golden.tsv").lines().map(without_age).collect();
    let got: Vec<String> = got.iter().map(|l| without_age(l)).collect();
    assert_eq!(got.len(), want.len(), "lines");
    for (i, (line, wanted)) in got.iter().zip(&want).enumerate() {
        assert_eq!(line, wanted, "line {}", i + 1);
    }
    let sent: Vec<&(String, usize)> = lookups.iter().filter(|(_, n)| *n > 0).collect();
    assert!(sent.is_empty(), "split lookups sent: {sent:#?}");
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// **L3**: queries 5 and 6 are charged exactly as the golden file's facts
/// lines say. In process, 700 samples: at 700 they answer, at 699 they are
/// refused. Pushed (#989 step P4a-2, both shape B), a unit a run: query 5's
/// count is one run (1 answers, 0 is refused), query 6's maximum 31 runs
/// (31 answers, 30 is refused).
#[tokio::test(flavor = "multi_thread")]
async fn l3_each_engine_is_charged_its_rows() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_future_end_l3");
    let (bootstrap, now) = fixture(db).await;
    let cache = refreshed(db).await;
    let params = future(now);
    for (qn, query) in [&QUERIES[4], &QUERIES[5]] {
        for pushed in [true, false] {
            let charge: u64 = match (*qn, pushed) {
                ("5", true) => 1,
                ("6", true) => 31,
                _ => 700,
            };
            for (cap, ok) in [(charge, true), (charge - 1, false)] {
                let sent_as = comment(db, &format!("l3_{qn}_{pushed}_{cap}"));
                let engine = engine_on(db, &cache, &sent_as, pushed, cap).await;
                let answer = engine
                    .query_with_facts(&tenant(""), &parse(query).expect("parses"), &params)
                    .await;
                let what = format!("query {qn}, pushed {pushed}, cap {cap}");
                if ok {
                    assert!(answer.is_ok(), "{what}: {:?}", answer.err());
                } else {
                    assert!(
                        matches!(
                            answer,
                            Err(ReadError::QueryTooBroad(TooBroadReason::MetricSamples {
                                cap: c
                            })) if c == cap
                        ),
                        "{what}: {:?}",
                        answer.err()
                    );
                }
            }
        }
    }
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// **L5**: a cache stale at now too (TTL 1 ms, 5 s after its pass) keeps
/// today's split lookup, and counts one stale miss: the re-ask moves no
/// counter.
#[tokio::test(flavor = "multi_thread")]
async fn l5_a_cache_stale_at_now_keeps_the_lookup() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_future_end_l5");
    let (bootstrap, _) = fixture(db).await;
    let admin = ChClient::new(test_config(db)).await.expect("connect");
    let mut config = cache_config(db);
    config.ttl = Duration::from_millis(1);
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        config,
    ));
    cache.refresh_tenant(&tenant("")).await.expect("refresh");
    tokio::time::sleep(Duration::from_secs(5)).await;
    let now = server_now_ms(&admin).await;
    let params = MetricQueryParams {
        start_ms: now - 30 * MINUTE,
        end_ms: now + HOUR,
        step_ms: MINUTE,
        peer_view: None,
    };
    let before = cache.metrics().miss_stale_total;
    let sent_as = comment(db, "l5");
    let engine = engine_on(db, &cache, &sent_as, true, 50_000_000).await;
    engine
        .query_with_facts(&tenant(""), &parse(QUERIES[0].1).expect("parses"), &params)
        .await
        .expect("answers");
    assert_eq!(
        cache.metrics().miss_stale_total,
        before + 1,
        "one stale miss"
    );
    let sent = initiating(&admin, &sent_as).await;
    assert_eq!(
        sent.iter().filter(|s| s.contains("LIMIT 257")).count(),
        1,
        "{sent:#?}"
    );
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// `m{job="x", i=<label_value>}` registered now, with 40 samples 15 s apart over
/// (T − 10 min, T], value `7 × k`.
async fn register_late(client: &ChClient, db: &str, end: i64, label_value: &str) {
    let now = server_now_ms(client).await;
    let org: Arc<str> = Arc::from("");
    let (labels, _) =
        LabelSet::from_normalized(pairs(&[("job", "x"), ("i", label_value)]).into_iter());
    let fingerprint = pulsus_model::series_fingerprint("m", &labels);
    let name: Arc<str> = Arc::from("m");
    let series = SeriesRef {
        metric_name: name.clone(),
        fingerprint,
        labels,
    };
    let times: Vec<i64> = (1..=40).map(|k| end - 10 * MINUTE + k * SCRAPE).collect();
    let mut rows = vec![MetricLandingRow::series(
        &org,
        now,
        &series,
        (end - 1).div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS,
        0,
    )];
    for (nth, &time) in times.iter().enumerate() {
        rows.push(MetricLandingRow::float_sample(
            &org,
            now,
            &MetricPoint {
                metric_name: name.clone(),
                fingerprint,
                unix_milli: time,
                value: 7.0 * nth as f64,
            },
        ));
    }
    client
        .insert_block_with(
            "metric_landing",
            &rows,
            &QuerySettings::landing_insert(&format!("{db}_{label_value}"), 1_048_576),
        )
        .await
        .expect("the landing insert commits");
}

/// **L6**: a series registered after the pass, with samples before now, is
/// not on the cache list until the next pass: query 1 omits it (the
/// recorded tolerance of every cache hit).
#[tokio::test(flavor = "multi_thread")]
async fn l6_a_series_registered_after_the_pass_waits_for_the_next() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_future_end_l6");
    let (bootstrap, now) = fixture(db).await;
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let cache = refreshed(db).await;
    register_late(&client, db, now, "new").await;
    for pushed in [true, false] {
        let engine = engine_on(db, &cache, &comment(db, "l6"), pushed, 50_000_000).await;
        let (res, _, _) = engine
            .query_with_facts(
                &tenant(""),
                &parse(QUERIES[0].1).expect("parses"),
                &future(now),
            )
            .await
            .expect("answers");
        let QueryResult::Matrix(matrix) = res else {
            panic!("a matrix: {res:?}")
        };
        assert_eq!(matrix.len(), 5, "pushed {pushed}: a…e");
        assert!(
            matrix
                .iter()
                .all(|s| !s.labels.iter().any(|(k, v)| k == "i" && v == "new")),
            "pushed {pushed}: not yet on the list"
        );
    }
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// **L9**: a selector whose only series registered after the pass counts
/// 0 in the cache, so its miss stands: the split lookup finds the series
/// and the answer is today's. `i="z"` names a pair no resident holds;
/// `i=~"z"` walks the residents and matches none. Each answers as today,
/// both answers checked before the statement log is read.
#[tokio::test(flavor = "multi_thread")]
async fn l9_a_series_the_cache_does_not_hold_is_looked_up() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_future_end_l9");
    let (bootstrap, now) = fixture(db).await;
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let cache = refreshed(db).await;
    register_late(&client, db, now, "z").await;
    let params = future(now);
    let want: Vec<String> = golden("p3_zero_fut.tsv")
        .lines()
        .map(String::from)
        .collect();
    let mut got = Vec::new();
    let mut comments = Vec::new();
    for (route, pushed) in [("pushed", true), ("inproc", false)] {
        // Today's answer for this route: every golden line but the count
        // of statements.
        let today: Vec<&String> = want
            .iter()
            .filter(|l| l.starts_with(&format!("route={route}\t")) && !l.contains("\tstatements\t"))
            .collect();
        for (what, query) in [
            ("eq", r#"m{job="x",i="z"}"#),
            ("re", r#"m{job="x",i=~"z"}"#),
        ] {
            let sent_as = comment(db, &format!("l9_{route}_{what}"));
            let engine = engine_on(db, &cache, &sent_as, pushed, 50_000_000).await;
            let answer = engine
                .query_with_facts(&tenant(""), &parse(query).expect("parses"), &params)
                .await;
            let answer: Vec<String> = lines(&format!("route={route}"), &answer, &params)
                .into_iter()
                // The golden file's facts line carries the charge alone.
                .map(|line| match line.find("\treads ") {
                    Some(i) if line.contains("\tfacts\t") => line[..i].to_string(),
                    _ => line,
                })
                .collect();
            assert_eq!(
                answer.iter().collect::<Vec<_>>(),
                today,
                "{query}, {route}: today's answer"
            );
            if what == "eq" {
                got.extend(answer);
            }
            comments.push((route, what, sent_as));
        }
    }
    for (route, what, sent_as) in comments {
        let sent = initiating(&client, &sent_as).await;
        let line = format!(
            "route={route}\tstatements\t{}\tlookups\t{}",
            sent.len(),
            sent.iter().filter(|s| s.contains("LIMIT 257")).count()
        );
        if what == "eq" {
            got.push(line);
        } else {
            assert_eq!(
                sent.iter().filter(|s| s.contains("LIMIT 257")).count(),
                1,
                "{route}: i=~\"z\" is looked up: {sent:#?}"
            );
        }
    }
    // The golden order: each route's answer, then its statement count.
    let order = |line: &String| {
        (
            !line.starts_with("route=pushed"),
            line.contains("\tstatements\t"),
        )
    };
    got.sort_by_key(order);
    assert_eq!(got, want);
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

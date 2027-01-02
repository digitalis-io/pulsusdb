//! Issue #1044: what something costs, asked through PromQL over one
//! ClickHouse server: every answer and refusal, and the statements sent.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test costql_query_live
//! ```

#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_bills.rs"]
mod costql_bills;
#[path = "support/costql_query.rs"]
mod costql_query;
#[path = "support/costql_single.rs"]
mod costql_single;
#[path = "support/live_db.rs"]
mod live_db;

use std::time::{Duration, Instant};

use pulsus_costql::focus::Version;
use serde_json::Value;

use costql::bill_lines::BillLines;
use costql::{Reply, Server, call, envelope};
use costql_bills::Bill;
use costql_query::{
    CHART, DAY, DECEMBER, FIRST_QUERY, INFOS, Ledger, MEMBER, NOVEMBER, OCTOBER, Times,
    assert_statements, body, encoded, get, get_with, path, post, questions, result_of, rows_read,
};
use costql_single::{clickhouse_address, client, spawn};
use live_db::ScopedDb;

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
            return;
        }
    };
}

/// A PulsusDB over `database` with these settings beside its own.
fn spawn_with(port: u16, database: &ScopedDb, env: &[(&str, &str)]) -> Server {
    let address = clickhouse_address();
    let own = [
        ("CLICKHOUSE_SERVERS", address.as_str()),
        ("CLICKHOUSE_DB", database.name()),
    ];
    Server::spawn(port, &[&own[..], env].concat())
}

const FIRST: Times = Times::At(DECEMBER);
const IN_A_CHART: Times = Times::Chart(NOVEMBER + DAY, DECEMBER, DAY);
/// The statement that answers the first query, over `pulsus`.
const STATEMENT: &str = include_str!("../../pulsus-costql/tests/files/cost_points.sql");

/// T13.
#[tokio::test(flavor = "multi_thread")]
async fn cost_by_charge_date() {
    skip_unless_live!();
    let port: u16 = 31_277;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let ledger = Ledger {
        database: database.name(),
        clients: &[&client],
    };
    ledger.fill().await;
    let server = spawn(port, &database);

    let mut requests = Vec::new();
    for question in questions() {
        let path = path(&question.query, question.times);
        for (tenant, series) in [
            ("t1", &question.of_t1),
            ("t2", &question.of_t2),
            ("without-bills", &Vec::new()),
        ] {
            let reply = get(server.port, tenant, &path);
            assert_eq!(
                (reply.status, reply.body),
                (200, body(question.basis, question.times, series)),
                "{}, {tenant}",
                question.ctx
            );
            requests.push((reply.query_id, 1));
        }
    }
    assert_statements(&client, &requests).await;

    // The same bill as its sender sends it.
    server.with_sequence("t4", "gcp-main", r#""revision""#);
    let (tenth, twentieth) = (NOVEMBER + 9 * DAY, NOVEMBER + 19 * DAY);
    let starts = [tenth, tenth, twentieth, twentieth, OCTOBER + 27 * DAY];
    let lines = BillLines::new(Version::V1_5, 5)
        .with_all("ServiceProviderName", Some("GCP"))
        .with_all("BillingCurrency", Some("GBP"))
        .with(
            "BilledCost",
            &["100.006", "50.006", "240", "-40", "-20"].map(Some),
        )
        .with(
            "EffectiveCost",
            &["80.006", "50.006", "240", "-40", "-20"].map(Some),
        )
        .with(
            "ChargeCategory",
            &["Usage", "Usage", "Usage", "Credit", "Credit"].map(Some),
        )
        .with_times("ChargePeriodStart", &starts.map(Some))
        .with_times("ChargePeriodEnd", &starts.map(|start| Some(start + 3600)));
    let bill = Bill::of(&lines);
    bill.publish(&server, "t4", &bill.delivery("first", &[2]));
    let reply = get(server.port, "t4", &path(FIRST_QUERY, FIRST));
    let of_gcp = ("provider=GCP", "GBP", vec![(DECEMBER, "330.01")]);
    assert_eq!(reply.body, body("effective", FIRST, &[of_gcp]));
}

/// Asserts an error's answer.
fn assert_refused(reply: &Reply, status: u16, error_type: &str, error: &str) {
    let expected = (status, envelope(error_type, error));
    assert_eq!((reply.status, reply.body.clone()), expected, "{error}");
}

/// T14.
#[tokio::test(flavor = "multi_thread")]
async fn limits_and_refusals() {
    skip_unless_live!();
    let plain_port: u16 = 31_278;
    let port: u16 = 31_279;
    let no_tables_port: u16 = 31_280;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_limits_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let ledger = Ledger {
        database: database.name(),
        clients: &[&client],
    };
    ledger.fill().await;
    let server = spawn(plain_port, &database);

    // What is refused before any read.
    const PARAMETER: &str = "INVALID_CONTEXT: cost_fill_policy is not a parameter of this server";
    let summed = "sum_over_time(costql:effective[1d])";
    let with_parameter = format!("{}&cost_fill_policy=known_zero", path(summed, FIRST));
    let as_a_line = format!("# cost_fill_policy=known_zero\n{summed}");
    let mut requests = Vec::new();
    for (path, status, error_type, error) in [
        (with_parameter, 400, "bad_data", PARAMETER),
        (path(&as_a_line, FIRST), 400, "bad_data", PARAMETER),
        (
            path("sum_over_time(costql:efective[1d])", FIRST),
            400,
            "bad_data",
            "UNKNOWN_COST_NAME: costql:efective is not a cost name; this server has \
             costql:billed, costql:effective",
        ),
        (
            path("costql:effective", FIRST),
            400,
            "bad_data",
            "INVALID_CONTEXT: costql:effective is read over a range: \
             sum_over_time(costql:effective[$__range])",
        ),
        (
            path("avg_over_time(costql:effective[1d])", FIRST),
            400,
            "bad_data",
            "FUNCTION_NOT_AVAILABLE: avg_over_time is not available for cost names on this server \
             yet; it answers sum_over_time of a cost name, and one sum, sum by or sum without of \
             it",
        ),
        (
            path(&format!("sum by (service) ({summed})"), IN_A_CHART),
            400,
            "bad_data",
            "UNKNOWN_DIMENSION: service is not a label of a cost name; these are: provider, \
             billing_account, sub_account, region, service_category, cloud_service, \
             charge_category, resource_id, zone, resource_type, charge_class, \
             service_subcategory, host_provider, invoice_issuer, sku_id, sku_price_id, \
             commitment_discount_id, commitment_discount_status, commitment_discount_type, \
             currency, billing_currency, cost_basis, cost_origin, cost_kind",
        ),
        (
            path(&format!("sum without (currency) ({summed})"), FIRST),
            422,
            "execution",
            "CURRENCY_MISMATCH: sum without (currency) would add different currencies",
        ),
    ] {
        for reply in [
            get(server.port, "t1", &path),
            post(server.port, "t1", &path),
        ] {
            assert_refused(&reply, status, error_type, error);
            requests.push((reply.query_id, 0));
        }
    }
    // Another query may have such a parameter.
    let of_up = get(server.port, "t1", "/api/v1/query?query=up&cost_x=1");
    assert_eq!(of_up.status, 200, "{}", of_up.body);

    // What is explained, sent and not sent.
    let first = path(FIRST_QUERY, FIRST);
    let statement = STATEMENT
        .trim_end()
        .replace("pulsus.", &format!("{}.", database.name()));
    let parameters = "tenant = t1\ndataset = CostAndUsage\nfrom = 2026-11-01 00:00:00\n\
                      until = 2026-12-01 00:00:00\nfirst_end = 1796083200000\nstep = 1\nlast = 0\n\
                      range = 2592000000\nseries_limit = 10001";
    let stages = serde_json::json!([{"name": "cost", "sql": statement, "note": parameters}]);
    let explained = |explain: &str| {
        let headers = [("x-scope-orgid", "t1"), ("x-pulsus-explain", explain)];
        let reply = get_with(server.port, &headers, &first);
        assert_eq!(reply.status, 200, "{}", reply.body);
        let shown: Value = serde_json::from_str(&reply.body).expect("a JSON answer");
        (shown, reply)
    };
    let (shown, reply) = explained("1");
    assert_eq!(shown["data"]["explain"]["stages"], stages);
    assert!(reply.body.ends_with(&format!("}}}},{INFOS},{MEMBER}}}")));
    let november = questions().swap_remove(0);
    let plain = get(server.port, "t1", &first);
    assert_eq!(plain.body, body("effective", FIRST, &november.of_t1));
    let result = result_of("effective", FIRST, &november.of_t1);
    assert!(reply.body.contains(&format!("{{{result},\"explain\"")));
    requests.extend([(reply.query_id, 1), (plain.query_id.clone(), 1)]);
    let (shown, reply) = explained("only");
    let shown = &shown["data"]["explain"];
    assert_eq!(shown["stages"], stages);
    assert_eq!(shown["statements"][0]["sql"], statement.as_str());
    assert_eq!(shown["undetermined"], serde_json::json!([]));
    requests.push((reply.query_id, 0));
    assert_statements(&client, &requests).await;

    // The rows that the first query reads are its limit.
    let rows = rows_read(&client, &plain.query_id).await;
    drop(server);
    let too_many_rows = format!(
        "QUERY_LIMIT_EXCEEDED: the query reads more than {} rows (PULSUS_COST_MAX_ROWS_READ); \
         choose a shorter range or add a filter",
        rows - 1
    );
    let all_labels = path("sum_over_time(costql:effective[30d])", FIRST);
    let fixed = "sum by (provider) (sum_over_time(costql:effective{provider=\"GCP\"}[30d] @ \
                 1796083200))";
    let fixed = path(fixed, Times::Chart(DECEMBER, DECEMBER + 2 * DAY, DAY));
    let chart = path(CHART, IN_A_CHART);
    for (setting, value, path, refusal) in [
        ("PULSUS_COST_MAX_ROWS_READ", rows, &first, None),
        (
            "PULSUS_COST_MAX_ROWS_READ",
            rows - 1,
            &first,
            Some(too_many_rows.as_str()),
        ),
        (
            "PULSUS_COST_MAX_SERIES",
            3,
            &all_labels,
            Some(
                "QUERY_LIMIT_EXCEEDED: the answer has more than 3 series \
                 (PULSUS_COST_MAX_SERIES); group by fewer labels",
            ),
        ),
        ("PULSUS_COST_MAX_SERIES", 6, &all_labels, None),
        ("PULSUS_PROMQL_MAX_SAMPLES", 3, &chart, Some("")),
        ("PULSUS_PROMQL_MAX_SAMPLES", 4, &chart, None),
        ("PULSUS_PROMQL_MAX_SAMPLES", 2, &fixed, Some("")),
        ("PULSUS_PROMQL_MAX_SAMPLES", 3, &fixed, None),
    ] {
        let limited = spawn_with(port, &database, &[(setting, &value.to_string())]);
        let reply = get(limited.port, "t1", path);
        match refusal {
            None => assert_eq!(reply.status, 200, "{setting} {value}: {}", reply.body),
            // Today's text, which names the setting.
            Some("") => {
                assert_eq!(reply.status, 422, "{setting} {value}: {}", reply.body);
                assert!(reply.body.contains("max_samples"), "{}", reply.body);
            }
            Some(error) => assert_refused(&reply, 422, "execution", error),
        }
    }

    let without_tables =
        ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_no_tables_it")).await;
    let server = spawn(no_tables_port, &without_tables);
    assert_refused(
        &get(server.port, "t1", &first),
        503,
        "unavailable",
        "SOURCE_UNAVAILABLE: this database was built without CostQL",
    );
    assert_eq!(get(server.port, "t1", &path("up", FIRST)).status, 200);
}

/// A remote write of `costql:effective{job="a"}` and `up`, each with a
/// sample, a description and an exemplar at `now`, in milliseconds.
fn pushed(now: i64) -> Vec<u8> {
    use prost::Message;
    use pulsus_write::protocols::remote_write::{
        Exemplar, Label, MetricMetadataProto, Sample, TimeSeries, WriteRequest,
    };
    let label = |name: &str, value: &str| Label {
        name: name.to_owned(),
        value: value.to_owned(),
    };
    let names = ["costql:effective", "up"];
    let request = WriteRequest {
        timeseries: names
            .iter()
            .map(|name| TimeSeries {
                labels: vec![label("__name__", name), label("job", "a")],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: now,
                }],
                histograms: Vec::new(),
                exemplars: vec![Exemplar {
                    labels: vec![label("trace_id", "abc")],
                    value: 1.0,
                    timestamp: now,
                }],
            })
            .collect(),
        metadata: names
            .iter()
            .map(|name| MetricMetadataProto {
                r#type: 2,
                metric_family_name: (*name).to_owned(),
                help: "h".to_owned(),
                unit: String::new(),
            })
            .collect(),
    };
    snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .expect("compress the write")
}

/// T18.
#[tokio::test(flavor = "multi_thread")]
async fn a_cost_name_on_the_other_routes() {
    skip_unless_live!();
    let port: u16 = 31_281;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_names_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let server = spawn_with(port, &database, &[("PULSUS_CACHE_TTL", "1s")]);
    let seconds = chrono::Utc::now().timestamp() - 60;
    let headers = [
        ("x-scope-orgid", "t1"),
        ("content-type", "application/x-protobuf"),
    ];
    let reply = call(
        server.port,
        "POST",
        "/api/v1/write",
        &headers,
        pushed(seconds * 1000),
    );
    assert!(reply.status < 300, "{}: {}", reply.status, reply.body);

    let (start, end) = (seconds - 600, seconds + 60);
    let times = format!("start={start}&end={end}");
    let series_of = |name: &str| format!(r#"{{"__name__":"{name}","job":"a"}}"#);
    let success = |data: &str| format!(r#"{{"status":"success","data":{data}}}"#);
    let exemplars_of_up = format!(
        r#"[{{"seriesLabels":{},"exemplars":[{{"labels":{{"trace_id":"abc"}},"value":"1","timestamp":{seconds}}}]}}]"#,
        series_of("up")
    );
    let by_pattern = encoded("{__name__=~\"costql:.*\"}");
    let of_up = [
        (
            "/api/v1/series?match[]=up".to_owned(),
            format!("[{}]", series_of("up")),
        ),
        (
            format!("/api/v1/series?match[]={by_pattern}"),
            format!("[{}]", series_of("costql:effective")),
        ),
        (
            "/api/v1/query_exemplars?query=up".to_owned(),
            exemplars_of_up.clone(),
        ),
    ];
    for (path, data) in &of_up {
        let deadline = Instant::now() + Duration::from_secs(40);
        loop {
            let reply = get(server.port, "t1", &format!("{path}&{times}"));
            if reply.body == success(data) {
                break;
            }
            assert!(Instant::now() < deadline, "{path}: {}", reply.body);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    let written = encoded("{__name__=\"costql:effective\"}");
    let in_a_query = encoded("sum_over_time(costql:effective[1d])");
    let beside_up = encoded("sum_over_time(costql:effective[1d]) + up");
    let mut requests = Vec::new();
    for (name, is_read) in [
        ("costql:effective".to_owned(), false),
        (written, false),
        ("costql:effective&match[]=up".to_owned(), true),
    ] {
        let listed = |of_up: &str| {
            if is_read {
                of_up.to_owned()
            } else {
                "[]".to_owned()
            }
        };
        let names = match is_read {
            true => r#"["__name__","job"]"#,
            false => r#"["__name__"]"#,
        };
        for (route, data) in [
            ("series", listed(&format!("[{}]", series_of("up")))),
            ("labels", names.to_owned()),
            ("label/job/values", listed(r#"["a"]"#)),
            ("label/__name__/values", listed(r#"["up"]"#)),
        ] {
            let path = format!("/api/v1/{route}?match[]={name}&{times}");
            let reply = get(server.port, "t1", &path);
            assert_eq!((reply.status, reply.body), (200, success(&data)), "{path}");
            if !is_read {
                requests.push((reply.query_id, 0));
            }
        }
    }
    for (query, data, is_read) in [
        (in_a_query, "[]".to_owned(), false),
        (beside_up, exemplars_of_up, true),
    ] {
        let path = format!("/api/v1/query_exemplars?query={query}&{times}");
        let reply = get(server.port, "t1", &path);
        assert_eq!((reply.status, reply.body), (200, success(&data)), "{path}");
        if !is_read {
            requests.push((reply.query_id, 0));
        }
    }
    let reply = get(
        server.port,
        "t1",
        "/api/v1/metadata?metric=costql:effective",
    );
    assert_eq!((reply.status, reply.body), (200, success("{}")));
    requests.push((reply.query_id, 0));
    assert_statements(&client, &requests).await;
}

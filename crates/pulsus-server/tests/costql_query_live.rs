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
#[path = "support/costql_days.rs"]
mod costql_days;
#[path = "support/costql_pickers.rs"]
mod costql_pickers;
#[path = "support/costql_query.rs"]
mod costql_query;
#[path = "support/costql_single.rs"]
mod costql_single;
#[path = "support/costql_tags.rs"]
mod costql_tags;
#[path = "support/costql_whole_bills.rs"]
mod costql_whole_bills;
#[path = "support/live_db.rs"]
mod live_db;
#[path = "support/lossy_proxy.rs"]
mod lossy_proxy;

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use pulsus_clickhouse::ChClient;
use pulsus_costql::focus::Version;
use serde_json::{Value, json};

use costql::bill_lines::BillLines;
use costql::{BY_DAY, Reply, Server, call, envelope, manifest_path, run, texts, with};
use costql_bills::{Bill, IN_THE_FILE, pounds, state_of, two_months};
use costql_days::{
    Books, HOUR, Invoice, OF_DECEMBER, OF_NOVEMBER, SEPTEMBER, Source, amounts, charge,
    complete_until, day, four_sources, manifest_of, sent, shown, warnings, written,
};
use costql_pickers::{
    GROUPS, NAMES, OF_EFFECTIVE, assert_lists, cut, in_november, labels_with, list, listed, series,
    store as store_november, success, wait_for_source,
};
use costql_query::{
    CHART, DAY, DECEMBER, Expected, FIRST_QUERY, JANUARY, Ledger, NOVEMBER, OCTOBER, OF_BOTH,
    Times, assert_statements, body, encoded, get, get_with, metric, path, post, questions,
    result_of, rows_read, said_of, statements_of,
};
use costql_single::{clickhouse_address, client, spawn, spawn_at};
use costql_tags::{
    TENANTS, kinds, november, of_many_keys, of_more_keys, questions as questions_of_tags,
    questions_of_kinds, questions_of_many_keys, questions_of_more_keys,
};
use costql_whole_bills::{
    asked_of_november, asked_of_revised, correction, revised, strays, without_december,
};
use live_db::ScopedDb;
use lossy_proxy::{Fault, LossyProxy};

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

/// The statement before it, over `database`.
fn sources_reported(database: &ScopedDb) -> String {
    let statements = include_str!("../../pulsus-costql/tests/files/statements.sql");
    let (_, from_it) = statements
        .split_once("-- stmt: sources_reported\n")
        .expect("the statement");
    let statement = from_it.split("\n-- ").next().unwrap_or_default();
    ["sources", "manifests", "publications"]
        .iter()
        .fold(statement.trim_end().to_owned(), |statement, table| {
            let named = format!("{{all_servers:cost_{table}}}");
            statement.replace(&named, &format!("{database}.cost_{table}"))
        })
        .replace("{accounts}", "")
        .replace("{patterns}", "")
}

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
        // No cost can be from before 1970.
        let statements = match question.times {
            Times::At(..0) => 1,
            _ => 2,
        };
        for (tenant, series, sources, statements) in [
            ("t1", &question.of_t1, OF_BOTH, statements),
            ("t2", &question.of_t2, OF_BOTH, statements),
            ("without-bills", &Vec::new(), &[], 1),
        ] {
            let reply = get(server.port, tenant, &path);
            let said = said_of(sources, &question.query);
            assert_eq!(
                (reply.status, reply.body),
                (200, body(question.basis, question.times, series, &said)),
                "{}, {tenant}",
                question.ctx
            );
            requests.push((reply.query_id, statements));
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
    let said = said_of(&["gcp-main"], FIRST_QUERY);
    assert_eq!(reply.body, body("effective", FIRST, &[of_gcp], &said));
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
             costql:billed, costql:effective, costql:list, costql:contracted, costql:invoice",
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
            path(&format!("sum by (Service) ({summed})"), IN_A_CHART),
            400,
            "bad_data",
            "UNKNOWN_DIMENSION: Service is not a label of a cost name; these are: provider, \
             billing_account, sub_account, sub_account_name, region, service_category, \
             cloud_service, \
             charge_category, resource_id, zone, resource_type, charge_class, \
             service_subcategory, host_provider, invoice_issuer, sku_id, sku_price_id, \
             commitment_discount_id, commitment_discount_status, commitment_discount_type, \
             tag:<key>, tag_type:<key>, tag_state:<key>, focus:BillingAccountName, \
             focus:ResourceName, focus:CommitmentDiscountName, focus:ChargeDescription, \
             currency, billing_currency, cost_basis, cost_origin, cost_kind and each tag by its \
             key in small letters, such as team or cost_center",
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
    let parameters = "tenant = t1\ndataset = CostAndUsage\nepoch = 4\n\
                      from = 2026-11-01 00:00:00\nuntil = 2026-12-01 00:00:00\n\
                      first_end = 1796083200000\nstep = 1\nlast = 0\n\
                      range = 2592000000\nreported_from_other = 0\n\
                      reported_until_other = 1\nseries_limit = 10001";
    let of_sources = format!("tenant = t1\ndataset = CostAndUsage\ndatabase = {database}");
    let of_sources =
        json!({"name": "cost_sources", "sql": sources_reported(&database), "note": of_sources});
    let of_points = json!({"name": "cost", "sql": statement, "note": parameters});
    let explained = |explain: &str| {
        let headers = [("x-scope-orgid", "t1"), ("x-pulsus-explain", explain)];
        let reply = get_with(server.port, &headers, &first);
        let shown = shown(&reply);
        (shown, reply)
    };
    let (shown, reply) = explained("1");
    assert_eq!(
        shown["data"]["explain"]["stages"],
        json!([of_sources.clone(), of_points])
    );
    let said = said_of(OF_BOTH, FIRST_QUERY);
    assert!(reply.body.ends_with(&format!("}}}}{said}}}")));
    let november = questions().swap_remove(0);
    let plain = get(server.port, "t1", &first);
    assert_eq!(plain.body, body("effective", FIRST, &november.of_t1, &said));
    let result = result_of("effective", FIRST, &november.of_t1);
    assert!(reply.body.contains(&format!("{{{result},\"explain\"")));
    requests.extend([(reply.query_id, 2), (plain.query_id.clone(), 2)]);
    let (shown, reply) = explained("only");
    let shown = &shown["data"]["explain"];
    assert_eq!(shown["stages"], json!([of_sources.clone()]));
    assert_eq!(shown["statements"][0]["sql"], of_sources["sql"]);
    assert_eq!(
        shown["undetermined"],
        json!(["statements after these depend on their rows"])
    );
    requests.push((reply.query_id, 0));
    assert_statements(&client, &requests).await;

    // A pattern that ClickHouse refuses, with a second statement and without.
    four_sources()
        .store(database.name(), &[&client], "four", 1)
        .await;
    let noon = Times::At(day(33) + 12 * HOUR);
    let bad = |range: &str| {
        let query = format!(
            "sum(sum_over_time(costql:effective{{billing_account=\"A\",sub_account=~\"a{{1001}}\"}}[{range}]))"
        );
        get(server.port, "four", &path(&query, noon))
    };
    let (sent_both, sent_one) = (bad("84h"), bad("1h"));
    assert_eq!(sent_both.status, 400, "{}", sent_both.body);
    assert!(sent_both.body.contains("a{1001}"), "{}", sent_both.body);
    assert_eq!(sent_one.body, sent_both.body);
    assert_eq!(sent_one.status, 400);

    // What is said of single series is that of the series that stay.
    let by_account = "sum by (billing_account) (sum_over_time(costql:effective[84h]))";
    let first_of_three = format!("{}&limit=1", path(by_account, noon));
    let first_of_three = costql_days::shown(&get(server.port, "four", &first_of_three));
    let of_a = ("A".to_owned(), "56.00".to_owned());
    assert_eq!(amounts(&first_of_three, &["billing_account"]), [of_a]);
    assert_eq!(
        first_of_three["cost"]["windows"],
        json!([{
            "t": day(33) + 12 * HOUR,
            "from": "2026-11-30T00:00:00Z",
            "until": "2026-12-02T08:00:00Z",
        }])
    );
    assert!(
        warnings(&first_of_three).contains(&"results truncated due to limit".to_owned()),
        "{first_of_three}"
    );

    // The rows that a statement reads are its limit.
    let of_an_hour = "sum(sum_over_time(costql:effective{billing_account=\"A\"}[1h]))";
    let of_an_hour = path(of_an_hour, noon);
    let alone = get(server.port, "four", &of_an_hour);
    let [rows_of_sources] = rows_read(&client, &alone.query_id).await;
    let of_both: [u64; 2] = rows_read(&client, &plain.query_id).await;
    let rows = of_both[0].max(of_both[1]);
    drop(server);
    let too_many_rows = |limit: u64| {
        format!(
            "QUERY_LIMIT_EXCEEDED: the query reads more than {limit} rows \
             (PULSUS_COST_MAX_ROWS_READ); choose a shorter range or add a filter"
        )
    };
    for (limit, tenant, path, is_refused) in [
        (rows, "t1", &first, false),
        (rows - 1, "t1", &first, true),
        (rows_of_sources, "four", &of_an_hour, false),
        (rows_of_sources - 1, "four", &of_an_hour, true),
    ] {
        let setting = [("PULSUS_COST_MAX_ROWS_READ", limit.to_string())];
        let setting = setting
            .each_ref()
            .map(|(name, value)| (*name, value.as_str()));
        let limited = spawn_with(port, &database, &setting);
        let reply = get(limited.port, tenant, path);
        match is_refused {
            true => assert_refused(&reply, 422, "execution", &too_many_rows(limit)),
            false => assert_eq!(reply.status, 200, "{limit}: {}", reply.body),
        }
    }

    // The same for the bills in a range, when more of them have come since
    // the first statement.
    let taken = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_taken_it")).await;
    let enough = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_enough_it")).await;
    let fewer = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_fewer_it")).await;
    let (reply, rows) = bills_come_meanwhile(port, taken, None).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let (reply, _) = bills_come_meanwhile(port, enough, Some(rows)).await;
    assert_eq!(reply.status, 200, "{rows}: {}", reply.body);
    let (reply, _) = bills_come_meanwhile(port, fewer, Some(rows - 1)).await;
    assert_refused(&reply, 422, "execution", &too_many_rows(rows - 1));

    let all_labels = path("sum_over_time(costql:effective[30d])", FIRST);
    let fixed = "sum by (provider) (sum_over_time(costql:effective{provider=\"GCP\"}[30d] @ \
                 1796083200))";
    let fixed = path(fixed, Times::Chart(DECEMBER, DECEMBER + 2 * DAY, DAY));
    let chart = path(CHART, IN_A_CHART);
    for (setting, value, path, refusal) in [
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

    // A day without the amount is no sample.
    let setting = [("PULSUS_PROMQL_MAX_SAMPLES", "1")];
    let limited = spawn_with(port, &database, &setting);
    let listed = "sum(sum_over_time(costql:list{provider=\"Google Cloud\"}[1d]))";
    let listed = path(listed, Times::Chart(day(31), day(34), DAY));
    let one_point = costql_days::shown(&get(limited.port, "four", &listed));
    let point = ("2026-12-01T00".to_owned(), "28.80".to_owned());
    assert_eq!(amounts(&one_point, &[]), [point]);
    drop(limited);

    let without_tables =
        ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_no_tables_it")).await;
    let server = spawn(no_tables_port, &without_tables);
    let refused = get(server.port, "t1", &first);
    assert_refused(
        &refused,
        503,
        "unavailable",
        "SOURCE_UNAVAILABLE: this database was built without CostQL",
    );
    assert_statements(&client, &[(refused.query_id, 1)]).await;
    assert_eq!(get(server.port, "t1", &path("up", FIRST)).status, 200);
}

/// Asks for bills of which none counts, in `database`, which is new, and
/// stores 1,000 publications before the second statement: the answer, and the
/// rows that this statement has read if there is no `limit`.
async fn bills_come_meanwhile(port: u16, database: ScopedDb, limit: Option<u64>) -> (Reply, u64) {
    const BILLS: &str = "read bills_reported";
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let books = without_december();
    books.store_sources(database.name(), &client, "t1").await;
    books
        .store_deliveries(database.name(), &[&client], "t1", 1, 2_001)
        .await;
    let proxy = LossyProxy::before(clickhouse_address());
    let address = proxy.address.to_string();
    let limit_text = limit.unwrap_or(1_000_000_000).to_string();
    let env = [
        ("CLICKHOUSE_SERVERS", address.as_str()),
        ("CLICKHOUSE_DB", database.name()),
        ("PULSUS_COST_MAX_ROWS_READ", limit_text.as_str()),
    ];
    let server = Server::spawn(port, &env);
    let query = "sum(sum_over_time(costql:invoice[10d]))";
    let path = path(query, Times::At(day(20)));
    proxy.lay(BILLS, Fault::Delay);
    let reply = std::thread::scope(|scope| {
        let asked = scope.spawn(|| get(server.port, "t1", &path));
        proxy.wait_arrived(BILLS);
        let sql = format!(
            "INSERT INTO {database}.cost_publications \
             SELECT newest.* REPLACE(number + 1 AS epoch, toUInt128(number + 1) AS scope_key, \
             number + 1 AS claim_id) \
             FROM (SELECT * FROM {database}.cost_publications WHERE epoch = (\
             SELECT max(epoch) FROM {database}.cost_publications)) AS newest \
             CROSS JOIN numbers(1000) AS numbers"
        );
        let runtime = tokio::runtime::Handle::current();
        tokio::task::block_in_place(|| runtime.block_on(run(&client, &sql)));
        proxy.let_go(BILLS);
        asked.join().expect("an answer")
    });
    if limit.is_some() {
        return (reply, 0);
    }
    let [of_sources, of_bills] = rows_read(&client, &reply.query_id).await;
    assert!(of_bills > of_sources, "{of_bills}, {of_sources}");
    (reply, of_bills)
}

/// A remote write of `names`, each with `job="a"`, a sample, a description
/// and an exemplar at `now`, in milliseconds.
fn pushed(names: &[&str], now: i64) -> Vec<u8> {
    use prost::Message;
    use pulsus_write::protocols::remote_write::{
        Exemplar, Label, MetricMetadataProto, Sample, TimeSeries, WriteRequest,
    };
    let label = |name: &str, value: &str| Label {
        name: name.to_owned(),
        value: value.to_owned(),
    };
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

/// The headers of a remote write of `t1`.
const REMOTE_WRITE: [(&str, &str); 2] = [
    ("x-scope-orgid", "t1"),
    ("content-type", "application/x-protobuf"),
];

/// Stores `up{job="a"}` at `seconds`, and waits until it is found.
async fn with_up(server: &Server, seconds: i64) {
    let sent = pushed(&["up"], seconds * 1_000);
    let reply = call(server.port, "POST", "/api/v1/write", &REMOTE_WRITE, sent);
    assert!(reply.status < 300, "{}: {}", reply.status, reply.body);
    let times = Some((seconds - 600, seconds + 60));
    for path in [
        list("series", &["up"], times),
        list("series", &[r#"{__name__=~"up"}"#], times),
        format!(
            "/api/v1/query_exemplars?query=up&start={}&end={}",
            seconds - 600,
            seconds + 60
        ),
    ] {
        let deadline = Instant::now() + Duration::from_secs(40);
        while get(server.port, "t1", &path).body == success("[]") {
            assert!(Instant::now() < deadline, "{path}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

const SERIES_OF_UP: &str = r#"{"__name__":"up","job":"a"}"#;

/// T8 of query plan 5: a name that no list means, on every route, for a
/// tenant without a source and for one that has one.
#[tokio::test(flavor = "multi_thread")]
async fn a_cost_name_on_the_other_routes() {
    skip_unless_live!();
    let port: u16 = 31_281;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_names_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    store_november(database.name(), &[&client]).await;
    let server = spawn_with(port, &database, &[("PULSUS_CACHE_TTL", "1s")]);
    wait_for_source(server.port, "t1").await;
    let mut requests = Vec::new();
    for (tenant, names) in [
        ("without-bills", &["costql:effective", OF_EFFECTIVE][..]),
        ("t1", &["costql:invoice_list", "costql:efective"]),
    ] {
        for name in names {
            for (route, data) in [
                ("series", "[]"),
                ("labels", r#"["__name__"]"#),
                ("label/provider/values", "[]"),
                ("label/__name__/values", "[]"),
            ] {
                let path = in_november(route, &[name]);
                let reply = get(server.port, tenant, &path);
                let found = (reply.status, reply.body);
                assert_eq!(found, (200, success(data)), "{tenant}, {path}");
                requests.push((reply.query_id, 0));
            }
        }
        let path = format!("/api/v1/metadata?metric={}", names[0]);
        let reply = get(server.port, tenant, &path);
        assert_eq!((reply.status, reply.body), (200, success("{}")), "{path}");
        requests.push((reply.query_id, 0));
    }
    let in_a_query = encoded("sum_over_time(costql:effective[1d])");
    let path =
        format!("/api/v1/query_exemplars?query={in_a_query}&start={NOVEMBER}&end={DECEMBER}");
    for tenant in ["t1", "without-bills"] {
        let reply = get(server.port, tenant, &path);
        assert_eq!((reply.status, reply.body), (200, success("[]")), "{tenant}");
        requests.push((reply.query_id, 0));
    }
    assert_statements(&client, &requests).await;
}

/// T6 of query plan 5: nothing of a push with a reserved name is stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_pushed_cost_name() {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
    };
    use prost::Message;

    const REFUSED: &str = "metric name costql:legacy is reserved for cost names";
    skip_unless_live!();
    let port: u16 = 31_643;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_reserved_it")).await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let now = chrono::Utc::now().timestamp();

    let sent = pushed(&["up", "costql:legacy"], now * 1_000);
    let reply = call(server.port, "POST", "/api/v1/write", &REMOTE_WRITE, sent);
    assert_eq!((reply.status, reply.body.trim_end()), (400, REFUSED));

    let gauge = |name: &str| Metric {
        name: name.to_owned(),
        description: String::new(),
        unit: String::new(),
        metadata: Vec::new(),
        data: Some(metric::Data::Gauge(Gauge {
            data_points: vec![NumberDataPoint {
                time_unix_nano: u64::try_from(now).expect("after 1970") * 1_000_000_000,
                value: Some(number_data_point::Value::AsDouble(1.0)),
                ..NumberDataPoint::default()
            }],
        })),
    };
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![ScopeMetrics {
                scope: None,
                metrics: vec![gauge("up"), gauge("costql:legacy")],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    let body = request.encode_to_vec();
    let reply = call(server.port, "POST", "/v1/metrics", &REMOTE_WRITE, body);
    assert_eq!(reply.status, 400, "{}", reply.body);
    assert!(reply.body.contains(REFUSED), "{}", reply.body);

    let address = format!("http://127.0.0.1:{}", server.port);
    let mut exports = MetricsServiceClient::connect(address)
        .await
        .expect("it listens");
    let refused = exports.export(request).await.expect_err("it is refused");
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert_eq!(refused.message(), REFUSED);

    // What is stored of the next push is all that is there.
    with_up(&server, now).await;
    for (table, column) in [
        ("metric_series", "metric_name"),
        ("metric_metadata", "metric_name"),
        ("metric_samples", "toString(fingerprint)"),
    ] {
        let sql = format!("SELECT DISTINCT {column} AS s FROM {database}.{table} ORDER BY s");
        let stored = texts(&client, &sql).await;
        match table {
            "metric_samples" => assert_eq!(stored.len(), 1, "{stored:?}"),
            _ => assert_eq!(stored, ["up"], "{table}"),
        }
    }
}

/// What the lists of metrics have sent before there were cost names.
const STATEMENTS_OF_THE_METRICS: &str = include_str!("fixtures/pickers_of_metrics_statements.sql");

/// T7 of query plan 5: who has no source sees and sends what there was before.
#[tokio::test(flavor = "multi_thread")]
async fn pickers_without_a_source() {
    skip_unless_live!();
    let port: u16 = 31_644;
    let port_of_others: u16 = 31_649;
    let without = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_pickers_none_it")).await;
    let others = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_pickers_other_it")).await;
    let others = others.with_cost_tables().await;
    let client_of_others = client(&others).await;
    november()
        .store(others.name(), &[&client_of_others], "t3", 1)
        .await;
    let of_up = format!("[{SERIES_OF_UP}]");
    let labels = r#"["__name__","job"]"#;
    for (port, database) in [(port, &without), (port_of_others, &others)] {
        let client = client(database).await;
        let server = spawn_with(port, database, &[("PULSUS_CACHE_TTL", "1s")]);
        let seconds = chrono::Utc::now().timestamp() - 60;
        with_up(&server, seconds).await;
        if database.name() == others.name() {
            wait_for_source(server.port, "t3").await;
        }
        // The cache of labels does not go back so far, so a pattern is looked up.
        let times = Some((seconds - 3 * DAY, seconds + 60));
        let mut requests = Vec::new();
        for (route, selector, data, statements) in [
            ("label/__name__/values", None, r#"["up"]"#, 1),
            ("labels", None, labels, 1),
            ("label/job/values", None, r#"["a"]"#, 1),
            (
                "label/__name__/values",
                Some(r#"{__name__=~".*cost.*.*"}"#),
                "[]",
                1,
            ),
            (
                "label/__name__/values",
                Some(r#"{__name__=~"(?i).*cost.*"}"#),
                "[]",
                1,
            ),
            (
                "label/__name__/values",
                Some(r#"{__name__=~".*cost.*",provider="AWS"}"#),
                "[]",
                1,
            ),
            ("labels", Some(OF_EFFECTIVE), r#"["__name__"]"#, 0),
            ("label/provider/values", Some(OF_EFFECTIVE), "[]", 0),
            (
                "labels",
                Some(r#"{__name__=~"costql:effective|up"}"#),
                labels,
                2,
            ),
            (
                "label/job/values",
                Some(r#"{__name__=~"costql:effective|up"}"#),
                r#"["a"]"#,
                2,
            ),
            (
                "labels",
                Some(r#"{__name__=~".*costql:effective.*"}"#),
                r#"["__name__"]"#,
                1,
            ),
            ("series", Some("costql:effective"), "[]", 0),
            ("series", Some("up"), of_up.as_str(), 1),
        ] {
            let path = list(route, selector.as_slice(), times);
            let mut replies = vec![get(server.port, "t1", &path)];
            if !route.starts_with("label/") {
                replies.push(post(server.port, "t1", &path));
            }
            for reply in replies {
                assert_eq!((reply.status, reply.body), (200, success(data)), "{path}");
                requests.push((reply.query_id, statements));
            }
        }
        // The cache of labels cannot answer for all time.
        let path = list(
            "label/provider/values",
            &[r#"{__name__=~"costql:effective|costql:billed"}"#],
            None,
        );
        let reply = get(server.port, "t1", &path);
        assert_eq!((reply.status, reply.body), (200, success("[]")), "{path}");
        requests.push((reply.query_id, 1));
        let reply = get(server.port, "t1", "/api/v1/metadata?limit=40000");
        let described = r#"{"up":[{"type":"gauge","help":"h","unit":""}]}"#;
        assert_eq!((reply.status, reply.body), (200, success(described)));
        requests.push((reply.query_id, 1));
        assert_statements(&client, &requests).await;
        let mut sent = BTreeSet::new();
        for (request, _) in &requests {
            sent.extend(statements_of(&client, database.name(), request).await);
        }
        let sent: Vec<String> = sent.into_iter().collect();
        let sent = sent.join(";\n\n") + ";\n";
        assert_eq!(sent, STATEMENTS_OF_THE_METRICS);

        let every = list("labels", &[r#"{__name__=~".*"}"#], times);
        assert_eq!(get(server.port, "t1", &every).status, 400);
        for path in ["/api/v1/label/job/values?", "/api/v1/metadata?"] {
            assert_eq!(post(server.port, "t1", path).status, 405, "{path}");
        }
    }
}

/// T9 of query plan 5.
#[tokio::test(flavor = "multi_thread")]
async fn what_the_pickers_show() {
    skip_unless_live!();
    let port: u16 = 31_667;
    let port_of_two: u16 = 31_668;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_pickers_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    store_november(database.name(), &[&client]).await;
    let server = spawn_with(port, &database, &[("PULSUS_CACHE_TTL", "1s")]);
    for tenant in ["t1", "t2"] {
        wait_for_source(server.port, tenant).await;
    }
    let assert_shown = |tenant: &str, path: &str, expected: &str| -> String {
        let reply = get(server.port, tenant, path);
        let ctx = format!("{tenant}, {path}");
        assert_eq!((reply.status, &reply.body[..]), (200, expected), "{ctx}");
        reply.query_id
    };

    let of_team = "label/U__tag_3a_team/values";
    let in_aws = r#"{provider="AWS",__name__="costql:effective"}"#;
    let keys_of = [
        ("t1", labels_with(&["enabled", "owner", "team"])),
        ("t2", labels_with(&["enabled", "note", "owner", "team"])),
    ];
    for (tenant, labels) in &keys_of {
        for selector in [OF_EFFECTIVE, r#"{__name__=~".*costql:effective.*"}"#] {
            let path = in_november("labels", &[selector]);
            assert_shown(tenant, &path, &success(labels));
            assert_eq!(post(server.port, tenant, &path).body, success(labels));
        }
        assert_shown(
            tenant,
            &in_november("label/__name__/values", &[]),
            &success(NAMES),
        );
    }
    let teams = r#"["data","ops","pay"]"#;
    assert_shown(
        "t2",
        &in_november(of_team, &[OF_EFFECTIVE]),
        &success(teams),
    );
    let untagged = in_november("label/U__tag_3a_note/values", &[OF_EFFECTIVE]);
    assert_shown("t2", &untagged, &success(r#"["(untagged)"]"#));

    let of_basis = r#"{__name__=~"costql:effective|costql:billed"}"#;
    for (route, selector, data) in [
        (of_team, OF_EFFECTIVE, r#"["data","pay"]"#),
        (of_team, in_aws, r#"["data"]"#),
        (
            of_team,
            r#"{__name__="costql:effective","tag:team"=~"p.*"}"#,
            r#"["pay"]"#,
        ),
        (
            "label/U__tag_3a_owner/values",
            OF_EFFECTIVE,
            r#"["ana@example.com","dan@example.com"]"#,
        ),
        (
            "label/U__tag__state_3a_team/values",
            OF_EFFECTIVE,
            r#"["absent","empty","unknown","value"]"#,
        ),
        (
            "label/provider/values",
            OF_EFFECTIVE,
            r#"["AWS","Google Cloud"]"#,
        ),
        (
            "label/provider/values",
            r#"{__name__=~"costql:effective|up",provider="AWS"}"#,
            r#"["AWS"]"#,
        ),
        ("label/region/values", OF_EFFECTIVE, "[]"),
        (
            "label/cost_basis/values",
            of_basis,
            r#"["billed","effective"]"#,
        ),
        ("label/billing_month/values", OF_EFFECTIVE, "[]"),
        ("label/Job/values", OF_EFFECTIVE, "[]"),
        ("label/job/values", OF_EFFECTIVE, "[]"),
        (
            "labels",
            r#"{__name__="costql:effective",job="a"}"#,
            &labels_with(&[])[..],
        ),
        (
            "labels",
            r#"{__name__="costql:effective",billing_month="2026-11"}"#,
            r#"["__name__"]"#,
        ),
        ("label/__name__/values", r#"{provider="AWS"}"#, NAMES),
        ("label/__name__/values", r#"{job="a"}"#, NAMES),
        (
            "label/__name__/values",
            r#"{billing_month="2026-11"}"#,
            "[]",
        ),
        (
            "label/__name__/values",
            r#"{__name__=~"(?i).*COST.*eff.*"}"#,
            r#"["costql:effective"]"#,
        ),
    ] {
        assert_shown("t1", &in_november(route, &[selector]), &success(data));
    }

    // The groups.
    let all = series("effective", &GROUPS);
    let path = in_november("series", &["costql:effective"]);
    assert_shown("t1", &path, &success(&listed(&all)));
    assert_eq!(post(server.port, "t1", &path).body, success(&listed(&all)));
    let of_list = in_november("series", &["costql:list"]);
    assert_shown("t1", &of_list, &success(&listed(&series("list", &GROUPS))));
    assert_shown("t1", &format!("{path}&limit=1"), &cut(&listed(&all[..1])));
    let of_dan = r#"{__name__="costql:effective","tag:owner"="dan@example.com"}"#;
    let (account, sub_account, resource, _) = GROUPS[2];
    let with_owner = (
        account,
        sub_account,
        resource,
        &[
            ("tag:owner", "dan@example.com"),
            ("tag_state:owner", "value"),
            ("tag_type:owner", "string"),
        ][..],
    );
    let of_owner = listed(&series("effective", &[with_owner]));
    assert_shown("t1", &in_november("series", &[of_dan]), &success(&of_owner));

    // The time: at least 31 days, and the end not in it.
    let in_range =
        |route: &str, name: &str, from: i64, until: i64| list(route, &[name], Some((from, until)));
    let third = day(33);
    for (from, until) in [(third + 23 * HOUR, third + DAY), (third, third + DAY)] {
        let path = in_range(of_team, OF_EFFECTIVE, from, until);
        assert_shown("t1", &path, &success(r#"["data","pay"]"#));
    }
    let (twentieth, sub_accounts) = (day(20) + 10 * HOUR, "label/sub_account/values");
    let path = in_range(sub_accounts, OF_EFFECTIVE, twentieth - HOUR, twentieth);
    assert_shown("t1", &path, &success(r#"["proj-a"]"#));
    let path = in_range(sub_accounts, OF_EFFECTIVE, twentieth - HOUR, twentieth + 1);
    assert_shown("t1", &path, &success(r#"["111","proj-a","proj-b"]"#));
    let end = twentieth + 31 * DAY + HOUR;
    for (name, data) in [
        ("costql:effective", "[]"),
        ("costql:invoice", r#"["111","proj-a","proj-b"]"#),
    ] {
        let path = in_range(sub_accounts, name, end - HOUR, end);
        assert_shown("t1", &path, &success(data));
    }
    let always = list(of_team, &[OF_EFFECTIVE], None);
    assert_shown("t1", &always, &success(r#"["data","pay"]"#));

    // The descriptions.
    let effective = r#""costql:effective":[{"type":"unknown","help":"Cost with commitments and prepayments spread over the charges they cover, by charge date. Ask sum_over_time(costql:effective[$__range]). Its lists go back at least 31 days from the end of the time range, so what you pick there can have no cost in the time shown.","unit":""}]"#;
    let billed = r#""costql:billed":[{"type":"unknown","help":"Cost as it is billed, by charge date. Ask sum_over_time(costql:billed[$__range]). Its lists go back at least 31 days from the end of the time range, so what you pick there can have no cost in the time shown.","unit":""}]"#;
    for (parameters, data) in [
        ("metric=costql:effective", format!("{{{effective}}}")),
        ("limit=1", format!("{{{billed}}}")),
        ("limit=0", "{}".to_owned()),
    ] {
        assert_shown(
            "t1",
            &format!("/api/v1/metadata?{parameters}"),
            &success(&data),
        );
    }

    // How many statements the lists send.
    let mut requests = Vec::new();
    for (route, matches, statements) in [
        ("label/provider/values", &[of_basis][..], 1),
        (
            "label/provider/values",
            &[r#"{__name__=~"costql:effective|costql:billed",cost_basis=~"billed|effective"}"#],
            2,
        ),
        ("series", &[of_basis], 2),
        ("label/cost_basis/values", &[of_basis], 2),
        (
            "label/provider/values",
            &[r#"{__name__=~"costql:effective|costql:invoice"}"#],
            2,
        ),
        ("label/provider/values", &[OF_EFFECTIVE, in_aws], 2),
        ("label/provider/values", &[OF_EFFECTIVE, OF_EFFECTIVE], 1),
        ("label/job/values", &[OF_EFFECTIVE], 1),
        ("label/Job/values", &[OF_EFFECTIVE], 0),
        ("labels", &[r#"{__name__=~".+"}"#], 0),
        ("label/__name__/values", &[OF_EFFECTIVE], 0),
    ] {
        let reply = get(server.port, "t1", &in_november(route, matches));
        assert_eq!(reply.status, 200, "{}", reply.body);
        requests.push((reply.query_id, statements));
    }
    let metadata = get(server.port, "t1", "/api/v1/metadata");
    requests.push((metadata.query_id, 0));
    assert_lists(&[&client], &requests).await;
    // With today's one look for names beside it.
    let path = list("label/provider/values", &[of_basis], None);
    let both = assert_shown("t1", &path, &success(r#"["AWS","Google Cloud"]"#));
    assert_lists(&[&client], &[(both.clone(), 1)]).await;
    assert_statements(&client, &[(both, 2)]).await;

    // The statement alone.
    let only = [("x-scope-orgid", "t1"), ("x-pulsus-explain", "only")];
    let path = in_november("label/provider/values", &[OF_EFFECTIVE]);
    let reply = get_with(server.port, &only, &path);
    assert_eq!(reply.status, 200, "{}", reply.body);
    let text = "arrayFilter(pair -> pair.2 != '', [(1, ifNull(ServiceProviderName, ''))])";
    assert!(reply.body.contains(text), "{}", reply.body);
    assert_statements(&client, &[(reply.query_id, 0)]).await;

    // Beside a metric.
    let seconds = chrono::Utc::now().timestamp() - 60;
    with_up(&server, seconds).await;
    let to_now = Some((NOVEMBER, seconds + 60));
    let names = list("label/__name__/values", &[], to_now);
    let with_it = NAMES.replace(']', r#","up"]"#);
    assert_shown("t1", &names, &success(&with_it));
    let two = r#"["costql:billed","costql:contracted"]"#;
    assert_shown("t1", &format!("{names}&limit=2"), &cut(two));
    let of_both = r#"{__name__=~"costql:effective|up"}"#;
    let path = list("series", &[of_both], to_now);
    let mut with_it = all.clone();
    with_it.push(SERIES_OF_UP.to_owned());
    assert_shown("t1", &path, &success(&listed(&with_it)));
    let of_job = r#"{__name__=~"costql:effective|up",job="a"}"#;
    let of_series = format!("[{SERIES_OF_UP}]");
    for (route, data) in [
        ("labels", &labels_with(&["job"])[..]),
        ("label/provider/values", "[]"),
        ("label/job/values", r#"["a"]"#),
        ("series", &of_series),
    ] {
        let path = list(route, &[of_job], to_now);
        let sent = assert_shown("t1", &path, &success(data));
        assert_lists(&[&client], &[(sent, 1)]).await;
    }
    let described = get(server.port, "t1", "/api/v1/metadata").body;
    let of_up = r#","up":[{"type":"gauge","help":"h","unit":""}]}}"#;
    assert!(described.ends_with(of_up), "{described}");
    assert!(described.contains(effective), "{described}");

    // A list that is cut before the metrics join it.
    let of_two = spawn_with(port_of_two, &database, &[("PULSUS_COST_MAX_SERIES", "2")]);
    wait_for_source(of_two.port, "t1").await;
    let matches = [
        r#"{__name__="costql:effective",resource_id=~"vm-1|vm-2"}"#,
        r#"{__name__="costql:effective",resource_id=~"bkt-1|i-1"}"#,
    ];
    let path = in_november("label/resource_id/values", &matches);
    assert_eq!(
        get(of_two.port, "t1", &path).body,
        cut(r#"["bkt-1","i-1"]"#)
    );
}

/// T8 of query plan 8.
#[tokio::test(flavor = "multi_thread")]
async fn tags_in_the_pickers() {
    skip_unless_live!();
    let port: u16 = 31_670;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_pickers_tags_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    of_many_keys()
        .store(database.name(), &[&client], "t1", 1)
        .await;
    let server = spawn_with(port, &database, &[("PULSUS_CACHE_TTL", "1s")]);
    wait_for_source(server.port, "t1").await;
    let seconds = chrono::Utc::now().timestamp() - 60;
    with_up(&server, seconds).await;
    let labels = labels_with(&[
        "app_kubernetes_io_name",
        "cost_center",
        "enabled",
        "owner",
        "tag:123456789/env",
        "tag:Region",
        "team",
    ]);
    let of_resource =
        |resource: &str| format!(r#"{{__name__="costql:effective",resource_id="{resource}"}}"#);
    let (of_vm_3, of_vm_2) = (of_resource("vm-3"), of_resource("vm-2"));
    const UNTAGGED: &[(&str, &str)] = &[("team", "(untagged)")];
    let of_untagged = [1, 4, 0].map(|number| {
        let (account, _, resource, _) = GROUPS[number];
        (account, None, resource, UNTAGGED)
    });
    let of_untagged = listed(&series("effective", &of_untagged));
    let of_both = r#"{__name__=~"costql:effective|up"}"#;
    let mut requests = Vec::new();
    for (route, matches, data, statements) in [
        ("labels", &[OF_EFFECTIVE][..], &labels[..], 1),
        (
            "label/team/values",
            &[OF_EFFECTIVE],
            r#"["(untagged)","data","pay"]"#,
            1,
        ),
        (
            "label/team/values",
            &[&of_vm_3, &of_vm_2],
            r#"["(untagged)","data"]"#,
            2,
        ),
        ("label/team/values", &[&of_vm_3], "[]", 1),
        ("label/job/values", &[OF_EFFECTIVE], "[]", 1),
        (
            "series",
            &[r#"{__name__="costql:effective",team="(untagged)"}"#],
            &of_untagged,
            1,
        ),
        ("label/__name__/values", &[r#"{job="a"}"#], NAMES, 0),
    ] {
        let path = in_november(route, matches);
        let reply = get(server.port, "t1", &path);
        let expected = (200, success(data));
        assert_eq!((reply.status, reply.body), expected, "{path}");
        requests.push((reply.query_id, statements));
    }
    let to_now = Some((NOVEMBER, seconds + 60));
    let path = list("label/job/values", &[of_both], to_now);
    let reply = get(server.port, "t1", &path);
    assert_eq!((reply.status, reply.body), (200, success(r#"["a"]"#)));
    requests.push((reply.query_id, 1));
    assert_lists(&[&client], &requests).await;

    let path = format!("{}&limit=2", in_november("labels", &[OF_EFFECTIVE]));
    let first = cut(r#"["__name__","app_kubernetes_io_name"]"#);
    assert_eq!(get(server.port, "t1", &path).body, first);
}

/// T9b of query plan 5.
#[tokio::test(flavor = "multi_thread")]
async fn parameters_on_the_lists() {
    skip_unless_live!();
    let port: u16 = 31_669;
    let database =
        ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_pickers_params_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    store_november(database.name(), &[&client]).await;
    let server = spawn(port, &database);
    wait_for_source(server.port, "t1").await;
    let of_both = r#"{__name__=~"costql:effective|up"}"#;
    let with_job = r#"{__name__=~"costql:effective|up",job="a"}"#;
    let commented = format!("# cost_snapshot_id=x\n{of_both}");
    let mut requests = Vec::new();
    let mut assert_not_taken = |reply: Reply, name: &str, ctx: &str| {
        let error = format!("INVALID_CONTEXT: {name} is not a parameter of this server");
        let expected = (400, envelope("bad_data", &error));
        assert_eq!((reply.status, reply.body), expected, "{ctx}");
        requests.push((reply.query_id, 0));
    };
    let snapshot = "cost_snapshot_id";
    for route in [
        "labels",
        "label/provider/values",
        "label/job/values",
        "series",
    ] {
        for matches in [&[of_both][..], &[with_job]] {
            let path = format!("{}&{snapshot}=x", in_november(route, matches));
            assert_not_taken(get(server.port, "t1", &path), snapshot, &path);
            if !route.starts_with("label/") {
                assert_not_taken(post(server.port, "t1", &path), snapshot, &path);
            }
        }
        for matches in [&[&commented[..]][..], &["up", &commented]] {
            let path = in_november(route, matches);
            assert_not_taken(get(server.port, "t1", &path), snapshot, &path);
        }
    }
    for name in [
        "cost_snapshot_id",
        "cost_as_of",
        "cost_execution_manifest_id",
        "cost_asked_at",
        "cost_classification_view",
        "cost_classification_version",
        "cost_allocation_view",
        "cost_grain_policy",
        "cost_time_policy",
        "cost_partial_result_policy",
        "cost_windows_from",
        "cost_windows_of",
        "cost_fill_policy",
        "cost_x",
    ] {
        let path = format!("{}&{name}=x", in_november("labels", &[of_both]));
        assert_not_taken(get(server.port, "t1", &path), name, &path);
    }
    let query = format!("{}&{snapshot}=x", path(FIRST_QUERY, FIRST));
    assert_not_taken(get(server.port, "t1", &query), snapshot, &query);
    assert_statements(&client, &requests).await;

    // Where no bill is read, and the parameters that no list has.
    let unchanged = |tenant: &str, path: &str, parameter: &str| {
        let plain = get(server.port, tenant, path);
        let with = get(server.port, tenant, &format!("{path}&{parameter}"));
        assert_eq!(plain.status, 200, "{path}: {}", plain.body);
        assert_eq!(
            (with.status, with.body),
            (200, plain.body),
            "{path}, {parameter}"
        );
    };
    let refused = "cost_snapshot_id=x";
    unchanged("t1", &in_november("label/__name__/values", &[]), refused);
    unchanged(
        "t1",
        &in_november("label/__name__/values", &[OF_EFFECTIVE]),
        refused,
    );
    unchanged("t1", "/api/v1/metadata?limit=3", refused);
    for route in ["labels", "label/provider/values", "series"] {
        unchanged("t1", &in_november(route, &["up"]), refused);
        unchanged("t1", &in_november(route, &[r#"{__name__=~".+"}"#]), refused);
        let path = in_november(route, &[OF_EFFECTIVE]);
        unchanged("without-bills", &path, refused);
        for other in [
            "time=1",
            "step=60",
            "timeout=30s",
            "stats=all",
            "lookback_delta=1m",
        ] {
            unchanged("t1", &path, other);
        }
    }
}

// --- How far costs are complete ---

/// 3 December, 12:00.
const NOON: i64 = day(33) + 12 * HOUR;
const MAIN: &str = r#"{"source_id":"gcp-main","granularity":"hour","from":"2026-11-02T00:00:00Z","until":"2026-12-02T08:00:00Z"}"#;
const TWO: &str = r#"{"source_id":"gcp-two","granularity":"hour","from":"2026-11-02T00:00:00Z","until":"2026-12-02T00:00:00Z"}"#;
const OF_AWS: &str = r#"{"source_id":"aws-main","granularity":"day","from":null,"until":null}"#;
const OF_AZURE: &str = r#"{"source_id":"azure-main","granularity":"day","from":null,"until":null}"#;
const MAIN_TO: &str = "data complete to 2026-12-02T08:00:00Z (gcp-main)";
const TWO_TO: &str = "data complete to 2026-12-02T00:00:00Z (gcp-two)";
const AWS_SAYS: &str =
    "aws-main does not state up to when it is complete; its costs can be missing";
const AZURE_SAYS: &str = "azure-main has not reported yet; its costs are not in this answer";

/// What an answer says beside its series: the warnings, the sources, and the
/// entries of `windows` and of `unknown`.
fn said(warnings: &[&str], sources: &[&str], windows: &[String], unknown: &[String]) -> String {
    let warnings = match warnings {
        [] => String::new(),
        warnings => format!(r#","warnings":{}"#, json!(warnings)),
    };
    let member = |name: &str, entries: &[String]| match entries {
        [] => String::new(),
        entries => format!(r#","{name}":[{}]"#, entries.join(",")),
    };
    format!(
        r#"{warnings},"cost":{{"attribution":"charge_start","complete_until":[{}]{}{}}}"#,
        sources.join(","),
        member("windows", windows),
        member("unknown", unknown),
    )
}

fn window(time: i64, from: i64, until: i64) -> String {
    let (from, until) = (written(from), written(until));
    format!(r#"{{"t":{time},"from":"{from}","until":"{until}"}}"#)
}

fn lacks(labels: &str, time: i64, reason: &str) -> String {
    format!(r#"{{"labels":{labels},"t":{time},"reason":"{reason}"}}"#)
}

/// A query on the four sources, what `t1` and `t2` are answered, what is said
/// beside it, and how many statements it sends.
struct Asked {
    query: String,
    basis: &'static str,
    times: Times,
    of_t1: Vec<Expected>,
    of_t2: Vec<Expected>,
    said: String,
    statements: usize,
}

fn asked_of_four_sources() -> Vec<Asked> {
    const LATE: &str = "not_yet_reported";
    const ALL: [&str; 4] = [OF_AWS, OF_AZURE, MAIN, TWO];
    const ALL_SAY: [&str; 4] = [MAIN_TO, TWO_TO, AWS_SAYS, AZURE_SAYS];
    const WITHOUT_B: &str = r#"{billing_account!="B"}"#;
    const GOOGLE: &str = r#"{provider="Google Cloud"}"#;
    const OF_A: &str = r#"{billing_account="A"}"#;
    let (account_a, account_b, account_c) = (
        "billing_account=A",
        "billing_account=B",
        "billing_account=C",
    );
    let (google, aws) = ("provider=Google Cloud", "provider=AWS");
    let asked = |query: &str, times, of_t1, of_t2, said| Asked {
        query: query.to_owned(),
        basis: "effective",
        times,
        of_t1,
        of_t2,
        said,
        statements: 2,
    };
    let at = |labels, currency, amount| (labels, currency, vec![(NOON, amount)]);
    let to = |until: i64| window(NOON, day(30), until);
    let [first, second, third, fourth] = [31, 32, 33, 34].map(day);
    let each_day = Times::Chart(first, fourth, DAY);
    let late = |labels: &str, currency: &str, basis: &str, time| {
        lacks(&metric(labels, currency, basis), time, LATE)
    };
    let of_google =
        |basis: &'static str, of_t1, of_t2, warnings: &[&str], unknown: &[String]| Asked {
            basis,
            ..asked(
                &format!("sum(sum_over_time(costql:{basis}{GOOGLE}[1d]))"),
                Times::Chart(first, third, DAY),
                vec![("", "GBP", of_t1)],
                vec![("", "GBP", of_t2)],
                said(warnings, &[MAIN, TWO], &[], unknown),
            )
        };
    let by_hour = Times::Chart(second + 7 * HOUR, second + 10 * HOUR, HOUR);
    let to_eight = |amount: &'static str| {
        let hours = [7, 8].map(|hour| (second + hour * HOUR, amount));
        vec![("", "GBP", hours.to_vec())]
    };
    let of_a = |range: &str| format!("sum(sum_over_time(costql:effective{OF_A}[{range}]))");
    let after_nine = [late("", "GBP", "effective", second + 9 * HOUR)];
    let begins = "gcp-main is complete from 2026-11-02T00:00:00Z; costs before that can be missing";
    vec![
        asked(
            "sum by (billing_account) (sum_over_time(costql:effective[84h]))",
            Times::At(NOON),
            vec![
                at(account_a, "GBP", "56.00"),
                at(account_b, "GBP", "2.40"),
                at(account_c, "USD", "79.00"),
            ],
            vec![
                at(account_a, "GBP", "392.00"),
                at(account_b, "GBP", "16.80"),
                at(account_c, "USD", "553.00"),
            ],
            said(&ALL_SAY, &ALL, &[to(second), to(second + 8 * HOUR)], &[]),
        ),
        asked(
            "sum by (provider) (sum_over_time(costql:effective[84h]))",
            Times::At(NOON),
            vec![at(google, "GBP", "50.40"), at(aws, "USD", "79.00")],
            vec![at(google, "GBP", "352.80"), at(aws, "USD", "553.00")],
            said(&ALL_SAY, &ALL, &[to(second)], &[]),
        ),
        asked(
            "sum(sum_over_time(costql:effective[84h]))",
            Times::At(NOON),
            vec![at("", "GBP", "50.40"), at("", "USD", "48.00")],
            vec![at("", "GBP", "352.80"), at("", "USD", "336.00")],
            said(&ALL_SAY, &ALL, &[to(second)], &[]),
        ),
        asked(
            &format!("sum(sum_over_time(costql:effective{WITHOUT_B}[84h]))"),
            Times::At(NOON),
            vec![at("", "GBP", "56.00"), at("", "USD", "56.00")],
            vec![at("", "GBP", "392.00"), at("", "USD", "392.00")],
            said(
                &[MAIN_TO, AWS_SAYS, AZURE_SAYS],
                &[OF_AWS, OF_AZURE, MAIN],
                &[to(second + 8 * HOUR)],
                &[],
            ),
        ),
        asked(
            "sum(sum_over_time(costql:effective[1d]))",
            each_day,
            vec![
                ("", "GBP", vec![(first, "24.00"), (second, "26.40")]),
                ("", "USD", vec![(first, "24.00"), (second, "24.00")]),
            ],
            vec![
                ("", "GBP", vec![(first, "168.00"), (second, "184.80")]),
                ("", "USD", vec![(first, "168.00"), (second, "168.00")]),
            ],
            said(
                &ALL_SAY,
                &ALL,
                &[],
                &["GBP", "USD"].map(|currency| late("", currency, "effective", third)),
            ),
        ),
        asked(
            "sum by (billing_account) (sum_over_time(costql:effective[1d]))",
            each_day,
            vec![
                (
                    account_a,
                    "GBP",
                    vec![(first, "24.00"), (second, "24.00"), (third, "8.00")],
                ),
                (account_b, "GBP", vec![(second, "2.40")]),
                (
                    account_c,
                    "USD",
                    vec![
                        (first, "24.00"),
                        (second, "24.00"),
                        (third, "24.00"),
                        (fourth, "7.00"),
                    ],
                ),
            ],
            vec![
                (
                    account_a,
                    "GBP",
                    vec![(first, "168.00"), (second, "168.00"), (third, "56.00")],
                ),
                (account_b, "GBP", vec![(second, "16.80")]),
                (
                    account_c,
                    "USD",
                    vec![
                        (first, "168.00"),
                        (second, "168.00"),
                        (third, "168.00"),
                        (fourth, "49.00"),
                    ],
                ),
            ],
            said(
                &ALL_SAY,
                &ALL,
                &[window(third, second, second + 8 * HOUR)],
                &[
                    late(account_a, "GBP", "effective", fourth),
                    late(account_b, "GBP", "effective", third),
                ],
            ),
        ),
        of_google(
            "list",
            vec![(first, "28.80")],
            vec![(first, "201.60")],
            &[
                MAIN_TO,
                TWO_TO,
                "no list cost on some charges: 1 series lacks points, the first at \
                 2026-12-02T00:00:00Z",
            ],
            &[
                lacks(&metric("", "GBP", "list"), second, "basis_unavailable"),
                late("", "GBP", "list", third),
            ],
        ),
        of_google(
            "contracted",
            vec![(second, "28.56")],
            vec![(second, "199.92")],
            &[
                MAIN_TO,
                TWO_TO,
                "no contracted cost on some charges: 1 series lacks points, the first at \
                 2026-12-01T00:00:00Z",
            ],
            &[
                lacks(&metric("", "GBP", "contracted"), first, "basis_unavailable"),
                late("", "GBP", "contracted", third),
            ],
        ),
        of_google(
            "billed",
            vec![(first, "24.00"), (second, "26.40")],
            vec![(first, "168.00"), (second, "184.80")],
            &[MAIN_TO, TWO_TO],
            &[late("", "GBP", "billed", third)],
        ),
        // Windows that overlap: of A's the first holds the charge without a
        // list cost and the second does not; B's all end after its cutoff.
        Asked {
            basis: "list",
            ..asked(
                &format!("sum by (billing_account) (sum_over_time(costql:list{GOOGLE}[11h]))"),
                by_hour,
                vec![(account_a, "GBP", vec![(second + 8 * HOUR, "13.20")])],
                vec![(account_a, "GBP", vec![(second + 8 * HOUR, "92.40")])],
                said(
                    &[
                        MAIN_TO,
                        TWO_TO,
                        "no list cost on some charges: 1 series lacks points, the first at \
                         2026-12-02T07:00:00Z",
                    ],
                    &[MAIN, TWO],
                    &[],
                    &[
                        lacks(
                            &metric(account_a, "GBP", "list"),
                            second + 7 * HOUR,
                            "basis_unavailable",
                        ),
                        late(account_a, "GBP", "list", second + 9 * HOUR),
                        late(account_b, "GBP", "list", second + 7 * HOUR),
                    ],
                ),
            )
        },
        // At the limits of one source.
        asked(
            &of_a("1h"),
            by_hour,
            to_eight("1.00"),
            to_eight("7.00"),
            said(&[MAIN_TO], &[MAIN], &[], &after_nine),
        ),
        asked(
            &of_a("24h"),
            by_hour,
            to_eight("24.00"),
            to_eight("168.00"),
            said(&[MAIN_TO], &[MAIN], &[], &after_nine),
        ),
        Asked {
            statements: 1,
            ..asked(
                &of_a("1h"),
                Times::At(NOON),
                vec![],
                vec![],
                said(&[MAIN_TO], &[MAIN], &[], &[lacks("{}", NOON, LATE)]),
            )
        },
        asked(
            &of_a("24h"),
            Times::Chart(day(2), day(4), DAY),
            vec![("", "GBP", vec![(day(3), "24.00"), (day(4), "24.00")])],
            vec![("", "GBP", vec![(day(3), "168.00"), (day(4), "168.00")])],
            said(
                &[begins],
                &[MAIN],
                &[],
                &[lacks(
                    &metric("", "GBP", "effective"),
                    day(2),
                    "incomplete_source",
                )],
            ),
        ),
        asked(
            &of_a("2d"),
            Times::At(day(3)),
            vec![("", "GBP", vec![(day(3), "24.00")])],
            vec![("", "GBP", vec![(day(3), "168.00")])],
            said(&[begins], &[MAIN], &[window(day(3), day(2), day(3))], &[]),
        ),
    ]
}

/// A source of each case, by its start and its cutoff, and what is said of it
/// on 10 December; without the two, the whole sentence.
type Case = (&'static str, Option<(i64, i64)>, String);

/// The cases S1 to S21 as the sources of one tenant, and sources of the same
/// names that say other things.
fn cases() -> (Books, Books) {
    let at_ten = day(15) + 10 * HOUR;
    let many = |id: &str, account: &'static str, numbers: &[i64]| {
        let numbers = numbers.iter();
        numbers
            .map(|number| sent(id, account, day(*number)))
            .collect::<Vec<_>>()
    };
    let in_december = |id: &str, numbers: std::ops::RangeInclusive<i64>| {
        numbers
            .map(|number| sent(id, "A", day(30 + number)).of(OF_DECEMBER))
            .collect::<Vec<_>>()
    };
    let both = ["A", "B"];
    let until_ten = |id: &str| {
        both.map(|account| {
            let mut days = many(id, account, &[13, 14, 15]);
            days[2] = days[2].clone().at(at_ten);
            days
        })
        .concat()
    };

    let mut first = [
        many("S1", "A", &[13, 14, 15, 16]),
        many("S1", "B", &[13, 14, 15, 16]),
    ]
    .concat();
    first[5].charges.clear();
    first.rotate_left(1);
    let mut on_two_bills = Vec::new();
    for number in [13, 14, 15] {
        let of_day = sent("S5", "A", day(number));
        on_two_bills.extend([of_day.clone(), of_day.of(OF_DECEMBER)]);
    }
    let again = both.map(|account| sent("S6", account, day(13)).at(day(17) + 2 * HOUR));
    let half_past_six = |number: i64| day(number) + 6 * HOUR + HOUR / 2;
    let late_charge = |id: &str| {
        let charge = sent(id, "A", day(28)).of(OF_DECEMBER);
        charge.at(day(35) + 2 * HOUR)
    };
    let waited = |delivery: costql_days::Delivery, arrived_at: i64| costql_days::Delivery {
        read_at: day(32),
        arrived_at,
        ..delivery
    };
    let on_the_twentieth = |account, number| {
        let of_day = sent("S21", account, day(number));
        of_day.at(day(20) + 2 * HOUR)
    };
    let keys = |keys: &[&str]| json!({ "scope_keys": keys });
    let mut of_one = Source::daily("S1", &both);
    let hourly = Source::hourly("S1", &both, 1).manifests.remove(0).1;
    of_one
        .manifests
        .insert(0, (0, with(&hourly, json!({"mapping_version": 0}))));
    let halves: Vec<String> = (1..=6).map(|number| format!("half-{number}")).collect();
    let of_halves = || {
        let days = halves.iter().map(|id| many(id, "A", &[13, 14, 15]));
        days.collect::<Vec<_>>().concat()
    };

    let one = Books {
        sources: [
            vec![of_one],
            ["S2", "S3", "S4", "S5", "S6"]
                .map(|id| Source::daily(id, &both))
                .to_vec(),
            vec![
                Source::with("S7", &both, keys(&["invoice_month", "ChargePeriodStart"])),
                Source::daily("S8", &both),
                Source::daily("S9", &both),
                Source::hourly("S10", &["A"], 24),
                Source::hourly("S11", &["A"], 2),
            ],
            ["S12", "S13", "S14", "S15", "S16", "S17"]
                .map(|id| Source::daily(id, &["A"]))
                .to_vec(),
            vec![
                Source::with(
                    "S18",
                    &["A"],
                    keys(&["BillingAccountId", "ChargePeriodStart"]),
                ),
                Source::hourly("S19", &["A"], 24),
                Source::daily("S20", &["A", "B", "C"]),
                Source::daily("S21", &both),
            ],
            halves.iter().map(|id| Source::daily(id, &both)).collect(),
        ]
        .concat(),
        deliveries: [
            first,
            many("S2", "A", &[13, 14, 15, 16]),
            many("S2", "B", &[13, 15, 16]),
            until_ten("S3"),
            many("S4", "A", &[13, 14, 15, 16]),
            many("S4", "B", &[13, 14, 15]),
            on_two_bills,
            many("S5", "B", &[13, 14]),
            until_ten("S6"),
            again.to_vec(),
            many("S7", "", &[13, 14, 16, 18]),
            many("S8", "A", &[13, 14, 15]),
            many("S9", "A", &[13, 14, 15]),
            many("S9", "B", &[14, 15]),
            vec![sent("S10", "A", day(16)).at(half_past_six(16))],
            many("S10", "A", &[13, 14, 15]),
            many("S11", "A", &[13, 14]),
            vec![sent("S11", "A", day(15)).at(half_past_six(15))],
            many("S12", "A", &[1, 2, 3, 4]),
            vec![late_charge("S13")],
            in_december("S13", 1..=4),
            vec![late_charge("S14")],
            in_december("S14", 1..=4),
            vec![late_charge("S14").at(day(35) + 8 * HOUR).without_lines()],
            many("S15", "A", &[30]),
            in_december("S15", 1..=3),
            many("S16", "A", &[30, 31]),
            in_december("S16", 2..=3),
            many("S17", "A", &[30]),
            vec![sent("S17", "A", DECEMBER).without_lines()],
            in_december("S17", 1..=3),
            many("S18", "A", &[13, 14, 15]),
            many("S19", "A", &[30]),
            vec![
                waited(sent("S19", "A", DECEMBER), day(32) + 11 * HOUR),
                waited(
                    sent("S19", "A", DECEMBER).of(OF_DECEMBER).without_lines(),
                    day(32) + 11 * HOUR,
                ),
                waited(
                    sent("S19", "A", day(32)).of(OF_DECEMBER),
                    day(32) + 12 * HOUR,
                ),
            ],
            many("S20", "A", &[13, 14, 15, 16]),
            many("S20", "B", &[13, 14, 15]),
            many("S20", "C", &[13, 14, 15]),
            many("S21", "A", &[13, 14, 15]),
            [13, 14, 15]
                .map(|number| on_the_twentieth("B", number))
                .to_vec(),
            vec![on_the_twentieth("A", 13)],
            of_halves(),
        ]
        .concat(),
    };
    let mut higher = Source::hourly("S1", &["A"], 24);
    let (_, manifest) = higher.manifests.remove(0);
    let manifest = with(&manifest, json!({"mapping_version": 2}));
    higher.manifests.push((2, manifest));
    let other = Books {
        sources: [
            vec![
                higher,
                Source::daily("S8", &["A"]),
                Source::daily("only-here", &["A"]),
            ],
            halves.iter().map(|id| Source::daily(id, &["A"])).collect(),
        ]
        .concat(),
        deliveries: [
            many("S8", "A", &[13, 14, 15]),
            many("only-here", "A", &[14, 15]),
            many("S1", "A", &[20, 22, 23]),
            of_halves(),
        ]
        .concat(),
    };
    (one, other)
}

/// What is said of a source that is complete between two times.
fn complete(id: &'static str, from: i64, until: i64, more: &str) -> Case {
    let (held_by, missing) = match more.split_once('|') {
        Some((held_by, missing)) => (held_by, missing),
        None => (more, ""),
    };
    let sentence = format!(
        "data complete to {} ({id}{held_by}){missing}",
        written(until)
    );
    (id, Some((from, until)), sentence)
}

fn not_delivered(from: i64, until: i64) -> String {
    let (from, until) = (written(from), written(until));
    format!("|; not fully delivered: {from} to {until}")
}

/// Every source is a tenant of its own besides, since an answer has ten
/// warnings at most.
async fn store_cases(database: &ScopedDb, client: &ChClient, tenant: &str, books: &Books) {
    books.store(database.name(), &[client], tenant, 1).await;
    for source in &books.sources {
        let id = &source.source_id;
        let alone = books.of_source(id);
        let tenant = format!("{tenant}-{id}");
        alone.store(database.name(), &[client], &tenant, 1).await;
    }
}

fn assert_cases(server: &Server, tenant: &str, filter: &str, expected: &[Case], are_all: bool) {
    let query = format!("sum(sum_over_time(costql:effective{filter}[45d]))");
    let path = path(&query, Times::At(day(40)));
    let ask = |tenant: &str| shown(&get(server.port, tenant, &path));
    let of_all = complete_until(&ask(tenant));
    for (id, limits, sentence) in expected {
        let limits = limits.map(|(from, until)| (written(from), written(until)));
        assert_eq!(of_all.get(*id), Some(&limits), "{id} {filter} of {tenant}");
        let alone = ask(&format!("{tenant}-{id}"));
        assert_eq!(complete_until(&alone).get(*id), Some(&limits), "{id} alone");
        let warnings = warnings(&alone);
        assert!(
            warnings.contains(sentence),
            "{id} {filter}: {sentence}: {warnings:#?}"
        );
    }
    if are_all {
        assert_eq!(of_all.len(), expected.len(), "{tenant}: {of_all:?}");
    }
}

/// The stories of a source that is new: Google Cloud sends a day of GBP 24
/// for A since 1 September, each day at 02:00 on the next, up to the day
/// before `today`, a day of December; `of_azure` is what Azure has sent.
fn since_september(
    today: i64,
    accounts: &[&'static str],
    of_azure: Vec<costql_days::Delivery>,
) -> Books {
    let of_days = (0..).map(|number| SEPTEMBER + number * DAY);
    let of_google = of_days.take_while(|start| *start < DECEMBER + (today - 1) * DAY);
    let of_google = of_google.map(|start| {
        let of_day = sent("gcp-main", "A", start).of(month_of(start));
        of_day.with(vec![charge(start, 2400)])
    });
    Books {
        sources: vec![
            Source::hourly("gcp-main", &["A"], 24).of_provider("Google Cloud"),
            Source::hourly("azure-main", accounts, 24).of_provider("Azure"),
        ],
        deliveries: of_google.chain(of_azure).collect(),
    }
}

/// The calendar month of a day.
fn month_of(start: i64) -> Invoice {
    let months = [
        Invoice("202609", SEPTEMBER, OCTOBER),
        Invoice("202610", OCTOBER, NOVEMBER),
        Invoice("202611", NOVEMBER, DECEMBER),
        Invoice("202612", DECEMBER, JANUARY),
    ];
    let mut months = months.into_iter();
    months
        .find(|Invoice(_, _, until)| start < *until)
        .expect("a month of the test")
}

/// A day of Azure's: GBP 12.
fn of_azure(account: &'static str, start: i64) -> costql_days::Delivery {
    let of_day = sent("azure-main", account, start).of(month_of(start));
    of_day.with(vec![charge(start, 1200)])
}

/// What one of these stories answers: for November, for December so far, and
/// whether and why Azure's costs can be missing.
type Story = (
    &'static str,
    i64,
    Books,
    &'static str,
    &'static str,
    Option<&'static str>,
);

fn stories() -> Vec<Story> {
    const WAITS: &str =
        "azure-main has not caught up yet; its costs can be missing; still waiting for account E";
    const NO_DAY: &str = "azure-main has no complete day yet; its costs can be missing";
    let of_december = |number: i64| DECEMBER + (number - 1) * DAY;
    let tenth = of_december(10);
    // Its history, all of it read on 10 December at 09:00.
    let load = |until: i64| {
        let starts = (0..).map(|number| SEPTEMBER + number * DAY);
        let starts = starts.take_while(|start| *start <= until);
        let sent = starts.map(|start| costql_days::Delivery {
            read_at: tenth + 9 * HOUR,
            arrived_at: tenth + 10 * HOUR,
            ..of_azure("E", start)
        });
        since_september(10, &["E"], sent.collect())
    };
    let from_the_tenth = |account, until: i64| {
        let days = 10..=until;
        days.map(|number| of_azure(account, of_december(number)))
            .collect::<Vec<_>>()
    };
    vec![
        (
            "to-20-october",
            10,
            load(OCTOBER + 19 * DAY),
            "720.00",
            "192.00",
            Some(WAITS),
        ),
        (
            "to-20-november",
            10,
            load(NOVEMBER + 19 * DAY),
            "960.00",
            "192.00",
            Some(WAITS),
        ),
        (
            "to-7-december",
            10,
            load(of_december(7)),
            "1080.00",
            "276.00",
            Some(WAITS),
        ),
        (
            "to-8-december",
            10,
            load(of_december(8)),
            "1080.00",
            "288.00",
            Some(WAITS),
        ),
        (
            "to-9-december",
            10,
            load(of_december(9)),
            "1080.00",
            "288.00",
            None,
        ),
        (
            "on-the-11th",
            11,
            since_september(11, &["E"], from_the_tenth("E", 10)),
            "720.00",
            "216.00",
            Some(NO_DAY),
        ),
        (
            "on-the-12th",
            12,
            since_september(12, &["E"], from_the_tenth("E", 11)),
            "720.00",
            "252.00",
            None,
        ),
        (
            "never-sent",
            20,
            since_september(20, &["E", "F"], from_the_tenth("E", 19)),
            "720.00",
            "540.00",
            Some(
                "azure-main has not caught up yet; its costs can be missing; still waiting for \
                 account F",
            ),
        ),
        (
            "stopped",
            20,
            since_september(
                20,
                &["E", "F"],
                [from_the_tenth("E", 19), from_the_tenth("F", 12)].concat(),
            ),
            "720.00",
            "312.00",
            None,
        ),
    ]
}

/// T13, what is complete.
#[tokio::test(flavor = "multi_thread")]
async fn up_to_the_last_reported_day() {
    skip_unless_live!();
    let port: u16 = 31_338;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_days_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let clients = [&client];
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        let books = four_sources();
        books.store(database.name(), &clients, tenant, factor).await;
    }
    let (one, other) = cases();
    store_cases(&database, &client, "cases", &one).await;
    store_cases(&database, &client, "others", &other).await;
    // B's 14 November of S2, which is missing there, in another dataset.
    let sql = format!(
        "INSERT INTO {database}.cost_publications (tenant_id, epoch, source_id, dataset, \
         scope_key, reported_account, day_begun, day_ended, known_until, caught_up, arrived_at) \
         VALUES ('cases', 999, 'S2', 'ContractCommitment', 5, 'B', {0}, {0}, {1}, 1, {1}.000)",
        day(14),
        day(20),
    );
    run(&client, &sql).await;
    let server = spawn(port, &database);

    let mut requests = Vec::new();
    for asked in asked_of_four_sources() {
        let path = path(&asked.query, asked.times);
        for (tenant, series) in [("t1", &asked.of_t1), ("t2", &asked.of_t2)] {
            let expected = body(asked.basis, asked.times, series, &asked.said);
            for reply in [
                get(server.port, tenant, &path),
                post(server.port, tenant, &path),
            ] {
                assert_eq!(
                    (reply.status, reply.body),
                    (200, expected.clone()),
                    "{path}"
                );
                requests.push((reply.query_id, asked.statements));
            }
        }
    }
    let nobody = get(server.port, "nobody", &path(FIRST_QUERY, FIRST));
    let nothing = body("effective", FIRST, &[], &said(&[], &[], &[], &[]));
    assert_eq!((nobody.status, nobody.body), (200, nothing));
    requests.push((nobody.query_id, 1));
    assert_statements(&client, &requests).await;

    let waits = |id: &'static str| -> Case {
        let sentence = format!(
            "{id} has not caught up yet; its costs can be missing; still waiting for account B"
        );
        (id, None, sentence)
    };
    let held = |by: &str| format!(", held back by {by}");
    let expected = [
        vec![
            complete("S1", day(13), day(16), ""),
            complete("S2", day(13), day(14), &not_delivered(day(14), day(15))),
            complete("S3", day(13), day(14), ""),
            complete("S4", day(13), day(15), &held("account B")),
            complete("S5", day(13), day(14), &held("account B")),
            complete("S6", day(13), day(14), ""),
            complete("S7", day(13), day(15), &not_delivered(day(15), day(16))),
            waits("S8"),
            complete("S9", day(14), day(15), ""),
            complete("S10", day(13), day(15) + 6 * HOUR, ""),
            complete("S11", day(13), day(15), ""),
            complete("S12", day(2), day(4), ""),
            complete("S13", day(32), day(34), ""),
            complete("S14", day(32), day(34), ""),
            complete("S15", day(30), day(31), &not_delivered(day(31), day(32))),
            complete("S16", day(30), day(31), &not_delivered(day(31), day(32))),
            complete("S17", day(30), day(33), ""),
            (
                "S18",
                None,
                "S18 does not state up to when it is complete; its costs can be missing".to_owned(),
            ),
            complete("S19", day(30), day(31), ""),
            complete("S20", day(13), day(15), &held("2 accounts, the first B")),
            waits("S21"),
        ],
        ["half-1", "half-2", "half-3", "half-4", "half-5", "half-6"]
            .map(waits)
            .to_vec(),
    ]
    .concat();
    assert_cases(&server, "cases", "", &expected, true);
    for (filter, expected) in [
        (
            r#"{billing_account!="B"}"#,
            vec![
                complete("S4", day(13), day(16), ""),
                complete("S8", day(13), day(15), ""),
                complete("S21", day(13), day(15), ""),
                complete("half-1", day(13), day(15), ""),
            ],
        ),
        // Nothing of this account has ever come.
        (r#"{billing_account="B"}"#, vec![waits("S8")]),
        (
            r#"{billing_account="A"}"#,
            vec![complete(
                "S7",
                day(13),
                day(15),
                &not_delivered(day(15), day(16)),
            )],
        ),
        (
            r#"{billing_account!="C"}"#,
            vec![complete("S20", day(13), day(15), &held("account B"))],
        ),
    ] {
        assert_cases(&server, "cases", filter, &expected, false);
    }
    let of_others = [
        vec![
            complete("S1", day(20), day(21), &not_delivered(day(21), day(22))),
            complete("S8", day(13), day(15), ""),
            complete("only-here", day(14), day(15), ""),
        ],
        ["half-1", "half-2", "half-3", "half-4", "half-5", "half-6"]
            .map(|id| complete(id, day(13), day(15), ""))
            .to_vec(),
    ]
    .concat();
    assert_cases(&server, "others", "", &of_others, true);
    // What S1's newest manifest says, in each tenant.
    let query = path(FIRST_QUERY, FIRST);
    for (tenant, granularity) in [("cases", "day"), ("others", "hour")] {
        let shown = shown(&get(server.port, tenant, &query));
        let sources = shown["cost"]["complete_until"].as_array();
        let mut sources = sources.expect("the sources").iter();
        let first = sources.find(|source| source["source_id"] == "S1");
        assert_eq!(first.expect("S1")["granularity"], granularity, "{tenant}");
    }
}

/// T13, a source that is new, and one of which an account sends nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_is_new() {
    skip_unless_live!();
    let port: u16 = 31_339;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_new_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let stories = stories();
    for (tenant, _, books, ..) in &stories {
        books.store(database.name(), &[&client], tenant, 1).await;
    }
    let server = spawn(port, &database);
    for (tenant, today, _, november, december, azure) in &stories {
        let noon = Times::At(DECEMBER + (today - 1) * DAY + DAY / 2);
        let so_far = format!("{}h", (today - 1) * 24 + 12);
        let ask = |by: &str, filter: &str, range: &str, times: Times| {
            let query = format!("sum{by}(sum_over_time(costql:effective{filter}[{range}]))");
            shown(&get(server.port, tenant, &path(&query, times)))
        };
        let alone = |amount: &str| vec![(String::new(), amount.to_owned())];
        let of_november = ask("", "", "30d", FIRST);
        assert_eq!(
            amounts(&of_november, &[]),
            alone(november),
            "{tenant}, November"
        );
        let of_december = ask("", "", &so_far, noon);
        assert_eq!(
            amounts(&of_december, &[]),
            alone(december),
            "{tenant}, December"
        );
        let said = warnings(&of_december);
        let of_azure: Vec<&String> = said
            .iter()
            .filter(|said| said.contains("its costs can be missing"))
            .collect();
        assert_eq!(of_azure, azure.iter().collect::<Vec<_>>(), "{tenant}");

        let by_provider = |expected: [&str; 2]| {
            let found = ask(" by (provider) ", "", &so_far, noon);
            let [azure, google] = expected.map(str::to_owned);
            let expected = [
                ("Azure".to_owned(), azure),
                ("Google Cloud".to_owned(), google),
            ];
            let mut found = amounts(&found, &["provider"]);
            found.sort();
            assert_eq!(found, expected, "{tenant}, by provider");
        };
        let without_f = || ask("", r#"{billing_account!="F"}"#, &so_far, noon);
        let begins =
            "azure-main is complete from 2026-12-10T00:00:00Z; costs before that can be missing";
        match *tenant {
            "on-the-11th" => by_provider(["12.00", "216.00"]),
            "on-the-12th" => {
                by_provider(["12.00", "240.00"]);
                assert!(said.iter().any(|said| said == begins), "{said:#?}");
            }
            "never-sent" => {
                let found = without_f();
                assert_eq!(amounts(&found, &[]), alone("540.00"));
                let said = warnings(&found);
                assert!(
                    !said.iter().any(|said| said.contains("caught up")),
                    "{said:#?}"
                );
            }
            "stopped" => {
                let held = "data complete to 2026-12-12T00:00:00Z (azure-main, held back by \
                            account F)";
                assert!(said.iter().any(|said| said == held), "{said:#?}");
                assert_eq!(amounts(&without_f(), &[]), alone("540.00"));
            }
            _ => {}
        }
    }
}

// --- Through the routes ---

/// A sender of bills by day, for one tenant.
struct Sender<'a> {
    server: &'a Server,
    tenant: &'a str,
    /// What each of its lines costs.
    amount: &'a str,
}

/// One delivery as its sender has it.
struct Sending<'a> {
    source_id: &'a str,
    scope: &'a [&'a str],
    sequence: &'a [u64],
    /// Empty when it says none.
    read_at: &'a str,
    invoice: Invoice,
    /// When its charges begin, each for an hour.
    starts: Vec<i64>,
}

impl Sender<'_> {
    fn register(&self, source: &Source) {
        let reply = self.server.register(self.tenant, &source.registration());
        assert_eq!(reply.status, 201, "{}", reply.body);
        for (version, manifest) in &source.manifests {
            let path = manifest_path(&source.source_id, *version);
            let headers = [("x-scope-orgid", self.tenant)];
            let reply = call(
                self.server.port,
                "PUT",
                &path,
                &headers,
                manifest.to_string(),
            );
            assert_eq!(reply.status, 201, "{}", reply.body);
        }
    }

    fn bill(&self, sending: &Sending<'_>) -> Bill {
        let count = sending.starts.len();
        if count == 0 {
            return Bill::empty();
        }
        let Invoice(_, from, until) = sending.invoice;
        let starts: Vec<Option<i64>> = sending.starts.iter().copied().map(Some).collect();
        let ends: Vec<Option<i64>> = starts.iter().map(|start| Some((*start)? + HOUR)).collect();
        let account = sending.scope[0];
        let lines = pounds(&vec![self.amount; count])
            .with_all("BillingAccountId", Some(account))
            .with_times("ChargePeriodStart", &starts)
            .with_times("ChargePeriodEnd", &ends)
            .with_times("BillingPeriodStart", &vec![Some(from); count])
            .with_times("BillingPeriodEnd", &vec![Some(until); count]);
        Bill::of(&lines)
    }

    /// The delivery's ID is made of its scope and of when it was read.
    fn create_of(&self, sending: &Sending<'_>, bill: &Bill) -> Value {
        let id = format!(
            "{}/{}/{}",
            sending.source_id,
            sending.scope.join("/"),
            sending.read_at
        );
        let create = with(
            &bill.delivery(&id, sending.sequence),
            json!({"scope": sending.scope}),
        );
        match sending.read_at {
            "" => create,
            read_at => with(&create, json!({"source_read_at": read_at})),
        }
    }

    fn publish(&self, sending: &Sending<'_>) {
        let bill = self.bill(sending);
        let create = self.create_of(sending, &bill);
        let import = bill.send_of(self.server, self.tenant, sending.source_id, &create);
        assert_eq!(self.server.commit(self.tenant, &import).status, 202);
        let ended = self.server.ended(self.tenant, &import);
        assert_eq!(state_of(&ended), "published", "{}", ended.body);
    }

    /// Of an account the limits of its source, the bar of 1 December, and the
    /// warnings.
    fn first_of_december(
        &self,
        account: &str,
    ) -> (Option<(String, String)>, Vec<String>, Vec<String>) {
        let query =
            format!("sum(sum_over_time(costql:effective{{billing_account=\"{account}\"}}[1d]))");
        let reply = get(
            self.server.port,
            self.tenant,
            &path(&query, Times::At(day(32))),
        );
        let shown = shown(&reply);
        let limits = complete_until(&shown)
            .into_values()
            .next()
            .expect("a source");
        let bars = amounts(&shown, &[]).into_iter().map(|(_, amount)| amount);
        (limits, bars.collect(), warnings(&shown))
    }
}

/// The day on which the database believes to be, and its time, in Unix
/// seconds.
async fn now(client: &ChClient) -> (i64, i64) {
    let now = texts(client, "SELECT toString(toUnixTimestamp(now())) AS s").await;
    let now: i64 = now[0].parse().expect("a number");
    (now - now % DAY, now)
}

/// T14. Every line costs GBP 1, those of `t2` GBP 7.
#[tokio::test(flavor = "multi_thread")]
async fn from_the_sender_to_the_panel() {
    skip_unless_live!();
    let port: u16 = 31_340;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_sender_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let (today, _) = now(&client).await;
    let today = written(today)[..10].to_owned();
    for (tenant, amount) in [("t1", "1"), ("t2", "7")] {
        let sender = Sender {
            server: &server,
            tenant,
            amount,
        };
        of_invoice_months(&sender, &today);
        of_billing_periods(&sender, &today);
        a_reading_that_waited(&sender, &today);
        without_a_bill(&sender);
        refused_creates(&sender, &client, &database).await;
    }
}

/// So many pounds of `sender`'s.
fn bar(sender: &Sender<'_>, pounds: u32) -> Vec<String> {
    let each: u32 = sender.amount.parse().expect("a number");
    vec![format!("{}.00", pounds * each)]
}

fn between(from: i64, until: i64) -> Option<(String, String)> {
    Some((written(from), written(until)))
}

fn starts(of_day: i64, hours: std::ops::Range<i64>) -> Vec<i64> {
    hours.map(|hour| of_day + hour * HOUR).collect()
}

/// A line of November's bill for the present day, read on 1 November: with it
/// the account has caught up, and it moves no cutoff.
fn caught_up<'a>(source_id: &'a str, scope: &'a [&'a str], sequence: &'a [u64]) -> Sending<'a> {
    Sending {
        source_id,
        scope,
        sequence,
        read_at: "2026-11-01T00:00:00Z",
        invoice: OF_NOVEMBER,
        starts: vec![day(20)],
    }
}

fn of_invoice_months(sender: &Sender<'_>, today: &str) {
    let source_id = "by-month";
    let keys = json!({"scope_keys": BY_DAY, "sequence_elements": ["revision"]});
    sender.register(&Source::with(source_id, &["A"], keys));
    let publish = |scope: &[&str], read_at: &str, invoice: Invoice, starts: Vec<i64>| {
        sender.publish(&Sending {
            source_id,
            scope,
            sequence: &[5],
            read_at,
            invoice,
            starts,
        });
    };
    sender.publish(&caught_up(source_id, &["A", "202611", today], &[5]));
    let first = DECEMBER;
    publish(
        &["A", "202611", "2026-11-30"],
        "2026-12-01T02:00:00Z",
        OF_NOVEMBER,
        starts(day(30), 0..24),
    );
    publish(
        &["A", "202611", "2026-12-01"],
        "2026-12-02T02:00:00Z",
        OF_NOVEMBER,
        starts(first, 0..8),
    );
    // Against the order: the next day before the rest of this one.
    publish(
        &["A", "202612", "2026-12-02"],
        "2026-12-03T02:00:00Z",
        OF_DECEMBER,
        starts(day(32), 0..24),
    );
    let missing = "data complete to 2026-12-01T00:00:00Z (by-month); not fully delivered: \
                   2026-12-01T00:00:00Z to 2026-12-02T00:00:00Z";
    assert_eq!(
        sender.first_of_december("A"),
        (between(day(30), first), vec![], vec![missing.to_owned()])
    );
    let rest = ["A", "202612", "2026-12-01"];
    publish(
        &rest,
        "2026-12-03T02:00:00Z",
        OF_DECEMBER,
        starts(first, 8..24),
    );
    let whole = (between(day(30), day(32)), bar(sender, 24), vec![]);
    assert_eq!(sender.first_of_december("A"), whole);
    publish(
        &["A", "202612", "2026-12-03"],
        "2026-12-04T02:00:00Z",
        OF_DECEMBER,
        vec![],
    );
    let to_the_third = (between(day(30), day(33)), bar(sender, 24), vec![]);
    assert_eq!(sender.first_of_december("A"), to_the_third);

    // An older reading, with a lower sequence.
    let older = Sending {
        source_id,
        scope: &rest,
        sequence: &[4],
        read_at: "2026-12-01T10:00:00Z",
        invoice: OF_DECEMBER,
        starts: starts(first, 8..10),
    };
    let create = sender.create_of(&older, &sender.bill(&older));
    let refused = sender.server.create_of(sender.tenant, source_id, &create);
    assert_eq!(refused.status, 409, "{}", refused.body);
    assert!(refused.body.contains("stale_sequence"), "{}", refused.body);
    assert_eq!(sender.first_of_december("A"), to_the_third);
}

fn of_billing_periods(sender: &Sender<'_>, today: &str) {
    let source_id = "by-period";
    let keys = [
        "BillingAccountId",
        "BillingPeriodStart",
        "ChargePeriodStart",
    ];
    sender.register(&Source::with(
        source_id,
        &["B"],
        json!({ "scope_keys": keys }),
    ));
    let (november, december) = ("2026-11-01", "2026-12-01");
    sender.publish(&caught_up(source_id, &["B", november, today], &[]));
    for (bill, invoice, of_day, read_at, starts) in [
        (
            november,
            OF_NOVEMBER,
            "2026-11-30",
            "2026-12-01T02:00:00Z",
            starts(day(30), 0..24),
        ),
        (
            november,
            OF_NOVEMBER,
            "2026-12-01",
            "2026-12-02T02:00:00Z",
            starts(DECEMBER, 0..8),
        ),
        (
            december,
            OF_DECEMBER,
            "2026-12-01",
            "2026-12-02T02:00:00Z",
            starts(DECEMBER, 8..24),
        ),
        (
            december,
            OF_DECEMBER,
            "2026-12-02",
            "2026-12-03T02:00:00Z",
            starts(day(32), 0..24),
        ),
    ] {
        sender.publish(&Sending {
            source_id,
            scope: &["B", bill, of_day],
            sequence: &[],
            read_at,
            invoice,
            starts,
        });
    }
    let whole = (between(day(30), day(32)), bar(sender, 24), vec![]);
    assert_eq!(sender.first_of_december("B"), whole);
}

/// What was read on 2 December at 00:00 and sent much later.
fn a_reading_that_waited(sender: &Sender<'_>, today: &str) {
    let source_id = "waited";
    sender.register(&Source::hourly(source_id, &["C"], 24));
    sender.publish(&caught_up(source_id, &["C", "202611", today], &[]));
    let sending = |scope, read_at, invoice, starts| Sending {
        source_id,
        scope,
        sequence: &[],
        read_at,
        invoice,
        starts,
    };
    let midnight = "2026-12-02T00:00:00Z";
    let thirtieth = starts(day(30), 0..24);
    sender.publish(&sending(
        &["C", "202611", "2026-11-30"],
        "2026-12-01T02:00:00Z",
        OF_NOVEMBER,
        thirtieth,
    ));
    let read_at_midnight = [
        sending(
            &["C", "202611", "2026-12-01"],
            midnight,
            OF_NOVEMBER,
            starts(DECEMBER, 0..8),
        ),
        sending(
            &["C", "202612", "2026-12-01"],
            midnight,
            OF_DECEMBER,
            vec![],
        ),
        sending(
            &["C", "202612", "2026-12-02"],
            midnight,
            OF_DECEMBER,
            vec![],
        ),
    ];
    for sending in &read_at_midnight {
        sender.publish(sending);
    }
    let none = (
        between(day(30), day(31)),
        vec![],
        vec!["data complete to 2026-12-01T00:00:00Z (waited)".to_owned()],
    );
    assert_eq!(sender.first_of_december("C"), none);
    // Sent again with another time: what stands keeps its own.
    for sending in &read_at_midnight {
        let create = sender.create_of(sending, &sender.bill(sending));
        let later = with(&create, json!({"source_read_at": "2026-12-04T00:00:00Z"}));
        let again = sender.server.create_of(sender.tenant, source_id, &later);
        assert_eq!(state_of(&again), "published", "{}", again.body);
        assert_eq!(again.status, 200);
    }
    assert_eq!(sender.first_of_december("C"), none);
    let noon = "2026-12-02T12:00:00Z";
    sender.publish(&sending(
        &["C", "202612", "2026-12-01"],
        noon,
        OF_DECEMBER,
        starts(DECEMBER, 8..12),
    ));
    sender.publish(&sending(
        &["C", "202612", "2026-12-02"],
        noon,
        OF_DECEMBER,
        starts(day(32), 0..2),
    ));
    let half = (
        between(day(30), DECEMBER + 12 * HOUR),
        bar(sender, 12),
        vec!["data complete to 2026-12-01T12:00:00Z (waited)".to_owned()],
    );
    assert_eq!(sender.first_of_december("C"), half);
}

/// Without a key for the bill both halves of 1 December have one scope, so
/// the second replaces the first.
fn without_a_bill(sender: &Sender<'_>) {
    let source_id = "no-bill";
    let keys = ["BillingAccountId", "ChargePeriodStart"];
    sender.register(&Source::with(
        source_id,
        &["D"],
        json!({ "scope_keys": keys }),
    ));
    for (sequence, invoice, of_day) in [(1, OF_NOVEMBER, 0..8), (2, OF_DECEMBER, 8..24)] {
        let sending = Sending {
            source_id,
            scope: &["D", "2026-12-01"],
            sequence: &[],
            read_at: "",
            invoice,
            starts: starts(DECEMBER, of_day),
        };
        let bill = sender.bill(&sending);
        let create = sender.create_of(&sending, &bill);
        let create = with(&create, json!({"delivery_id": format!("half {sequence}")}));
        let import = bill.send_of(sender.server, sender.tenant, source_id, &create);
        assert_eq!(sender.server.commit(sender.tenant, &import).status, 202);
        let ended = sender.server.ended(sender.tenant, &import);
        assert_eq!(state_of(&ended), "published", "{}", ended.body);
    }
    let (limits, bars, warnings) = sender.first_of_december("D");
    assert_eq!((limits, bars), (None, bar(sender, 16)));
    let says = "no-bill does not state up to when it is complete; its costs can be missing";
    assert_eq!(warnings, [says]);
}

/// None of these creates leaves an import.
async fn refused_creates(sender: &Sender<'_>, client: &ChClient, database: &ScopedDb) {
    let imports = async || {
        let sql = format!(
            "SELECT toString(count()) AS s FROM {database}.cost_imports WHERE tenant_id = '{}'",
            sender.tenant
        );
        texts(client, &sql).await
    };
    let before = imports().await;
    let time = "2026-12-05T02:00:00Z";
    let whole = ["A", "202612", "2026-12-04"];
    let keys = json!({"scope_keys": BY_DAY, "sequence_elements": ["revision"]});
    let of_month = manifest_of(1, keys);
    let without_bill = manifest_of(
        1,
        json!({"scope_keys": ["BillingAccountId", "ChargePeriodStart"]}),
    );
    for (source_id, manifest, scope, sequence, read_at, error) in [
        (
            "by-month",
            &of_month,
            &["acct-9", "202612", "2026-12-04"][..],
            &[9][..],
            time,
            "scope[0]: acct-9 is not in the source's account_scope",
        ),
        (
            "by-month",
            &of_month,
            &["A", "202612", "2026-11-31"],
            &[9],
            time,
            "scope[2]: must be a day such as 2026-11-15",
        ),
        (
            "by-month",
            &of_month,
            &whole,
            &[9],
            "",
            "source_read_at: is required, as the source is sent by day",
        ),
        (
            "by-month",
            &of_month,
            &whole,
            &[9],
            "2026-12-05",
            "source_read_at: must be a time in UTC such as 2026-12-02T06:05:00Z",
        ),
        (
            "no-bill",
            &without_bill,
            &["D", "2026-12-04"],
            &[],
            time,
            "source_read_at: only for a source sent by day",
        ),
    ] {
        let sending = Sending {
            source_id,
            scope,
            sequence,
            read_at,
            invoice: OF_DECEMBER,
            starts: vec![],
        };
        let create = sender.create_of(&sending, &Bill::empty());
        let validation = with(
            &create,
            json!({"validate_only": true, "manifest": manifest}),
        );
        for create in [&create, &validation] {
            let reply = sender.server.create_of(sender.tenant, source_id, create);
            assert_refused(&reply, 400, "bad_data", error);
        }
    }
    assert_eq!(imports().await, before);
}

/// T15.
#[tokio::test(flavor = "multi_thread")]
async fn one_state_of_the_bills() {
    skip_unless_live!();
    const SECOND: &str = "read cost_publications";
    let port: u16 = 31_341;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_state_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        four_sources()
            .store(database.name(), &[&client], tenant, factor)
            .await;
    }
    let proxy = LossyProxy::before(clickhouse_address());
    let _server = spawn_at(port, &database, &proxy.address.to_string());
    let query = "sum by (provider) (sum_over_time(costql:effective[84h]))";
    let path = path(query, Times::At(NOON));
    let pounds_of = |tenant: &str| {
        let shown = shown(&get(port, tenant, &path));
        let amounts: BTreeMap<String, String> =
            amounts(&shown, &["provider"]).into_iter().collect();
        amounts["Google Cloud"].clone()
    };
    for (tenant, before, after) in [("t1", "50.40", "26.40"), ("t2", "352.80", "184.80")] {
        proxy.lay_after(SECOND, 1, Fault::Delay);
        let held = std::thread::scope(|scope| {
            let held = scope.spawn(|| pounds_of(tenant));
            proxy.wait_arrived(SECOND);
            // A's 30 November, taken back.
            let sql = format!(
                "INSERT INTO {database}.cost_publications SELECT * REPLACE(70 AS epoch, \
                 [] AS batches, 0 AS row_count, 70 AS claim_id) \
                 FROM (SELECT * FROM {database}.cost_publications \
                 WHERE tenant_id = '{tenant}' AND source_id = 'gcp-main' \
                 AND scope = ['A', '202611', '2026-11-30'])"
            );
            let runtime = tokio::runtime::Handle::current();
            tokio::task::block_in_place(|| runtime.block_on(run(&client, &sql)));
            proxy.let_go(SECOND);
            held.join().expect("an answer")
        });
        assert_eq!(held, before, "{tenant}");
        assert_eq!(pounds_of(tenant), after, "{tenant}");
    }
}

/// T20. Bills are kept for two months.
#[tokio::test(flavor = "multi_thread")]
async fn months_that_are_gone() {
    skip_unless_live!();
    let port: u16 = 31_304;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_gone_it")).await;
    let database = database.with_cost_tables_of(2).await;
    let client = client(&database).await;
    // The first days of the month before last, of last month, of this one and
    // of the next.
    let months = "SELECT toString(toUnixTimestamp(toDateTime(toStartOfMonth(now('UTC')) + \
                  toIntervalMonth(number - 2), 'UTC'))) AS s FROM numbers(4) ORDER BY number";
    let months: Vec<i64> = texts(&client, months)
        .await
        .iter()
        .map(|time| time.parse().expect("a number"))
        .collect();
    let bill = |i: usize| -> Invoice {
        let name: &'static str = written(months[i])[..7].replace('-', "").leak();
        Invoice(name, months[i], months[i + 1])
    };
    let bills = [0, 1, 2].map(bill);
    let of_bill = |start: i64| {
        let mut bills = bills.into_iter();
        bills
            .find(|Invoice(_, _, until)| start < *until)
            .expect("a bill")
    };
    let first = months[0] + 19 * DAY;
    let days = (0..).map(|number| first + number * DAY);
    let days = days.take_while(|start| *start < months[2] + 3 * DAY);
    let books = Books {
        sources: vec![Source::daily("gcp-main", &["A"])],
        deliveries: days
            .map(|start| sent("gcp-main", "A", start).of(of_bill(start)))
            .collect(),
    };
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        books
            .store(database.name(), &[&client], tenant, factor)
            .await;
    }
    let server = spawn(port, &database);
    let third = months[2] + 2 * DAY;
    let kept = (months[2] - months[1]) / DAY + 2;
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        let query = path(
            "sum(sum_over_time(costql:effective[60d]))",
            Times::At(third + DAY),
        );
        let shown = shown(&get(server.port, tenant, &query));
        assert_eq!(
            complete_until(&shown)["gcp-main"],
            between(months[1], third),
            "{tenant}"
        );
        let kept = format!("{}.00", kept * factor);
        assert_eq!(amounts(&shown, &[]), [(String::new(), kept)], "{tenant}");
        let (from, until) = (written(months[1]), written(third));
        assert_eq!(
            warnings(&shown),
            [
                format!("data complete to {until} (gcp-main)"),
                format!("gcp-main is complete from {from}; costs before that can be missing"),
            ]
        );
    }
}

/// A source that sends its first days by the present time: nothing of it is
/// complete until it has sent the day that it could send last.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_load() {
    skip_unless_live!();
    let port: u16 = 31_305;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_load_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let (today, now) = now(&client).await;
    let bill = Invoice("the-bill", today - 10 * DAY, today + 20 * DAY);
    let read_now = written(now);
    for (tenant, amount) in [("t1", "1"), ("t2", "7")] {
        let sender = Sender {
            server: &server,
            tenant,
            amount,
        };
        for source_id in ["read-now", "read-then"] {
            sender.register(&Source::daily(source_id, &["A"]));
        }
        let send = |days_ago: i64| {
            let start = today - days_ago * DAY;
            let of_day = written(start)[..10].to_owned();
            let read_then = written(start + DAY);
            for (source_id, read_at) in [("read-now", &read_now), ("read-then", &read_then)] {
                sender.publish(&Sending {
                    source_id,
                    scope: &["A", bill.0, &of_day],
                    sequence: &[],
                    read_at,
                    invoice: bill,
                    starts: vec![start],
                });
            }
        };
        let state = || {
            let query = "sum(sum_over_time(costql:effective[20d]))";
            let shown = shown(&get(
                server.port,
                tenant,
                &path(query, Times::At(today + DAY)),
            ));
            let waiting = warnings(&shown);
            let waiting = waiting.iter().filter(|said| said.contains("caught up"));
            (complete_until(&shown), waiting.count())
        };
        let all = |limits: Option<(String, String)>| {
            let sources = ["read-now", "read-then"].map(|id| (id.to_owned(), limits.clone()));
            BTreeMap::from(sources)
        };
        send(4);
        send(3);
        assert_eq!(state(), (all(None), 2), "{tenant}");
        send(2);
        assert_eq!(state(), (all(None), 2), "{tenant}");
        send(1);
        let limits = between(today - 4 * DAY, today - DAY);
        assert_eq!(state(), (all(limits), 0), "{tenant}");
    }
}

// --- Whole bills ---

/// T8.
#[tokio::test(flavor = "multi_thread")]
async fn whole_bills() {
    skip_unless_live!();
    /// What the first question is answered for these amounts of A and C.
    fn answer(pounds: &str, dollars: &str) -> String {
        let series = |account: &str, currency: &str, amount: &str| {
            format!(
                r#"{{"metric":{{"billing_account":"{account}","billing_currency":"{currency}","cost_basis":"billed","cost_kind":"money","cost_origin":"provider","currency":"{currency}"}},"value":[1796083200,"{amount}"]}}"#
            )
        };
        [
            r#"{"status":"success","data":{"resultType":"vector","result":["#,
            &series("A", "GBP", pounds),
            ",",
            &series("C", "USD", dollars),
            r#"]},"warnings":["aws-main does not state up to when it is complete; its costs can be missing","aws-main has no bill in this range for account D"],"infos":["whole bills counted: 2026-11"],"cost":{"attribution":"bill","complete_until":[{"source_id":"aws-main","granularity":"day","from":null,"until":null},{"source_id":"gcp-main","granularity":"hour","from":"2026-09-01T00:00:00Z","until":"2026-12-09T08:00:00Z"}],"bills":[{"source_id":"aws-main","billing_account":"C","month":"2026-11","from":"2026-11-01T00:00:00Z","until":"2026-12-01T00:00:00Z","state":"unknown"},{"source_id":"gcp-main","billing_account":"A","month":"2026-11","from":"2026-11-01T07:00:00Z","until":"2026-12-01T08:00:00Z","state":"closed"}]}}"#,
        ]
        .concat()
    }
    let port: u16 = 31_650;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_bills_it")).await;
    let database = database.with_cost_tables_of(1_200).await;
    let client = client(&database).await;
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        without_december()
            .store(database.name(), &[&client], tenant, factor)
            .await;
    }
    for ((tenant, factor), books) in [("e1", 1), ("e2", 7)].into_iter().zip(revised()) {
        books
            .store(database.name(), &[&client], tenant, factor)
            .await;
        for sql in strays(database.name(), tenant) {
            run(&client, &sql).await;
        }
    }
    let server = spawn(port, &database);

    let mut requests = Vec::new();
    let november = path(
        "sum by (billing_account) (sum_over_time(costql:invoice[30d]))",
        FIRST,
    );
    for (tenant, pounds, dollars) in [("t1", "342.00", "30.50"), ("t2", "2394.00", "213.50")] {
        for reply in [
            get(server.port, tenant, &november),
            post(server.port, tenant, &november),
        ] {
            let expected = (200, answer(pounds, dollars));
            assert_eq!((reply.status, reply.body), expected, "{tenant}");
            requests.push((reply.query_id, 3));
        }
    }
    for (tenant, factor, asked) in [
        ("t1", 1, asked_of_november()),
        ("t2", 7, asked_of_november()),
        ("e1", 1, asked_of_revised(false)),
        ("e2", 7, asked_of_revised(true)),
    ] {
        for asked in asked {
            let request = asked.assert_answered(server.port, tenant, factor);
            requests.push((request, asked.statements));
        }
    }
    let nobody = get(server.port, "without-bills", &november);
    let nothing = r#"{"status":"success","data":{"resultType":"vector","result":[]},"cost":{"attribution":"bill","complete_until":[],"bills":[]}}"#;
    assert_eq!((nobody.status, nobody.body.as_str()), (200, nothing));
    requests.push((nobody.query_id, 1));

    // What was used in November is another question.
    let billed = "sum by (billing_account) (sum_over_time(costql:billed[30d]))";
    let billed = get(server.port, "t1", &path(billed, FIRST));
    let used = [("A", "360.00"), ("C", "30.50")]
        .map(|(account, amount)| (account.to_owned(), amount.to_owned()));
    assert_eq!(amounts(&shown(&billed), &["billing_account"]), used);
    requests.push((billed.query_id, 2));
    assert_statements(&client, &requests).await;

    // A bill that is corrected.
    for (tenant, factor, pounds, dollars) in
        [("t1", 1, "337.00", "30.50"), ("t2", 7, "2359.00", "213.50")]
    {
        correction()
            .store_deliveries(database.name(), &[&client], tenant, factor, 200)
            .await;
        let reply = get(server.port, tenant, &november);
        assert_eq!(reply.body, answer(pounds, dollars), "{tenant}");
    }
}

/// T9. By the present time, a bill that began ten days ago and the one before
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn the_bill_that_runs_now() {
    skip_unless_live!();
    let port: u16 = 31_651;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_running_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let (today, now) = now(&client).await;
    let began = today - 10 * DAY;
    let older = Invoice("older", began - 31 * DAY, began);
    let newer = Invoice("newer", began, began + 30 * DAY);
    let of_bill = |invoice: Invoice, amount: i64| {
        let file = sent("aws-main", "", invoice.1).of(invoice);
        file.with(vec![charge(invoice.1 + 12 * HOUR, amount)])
    };
    let books = Books {
        sources: vec![Source::with("aws-main", &["C"], json!({}))],
        deliveries: vec![of_bill(older, 3_050), of_bill(newer, 925)],
    };
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        books
            .store(database.name(), &[&client], tenant, factor)
            .await;
    }
    let server = spawn(port, &database);
    for (tenant, of_newer, of_older) in [("t1", "9.25", "30.50"), ("t2", "64.75", "213.50")] {
        let ask = |from: i64, until: i64| {
            let query = format!("sum(sum_over_time(costql:invoice[{}s]))", until - from);
            shown(&get(server.port, tenant, &path(&query, Times::At(until))))
        };
        let alone = |amount: &str| vec![(String::new(), amount.to_owned())];
        let of_bills = |shown: &Value| -> Vec<(Value, Value)> {
            let bills = shown["cost"]["bills"].as_array().expect("the bills");
            let bills = bills.iter();
            bills
                .map(|bill| (bill["from"].clone(), bill["state"].clone()))
                .collect()
        };
        let bill = |from: i64, state: &str| vec![(json!(written(from)), json!(state))];

        let so_far = ask(began, now);
        assert_eq!(amounts(&so_far, &[]), alone(of_newer), "{so_far}");
        assert_eq!(of_bills(&so_far), bill(began, "open"));
        let said = so_far["infos"][0].as_str().expect("an info");
        assert!(said.ends_with(" (open)"), "{said}");

        let earlier = ask(began, now - 11 * 60);
        assert_eq!(amounts(&earlier, &[]), [], "{earlier}");
        assert_eq!(of_bills(&earlier), []);
        let said = warnings(&earlier);
        let too_little = "this range does not hold most of the bill of account C for ";
        assert!(said[1].starts_with(too_little), "{said:?}");

        let before = ask(older.1, older.2);
        assert_eq!(amounts(&before, &[]), alone(of_older), "{before}");
        assert_eq!(of_bills(&before), bill(older.1, "unknown"));
    }
}

/// T10. A file with bills of two months and two accounts.
#[tokio::test(flavor = "multi_thread")]
async fn from_the_file_to_the_bill() {
    skip_unless_live!();
    let port: u16 = 31_652;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_file_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let november = path(
        "sum by (billing_account) (sum_over_time(costql:invoice[30d]))",
        FIRST,
    );
    for (tenant, costs, expected) in [
        ("t1", ["10", "20", "30"], ["20.00", "30.00"]),
        ("t2", ["70", "140", "210"], ["140.00", "210.00"]),
    ] {
        let sender = Sender {
            server: &server,
            tenant,
            amount: "",
        };
        let revised = json!({"sequence_elements": ["revision"]});
        sender.register(&Source::with("aws-main", &["C", "D"], revised));
        let publish = |bill: &Bill, name: &str, revision: u64| {
            let create = bill.delivery(name, &[revision]);
            let create = with(&create, json!({"scope": ["a file"]}));
            let import = bill.send_of(&server, tenant, "aws-main", &create);
            assert_eq!(server.commit(tenant, &import).status, 202);
            let ended = server.ended(tenant, &import);
            assert_eq!(state_of(&ended), "published", "{}", ended.body);
        };
        let named = || async {
            let sql = format!(
                "SELECT toString(bills) AS s FROM cost_publications \
                 WHERE tenant_id = '{tenant}' ORDER BY epoch DESC LIMIT 1"
            );
            texts(&client, &sql).await.concat()
        };

        let bill = Bill::of(&two_months(&costs));
        publish(&bill, "first", 1);
        assert_eq!(named().await, IN_THE_FILE, "{tenant}");
        let headers = [("x-scope-orgid", tenant), ("x-pulsus-explain", "1")];
        let shown = shown(&get_with(server.port, &headers, &november));
        let expected = [("C", expected[0]), ("D", expected[1])]
            .map(|(account, amount)| (account.to_owned(), amount.to_owned()));
        assert_eq!(amounts(&shown, &["billing_account"]), expected, "{tenant}");
        let stages = shown["data"]["explain"]["stages"].as_array();
        let stages: Vec<&Value> = stages.expect("the stages").iter().collect();
        let names: Vec<&Value> = stages.iter().map(|stage| &stage["name"]).collect();
        assert_eq!(names, ["cost_sources", "cost_bills", "cost"]);

        publish(&Bill::empty(), "second", 2);
        assert_eq!(named().await, "[]", "{tenant}");
        let shown = costql_days::shown(&get(server.port, tenant, &november));
        assert_eq!(amounts(&shown, &[]), [], "{tenant}");
        assert_eq!(shown["cost"]["bills"], json!([]), "{tenant}");
    }
}

// --- Tags and names ---

/// What `tenant` is answered on `path`. Who has no name sends none.
fn get_of(port: u16, tenant: &str, path: &str) -> Reply {
    let named = [("x-scope-orgid", tenant)];
    let headers = if tenant.is_empty() { &[][..] } else { &named };
    get_with(port, headers, path)
}

/// T10.
#[tokio::test(flavor = "multi_thread")]
async fn cost_by_tag() {
    skip_unless_live!();
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_tags_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    for tenant in &TENANTS {
        november()
            .store(database.name(), &[&client], tenant.name, tenant.factor)
            .await;
    }
    let port: u16 = 31_640;
    let port_of_kinds: u16 = 31_645;
    let server = spawn(port, &database);
    let mut requests = Vec::new();
    for asked in questions_of_tags() {
        let path = path(&asked.query, asked.times);
        let statements = if asked.query.contains("costql:invoice") {
            3
        } else {
            2
        };
        for tenant in &TENANTS {
            let reply = get_of(server.port, tenant.name, &path);
            let expected = (200, asked.answer(tenant));
            let ctx = format!("{}, {:?}", asked.query, tenant.name);
            assert_eq!((reply.status, reply.body), expected, "{ctx}");
            requests.push((reply.query_id, statements));
        }
    }
    let first = path(FIRST_QUERY, FIRST);
    requests.push((get(server.port, "t1", &first).query_id, 2));
    assert_statements(&client, &requests).await;

    // Every kind of value, for the same tenants in a database of its own.
    let other = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_kinds_it")).await;
    let other = other.with_cost_tables().await;
    for tenant in &TENANTS {
        kinds()
            .store(other.name(), &[&client], tenant.name, tenant.factor)
            .await;
    }
    let server = spawn(port_of_kinds, &other);
    for asked in questions_of_kinds() {
        for tenant in &TENANTS {
            let reply = get_of(server.port, tenant.name, &path(&asked.query, asked.times));
            let expected = (200, asked.answer(tenant));
            let ctx = format!("{}, {:?}", asked.query, tenant.name);
            assert_eq!((reply.status, reply.body), expected, "{ctx}");
        }
    }
}

/// T7 of query plan 8.
#[tokio::test(flavor = "multi_thread")]
async fn cost_by_plain_label() {
    skip_unless_live!();
    let port: u16 = 31_671;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_query_plain_it")).await;
    let database = database.with_cost_tables().await;
    let client = client(&database).await;
    for tenant in &TENANTS[..2] {
        of_many_keys()
            .store(database.name(), &[&client], tenant.name, tenant.factor)
            .await;
    }
    let of_more = &TENANTS[2];
    of_more_keys()
        .store(database.name(), &[&client], of_more.name, of_more.factor)
        .await;
    let server = spawn(port, &database);
    let mut requests = Vec::new();
    for (tenants, questions) in [
        (&TENANTS[..2], questions_of_many_keys()),
        (&TENANTS[2..], questions_of_more_keys()),
    ] {
        for asked in questions {
            let path = path(&asked.query, asked.times);
            let statements = match asked.query.contains("costql:invoice") {
                true => 3,
                false => 2,
            };
            for tenant in tenants {
                let reply = get_of(server.port, tenant.name, &path);
                let expected = (200, asked.answer(tenant));
                let ctx = format!("{}, {:?}", asked.query, tenant.name);
                assert_eq!((reply.status, reply.body), expected, "{ctx}");
                requests.push((reply.query_id, statements));
            }
        }
    }
    let by_team = questions_of_many_keys().remove(0);
    let posted = post(server.port, "t1", &path(&by_team.query, by_team.times));
    assert_eq!(posted.body, by_team.answer(&TENANTS[0]));
    assert_statements(&client, &requests).await;

    // By day, past the day that both sources are complete to.
    let by_day = "sum by (team) (sum_over_time(costql:list[1d]))";
    let times = Times::Chart(day(20), day(34), DAY);
    let shown = shown(&get_of(server.port, of_more.name, &path(by_day, times)));
    assert_eq!(
        amounts(&shown, &["team", "currency"]),
        [
            ("(untagged)/GBP 2026-12-01T00", "180.00"),
            ("data/GBP 2026-11-21T00", "360.00"),
            ("data/USD 2026-11-21T00", "91.50"),
        ]
        .map(|(labels, amount)| (labels.to_owned(), amount.to_owned()))
    );
    let unknown = shown["cost"]["unknown"].as_array().expect("a list");
    let unknown = unknown.iter().map(|entry| {
        let labels = &entry["labels"];
        let time = written(entry["t"].as_i64().expect("whole seconds"));
        let told = [&labels["team"], &labels["currency"], &entry["reason"]];
        let [team, currency, reason] = told.map(|text| text.as_str().expect("a text"));
        format!("{team} {currency} {} {reason}", &time[..10])
    });
    assert_eq!(
        unknown.collect::<Vec<_>>(),
        [
            "(untagged) GBP 2026-11-21 basis_unavailable",
            "(untagged) GBP 2026-12-04 not_yet_reported",
            "data GBP 2026-12-04 not_yet_reported",
            "data USD 2026-12-04 not_yet_reported",
        ]
    );
    assert!(shown["cost"].get("windows").is_none(), "{shown}");
}

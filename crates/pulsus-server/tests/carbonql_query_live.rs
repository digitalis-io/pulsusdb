//! Issue #1147: what an account's clouds emitted, asked through PromQL over
//! one ClickHouse server.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test carbonql_query_live
//! ```

#[path = "support/carbonql.rs"]
mod carbonql;
#[path = "support/carbonql_cases.rs"]
mod carbonql_cases;
#[path = "support/carbonql_store.rs"]
mod carbonql_store;
#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_query.rs"]
mod costql_query;
#[path = "support/costql_single.rs"]
mod costql_single;
#[path = "support/live_db.rs"]
mod live_db;
#[path = "support/lossy_proxy.rs"]
mod lossy_proxy;
#[path = "support/pushed_metrics.rs"]
mod pushed_metrics;

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use carbonql::{example, publish_sent, state_of};
use carbonql_cases::{
    Case, amazon_november, azure_november, google_november, larger, of_one_account, of_past_months,
    scopes,
};
use carbonql_store::{Delivery, L, LM, M, MORE, Row, Store, more_of, on, row};
use costql::{Reply, Sender, Server, call, envelope, import_of, texts, with};
use costql_query::{
    DECEMBER, NOVEMBER, Times, assert_statements, encoded, get, get_with, path, post,
};
use costql_single::{clickhouse_address, client, spawn, spawn_at};
use live_db::ScopedDb;
use lossy_proxy::{Fault, LossyProxy};
use pushed_metrics::pushed;

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
            return;
        }
    };
}

fn spawn_with(port: u16, database: &ScopedDb, env: &[(&str, &str)]) -> Server {
    let address = clickhouse_address();
    let own = [
        ("CLICKHOUSE_SERVERS", address.as_str()),
        ("CLICKHOUSE_DB", database.name()),
    ];
    Server::spawn(port, &[&own[..], env].concat())
}

/// `t1`, and `t2` with seven times the amounts.
const TENANTS: [(&str, i128); 2] = [("t1", 1), ("t2", MORE)];
const NOVEMBER_ASKED: &str = "sum(sum_over_time(carbonql:emissions[30d]))";
const AT: Times = Times::At(DECEMBER);

/// Question 1, whole.
const NOVEMBER_ANSWERED: &str = concat!(
    r#"{"status":"success","data":{"resultType":"vector","result":["#,
    r#"{"metric":{"basis":"location","kind":"reported_gross","months":"2026-11"},"value":[1796083200,"{420}"]},"#,
    r#"{"metric":{"basis":"market","kind":"reported_gross","months":"2026-11"},"value":[1796083200,"{147}"]}]},"#,
    r#""warnings":["location: without 1 account: never published on this basis (azure Z-1)","#,
    r#""market: {20} of {147} kg rests on a portal label (azure)"],"#,
    r#""carbon":{"unit":"kgCO2e","months":{"location":["2026-11"],"market":["2026-11"]},"#,
    r#""methods":[{"provider":"aws","versions":["v3.0.1"]},{"provider":"azure","versions":[]},{"provider":"gcp","versions":["17"]}],"#,
    r#""notes":[{"code":"left_out","basis":["location"],"left_out":[{"state":"never_published","months":[],"accounts":[["azure","Z-1"]]}]},"#,
    r#"{"code":"by_label","basis":["market"],"kg":"{20}","of":"{147}","providers":["azure"]}]}}"#,
);

/// `text` with each of `numbers` `factor` times as large.
fn with_numbers(text: &str, numbers: &[&str], factor: i128) -> String {
    let fill = |text: String, number: &&str| {
        let marked = format!("{{{number}}}");
        text.replace(&marked, &larger(&marked, factor))
    };
    numbers.iter().fold(text.to_owned(), fill)
}

fn november_answered(factor: i128) -> String {
    with_numbers(NOVEMBER_ANSWERED, &["420", "147", "20"], factor)
}

/// Of a source whose rows are told apart by `resource_id`. Azure has a row
/// for each scope.
fn manifest_of(provider: &str, bases: &[&str], version: u64) -> Value {
    let first: Value = serde_json::from_str(example::MANIFEST_1).expect("a manifest");
    let (scopes_in, day) = match provider {
        "azure" => ("rows", 19),
        _ => ("one_row", 21),
    };
    let own = json!({
        "mapping_version": version, "provider": provider, "row_key": ["resource_id"],
        "publishes": {"bases": bases, "scopes_in": scopes_in}, "published_by_day": day,
    });
    with(&first, own)
}

fn register(sender: Sender, tenant: &str, source: [&str; 2], bases: &[&str], version: u64) {
    let [source_id, provider] = source;
    let body = manifest_of(provider, bases, version).to_string();
    if version == 1 {
        let source = json!({"source_id": source_id}).to_string();
        assert_eq!(sender.register(tenant, &source).status, 201);
    }
    let reply = sender.put_manifest(tenant, source_id, version, &body);
    assert_eq!(reply.status, 201, "{}", reply.body);
}

/// The create of `delivery` as the cloud had it on that day of December.
fn create_of(delivery: &Delivery, factor: i128, day: u32) -> Value {
    let cloud_time = format!("2026-12-{day}T06:00:00Z");
    let id = format!("{}-{}-{day}", delivery.account, delivery.month);
    let create = delivery.sent(factor).delivery(&id, &cloud_time);
    let scope = json!([delivery.account, delivery.month]);
    let mut create = with(&create, json!({"scope": scope}));
    let fields = create.as_object_mut().expect("an object");
    match delivery.version() {
        Some(version) => fields.insert("method_version".to_owned(), json!(version)),
        None => fields.remove("method_version"),
    };
    create
}

fn publish(sender: Sender, tenant: &str, delivery: &Delivery, factor: i128, day: u32) {
    let create = create_of(delivery, factor, day);
    let import = delivery
        .sent(factor)
        .send_of(sender, tenant, delivery.source_id, &create);
    publish_sent(sender, tenant, &import);
}

/// The year of question 3, as its senders send it, and what does not count:
/// a November that is corrected, a validation and an import refused as stale.
fn send_a_year(sender: Sender, tenant: &str, factor: i128) {
    for (source, bases) in [(["g", "gcp"], LM), (["a", "aws"], LM), (["z", "azure"], M)] {
        register(sender, tenant, source, bases, 1);
    }
    let of_month = |delivery: &Delivery, month: u32, kilograms| {
        let mut delivery = delivery.clone();
        delivery.month = format!("2026-{month:02}");
        delivery.rows = vec![row("x", &scopes([kilograms, "0", "0", "0", "0"]))];
        delivery
    };
    let (google, amazon, azure) = (google_november(), amazon_november(), azure_november());
    publish(sender, tenant, &of_month(&google, 11, "420"), factor, 15);
    for delivery in [&google, &amazon, &azure] {
        publish(sender, tenant, delivery, factor, 16);
    }
    for month in (1..=10).filter(|month| *month != 8) {
        publish(sender, tenant, &of_month(&amazon, month, "100"), factor, 16);
    }
    for month in [9, 10] {
        publish(sender, tenant, &of_month(&google, month, "50"), factor, 16);
    }
    let mut empty = azure.clone();
    empty.month = "2026-10".to_owned();
    empty.rows = Vec::new();
    publish(sender, tenant, &empty, factor, 16);

    let august = of_month(&amazon, 8, "999");
    let create = create_of(&august, factor, 16);
    let manifest = manifest_of("aws", LM, 1);
    let validation = with(
        &create,
        json!({"validate_only": true, "manifest": manifest}),
    );
    let import = august
        .sent(factor)
        .send_of(sender, tenant, "a", &validation);
    assert_eq!(sender.commit(tenant, &import).status, 202);
    assert_eq!(state_of(&sender.ended(tenant, &import)), "validated");
    register(sender, tenant, ["a", "aws"], LM, 2);
    let refused = sender.create_of(tenant, "a", &create);
    assert!(refused.body.contains("stale_sequence"), "{}", refused.body);
}

/// A tenant with the same source and account, whose newest delivery has a
/// higher epoch, and an account of which it has only begun a month.
fn send_as_another(sender: Sender) {
    const OTHER: &str = "other";
    register(sender, OTHER, ["g", "gcp"], LM, 1);
    for day in 14..=17 {
        publish(sender, OTHER, &google_november(), 1, day);
    }
    let begun = Delivery {
        account: "GB-2",
        ..google_november()
    };
    let create = create_of(&begun, 1, 16);
    import_of(&sender.create_of(OTHER, "g", &create), 201);
}

/// T7.
#[tokio::test(flavor = "multi_thread")]
async fn november() {
    skip_unless_live!();
    let port: u16 = 31_342;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_query_it")).await;
    let database = database.with_carbon_tables().await;
    let client = client(&database).await;
    // What limits a question of costs does not limit one of emissions.
    let of_costs = [("PULSUS_COST_MAX_ROWS_READ", "1")];
    let server = spawn_with(port, &database, &of_costs);
    for (tenant, factor) in TENANTS {
        send_a_year(server.emissions(), tenant, factor);
    }
    send_as_another(server.emissions());

    let first = path(NOVEMBER_ASKED, AT);
    let filtered = |filter: &str| {
        let query = format!("sum(sum_over_time(carbonql:emissions{{{filter}}}[30d]))");
        path(&query, AT)
    };
    let mut requests = Vec::new();
    for (tenant, factor) in TENANTS {
        for reply in [
            get(port, tenant, &first),
            post(port, tenant, &first),
            get(port, tenant, &filtered(r#"kind="reported_gross""#)),
        ] {
            let found = (reply.status, reply.body);
            assert_eq!(found, (200, november_answered(factor)), "{tenant}");
            requests.push((reply.query_id, 2));
        }
        for case in of_a_year() {
            let reply = get(port, tenant, &case.path());
            case.check(&reply, factor);
            requests.push((reply.query_id, 2));
        }
        // From the 10th to the 20th, and a kind that there is not.
        let within = "sum(sum_over_time(carbonql:emissions[10d]))";
        let no_month = get(
            port,
            tenant,
            &path(within, Times::At(NOVEMBER + 19 * 86_400)),
        );
        let no_kind = get(port, tenant, &filtered(r#"kind="x""#));
        for (reply, warning, statements) in [
            (
                no_month,
                "the range holds most of no month: the clouds report whole months",
                0,
            ),
            (no_kind, "nothing matches the filters", 1),
        ] {
            assert_nothing(&reply, warning);
            requests.push((reply.query_id, statements));
        }
    }
    let of_nobody = get(port, "nobody", &first);
    assert_nothing(&of_nobody, "no carbon figures have been delivered");
    requests.push((of_nobody.query_id, 1));
    assert_statements(&client, &requests).await;
    drop(server);

    // The limits: of series, and of the samples that any query may read.
    for (setting, most, error) in [
        (
            "PULSUS_CARBON_MAX_SERIES",
            "1",
            Some(
                "QUERY_LIMIT_EXCEEDED: the answer has more than 1 series \
                 (PULSUS_CARBON_MAX_SERIES); group by fewer labels",
            ),
        ),
        ("PULSUS_CARBON_MAX_SERIES", "2", None),
        (
            "PULSUS_PROMQL_MAX_SAMPLES",
            "1",
            Some(
                "query too broad: query would fetch more than 1 samples, exceeding the evaluation \
                 sample budget (reader.promql_max_samples) — narrow the selector or the time range",
            ),
        ),
        ("PULSUS_PROMQL_MAX_SAMPLES", "2", None),
    ] {
        let _limited = spawn_with(port, &database, &[(setting, most)]);
        let reply = get(port, "t1", &first);
        let expected = match error {
            Some(error) => (422, envelope("execution", error)),
            None => (200, november_answered(1)),
        };
        assert_eq!((reply.status, reply.body), expected, "{setting}={most}");
    }
}

fn assert_nothing(reply: &Reply, warning: &str) {
    let body: Value = serde_json::from_str(&reply.body).expect("JSON");
    assert_eq!(
        (reply.status, &body["data"]["result"], &body["warnings"]),
        (200, &json!([]), &json!([warning])),
        "{}",
        reply.body
    );
}

/// Questions 2 and 3, of months that are all over.
fn of_a_year() -> Vec<Case> {
    const AWS: &[(&str, &str)] = &[("provider", "aws")];
    const AZURE: &[(&str, &str)] = &[("provider", "azure")];
    const GCP: &[(&str, &str)] = &[("provider", "gcp")];
    const SEPTEMBER: &[(&str, &str)] = &[("usage_month", "2026-09")];
    const OCTOBER: &[(&str, &str)] = &[("usage_month", "2026-10")];
    const IN_NOVEMBER: &[(&str, &str)] = &[("usage_month", "2026-11")];
    let month = "2026-11";
    let months = "2026-01 to 2026-07, 2026-09 to 2026-11";
    let autumn = ["2026-09-01", "2026-12-01"];
    let never = "location: without 1 account: never published on this basis (azure Z-1)";
    vec![
        Case {
            tenant: "question 2",
            query: "sum by (provider) (E)",
            filters: "",
            range: ["2026-11-01", "2026-12-01"],
            series: vec![
                ("location", "180", month, AWS),
                ("location", "240", month, GCP),
                ("market", "35", month, AWS),
                ("market", "20", month, AZURE),
                ("market", "92", month, GCP),
            ],
            warnings: vec![
                never,
                "market: {20} of {147} kg rests on a portal label (azure); azure: {20} of {20} kg",
            ],
        },
        Case {
            tenant: "question 3",
            query: "sum(E)",
            filters: "",
            range: ["2026-01-01", "2026-12-01"],
            series: vec![
                ("location", "1420", months, &[]),
                ("market", "1147", months, &[]),
            ],
            warnings: vec![
                "location: without 3 accounts: 1 never published on this basis (azure Z-1), 1 \
                 before the first month held for 2026-01 to 2026-08 (gcp GB-1), 1 not known for \
                 2026-08 (aws P-1)",
                "market: without 3 accounts: 1 before the first month held for 2026-01 to 2026-08 \
                 (gcp GB-1), 1 before the first month held for 2026-01 to 2026-09 (azure Z-1), 1 \
                 not known for 2026-08 (aws P-1)",
                "market: {20} of {1147} kg rests on a portal label (azure)",
            ],
        },
        Case {
            tenant: "question 3 by month",
            query: "sum by (usage_month) (E)",
            filters: r#"basis="location""#,
            range: autumn,
            series: vec![
                ("location", "150", "2026-09", SEPTEMBER),
                ("location", "150", "2026-10", OCTOBER),
                ("location", "420", "2026-11", IN_NOVEMBER),
            ],
            warnings: vec![never],
        },
    ]
}

/// T8.
#[tokio::test(flavor = "multi_thread")]
async fn every_case() {
    skip_unless_live!();
    let port: u16 = 31_343;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_cases_it")).await;
    let database = database.with_carbon_tables().await;
    let client = client(&database).await;
    let mut store = Store::default();
    let cases = of_past_months(&mut store);
    let of_one = of_one_account(&mut store);
    store.write(&[&client], database.name()).await;
    let server = spawn(port, &database);
    for case in &cases {
        case.check(&get(port, case.tenant, &case.path()), 1);
        case.check(&get(port, &more_of(case.tenant), &case.path()), MORE);
    }
    for (case, factor) in &of_one {
        case.check(&get(port, case.tenant, &case.path()), *factor);
    }
    two_rows_of_one_resource(server.emissions());
}

/// Case B5: one resource's two bases, in two rows and then in one.
fn two_rows_of_one_resource(sender: Sender) {
    let of_one = |rows| Delivery {
        source_id: "o",
        provider: "oci",
        account: "O",
        month: "2026-11".to_owned(),
        bases: LM,
        method_version: "1",
        rows,
    };
    let amounts = |amounts: &[carbonql_store::Amount]| Row {
        resource: Some("r"),
        ..row("x", amounts)
    };
    let apart = of_one(vec![amounts(&[on(L, "3")]), amounts(&[on(M, "1")])]);
    let joined = of_one(vec![amounts(&scopes(["0", "3", "1", "0", "0"]))]);
    for (tenant, factor) in TENANTS {
        register(sender, tenant, ["o", "oci"], LM, 1);
        let create = create_of(&apart, factor, 15);
        let import = import_of(&sender.create_of(tenant, "o", &create), 201);
        let file = &apart.sent(factor).files()[0];
        assert_eq!(sender.part(tenant, &import, 1, file).status, 200);
        assert_eq!(sender.commit(tenant, &import).status, 202);
        let ended = sender.ended(tenant, &import);
        assert_eq!(state_of(&ended), "failed");
        assert!(ended.body.contains("row_repeated"), "{}", ended.body);
        let query = path(NOVEMBER_ASKED, AT);
        let warning = "location, market: without 1 account: published, not captured: delivery \
                       unfinished for 2026-11 (oci O)";
        assert_nothing(&get(sender.port, tenant, &query), warning);

        publish(sender, tenant, &joined, factor, 16);
        let case = Case {
            tenant: "B5",
            query: "sum(E)",
            filters: "",
            range: ["2026-11-01", "2026-12-01"],
            series: vec![
                ("location", "3", "2026-11", &[]),
                ("market", "1", "2026-11", &[]),
            ],
            warnings: Vec::new(),
        };
        case.check(&get(sender.port, tenant, &case.path()), factor);
    }
}

/// T9: a month is corrected between a question's two statements.
#[tokio::test(flavor = "multi_thread")]
async fn published_while_asked() {
    skip_unless_live!();
    const SECOND: &str = "read carbon_rows";
    let port: u16 = 31_344;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_meanwhile_it")).await;
    let database = database.with_carbon_tables().await;
    let proxy = LossyProxy::before(clickhouse_address());
    let server = spawn_at(port, &database, &proxy.address.to_string());
    let sender = server.emissions();
    let google = google_november();
    let corrected = Delivery {
        rows: vec![row("x", &scopes(["0", "220", "80", "0", "0"]))],
        ..google.clone()
    };
    let query = path(NOVEMBER_ASKED, AT);
    let asked = |tenant| -> Vec<Value> {
        let reply = get(port, tenant, &query);
        let body: Value = serde_json::from_str(&reply.body).expect("JSON");
        let series = body["data"]["result"].as_array().cloned();
        let series = series.unwrap_or_else(|| panic!("{}", reply.body));
        let values = series.iter().map(|series| series["value"][1].clone());
        values.collect()
    };
    for (tenant, factor) in TENANTS {
        for (source, bases) in [(["g", "gcp"], LM), (["a", "aws"], LM), (["z", "azure"], M)] {
            register(sender, tenant, source, bases, 1);
        }
        for delivery in [&google, &amazon_november(), &azure_november()] {
            publish(sender, tenant, delivery, factor, 16);
        }
        proxy.lay(SECOND, Fault::Delay);
        let held = std::thread::scope(|scope| {
            let held = scope.spawn(|| asked(tenant));
            proxy.wait_arrived(SECOND);
            publish(sender, tenant, &corrected, factor, 20);
            proxy.release(SECOND);
            held.join().expect("an answer")
        });
        let kilograms = |numbers: [&str; 2]| {
            let larger = numbers.map(|number| carbonql_store::times(number, factor));
            larger.map(Value::String).to_vec()
        };
        assert_eq!(held, kilograms(["420", "147"]), "{tenant}");
        assert_eq!(asked(tenant), kilograms(["400", "135"]), "{tenant}");
    }
    for statement in ["read carbon_imports", SECOND] {
        proxy.lay_on_every(statement, Fault::LoseInsert);
        assert_lost(&get(port, "t1", &query));
        proxy.lift(statement);
    }
}

/// Every question is refused alike, also one for which nothing has to be read.
#[tokio::test(flavor = "multi_thread")]
async fn a_database_without_the_tables() {
    skip_unless_live!();
    let port: u16 = 31_380;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_unbuilt_it")).await;
    let _server = spawn(port, &database);
    let within = "sum(sum_over_time(carbonql:emissions[10d]))";
    for path in [
        path(NOVEMBER_ASKED, AT),
        path(within, Times::At(NOVEMBER + 19 * 86_400)),
    ] {
        let reply = get(port, "t1", &path);
        let error = "SOURCE_UNAVAILABLE: this database was built without CarbonQL";
        let expected = (503, envelope("unavailable", error));
        assert_eq!((reply.status, reply.body), expected, "{path}");
    }
}

/// The answer when the connection to ClickHouse broke.
fn assert_lost(reply: &Reply) {
    let body: Value = serde_json::from_str(&reply.body).expect("JSON");
    let error = body["error"].as_str().unwrap_or_default();
    let says_so = error.starts_with("SOURCE_UNAVAILABLE: ") && error.ends_with("; send it again");
    assert_eq!(
        (reply.status, &body["errorType"], says_so),
        (503, &json!("unavailable"), true),
        "{}",
        reply.body
    );
}

/// Asks until `path` is answered with `expected`: a push is not there at once.
async fn wait_for(port: u16, path: &str, expected: &str) {
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        let reply = get(port, "t1", path);
        if reply.body == expected {
            return;
        }
        assert!(Instant::now() < deadline, "{path}: {}", reply.body);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// T10.
#[tokio::test(flavor = "multi_thread")]
async fn names_beside_metrics() {
    skip_unless_live!();
    let port: u16 = 31_367;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_names_it")).await;
    let database = database.with_carbon_tables().await;
    let client = client(&database).await;
    let server = spawn_with(port, &database, &[("PULSUS_CACHE_TTL", "1s")]);
    let sender = server.emissions();
    for (source, bases) in [(["g", "gcp"], LM), (["a", "aws"], LM), (["z", "azure"], M)] {
        register(sender, "t1", source, bases, 1);
    }
    for delivery in [google_november(), amazon_november(), azure_november()] {
        publish(sender, "t1", &delivery, 1, 16);
    }
    let now = chrono::Utc::now().timestamp() - 60;
    let headers = [
        ("x-scope-orgid", "t1"),
        ("content-type", "application/x-protobuf"),
    ];
    let push = |metrics: &[(&str, f64)]| {
        let body = pushed(now * 1000, metrics);
        call(port, "POST", "/api/v1/write", &headers, body)
    };
    let reply = push(&[("carbonql:emissions", 7.0)]);
    let error = "metric name carbonql:emissions is reserved for carbon names";
    assert_eq!((reply.status, reply.body.trim_end()), (400, error));
    let reply = push(&[("emissions", 5.0), ("up", 6.0)]);
    assert!(reply.status < 300, "{}: {}", reply.status, reply.body);

    // Metrics are answered as before, whatever the request says of carbon.
    let success = |data: &str| format!(r#"{{"status":"success","data":{data}}}"#);
    let vector = |metric: &str, value: &str| {
        success(&format!(
            r#"{{"resultType":"vector","result":[{{"metric":{{{metric}}},"value":[{now},"{value}"]}}]}}"#
        ))
    };
    for (query, metric, value) in [
        ("emissions", r#""__name__":"emissions","job":"a""#, "5"),
        ("up", r#""__name__":"up","job":"a""#, "6"),
        ("rate(up[5m])", r#""job":"a""#, "0.02"),
        ("sum(up)", "", "6"),
    ] {
        let path = path(query, Times::At(now));
        let expected = vector(metric, value);
        wait_for(port, &path, &expected).await;
        let beside = get(port, "t1", &format!("{path}&carbon_x=1"));
        assert_eq!((beside.status, beside.body), (200, expected), "{query}");
    }
    let first = path(NOVEMBER_ASKED, AT);
    assert_eq!(get(port, "t1", &first).body, november_answered(1));

    // The other routes answer a carbon name as one that nobody has sent.
    let times = format!("start={}&end={}", now - 600, now + 60);
    let in_a_query = encoded("sum_over_time(carbonql:emissions[1d])");
    let mut requests = Vec::new();
    for (route, data) in [
        ("series?match[]=carbonql:emissions", "[]"),
        ("labels?match[]=carbonql:emissions", r#"["__name__"]"#),
        ("label/job/values?match[]=carbonql:emissions", "[]"),
        (&format!("query_exemplars?query={in_a_query}"), "[]"),
        ("metadata?metric=carbonql:emissions", "{}"),
    ] {
        let path = format!("/api/v1/{route}&{times}");
        let reply = get(port, "t1", &path);
        assert_eq!((reply.status, reply.body), (200, success(data)), "{path}");
        requests.push((reply.query_id, 0));
    }

    // What is explained, sent and not sent.
    let mut explained = |explain: &str, statements| {
        let headers = [("x-scope-orgid", "t1"), ("x-pulsus-explain", explain)];
        let reply = get_with(port, &headers, &first);
        let shown: Value = serde_json::from_str(&reply.body).expect("JSON");
        requests.push((reply.query_id, statements));
        let explain = shown["data"]["explain"].clone();
        let stages = explain["stages"].as_array().cloned().expect("stages");
        let names: Vec<Value> = stages.iter().map(|stage| stage["name"].clone()).collect();
        (names, stages, explain["undetermined"].clone())
    };
    let (names, stages, _) = explained("1", 2);
    assert_eq!(names, ["carbon_deliveries", "carbon"]);
    let (names, _, undetermined) = explained("only", 0);
    assert_eq!(names, ["carbon_deliveries"]);
    let after = json!(["statements after these depend on their rows"]);
    assert_eq!(undetermined, after);
    assert_statements(&client, &requests).await;

    // The day by which a cloud publishes, and its change.
    let first: Value = serde_json::from_str(example::MANIFEST_1).expect("a manifest");
    let second = with(&first, json!({"mapping_version": 2}));
    let mut without_day = second.clone();
    let fields = without_day.as_object_mut().expect("an object");
    fields.remove("published_by_day");
    let mut refused = vec![without_day];
    for day in [json!(0), json!(29), json!("5")] {
        refused.push(with(&second, json!({"published_by_day": day})));
    }
    for manifest in refused {
        let reply = sender.put_manifest("t1", "g", 2, &manifest.to_string());
        assert_eq!(reply.status, 400, "{manifest}: {}", reply.body);
        assert!(reply.body.contains("published_by_day: "), "{}", reply.body);
    }
    let changed = with(&second, json!({"published_by_day": 10}));
    let reply = sender.put_manifest("t1", "g", 2, &changed.to_string());
    assert_eq!(reply.status, 201, "{}", reply.body);
    let statement = stages[0]["sql"].as_str().expect("a statement");
    let statement = [
        ("{tenant:String}", "'t1'"),
        ("{first:Date}", "toDate('2026-11-01')"),
        ("{last:Date}", "toDate('2026-11-01')"),
    ]
    .iter()
    .fold(statement.to_owned(), |text, (name, value)| {
        text.replace(name, value)
    });
    let of_google = format!(
        "SELECT JSONExtractRaw(manifest, 'published_by_day') AS s FROM ({statement}) \
         WHERE source_id = 'g'"
    );
    assert_eq!(texts(&client, &of_google).await, ["10"]);
}

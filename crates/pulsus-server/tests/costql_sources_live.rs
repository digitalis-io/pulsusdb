//! Issue #1043: a bill source and its manifests, registered and listed
//! through the binary over one ClickHouse server.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test costql_sources_live
//! ```

#[path = "support/costql.rs"]
mod costql;
#[path = "support/live_db.rs"]
mod live_db;

use futures::StreamExt;
use pulsus_catalogue::claim::{self as catalogue, CatalogueTables, Standing};
use pulsus_clickhouse::ChClient;
use pulsus_costql::source::Registration;
use pulsus_delivery::sources::SourceRow;

use costql::{
    AGENT_ELEMENTS, Reply, SOURCES, Server, Statements, call, manifest, manifest_path, run, source,
    stored, texts,
};
use live_db::ScopedDb;

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
            return;
        }
    };
}

fn spawn(port: u16, database: &ScopedDb) -> Server {
    Server::spawn(
        port,
        &[
            ("CLICKHOUSE_SERVER", live_db::ch_host().as_str()),
            (
                "CLICKHOUSE_HTTP_PORT",
                live_db::ch_http_port().to_string().as_str(),
            ),
            ("CLICKHOUSE_DB", database.name()),
        ],
    )
}

async fn client(database: &ScopedDb) -> ChClient {
    ChClient::new(live_db::conn_config(database.name()))
        .await
        .expect("connect to the test database")
}

/// T10.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_and_its_manifests() {
    skip_unless_live!();
    let port = 31_040;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_sources_it_routes"))
        .await
        .with_cost_tables()
        .await;
    let _server = spawn(port, &database);
    let mut sent = Statements::default();
    let mut counted = |reply: Reply, status: u16, statements: usize, ctx: &str| -> Reply {
        sent.of(reply, status, statements, ctx)
    };
    let list = |headers: &[(&str, &str)]| call(port, "GET", SOURCES, headers, "");
    let (t1, t2, t3) = (
        ("x-scope-orgid", "t1"),
        ("x-scope-orgid", "t2"),
        ("x-scope-orgid", "t3"),
    );
    let repeated_key = ("idempotency-key", "one-key");

    let empty = counted(list(&[t3]), 200, 3, "a tenant without sources");
    assert_eq!(empty.body, r#"{"sources":[]}"#);

    // Two sources of t1, one of t2 and one without a tenant.
    let register =
        |headers: &[(&str, &str)], body: &str| call(port, "POST", SOURCES, headers, body);
    let main_fields = r#""source_id":"gcp-main","account_scope":["01AB-23CD"],"expected_coverage":{"datasets":["CostAndUsage"],"within_hours":24}"#;
    let main_body = format!("{{{main_fields}}}");
    let reordered = r#"{ "expected_coverage": {"within_hours": 24.0, "datasets": ["CostAndUsage"]}, "account_scope": ["01AB-23CD"], "source_id": "gcp-main" }"#;
    let other = source("gcp-main", 48);
    let created = counted(
        register(&[t1, repeated_key], &main_body),
        201,
        3,
        "gcp-main of t1",
    );
    let main_at = created.registered_at();
    let main_answer = format!(r#"{main_fields},"registered_at":"{main_at}""#);
    assert_eq!(created.body, format!("{{{main_answer}}}"));
    let again = counted(
        register(&[t1, repeated_key], reordered),
        200,
        1,
        "gcp-main of t1 again",
    );
    assert_eq!(again.body, created.body);
    let conflict = counted(
        register(&[t1, repeated_key], &other),
        409,
        1,
        "gcp-main of t1 with other content",
    );
    assert_eq!(
        conflict.body,
        r#"{"status":"error","errorType":"conflict","error":"IDEMPOTENCY_CONFLICT: source gcp-main is registered with other content"}"#
    );

    let of_decimals = format!(r#"{{{main_fields},"currency_exponents":{{"CREDITS":2}}}}"#);
    let of_decimals = of_decimals.replace("gcp-main", "gcp-decimals");
    let unknown = counted(
        register(&[t1], &of_decimals),
        400,
        0,
        "a field that is not one",
    );
    let error =
        r#"{"status":"error","errorType":"bad_data","error":"currency_exponents: unknown field"}"#;
    assert_eq!(unknown.body, error);

    let two_body = source("gcp-two", 24);
    let two = counted(
        register(&[t1, repeated_key], &two_body),
        201,
        3,
        "gcp-two of t1",
    );
    let two_answer = format!(
        r#"{},"registered_at":"{}""#,
        &two_body[1..two_body.len() - 1],
        two.registered_at()
    );
    assert_eq!(two.body, format!("{{{two_answer}}}"));
    let two_again = counted(register(&[t1], &two_body), 200, 1, "gcp-two of t1 again");
    assert_eq!(two_again.body, two.body);

    let answer_of = |reply: &Reply| reply.body[1..reply.body.len() - 1].to_owned();
    let of_t2 = counted(register(&[t2], &other), 201, 3, "gcp-main of t2");
    let default_body = source("gcp-main", 72);
    let of_default = counted(
        register(&[], &default_body),
        201,
        3,
        "gcp-main without a tenant",
    );

    // Manifests: 1, 1 again, 1 changed, 2, then 1 once more, as the agent
    // sends them.
    let first = manifest(1, r#""mapping_version","export_time_us","row_count""#);
    let changed = manifest(1, r#""export_time_us""#);
    let second = manifest(2, r#""export_time_us""#);
    let put = |tenant: (&str, &str), source_id: &str, version: u64, body: &str| {
        let path = manifest_path(source_id, version);
        call(port, "PUT", &path, &[tenant], body)
    };
    for (version, body, status, statements, answer) in [
        (1, &first, 201, 4, r#"{"mapping_version":1}"#),
        (1, &first, 200, 2, r#"{"mapping_version":1}"#),
        (
            1,
            &changed,
            409,
            2,
            r#"{"status":"error","errorType":"conflict","error":"IDEMPOTENCY_CONFLICT: manifest 1 is registered with other content"}"#,
        ),
        (2, &second, 201, 4, r#"{"mapping_version":2}"#),
        (
            1,
            &first,
            409,
            1,
            r#"{"status":"error","errorType":"conflict","error":"VERSION_CONFLICT: manifest 1 is below the newest, 2"}"#,
        ),
    ] {
        let ctx = format!("manifest {version}, {status}");
        let reply = counted(put(t1, "gcp-main", version, body), status, statements, &ctx);
        assert_eq!(reply.body, answer, "{ctx}");
    }
    let not_theirs = counted(
        put(t2, "gcp-two", 1, &first),
        404,
        1,
        "another tenant's source",
    );
    assert_eq!(
        not_theirs.body,
        r#"{"status":"error","errorType":"not_found","error":"no source gcp-two"}"#
    );

    // The manifests do not show in the registration's own answer.
    let once_more = counted(
        register(&[t1, repeated_key], &main_body),
        200,
        1,
        "gcp-main of t1 after its manifests",
    );
    assert_eq!(once_more.body, created.body);

    let health = r#""health":{"import_state":"none","last_publication_at":null}"#;
    let without = format!(r#""mapping_versions":[],"manifest":null,{health}"#);
    for (headers, listed) in [
        (
            [t1].as_slice(),
            format!(
                r#"{{{main_answer},"mapping_versions":[1,2],"manifest":{second},{health}}},{{{two_answer},{without}}}"#
            ),
        ),
        (&[t2], format!("{{{},{without}}}", answer_of(&of_t2))),
        (&[], format!("{{{},{without}}}", answer_of(&of_default))),
    ] {
        let ctx = format!("the list of {headers:?}");
        let reply = counted(list(headers), 200, 3, &ctx);
        assert_eq!(reply.body, format!(r#"{{"sources":[{listed}]}}"#), "{ctx}");
    }

    sent.assert_sent(&client(&database).await, database.name())
        .await;
}

/// T11.
#[tokio::test(flavor = "multi_thread")]
async fn no_cost_tables() {
    skip_unless_live!();
    let port = 31_041;
    let database = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_costql_sources_it_no_tables",
    ))
    .await;
    let _server = spawn(port, &database);
    let manifest = manifest(1, "");
    let manifest_path = manifest_path("gcp-main", 1);
    for (method, path, body) in [
        ("GET", SOURCES, ""),
        ("POST", SOURCES, source("gcp-main", 24).as_str()),
        ("PUT", manifest_path.as_str(), manifest.as_str()),
    ] {
        let reply = call(port, method, path, &[], body);
        assert_eq!(reply.status, 503, "{method} {path}: {}", reply.body);
        assert_eq!(
            reply.body,
            r#"{"status":"error","errorType":"unavailable","error":"SOURCE_UNAVAILABLE: this database was built without CostQL"}"#,
            "{method} {path}"
        );
    }
}

/// A registration as the routes store it.
fn row(source_id: &str, within_hours: u32) -> SourceRow {
    let content = source(source_id, within_hours);
    SourceRow {
        tenant_id: "t1".to_owned(),
        source_id: source_id.to_owned(),
        sha256: Registration::parse(content.as_bytes())
            .expect("a registration")
            .sha256,
        content,
        registered_at: 1_794_819_600_000,
        claim_id: catalogue::new_claim_id().expect("random bits"),
    }
}

/// T12: order 9 of the claim's orders, and what is never written.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_has_one_row_for_good() {
    skip_unless_live!();
    let port = 31_042;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_sources_it_one_row"))
        .await
        .with_cost_tables()
        .await;
    let server = spawn(port, &database);
    let by_route = server.register("t1", &source("by-the-route", 24));
    assert_eq!(by_route.status, 201, "{}", by_route.body);
    let client = client(&database).await;
    let tables = CatalogueTables {
        database: database.name().to_owned(),
        language: "cost",
        cluster: None,
        insert_quorum: 0,
        log_comment: None,
    };
    let first = row("gcp-main", 24);
    let claimed = catalogue::claim(&client, &tables, first.clone()).await;
    assert_eq!(claimed.expect("a claim"), Standing::Ours(first.clone()));

    futures::stream::iter(0..1_100)
        .for_each_concurrent(8, |i| {
            let other = row(&format!("other-{i}"), 24);
            let (client, tables) = (&client, &tables);
            async move {
                let claimed = catalogue::claim(client, tables, other.clone()).await;
                assert_eq!(claimed.expect("a claim"), Standing::Ours(other));
            }
        })
        .await;

    // Two that read "no row" before the first was there, and insert now.
    for late in [row("gcp-main", 24), row("gcp-main", 48)] {
        let stands = catalogue::store(&client, &tables, late).await;
        assert_eq!(stands.expect("a claim"), Standing::Theirs(first.clone()));
    }
    assert_eq!(
        stored(&client, &database, "t1", "gcp-main").await,
        [first.content]
    );

    // Two rows under one key are never chosen between.
    for claim_id in [1, 2] {
        let SourceRow {
            sha256, content, ..
        } = row("gcp-twice", 24);
        run(
            &client,
            &format!(
                "INSERT INTO {database}.cost_sources \
                 SELECT 't1', 'gcp-twice', '{sha256}', '{content}', now64(3, 'UTC'), {claim_id}"
            ),
        )
        .await;
    }
    for _ in 0..2 {
        let reply = server.register("t1", &source("gcp-twice", 24));
        assert_eq!(reply.status, 503, "{}", reply.body);
        assert_eq!(
            reply.body,
            r#"{"status":"error","errorType":"unavailable","error":"SOURCE_UNAVAILABLE: two registrations stand under one key; send it again"}"#
        );
    }
}

/// T19. A source's second manifest may not say that its deliveries are for
/// something else.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_changes() {
    skip_unless_live!();
    let port = 31_296;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_sources_it_changes"))
        .await
        .with_cost_tables()
        .await;
    let server = spawn(port, &database);
    for tenant in ["t1", "t2"] {
        server.with_source(tenant);
    }
    let put = |tenant: &str, version: u64, body: &str| {
        let path = manifest_path("gcp-main", version);
        call(port, "PUT", &path, &[("x-scope-orgid", tenant)], body)
    };
    let without_keys = |version| manifest(version, AGENT_ELEMENTS);
    let refused = put("t1", 3, &without_keys(3));
    assert_eq!(
        (refused.status, refused.body.as_str()),
        (
            409,
            r#"{"status":"error","errorType":"conflict","error":"VERSION_CONFLICT: scope_keys: must stay as in manifest 1; register a new source"}"#
        )
    );
    let client = client(&database).await;
    let versions = async |tenant: &str| {
        let sql = format!(
            "SELECT toString(mapping_version) AS s FROM {database}.cost_manifests \
             WHERE tenant_id = '{tenant}' ORDER BY mapping_version"
        );
        texts(&client, &sql).await
    };
    assert_eq!(versions("t1").await, ["1"]);
    // A number may be left out, and the newest may be sent again.
    for status in [201, 200] {
        assert_eq!(server.register_manifest("t1", "gcp-main", 3).status, status);
    }
    let below = put("t1", 2, &without_keys(2));
    assert_eq!(
        (below.status, below.body.as_str()),
        (
            409,
            r#"{"status":"error","errorType":"conflict","error":"VERSION_CONFLICT: manifest 2 is below the newest, 3"}"#
        )
    );
    assert_eq!(versions("t1").await, ["1", "3"]);
    assert_eq!(versions("t2").await, ["1"]);
}

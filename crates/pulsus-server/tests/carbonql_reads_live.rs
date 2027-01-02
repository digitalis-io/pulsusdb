//! Issue #1148: what a sender says of a read that made no delivery, and which
//! accounts are missing and why, through the binary over one ClickHouse
//! server.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test carbonql_reads_live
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

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use carbonql::{Month, example, of_month, publish_sent, state_of, with_source};
use carbonql_cases::{azure_november, google_november, of_reads};
use carbonql_store::{Delivery, MORE, Row, Store, both, more_of, row};
use costql::{Logged, Reply, Sender, Server, Statements, envelope, import_of, texts, with};
use costql_query::{DECEMBER, NOVEMBER, Times, assert_statements, get, path};
use costql_single::{clickhouse_address, client, spawn};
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

const SOURCES: &str = "/api/v1/carbon/sources";

/// One source of a tenant, and where its requests go.
#[derive(Clone, Copy)]
struct Desk<'a> {
    sender: Sender,
    tenant: &'a str,
    source_id: &'a str,
}

/// A day of December at 06:00.
fn on(day: u32) -> String {
    format!("2026-12-{day:02}T06:00:00Z")
}

/// The sequence of what the cloud had on that day, by version 17.
fn sequence_of(day: u32) -> String {
    let day = 1_797_400_800_000 + (i64::from(day) - 16) * 86_400_000;
    format!("[17,0,0,{day},1]")
}

impl Desk<'_> {
    fn record(&self, body: &Value) -> Reply {
        let path = format!("{SOURCES}/{}/reads", self.source_id);
        let body = body.to_string();
        self.sender.ask(self.tenant, "POST", &path, body)
    }

    /// Records a read that went wrong.
    fn reports(&self, scope: [&str; 2], outcome: &str, read_at: &str) -> Reply {
        self.record(&json!({"scope": scope, "outcome": outcome, "read_at": read_at}))
    }

    fn held(&self, from: &str, to: &str) -> Reply {
        let path = format!("{SOURCES}/{}/held?from={from}&to={to}", self.source_id);
        self.sender.ask(self.tenant, "GET", &path, "")
    }

    fn create(&self, month: &Month, create: &Value) -> Reply {
        let reply = self.sender.create_of(self.tenant, self.source_id, create);
        if reply.status == 201 {
            let import = import_of(&reply, 201);
            month.send_parts(self.sender, self.tenant, &import);
        }
        reply
    }

    fn publish(&self, month: &Month, create: &Value) -> Reply {
        let import = import_of(&self.create(month, create), 201);
        publish_sent(self.sender, self.tenant, &import)
    }
}

/// An answer to a record.
fn recorded(state: &str, reason: Option<&str>, active: &str) -> String {
    let reason = reason.map_or("null".to_owned(), |reason| format!("\"{reason}\""));
    format!(r#"{{"state":"{state}","reason":{reason},"active_sequence":{active}}}"#)
}

fn assert_recorded(reply: &Reply, status: u16, active: &str) {
    let expected = (status, recorded("recorded", None, active));
    assert_eq!((reply.status, reply.body.clone()), expected);
}

fn assert_refused(reply: &Reply, reason: &str, active: &str) {
    let expected = (409, recorded("refused", Some(reason), active));
    assert_eq!((reply.status, reply.body.clone()), expected);
}

/// The values of an answer by basis, and its warnings.
fn told(port: u16, tenant: &str, query: &str, until: i64) -> (Vec<String>, Vec<String>) {
    let reply = get(port, tenant, &path(query, Times::At(until)));
    assert_eq!(reply.status, 200, "{query}: {}", reply.body);
    let body: Value = serde_json::from_str(&reply.body).expect("JSON");
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    let series = body["data"]["result"].as_array().cloned();
    let series = series.unwrap_or_default();
    let values = series.iter().map(|one| {
        let basis = text(&one["metric"]["basis"]);
        format!("{basis} {}", text(&one["value"][1]))
    });
    let warnings = body["warnings"].as_array().cloned().unwrap_or_default();
    (values.collect(), warnings.iter().map(text).collect())
}

impl Desk<'_> {
    /// October of an account, location-based, and what is said of it.
    fn october_of(&self, account: &str) -> (String, String) {
        let filters = format!(r#"billing_account="{account}", basis="location""#);
        let query = format!("sum(sum_over_time(carbonql:emissions{{{filters}}}[31d]))");
        let (values, warnings) = told(self.sender.port, self.tenant, &query, NOVEMBER);
        (values.concat(), warnings.concat())
    }
}

fn kilograms(amount: &str) -> (String, String) {
    (format!("location {amount}"), String::new())
}

// --- T7 ---

/// Question 1, for `t1`.
const EMISSIONS: &str = concat!(
    r#"{"status":"success","data":{"resultType":"vector","result":["#,
    r#"{"metric":{"basis":"location","kind":"reported_gross","months":"2026-11"},"value":[1796083200,"240"]},"#,
    r#"{"metric":{"basis":"market","kind":"reported_gross","months":"2026-11"},"value":[1796083200,"112"]}]},"#,
    r#""warnings":["location: without 3 accounts: 2 never published on this basis (azure Z-1, azure Z-2), "#,
    r#"1 published, not captured for 2026-11 (aws P-1)","#,
    r#""market: without 2 accounts: 1 access denied for 2026-11 (azure Z-2), 1 published, not captured for 2026-11 (aws P-1)","#,
    r#""market: 20 of 112 kg rests on a portal label (azure)"],"#,
    r#""carbon":{"unit":"kgCO2e","months":{"location":["2026-11"],"market":["2026-11"]},"#,
    r#""methods":[{"provider":"azure","versions":[]},{"provider":"gcp","versions":["17"]}],"#,
    r#""notes":[{"code":"left_out","basis":["location"],"left_out":["#,
    r#"{"state":"never_published","months":[],"accounts":[["azure","Z-1"],["azure","Z-2"]]},"#,
    r#"{"state":"read_failed","months":["2026-11"],"accounts":[["aws","P-1"]]}]},"#,
    r#"{"code":"left_out","basis":["market"],"left_out":["#,
    r#"{"state":"denied","months":["2026-11"],"accounts":[["azure","Z-2"]]},"#,
    r#"{"state":"read_failed","months":["2026-11"],"accounts":[["aws","P-1"]]}]},"#,
    r#"{"code":"by_label","basis":["market"],"kg":"20","of":"112","providers":["azure"]}]}}"#,
);

/// Question 2, for `t1`.
const MISSING: &str = concat!(
    r#"{"status":"success","data":{"resultType":"vector","result":["#,
    r#"{"metric":{"billing_account":"P-1","months":"2026-11","provider":"aws","reason":"file 2 of 3 could not be read","state":"read_failed"},"value":[1796083200,"1"]},"#,
    r#"{"metric":{"billing_account":"Z-2","months":"2026-11","provider":"azure","reason":"access denied","state":"denied"},"value":[1796083200,"1"]}]},"#,
    r#""carbon":{"months":["2026-11"],"notes":[]}}"#,
);

/// Question 3, for `t1`.
const EARLIER: &str = concat!(
    r#"{"status":"success","data":{"resultType":"vector","result":["#,
    r#"{"metric":{"basis":"market","kind":"reported_gross","months":"2026-11"},"value":[1796083200,"20"]}]},"#,
    r#""warnings":["market: 1 account shows an earlier read: azure Z-1 for 2026-11, access denied since 2026-12-20","#,
    r#""market: 20 of 20 kg rests on a portal label (azure)"],"#,
    r#""carbon":{"unit":"kgCO2e","months":{"market":["2026-11"]},"#,
    r#""methods":[{"provider":"azure","versions":[]}],"#,
    r#""notes":[{"code":"last_read","basis":["market"],"last_read":["#,
    r#"{"account":["azure","Z-1"],"month":"2026-11","outcome":"denied","read_at":"2026-12-27T06:00:00.000Z","since":"2026-12-20T06:00:00.000Z"}]},"#,
    r#"{"code":"by_label","basis":["market"],"kg":"20","of":"20","providers":["azure"]}]}}"#,
);

/// Registers the source `id` of a cloud whose rows are told apart by
/// `resource_id`.
fn register(sender: Sender, tenant: &str, id: &str, provider: &str, bases: &[&str]) {
    register_version(sender, tenant, [id, provider], bases, 1);
}

fn register_version(
    sender: Sender,
    tenant: &str,
    [id, provider]: [&str; 2],
    bases: &[&str],
    version: u64,
) {
    let first: Value = serde_json::from_str(example::MANIFEST_1).expect("a manifest");
    let scopes_in = if provider == "azure" {
        "rows"
    } else {
        "one_row"
    };
    let own = json!({
        "mapping_version": version, "provider": provider, "row_key": ["resource_id"],
        "publishes": {"bases": bases, "scopes_in": scopes_in}, "published_by_day": 21,
    });
    if version == 1 {
        let source = json!({"source_id": id}).to_string();
        assert_eq!(sender.register(tenant, &source).status, 201);
    }
    let manifest = with(&first, own).to_string();
    let reply = sender.put_manifest(tenant, id, version, &manifest);
    assert_eq!(reply.status, 201, "{}", reply.body);
}

/// The create of `delivery` as the cloud had it on that day.
fn create_of(delivery: &Delivery, month: &Month, day: u32) -> Value {
    let id = format!("{}-{}-{day}", delivery.account, delivery.month);
    let create = of_month(
        &month.delivery(&id, &on(day)),
        delivery.account,
        &delivery.month,
    );
    let mut create = with(&create, json!({"method_version": delivery.version()}));
    if delivery.version().is_none() {
        let fields = create.as_object_mut().expect("an object");
        fields.remove("method_version");
    }
    create
}

fn deliver(desk: Desk<'_>, delivery: &Delivery, factor: i128) {
    let month = delivery.sent(factor);
    desk.publish(&month, &create_of(delivery, &month, 16));
}

/// T7.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_missing() {
    skip_unless_live!();
    let port: u16 = 31_536;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_reads_it")).await;
    let database = database.with_carbon_tables().await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let sender = server.emissions();
    let desk = |tenant, source_id| Desk {
        sender,
        tenant,
        source_id,
    };
    let of_both: &[&str] = &["location", "market"];
    register(sender, "t1", "g", "gcp", of_both);
    register(sender, "t1", "a", "aws", of_both);
    register(sender, "t1", "z", "azure", &["market"]);
    register(sender, "t2", "g", "gcp", of_both);
    let [google, amazon, azure] = ["g", "a", "z"].map(|source_id| desk("t1", source_id));
    deliver(google, &google_november(), 1);
    deliver(azure, &azure_november(), 1);

    let mut sent = Statements::default();
    let failed = json!({
        "scope": ["P-1", "2026-11"], "outcome": "read_failed", "read_at": on(18),
        "reason": "file 2 of 3 could not be read",
    });
    let reply = sent.of(amazon.record(&failed), 201, 6, "a record");
    assert_recorded(&reply, 201, "null");
    let reply = sent.of(amazon.record(&failed), 200, 3, "its repeat");
    assert_recorded(&reply, 200, "null");
    assert_recorded(
        &azure.reports(["Z-2", "2026-11"], "denied", &on(20)),
        201,
        "null",
    );
    // The other tenant has no figure, and a source of one of these names.
    let of_t2 = desk("t2", "g").reports(["GB-1", "2026-11"], "denied", &on(20));
    assert_recorded(&of_t2, 201, "null");
    let missing = desk("t2", "a").record(&failed);
    let expected = (404, envelope("not_found", "no source a"));
    assert_eq!((missing.status, missing.body), expected);
    let rows = "SELECT toString(count()) AS s FROM carbon_publications \
                WHERE outcome = 'read_failed'";
    assert_eq!(texts(&client, rows).await, ["1"]);

    let emissions = path(
        "sum(sum_over_time(carbonql:emissions[30d]))",
        Times::At(DECEMBER),
    );
    let of_missing = |filters: &str| {
        let query = format!("sum_over_time(carbonql:coverage{{{filters}}}[30d])");
        path(&query, Times::At(DECEMBER))
    };
    let mut requests = Vec::new();
    for (path, expected, statements) in [
        (emissions.clone(), EMISSIONS, 2),
        (of_missing(r#"state!="whole""#), MISSING, 1),
    ] {
        let reply = get(port, "t1", &path);
        assert_eq!((reply.status, &reply.body[..]), (200, expected));
        requests.push((reply.query_id, statements));
    }
    let labels = |tenant: &str, path: &str| {
        let reply = get(port, tenant, path);
        let body: Value = serde_json::from_str(&reply.body).expect("JSON");
        let series = body["data"]["result"].as_array().cloned();
        let series = series.unwrap_or_else(|| panic!("{}", reply.body));
        let label = |one: &Value, name: &str| {
            let value = one["metric"][name].as_str();
            value.unwrap_or_default().to_owned()
        };
        let names = ["billing_account", "sub_account", "state", "reason"];
        let of_series = |one: &Value| names.map(|name| label(one, name)).join("|");
        series.iter().map(of_series).collect::<Vec<_>>()
    };
    assert_eq!(
        labels("t2", &of_missing("")),
        ["GB-1||denied|access denied"]
    );

    // Question 3.
    for day in [20, 27] {
        let reply = azure.reports(["Z-1", "2026-11"], "denied", &on(day));
        assert_recorded(&reply, 201, "[0,0,0,1797400800000,1]");
    }
    let of_azure =
        r#"sum(sum_over_time(carbonql:emissions{billing_account="Z-1", basis="market"}[30d]))"#;
    let reply = get(port, "t1", &path(of_azure, Times::At(DECEMBER)));
    assert_eq!((reply.status, &reply.body[..]), (200, EARLIER));
    assert_eq!(
        labels("t1", &of_missing(r#"billing_account="Z-1""#)),
        ["Z-1||whole|access denied since 2026-12-20"]
    );

    // Question 5, a month earlier: 222 had a row in October.
    let payer = |month: &str, rows| Delivery {
        source_id: "a",
        provider: "aws",
        account: "P-5",
        month: month.to_owned(),
        bases: &["location", "market"],
        method_version: "1",
        rows,
    };
    let of_111 = row("111", &[both("60")]);
    let october = vec![of_111.clone(), row("222", &[both("40")])];
    deliver(amazon, &payer("2026-10", october), 1);
    deliver(amazon, &payer("2026-11", vec![of_111]), 1);
    let asked = |sub_account: &str| {
        let filters = format!(r#"billing_account="P-5", sub_account="{sub_account}""#);
        labels("t1", &of_missing(&filters))
    };
    let absent = "no_row|no row for this account; 2026-11 was read whole";
    assert_eq!(asked("111"), ["P-5|111|whole|"]);
    assert_eq!(asked("222"), [format!("P-5|222|{absent}")]);
    assert_eq!(asked("333"), [format!("P-5|333|{absent}")]);

    // A project that has a number alone.
    let gone = Row {
        sub_account_number: "802583874831",
        ..row("", &[both("3")])
    };
    let of_gone = Delivery {
        account: "GB-7",
        rows: vec![gone],
        ..google_november()
    };
    deliver(google, &of_gone, 1);
    let by_project = r#"sum by (billing_account, sub_account, state) (sum_over_time(carbonql:coverage{billing_account="GB-7"}[30d]))"#;
    assert_eq!(
        labels("t1", &path(by_project, Times::At(DECEMBER))),
        ["GB-7|(id gone, number 802583874831)|whole|"]
    );

    the_list_of_sources(google);
    sent.assert_sent(&client, database.name()).await;
    assert_statements(&client, &requests).await;
}

/// Neither a record nor an import that was begun hides when a source has
/// last delivered.
fn the_list_of_sources(desk: Desk<'_>) {
    let last = || {
        let reply = desk.sender.sources(desk.tenant);
        let body: Value = serde_json::from_str(&reply.body).expect("JSON");
        let sources = body["sources"].as_array().cloned().expect("a list");
        let of_desk = sources
            .iter()
            .find(|source| source["source_id"] == desk.source_id);
        of_desk.expect("the source")["health"]["last_publication_at"].clone()
    };
    let before = last();
    assert!(before.is_string(), "{before}");
    let reply = desk.reports(["GB-1", "2026-11"], "denied", &on(27));
    assert_recorded(&reply, 201, &sequence_of(16));
    assert_eq!(last(), before, "after a record");
    let begun = google_november();
    let begun = Delivery {
        account: "GB-8",
        ..begun
    };
    let create = create_of(&begun, &begun.sent(1), 16);
    let reply = desk.sender.create_of(desk.tenant, desk.source_id, &create);
    import_of(&reply, 201);
    assert_eq!(last(), before, "after an import that was begun");
}

// --- T8 ---

/// October of an account with so many kilograms, as the cloud had it on
/// that day.
fn october(account: &str, kilograms: &str, day: u32) -> (Month, Value) {
    let rows: &[(&str, &str)] = &[(kilograms, "0")];
    let rows = if kilograms.is_empty() { &[] } else { rows };
    let month = Month::of_account(account, "2026-10", "17", rows);
    let create = month.delivery(&format!("{account}-{day}"), &on(day));
    (month, of_month(&create, account, "2026-10"))
}

/// That a read on `read_day` found what `create` delivered, as the cloud had
/// it on `cloud_day`.
fn unchanged(create: &Value, cloud_day: u32, read_day: u32) -> Value {
    let mut record = json!({
        "scope": create["scope"], "outcome": "unchanged", "read_at": on(read_day),
        "cloud_time": on(cloud_day), "mapping_version": create["mapping_version"],
        "content_hash": create["content_hash"],
    });
    if let Some(version) = create.get("method_version") {
        record["method_version"] = version.clone();
    }
    record
}

/// An entry of `held`.
fn entry(scope: [&str; 2], sequence: &str, hash: &Value, last: [&str; 2]) -> String {
    let [outcome, read_at] = last;
    let [account, month] = scope;
    format!(
        r#"{{"scope":["{account}","{month}"],"sequence":{sequence},"content_hash":{hash},"last_read":{{"outcome":"{outcome}","read_at":"{read_at}","reason":null}}}}"#
    )
}

fn assert_held(desk: Desk<'_>, entries: &[String]) {
    let reply = desk.held("2026-10", "2026-11");
    let expected = format!(r#"{{"held":[{}]}}"#, entries.join(","));
    assert_eq!((reply.status, reply.body), (200, expected));
}

/// T8.
#[tokio::test(flavor = "multi_thread")]
async fn a_delayed_read() {
    skip_unless_live!();
    let port_x: u16 = 31_537;
    let port_y: u16 = 31_538;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_delayed_it")).await;
    let database = database.with_carbon_tables().await;
    let servers = [spawn(port_x, &database), spawn(port_y, &database)];
    let sender = servers[0].emissions();
    with_source(sender, "t1", "gcp-main");
    let desk = Desk {
        sender,
        tenant: "t1",
        source_id: "gcp-main",
    };
    // The same account of another tenant, much later.
    with_source(sender, "t2", "gcp-main");
    let (month, create) = october("GB-1", "7", 28);
    let of_t2 = Desk {
        tenant: "t2",
        ..desk
    };
    of_t2.publish(&month, &create);

    a_confirmed_month(desk);
    a_month_that_is_held_no_longer(desk);
    a_delivery_that_waited(desk);
    the_last_word_of_a_read(desk);
    at_the_same_time(desk, &servers);
    an_empty_month_with_a_new_basis(sender);
    two_sources(sender);
    what_azure_holds(sender);
    which_months_are_held(sender);
    assert_eq!(of_t2.october_of("GB-1"), kilograms("7"));
}

/// Question 6: the delivery of the 15th is late.
fn a_confirmed_month(desk: Desk<'_>) {
    let scope = ["GB-1", "2026-10"];
    let (forty, of_14) = october("GB-1", "40", 14);
    let hash = &of_14["content_hash"];
    desk.publish(&forty, &of_14);
    let delivered = ["delivered", "2026-12-14T06:05:00.000Z"];
    assert_held(desk, &[entry(scope, &sequence_of(14), hash, delivered)]);

    let reply = desk.record(&unchanged(&of_14, 16, 16));
    assert_recorded(&reply, 201, &sequence_of(16));
    let confirmed = ["unchanged", "2026-12-16T06:00:00.000Z"];
    let held = [entry(scope, &sequence_of(16), hash, confirmed)];
    assert_held(desk, &held);
    let (_, of_15) = october("GB-1", "50", 15);
    let late = desk.sender.create_of("t1", "gcp-main", &of_15);
    assert_eq!(late.status, 409, "{}", late.body);
    assert!(
        late.body.contains(r#""reason":"stale_sequence""#),
        "{}",
        late.body
    );
    assert_held(desk, &held);
    assert_eq!(desk.october_of("GB-1"), kilograms("40"));

    // A second confirmation is no news, and still moves the order.
    let reply = desk.record(&unchanged(&of_14, 18, 18));
    assert_recorded(&reply, 201, &sequence_of(18));
    let reply = desk.record(&unchanged(&of_14, 16, 16));
    assert_recorded(&reply, 200, &sequence_of(18));
    let (_, of_17) = october("GB-1", "50", 17);
    let late = desk.sender.create_of("t1", "gcp-main", &of_17);
    assert_eq!(late.status, 409, "{}", late.body);
    assert!(
        late.body.contains(r#""reason":"stale_sequence""#),
        "{}",
        late.body
    );
    let last = ["unchanged", "2026-12-18T06:00:00.000Z"];
    assert_held(desk, &[entry(scope, &sequence_of(18), hash, last)]);
    assert_eq!(desk.october_of("GB-1"), kilograms("40"));
}

/// The 50 of the 15th came before the 40 of the 14th were confirmed.
fn a_month_that_is_held_no_longer(desk: Desk<'_>) {
    let (forty, of_14) = october("GB-2", "40", 14);
    desk.publish(&forty, &of_14);
    let (fifty, of_15) = october("GB-2", "50", 15);
    desk.publish(&fifty, &of_15);
    let reply = desk.record(&unchanged(&of_14, 16, 16));
    assert_refused(&reply, "not_held", &sequence_of(15));
    assert_eq!(desk.october_of("GB-2"), kilograms("50"));
    let (forty, of_16) = october("GB-2", "40", 16);
    desk.publish(&forty, &of_16);
    assert_eq!(desk.october_of("GB-2"), kilograms("40"));
}

/// Created before the confirmation, and committed after it.
fn a_delivery_that_waited(desk: Desk<'_>) {
    let (forty, of_14) = october("GB-3", "40", 14);
    desk.publish(&forty, &of_14);
    let (fifty, of_15) = october("GB-3", "50", 15);
    let import = import_of(&desk.create(&fifty, &of_15), 201);
    let reply = desk.record(&unchanged(&of_14, 16, 16));
    assert_recorded(&reply, 201, &sequence_of(16));
    assert_eq!(desk.sender.commit("t1", &import).status, 202);
    let ended = desk.sender.ended("t1", &import);
    let active = sequence_of(16);
    let expected = fifty.shown(&import, "quarantined", Some("stale_sequence"), &active);
    assert_eq!(ended.body, expected);
    let held = desk.october_of("GB-3");
    assert_eq!(held, kilograms("40"));
}

/// 40 kg are held: by a finished delivery without rows, and by reads that
/// show nothing.
fn the_last_word_of_a_read(desk: Desk<'_>) {
    for (account, outcome, words) in [
        ("GB-4", "empty_answer", "reads return nothing"),
        ("GB-5", "not_whole", "no whole export"),
    ] {
        let (forty, create) = october(account, "40", 16);
        desk.publish(&forty, &create);
        let reply = desk.reports([account, "2026-10"], outcome, &on(20));
        assert_recorded(&reply, 201, &sequence_of(16));
        let (held, warning) = desk.october_of(account);
        assert_eq!(held, "location 40");
        let expected = format!(
            "location: 1 account shows an earlier read: gcp {account} for 2026-10, {words} since \
             2026-12-20"
        );
        assert_eq!(warning, expected);
    }
    let (empty, create) = october("GB-4", "", 20);
    desk.publish(&empty, &create);
    assert_eq!(desk.october_of("GB-4"), kilograms("0"));
}

/// An `unchanged` and a delivery on two servers: one comes before the other.
fn at_the_same_time(desk: Desk<'_>, servers: &[Server; 2]) {
    let [on_x, on_y] = [0, 1].map(|place: usize| Desk {
        sender: servers[place].emissions(),
        ..desk
    });
    let mut seen = Vec::new();
    for round in 1..=10 {
        let account = format!("R-{round}");
        let (forty, of_14) = october(&account, "40", 14);
        desk.publish(&forty, &of_14);
        let (fifty, of_15) = october(&account, "50", 15);
        let import = import_of(&desk.create(&fifty, &of_15), 201);
        let record = unchanged(&of_14, 16, 16);
        let reply = std::thread::scope(|scope| {
            let of_x = scope.spawn(|| on_x.record(&record));
            scope.spawn(|| assert_eq!(on_y.sender.commit("t1", &import).status, 202));
            of_x.join().expect("an answer")
        });
        let ended = state_of(&on_y.sender.ended("t1", &import));
        let held = desk.october_of(&account);
        let expected = match reply.status {
            201 => ("quarantined", kilograms("40")),
            _ => {
                assert_refused(&reply, "not_held", &sequence_of(15));
                ("published", kilograms("50"))
            }
        };
        assert_eq!((&ended[..], held), expected, "{round}");
        seen.push(ended);
    }
    eprintln!("the deliveries of the ten rounds: {seen:?}");
}

/// The hash of no rows says nothing of the bases.
fn an_empty_month_with_a_new_basis(sender: Sender) {
    let tenant = "t3";
    register(sender, tenant, "g", "gcp", &["location"]);
    let desk = Desk {
        sender,
        tenant,
        source_id: "g",
    };
    let (empty, create) = october("GB-1", "", 14);
    desk.publish(&empty, &create);
    register_version(sender, tenant, ["g", "gcp"], &["location", "market"], 2);
    let (empty, create) = october("GB-1", "", 16);
    let create = with(&create, json!({"mapping_version": 2}));
    let reply = desk.record(&unchanged(&create, 16, 16));
    assert_refused(&reply, "not_held", &sequence_of(14));
    desk.publish(&empty, &create);
    let query = "sum(sum_over_time(carbonql:emissions[31d]))";
    let zeros = ["location 0", "market 0"].map(str::to_owned);
    let found = told(sender.port, tenant, query, NOVEMBER);
    assert_eq!(found, (zeros.to_vec(), Vec::new()));
}

/// `q-one` was refused on the 18th; `q-two` had read the month on the 16th.
fn two_sources(sender: Sender) {
    let tenant = "t4";
    let [one, two] = ["q-one", "q-two"].map(|source_id| {
        with_source(sender, tenant, source_id);
        Desk {
            sender,
            tenant,
            source_id,
        }
    });
    let scope = ["GB-1", "2026-10"];
    assert_recorded(&one.reports(scope, "denied", &on(18)), 201, "null");
    let (forty, create) = october("GB-1", "40", 16);
    two.publish(&forty, &create);
    let warning = "location: 1 account shows an earlier read: gcp GB-1 for 2026-10, access \
                   denied since 2026-12-18";
    let expected = ("location 40".to_owned(), warning.to_owned());
    assert_eq!(two.october_of("GB-1"), expected);
    let denied = ["denied", "2026-12-18T06:00:00.000Z"];
    let hash = &create["content_hash"];
    assert_held(two, &[entry(scope, &sequence_of(16), hash, denied)]);
    assert_held(one, &[entry(scope, "null", &Value::Null, denied)]);

    assert_refused(
        &one.record(&unchanged(&create, 16, 19)),
        "other_source",
        "null",
    );
    let reply = two.record(&unchanged(&create, 16, 19));
    assert_recorded(&reply, 201, &sequence_of(16));
    assert_eq!(two.october_of("GB-1"), kilograms("40"));
    let confirmed = ["unchanged", "2026-12-19T06:00:00.000Z"];
    assert_held(one, &[entry(scope, "null", &Value::Null, confirmed)]);
}

/// Azure names no time and no version: a delivery with a later failure, and
/// a failure alone.
fn what_azure_holds(sender: Sender) {
    let tenant = "t5";
    register(sender, tenant, "z", "azure", &["market"]);
    let desk = Desk {
        sender,
        tenant,
        source_id: "z",
    };
    let azure = azure_november();
    let month = azure.sent(1);
    let create = create_of(&azure, &month, 10);
    desk.publish(&month, &create);
    for (account, day) in [("Z-1", 20), ("Z-1", 27), ("Z-2", 20)] {
        let reply = desk.reports([account, "2026-11"], "denied", &on(day));
        assert_eq!(reply.status, 201, "{}", reply.body);
    }
    let of_10 = "[0,0,0,1796882400000,1]";
    let denied = |day| ["denied", day];
    assert_held(
        desk,
        &[
            entry(
                ["Z-1", "2026-11"],
                of_10,
                &create["content_hash"],
                denied("2026-12-27T06:00:00.000Z"),
            ),
            entry(
                ["Z-2", "2026-11"],
                "null",
                &Value::Null,
                denied("2026-12-20T06:00:00.000Z"),
            ),
        ],
    );
}

/// The range of `held`.
fn which_months_are_held(sender: Sender) {
    let tenant = "t6";
    with_source(sender, tenant, "gcp-main");
    let desk = Desk {
        sender,
        tenant,
        source_id: "gcp-main",
    };
    let nothing = desk.held("2024-01", "2026-12");
    assert_eq!((nothing.status, &nothing.body[..]), (200, r#"{"held":[]}"#));
    let too_many = desk.held("2023-12", "2026-12");
    let error = envelope("bad_data", "to: at most 36 months from from");
    assert_eq!((too_many.status, too_many.body), (400, error));
    let unknown = Desk {
        source_id: "gcp-two",
        ..desk
    };
    let unknown = unknown.held("2026-10", "2026-11");
    let error = envelope("not_found", "no source gcp-two");
    assert_eq!((unknown.status, unknown.body), (404, error));

    // The first and the last month of a range belong to it.
    for month in ["2026-09", "2026-10", "2026-11", "2026-12"] {
        let reply = desk.reports(["GB-1", month], "denied", &on(20));
        assert_recorded(&reply, 201, "null");
    }
    let denied = ["denied", "2026-12-20T06:00:00.000Z"];
    let entries =
        ["2026-10", "2026-11"].map(|month| entry(["GB-1", month], "null", &Value::Null, denied));
    assert_held(desk, &entries);
}

// --- T9 ---

/// T9.
#[tokio::test(flavor = "multi_thread")]
async fn every_case() {
    skip_unless_live!();
    let port: u16 = 31_539;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_missing_it")).await;
    let database = database.with_carbon_tables().await;
    let client = client(&database).await;
    let mut store = Store::default();
    let cases = of_reads(&mut store);
    store.write(&[&client], database.name()).await;
    let _server = spawn(port, &database);
    for case in &cases {
        case.check(&get(port, case.tenant, &case.path()), 1);
        case.check(&get(port, &more_of(case.tenant), &case.path()), MORE);
    }
}

// --- T11 ---

/// Both routes end at the request's deadline.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_is_recorded_in_time() {
    skip_unless_live!();
    let port: u16 = 31_540;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_in_time_it")).await;
    let database = database.with_carbon_tables().await;
    let proxy = LossyProxy::before(clickhouse_address());
    let address = proxy.address.to_string();
    let env = [
        ("CLICKHOUSE_SERVERS", address.as_str()),
        ("CLICKHOUSE_DB", database.name()),
        ("PULSUS_QUERY_TIMEOUT", "3s"),
    ];
    let server = Server::spawn(port, &env);
    let sender = server.emissions();
    with_source(sender, "t1", "gcp-main");
    let desk = Desk {
        sender,
        tenant: "t1",
        source_id: "gcp-main",
    };
    let ask: [(&str, &dyn Fn() -> Reply); 2] = [
        ("read scope_publications", &|| {
            desk.reports(["GB-1", "2026-10"], "denied", &on(20))
        }),
        ("read carbon_publications", &|| {
            desk.held("2026-10", "2026-11")
        }),
    ];
    for (statement, ask) in ask {
        proxy.lay_on_every(statement, Fault::Delay);
        let began = Instant::now();
        let reply = ask();
        let took = began.elapsed();
        assert_eq!(reply.status, 503, "{statement}: {}", reply.body);
        let (least, most) = (Duration::from_millis(2_500), Duration::from_secs(8));
        assert!(took > least && took < most, "{statement}: {took:?}");
        proxy.let_go(statement);
        proxy.lift(statement);
    }
}

/// Neither route answers on a database without the tables.
#[tokio::test(flavor = "multi_thread")]
async fn a_database_without_the_tables() {
    skip_unless_live!();
    let port: u16 = 31_541;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_no_reads_it")).await;
    let server = spawn(port, &database);
    let desk = Desk {
        sender: server.emissions(),
        tenant: "t1",
        source_id: "gcp-main",
    };
    for reply in [
        desk.reports(["GB-1", "2026-10"], "denied", &on(20)),
        desk.held("2026-10", "2026-11"),
    ] {
        assert_eq!(reply.status, 503, "{}", reply.body);
        assert!(reply.body.contains("CarbonQL"), "{}", reply.body);
    }
}

// --- T12 ---

/// T12: the log of a record names neither the account nor the reason.
#[tokio::test(flavor = "multi_thread")]
async fn the_log_of_a_record() {
    skip_unless_live!();
    const SENTENCE: &str = "a read of emissions is recorded";
    let port: u16 = 31_542;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_read_log_it")).await;
    let database = database.with_carbon_tables().await;
    let address = clickhouse_address();
    let env = [
        ("CLICKHOUSE_SERVERS", address.as_str()),
        ("CLICKHOUSE_DB", database.name()),
        ("RUST_LOG", "trace"),
    ];
    let logged = Logged::spawn(port, &env);
    let sender = logged.server.emissions();
    let desk = |source_id| Desk {
        sender,
        tenant: "t1",
        source_id,
    };
    with_source(sender, "t1", "gcp-main");
    with_source(sender, "t1", "gcp-two");
    let record = json!({
        "scope": ["acct-secret", "2026-10"], "outcome": "read_failed", "read_at": on(20),
        "reason": "reason-secret",
    });
    assert_recorded(&desk("gcp-main").record(&record), 201, "null");
    assert_recorded(&desk("gcp-main").record(&record), 200, "null");
    // Once a source has the account, another is refused.
    let (month, create) = october("acct-secret", "1", 16);
    desk("gcp-main").publish(&month, &create);
    let refused = desk("gcp-two").record(&record);
    assert_refused(&refused, "other_source", "null");

    let lines = logged.lines();
    let said: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains(SENTENCE))
        .collect();
    assert_eq!(said.len(), 1, "{said:#?}");
    let (_, said) = said[0].split_once("INFO ").expect("its level");
    let expected = format!(
        "pulsusdb::carbonql_api::reads: {SENTENCE} tenant=t1 source_id=\"gcp-main\" \
         month=\"2026-10\" outcome=\"read_failed\" epoch=1"
    );
    assert_eq!(said, expected);
    for secret in ["reason-secret", "acct-secret"] {
        let telling: Vec<&String> = lines.iter().filter(|line| line.contains(secret)).collect();
        assert!(telling.is_empty(), "{secret}: {telling:#?}");
    }
}

//! What a dashboard's pickers ask over the bills of
//! [`super::costql_tags::november`], and what they are to show (issue #1044).

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use pulsus_clickhouse::ChClient;

use super::costql::{run, texts};
use super::costql_query::{DECEMBER, NOVEMBER, OCTOBER, batch, encoded, get};
use super::costql_tags::{TENANTS, november};

/// The names that can be asked, as a list shows them.
pub const NAMES: &str =
    r#"["costql:billed","costql:contracted","costql:effective","costql:invoice","costql:list"]"#;
pub const OF_EFFECTIVE: &str = r#"{__name__="costql:effective"}"#;

/// What an answer says when it was cut.
pub const CUT: &str = "results truncated due to limit";

/// The path of a list between two times, `None` without them.
pub fn list(route: &str, matches: &[&str], times: Option<(i64, i64)>) -> String {
    let times = times.map(|(from, until)| format!("start={from}&end={until}"));
    let matches = matches.iter();
    let matches = matches.map(|selector| format!("match[]={}", encoded(selector)));
    let parameters: Vec<String> = matches.chain(times).collect();
    format!("/api/v1/{route}?{}", parameters.join("&"))
}

/// The same with November's times.
pub fn in_november(route: &str, matches: &[&str]) -> String {
    list(route, matches, Some((NOVEMBER, DECEMBER)))
}

pub fn success(data: &str) -> String {
    format!(r#"{{"status":"success","data":{data}}}"#)
}

pub fn cut(data: &str) -> String {
    format!(r#"{{"status":"success","data":{data},"warnings":["{CUT}"]}}"#)
}

/// What a name's list of labels shows beside these keys of tags.
pub fn labels_with(keys: &[&str]) -> String {
    let own = [
        "__name__",
        "billing_account",
        "billing_currency",
        "charge_category",
        "charge_class",
        "cloud_service",
        "commitment_discount_id",
        "commitment_discount_status",
        "commitment_discount_type",
        "cost_basis",
        "cost_kind",
        "cost_origin",
        "currency",
        "focus:BillingAccountName",
        "focus:ChargeDescription",
        "focus:CommitmentDiscountName",
        "focus:ResourceName",
        "host_provider",
        "invoice_issuer",
        "provider",
        "region",
        "resource_id",
        "resource_type",
        "service_category",
        "service_subcategory",
        "sku_id",
        "sku_price_id",
        "sub_account",
        "sub_account_name",
        "zone",
    ];
    let keys = keys.iter().map(|key| format!("tag:{key}"));
    let mut labels: Vec<String> = own.iter().map(|label| (*label).to_owned()).collect();
    labels.extend(keys);
    labels.sort();
    format!("{labels:?}").replace(", ", ",")
}

/// A group of charges: account, sub-account and resource, with other labels.
type Group = (
    &'static str,
    Option<&'static str>,
    Option<&'static str>,
    &'static [(&'static str, &'static str)],
);

/// All of November's.
pub const GROUPS: [Group; 6] = [
    ("A", None, None, &[]),
    ("A", Some("proj-b"), Some("bkt-1"), &[]),
    ("A", Some("proj-a"), Some("vm-1"), &[]),
    ("A", Some("proj-b"), Some("vm-2"), &[]),
    ("A", Some("proj-b"), Some("vm-3"), &[]),
    ("C", Some("111"), Some("i-1"), &[]),
];

/// The series of `groups` under a name, which stand in its order.
pub fn series(basis: &str, groups: &[Group]) -> Vec<String> {
    let of_group = |(account, sub_account, resource, others): &Group| {
        let (provider, currency) = match *account {
            "C" => ("AWS", "USD"),
            _ => ("Google Cloud", "GBP"),
        };
        let name = format!("costql:{basis}");
        let mut labels = BTreeMap::from([
            ("__name__", name.as_str()),
            ("billing_account", account),
            ("billing_currency", currency),
            ("cloud_service", "Compute Engine"),
            ("cost_basis", basis),
            ("cost_kind", "money"),
            ("cost_origin", "provider"),
            ("currency", currency),
            ("provider", provider),
        ]);
        labels.extend(sub_account.map(|value| ("sub_account", value)));
        labels.extend(resource.map(|value| ("resource_id", value)));
        labels.extend(others.iter().copied());
        let labels = labels.iter();
        let labels: Vec<String> = labels
            .map(|(label, value)| format!("{label:?}:{value:?}"))
            .collect();
        format!("{{{}}}", labels.join(","))
    };
    groups.iter().map(of_group).collect()
}

pub fn listed(entries: &[String]) -> String {
    format!("[{}]", entries.join(","))
}

/// Stores [`november`] and [`store_beside`].
pub async fn store(database: &str, clients: &[&ChClient]) {
    for tenant in &TENANTS[..2] {
        november()
            .store(database, clients, tenant.name, tenant.factor)
            .await;
    }
    store_beside(database, clients[0]).await;
}

/// Beside [`november`]: for `t1` a line of `vm-1` whose tag has an empty key;
/// for `t2`, in a batch that both tenants have published, a line with a team
/// of its own and a tag whose text is `(untagged)`; and for both a batch that
/// is not published. `t1`'s batch has a line of October's bill too.
pub async fn store_beside(database: &str, client: &ChClient) {
    let published = batch(10);
    let hidden = batch(999);
    let line = |[tenant, batch]: [&str; 2], from: i64, sub_account: &str, tags: &str| {
        let day = from + 9 * 86_400 + 36_000;
        let (until, ordinal) = match from {
            OCTOBER => (NOVEMBER, 51),
            _ => (DECEMBER, 50),
        };
        format!(
            "('{tenant}','gcp-main','{batch}',{ordinal},'Google Cloud','A','Compute Engine',\
             'GBP',0,0,0,0,{day},{day}+3600,{from},{until},'vm-1','{sub_account}','{tags}')"
        )
    };
    let of_ops = r#"{"team":"ops","note":"(untagged)"}"#;
    let rows = [
        line(["t1", &published], NOVEMBER, "proj-a", r#"{"":"x"}"#),
        line(["t1", &published], OCTOBER, "october", "{}"),
        line(["t2", &published], NOVEMBER, "proj-a", of_ops),
        line(["t1", &hidden], NOVEMBER, "hidden", r#"{"hidden":"x"}"#),
        line(["t2", &hidden], NOVEMBER, "hidden", r#"{"hidden":"x"}"#),
    ];
    let sql = format!(
        "INSERT INTO {database}.focus_rows_CostAndUsage (tenant_id, source_id, batch_id, \
         row_ordinal, ServiceProviderName, BillingAccountId, ServiceName, BillingCurrency, \
         BilledCost, EffectiveCost, ListCost, ContractedCost, ChargePeriodStart, ChargePeriodEnd, \
         BillingPeriodStart, BillingPeriodEnd, ResourceId, SubAccountId, Tags) VALUES {}",
        rows.join(",")
    );
    run(client, &sql).await;
}

/// Waits until the server has read that `tenant` has a source.
pub async fn wait_for_source(port: u16, tenant: &str) {
    let path = "/api/v1/label/__name__/values?match[]=costql:effective";
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let reply = get(port, tenant, path);
        if reply.body == success(r#"["costql:effective"]"#) {
            return;
        }
        assert!(Instant::now() < deadline, "{tenant}: {}", reply.body);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// That each of these requests sent so many statements for lists of costs,
/// over the logs of all of `clients`.
pub async fn assert_lists(clients: &[&ChClient], requests: &[(String, usize)]) {
    let ids: Vec<String> = requests.iter().map(|(id, _)| format!("'{id}'")).collect();
    let sql = format!(
        "SELECT log_comment AS s FROM system.query_log WHERE type != 'QueryStart' \
         AND is_initial_query AND event_time > now() - 600 AND log_comment IN ({}) \
         AND startsWith(query, 'SELECT entry')",
        ids.join(", ")
    );
    let expected: BTreeMap<String, usize> = requests
        .iter()
        .filter(|(_, statements)| *statements > 0)
        .cloned()
        .collect();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut sent = BTreeMap::new();
        for client in clients {
            run(client, "SYSTEM FLUSH LOGS query_log").await;
            for request in texts(client, &sql).await {
                *sent.entry(request).or_insert(0) += 1;
            }
        }
        if sent == expected || Instant::now() > deadline {
            return assert_eq!(sent, expected);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

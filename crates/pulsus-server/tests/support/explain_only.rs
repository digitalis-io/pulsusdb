//! Issue #914: what the explain-only live cases share — the query-log reads
//! of a request's statements, the parse of an explain-only answer, and
//! check S, which holds the statements an answer lists to the ones its
//! plain run sent.
//!
//! Included by `#[path]` beside `live_db.rs`, which the including file
//! declares as `mod live_db`.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::time::Duration;

use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};
use serde_json::Value;

use super::live_db;

async fn client(db: &str) -> ChClient {
    ChClient::new(live_db::conn_config(db))
        .await
        .expect("connect")
}

async fn exec(c: &ChClient, sql: &str) {
    c.execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `sql`'s rows once the query log stops changing.
pub async fn settled(db: &str, sql: &str) -> Vec<String> {
    let c = client(db).await;
    let mut previous: Option<Vec<String>> = None;
    for _ in 0..30 {
        exec(&c, "SYSTEM FLUSH LOGS").await;
        let rows = c
            .query_strings(sql, &QuerySettings::new().set("log_comment", "t914-log"))
            .await
            .expect("query_log");
        if previous.as_ref() == Some(&rows) {
            return rows;
        }
        previous = Some(rows);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("the query log never settled: {sql}");
}

/// One statement a plain run sent: its text and its logged settings.
#[derive(Debug, Clone)]
pub struct Logged {
    pub query: String,
    pub settings: BTreeMap<String, String>,
}

/// The statements the request `id` sent, in start order.
pub async fn plain_statements(db: &str, id: &str) -> Vec<Logged> {
    let rows = settled(
        db,
        &format!(
            "SELECT toJSONString(CAST((query, Settings), \
             'Tuple(q String, s Map(String, String))')) AS s FROM system.query_log \
             WHERE type = 'QueryStart' AND is_initial_query AND log_comment = '{id}' \
             ORDER BY query_start_time_microseconds"
        ),
    )
    .await;
    rows.iter()
        .map(|row| {
            let v: Value = serde_json::from_str(row).expect("a JSON row");
            Logged {
                query: v["q"].as_str().expect("query").to_string(),
                settings: v["s"]
                    .as_object()
                    .expect("settings")
                    .iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                    .collect(),
            }
        })
        .collect()
}

/// Every query-log row of any type that carries `id`.
pub async fn rows_of(db: &str, id: &str) -> usize {
    settled(
        db,
        &format!("SELECT toString(count()) AS s FROM system.query_log WHERE log_comment = '{id}'"),
    )
    .await
    .first()
    .and_then(|v| v.parse().ok())
    .expect("a count")
}

/// One listed statement of an explain-only answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub sql: String,
    pub settings: Vec<(String, String)>,
}

/// The `explain` object of an explain-only answer, checking the answer is
/// `200` and its `data` holds exactly `resultType` (`"explain"`) and
/// `explain`.
pub fn explain_of(status: u16, body: &str) -> Value {
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {body}"));
    let data = v["data"].as_object().expect("data");
    let mut keys: Vec<&str> = data.keys().map(String::as_str).collect();
    keys.sort();
    assert_eq!(keys, ["explain", "resultType"], "{body}");
    assert_eq!(data["resultType"], "explain", "{body}");
    v["data"]["explain"].clone()
}

/// The statements an explain-only `explain` object lists.
pub fn listed(e: &Value) -> Vec<Listed> {
    e["statements"]
        .as_array()
        .expect("statements")
        .iter()
        .map(|s| Listed {
            sql: s["sql"].as_str().expect("sql").to_string(),
            settings: s["settings"]
                .as_array()
                .expect("settings")
                .iter()
                .map(|p| {
                    (
                        p[0].as_str().expect("key").to_string(),
                        p[1].as_str().expect("value").to_string(),
                    )
                })
                .collect(),
        })
        .collect()
}

/// The `undetermined` entries of an explain-only `explain` object.
pub fn undetermined(e: &Value) -> Vec<String> {
    e["undetermined"]
        .as_array()
        .expect("undetermined")
        .iter()
        .map(|v| v.as_str().expect("a string").to_string())
        .collect()
}

/// The settings a statement sends as `true`/`false`, which the query log
/// keeps as `1`/`0`.
pub const BOOLEAN_SETTINGS: [&str; 1] = ["query_plan_join_swap_table"];

/// Two values of setting `key` are equal: as text, as booleans when `key`
/// is one of [`BOOLEAN_SETTINGS`], or as decimals when either holds a `.`
/// (the query log keeps `30.000` as `30`).
pub fn same_value(key: &str, a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let boolean = |v: &str| match v {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    };
    if BOOLEAN_SETTINGS.contains(&key)
        && let (Some(x), Some(y)) = (boolean(a), boolean(b))
    {
        return x == y;
    }
    if a.contains('.') || b.contains('.') {
        return matches!((a.parse::<f64>(), b.parse::<f64>()), (Ok(x), Ok(y)) if x == y);
    }
    false
}

/// Check S: `listed` is the first `n` of `plain` as a multiset of texts,
/// and every setting the query log kept for a plain statement is among the
/// listed statement's pairs with the same value; `log_comment` is each
/// side's own id. A listed pair with no logged counterpart is not judged.
pub fn check_s(
    what: &str,
    listed: &[Listed],
    listed_id: &str,
    plain: &[Logged],
    plain_id: &str,
    n: usize,
) {
    assert_eq!(listed.len(), n, "{what}: listed {listed:?}");
    assert!(plain.len() >= n, "{what}: the plain run sent {plain:?}");
    let mut want: Vec<&Logged> = plain.iter().take(n).collect();
    want.sort_by(|a, b| a.query.cmp(&b.query));
    for (l, p) in listed.iter().zip(&want) {
        assert_eq!(l.sql, p.query, "{what}: the statement text");
        for (k, v) in &p.settings {
            let got: Vec<&str> = l
                .settings
                .iter()
                .filter(|(lk, _)| lk == k)
                .map(|(_, lv)| lv.as_str())
                .collect();
            if k == "log_comment" {
                assert_eq!(v, plain_id, "{what}: the plain run's id");
                assert_eq!(got, [listed_id], "{what}: the explain-only answer's id");
                continue;
            }
            assert!(
                got.iter().any(|g| same_value(k, g, v)),
                "{what}: setting {k}: listed {got:?}, sent {v}"
            );
        }
    }
}

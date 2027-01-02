//! Issue #1147: answers about emissions that depend on the day on which they
//! are asked, in process, over a live database: the clock of this thread is
//! set, and the request goes through this server's own routes.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --bin pulsusdb carbonql_clock_tests
//! ```

#[path = "../../tests/support/carbonql.rs"]
mod carbonql;
#[path = "../../tests/support/carbonql_cases.rs"]
mod carbonql_cases;
#[path = "../../tests/support/carbonql_clock_db.rs"]
mod carbonql_clock_db;
#[path = "../../tests/support/carbonql_store.rs"]
mod carbonql_store;
#[path = "../../tests/support/costql.rs"]
mod costql;
#[path = "../../tests/support/costql_query.rs"]
mod costql_query;
#[path = "../../tests/support/live_db.rs"]
mod live_db;

use std::sync::{Arc, OnceLock};

use axum::body::{Body, to_bytes};
use axum::http::{Request, header};
use pulsus_clickhouse::{ChClient, ChPool};
use tokio::sync::RwLock;
use tower::ServiceExt;

use carbonql_cases::{Case, SUM, at, of_a_day};
use carbonql_clock_db::CLOCK;
use carbonql_store::{MORE, Store, more_of};
use costql::Reply;
use live_db::ScopedDb;

use super::handlers::test_state;
use super::params::FIXED_NOW_MS;
use crate::app::AppState;
use crate::chconfig;

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
            return;
        }
    };
}

/// A server over `database`.
async fn state_over(database: &ScopedDb) -> AppState {
    let mut config = pulsus_config::Config::default();
    config.clickhouse.server = live_db::ch_host();
    config.clickhouse.http_port = live_db::ch_http_port();
    config.clickhouse.database = database.name().to_owned();
    let pool = ChPool::connect(chconfig::conn_config_from(&config)).await;
    let pool = Arc::new(pool.expect("connect to ClickHouse"));
    let label_cache = chconfig::build_label_cache(Arc::clone(&pool), &config);
    let label_cache = Arc::new(label_cache.expect("a label cache"));
    AppState {
        pool: Arc::new(RwLock::new(Some(pool))),
        label_cache: Arc::new(OnceLock::from(label_cache)),
        config: Arc::new(config),
        ..test_state()
    }
}

/// What `request` is answered at `now`.
async fn answered(state: &AppState, now: &str, request: Request<Body>) -> Reply {
    FIXED_NOW_MS.set(Some(at(now) * 1000));
    let routes = super::router().with_state(state.clone());
    let response = routes.oneshot(request).await.expect("an answer");
    FIXED_NOW_MS.set(None);
    let status = response.status().as_u16();
    let body = to_bytes(response.into_body(), usize::MAX).await;
    let body = body.expect("the answer's body").to_vec();
    Reply {
        status,
        query_id: String::new(),
        body: String::from_utf8(body).expect("text"),
    }
}

fn get(tenant: &str, path: &str) -> Request<Body> {
    let request = Request::get(path).header("x-scope-orgid", tenant);
    request.body(Body::empty()).expect("a request")
}

/// What stands after `?` in `path`, as a form.
fn post(tenant: &str, path: &str) -> Request<Body> {
    let (route, form) = path.split_once('?').expect("parameters");
    Request::post(route)
        .header("x-scope-orgid", tenant)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form.to_owned()))
        .expect("a request")
}

/// T9a, and the cases of T7 and T8 that depend on the day.
#[tokio::test]
async fn without_time() {
    skip_unless_live!();
    let database = ScopedDb::fresh(CLOCK.to_string()).await;
    let database = database.with_carbon_tables().await;
    let client = ChClient::new(live_db::conn_config(database.name())).await;
    let client = client.expect("connect to ClickHouse");
    let mut store = Store::default();
    let asked = of_a_day(&mut store);
    store.write(&[&client], database.name()).await;
    let state = state_over(&database).await;
    for of_a_day in &asked {
        let case = &of_a_day.case;
        for (tenant, factor) in [(case.tenant.to_owned(), 1), (more_of(case.tenant), MORE)] {
            let request = get(&tenant, &case.path());
            case.check(&answered(&state, of_a_day.now, request).await, factor);
        }
    }

    // Question 4: the last 30 days, without a time.
    let noon = "2026-12-28T12:00";
    let question = Case {
        tenant: "year",
        query: SUM,
        filters: "",
        range: ["2026-11-28T12:00", noon],
        series: vec![
            ("location", "420", "2026-11", &[]),
            ("market", "147", "2026-11", &[]),
        ],
        warnings: vec![
            "2026-12: not yet published; showing 2026-11, the last published",
            "location: without 1 account: never published on this basis (azure Z-1)",
            "market: {20} of {147} kg rests on a portal label (azure)",
        ],
    };
    let path = question.path();
    let (without_time, _) = path.split_once("&time=").expect("a time");
    for (tenant, factor) in [("year".to_owned(), 1), (more_of("year"), MORE)] {
        for request in [get(&tenant, without_time), post(&tenant, without_time)] {
            question.check(&answered(&state, noon, request).await, factor);
        }
    }
}

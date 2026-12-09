//! Issue #914 part 2: `X-Pulsus-Explain: only` on a route whose surface
//! withholds inside `with_engine`. The refusal gate runs the handler under
//! a task-local record; each engine run deposits what it withheld; the
//! answer is built from the record after the handler returns.

use std::future::Future;
use std::sync::{Arc, Mutex};

use axum::response::Response;

tokio::task_local! {
    static RECORD: Arc<Mutex<Vec<pulsus_read::WithheldRun>>>;
}

/// Inside an explain-only route's handler.
pub(crate) fn active() -> bool {
    RECORD.try_with(|_| ()).is_ok()
}

/// Adds one engine run's record; nothing outside a route's scope.
pub(crate) fn deposit(run: pulsus_read::WithheldRun) {
    let _ = RECORD.try_with(|r| r.lock().unwrap_or_else(|p| p.into_inner()).push(run));
}

/// Runs `handler` under a fresh record, then answers from what its engine
/// runs withheld: the explain-only answer when a run withheld a statement
/// or the handler succeeded, else the handler's own response.
pub(crate) async fn answer(
    name: &'static str,
    handler: impl Future<Output = Response>,
) -> Response {
    let record = Arc::new(Mutex::new(Vec::new()));
    let response = RECORD.scope(Arc::clone(&record), handler).await;
    let runs = std::mem::take(&mut *record.lock().unwrap_or_else(|p| p.into_inner()));
    if runs.iter().all(|r| r.statements.is_empty()) && !response.status().is_success() {
        return response;
    }
    crate::prom_api::encode::explain_only_response(&merge(name, runs), None)
}

/// The explain-only answer of `runs`, in deposit order.
fn merge(name: &'static str, runs: Vec<pulsus_read::WithheldRun>) -> pulsus_read::ExplainOnly {
    let lead = runs.iter().any(|r| r.lead);
    let mut explain = None;
    let mut statements = Vec::new();
    let mut notes: Vec<(String, String)> = Vec::new();
    for run in runs {
        if explain.is_none() {
            explain = run.explain;
        }
        statements.extend(run.statements);
        notes.extend(run.notes);
    }
    statements.sort_by(|a, b| a.sql.as_bytes().cmp(b.sql.as_bytes()));
    let mut explain = explain.unwrap_or_else(|| pulsus_read::PlanExplain::new(name));
    let staged: Vec<String> = explain.stages.iter().map(|st| st.sql.clone()).collect();
    for st in &statements {
        if staged.contains(&st.sql) {
            continue;
        }
        explain.stages.push(pulsus_read::ExplainStage {
            name,
            sql: st.sql.clone(),
            note: notes
                .iter()
                .find(|(sql, _)| *sql == st.sql)
                .map(|(_, note)| note.clone()),
        });
    }
    if lead && !statements.is_empty() {
        explain
            .undetermined
            .push(pulsus_read::metrics::exec::STOPPED_ENTRY.to_string());
    }
    pulsus_read::ExplainOnly {
        explain,
        statements,
        memory: pulsus_read::Memory::Off,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use pulsus_clickhouse::WithheldStatement;
    use pulsus_read::{ExplainStage, PlanExplain, WithheldRun};

    fn statement(sql: &str, params: &[(&str, &str)]) -> WithheldStatement {
        WithheldStatement {
            sql: sql.to_string(),
            params: params
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    async fn body(res: Response) -> (StatusCode, String) {
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).to_string())
    }

    /// **A1**: a deposited statement is answered as explain-only, whatever
    /// the handler returned.
    #[tokio::test]
    async fn a_deposited_statement_is_the_answer() {
        let res = answer("labels", async {
            deposit(WithheldRun {
                statements: vec![statement("S", &[("a", "1")])],
                explain: None,
                lead: false,
                notes: vec![],
            });
            (StatusCode::INTERNAL_SERVER_ERROR, "x").into_response()
        })
        .await;
        assert_eq!(
            body(res).await,
            (
                StatusCode::OK,
                r#"{"status":"success","data":{"resultType":"explain","explain":{"result_type":"labels","routing":null,"stages":[{"name":"labels","sql":"S","note":null}],"statements":[{"sql":"S","settings":[["a","1"]]}],"undetermined":[],"memory":"off"}}}"#
                    .to_string()
            )
        );
    }

    /// **A2**: no statement and a `2xx`: an empty explain-only answer.
    #[tokio::test]
    async fn a_successful_handler_with_no_statement_lists_none() {
        let res = answer("labels", async { (StatusCode::OK, "x").into_response() }).await;
        let (status, text) = body(res).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
        let e = &v["data"]["explain"];
        assert_eq!(e["statements"], serde_json::json!([]), "{text}");
        assert_eq!(e["stages"], serde_json::json!([]), "{text}");
        assert_eq!(e["result_type"], "labels", "{text}");
    }

    /// **A3** (control): no statement and an error: the handler's response.
    #[tokio::test]
    async fn a_failed_handler_with_no_statement_is_answered_as_is() {
        let res = answer("labels", async {
            (StatusCode::BAD_REQUEST, "bad").into_response()
        })
        .await;
        assert_eq!(
            body(res).await,
            (StatusCode::BAD_REQUEST, "bad".to_string())
        );
    }

    /// **A4**: two runs merge: statements sorted, the explain's stages
    /// first, one stage per statement no stage carries with its note, and
    /// the stopped entry for a lead.
    #[tokio::test]
    async fn two_runs_merge_in_order() {
        let res = answer("labels", async {
            deposit(WithheldRun {
                statements: vec![statement("B", &[])],
                explain: None,
                lead: false,
                notes: vec![("B".to_string(), "n".to_string())],
            });
            let mut e = PlanExplain::new("labels");
            e.stages.push(ExplainStage {
                name: "s",
                sql: "Q".to_string(),
                note: None,
            });
            deposit(WithheldRun {
                statements: vec![statement("A", &[])],
                explain: Some(e),
                lead: true,
                notes: vec![],
            });
            (StatusCode::INTERNAL_SERVER_ERROR, "x").into_response()
        })
        .await;
        let (status, text) = body(res).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let v: serde_json::Value =
            serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"));
        let e = &v["data"]["explain"];
        let sqls: Vec<&str> = e["statements"]
            .as_array()
            .expect("statements")
            .iter()
            .map(|s| s["sql"].as_str().expect("sql"))
            .collect();
        assert_eq!(sqls, ["A", "B"], "{text}");
        assert_eq!(
            e["stages"],
            serde_json::json!([
                {"name": "s", "sql": "Q", "note": null},
                {"name": "labels", "sql": "A", "note": null},
                {"name": "labels", "sql": "B", "note": "n"},
            ]),
            "{text}"
        );
        assert_eq!(
            e["undetermined"],
            serde_json::json!([pulsus_read::metrics::exec::STOPPED_ENTRY]),
            "{text}"
        );
    }

    /// **A5**: `active` is true only inside a route's record.
    #[tokio::test]
    async fn active_only_inside_a_record() {
        assert!(!active());
        let inside = RECORD
            .scope(Arc::new(Mutex::new(Vec::new())), async { active() })
            .await;
        assert!(inside);
    }
}

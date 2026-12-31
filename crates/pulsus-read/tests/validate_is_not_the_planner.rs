//! Issue #328 D5′: the behavioural half of the validator/planner
//! separation claim.
//!
//! The cargo cycle proves ISOLATION — `pulsus-traceql` cannot name
//! `PlanError`/`plan_search_request`, so the validator cannot call
//! or branch on the planner. What the cycle cannot prove is SEPARATION:
//! a planner-only rule could still be re-implemented by hand inside
//! `validate`. This suite (hermetic — `pulsus-read` can name both
//! sides) is the behavioural allowlist standing against that:
//!
//! * every `tempo: "accept"` vector in `validate-vectors.json` must
//!   validate `Ok(())` — the reference's validator accepts them, so a
//!   creeping planner rule that rejects any of them reddens here; and
//! * the vectors must witness EVERY `PlanError` variant with at least
//!   one accept row the planner rejects with exactly that variant — the
//!   proof that "accepted by the validator" and "accepted by the
//!   planner" are genuinely different sets, per variant.
//!
//! **Residual, stated (plan v3 D5′):** a copied planner rule NARROWER
//! than every witness (e.g. one rejecting only `{} | rate() | topk(3)`)
//! still passes this suite. What catches it is the whole-corpus half in
//! `pulsus-traceql/tests/validate_corpus.rs` (every registry probe and
//! accept-corpus case the recorded Tempo verdict accepts must validate
//! `Ok`) plus the `VALIDATE_RULES` citation table, which forces a new
//! variant and a reference citation. There is no compile-time mechanism
//! for this and none is claimed.

use std::path::PathBuf;

use serde::Deserialize;

use pulsus_read::{
    MetricsCtx, MetricsParams, SearchParams, StatementTables, TracePlanError, plan_search_request,
    plan_trace_metrics,
};
use pulsus_traceql::{parse, validate};

#[derive(Debug, Deserialize)]
struct Vectors {
    vectors: Vec<Vector>,
}

#[derive(Debug, Deserialize)]
struct Vector {
    id: String,
    query: String,
    tempo: String,
    /// A ledgered pulsus-vs-tempo divergence (the nil-spelling
    /// conflation rows): exempt from the allowlist — their evidence is
    /// the vectors↔ledger link in `validate_corpus.rs`, not this suite.
    #[serde(default)]
    divergence: Option<String>,
}

fn load_vectors() -> Vec<Vector> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../pulsus-traceql/tests/conformance/validate-vectors.json");
    let raw = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path:?}: {e}"));
    serde_json::from_str::<Vectors>(&raw)
        .expect("vectors JSON")
        .vectors
}

fn search_params() -> SearchParams {
    SearchParams {
        start_ns: 1_000_000_000,
        end_ns: 2_000_000_000,
        limit: 20,
        spss: 3,
    }
}

/// Every expression the reference's validator accepts must validate
/// `Ok` here — whatever any planner thinks of it.
#[test]
fn every_tempo_accepted_vector_validates_ok() {
    let mut checked = 0usize;
    for vector in load_vectors() {
        if vector.tempo != "accept" || vector.divergence.is_some() {
            continue;
        }
        let query =
            parse(&vector.query).unwrap_or_else(|e| panic!("{}: must parse: {e}", vector.id));
        assert_eq!(
            validate(&query),
            Ok(()),
            "{}: {:?} is reference-accepted; a validator rejection here is planner strictness \
             leaking into the route-independent pass",
            vector.id,
            vector.query
        );
        checked += 1;
    }
    assert!(checked >= 30, "only {checked} accept vectors checked");
}

/// The separation witnesses: for EVERY `PlanError` variant, at least one
/// reference-accepted (and validator-accepted) vector the planner
/// rejects with exactly that variant. The `match` on the witnessed
/// variants is exhaustive over the enum, so a new `PlanError` variant
/// fails this test until a witness exists.
#[test]
fn every_plan_error_variant_is_witnessed_by_an_accepted_vector() {
    let vectors = load_vectors();
    let accepted: Vec<&Vector> = vectors
        .iter()
        .filter(|v| v.tempo == "accept" && v.divergence.is_none())
        .collect();

    let mut unsupported_field = 0usize;
    let mut type_mismatch = 0usize;
    let mut point_cap = 0usize;
    let mut too_many = 0usize;

    let params = search_params();
    let tables = StatementTables {
        spans: "pulsus.spans",
        error_spans: "pulsus.error_spans",
        resources: "pulsus.resources",
        traces: "pulsus.traces",
        indexed: &[],
        tenant: empty_term(),
    };
    let mctx = MetricsCtx {
        scan_budget_rows: 1_000_000,
        max_series: 500,
        distributed: false,
        skip_unavailable_shards: false,
    };
    // A range that resolves far more buckets than the metrics point cap,
    // so any valid metrics expression trips `MetricsPointCap` statically.
    let huge = MetricsParams {
        start_ns: 0,
        end_ns: 4_000_000_000_000_000_000,
        step_ms: 1_000,
        exemplars: None,
        floor_ns: i64::MIN,
    };

    for vector in &accepted {
        let query = parse(&vector.query).expect("accept vectors parse");
        assert_eq!(
            validate(&query),
            Ok(()),
            "{}: accept vectors validate",
            vector.id
        );
        match plan_search_request(&query, &params, &tables, 64) {
            Err(TracePlanError::UnsupportedField(_)) => unsupported_field += 1,
            Err(TracePlanError::TypeMismatch(_)) => type_mismatch += 1,
            Err(TracePlanError::MetricsPointCap { .. }) => point_cap += 1,
            Err(TracePlanError::TooManyOperators { .. }) => too_many += 1,
            Ok(_) => {}
        }
        if let Err(TracePlanError::MetricsPointCap { .. }) =
            plan_trace_metrics(&query, &huge, &mctx)
        {
            point_cap += 1;
        }
    }

    // No vector holds 17 operators between spansets, so one is written here.
    let chain = parse(&["{ }"; 18].join(" > ")).expect("parses");
    assert_eq!(validate(&chain), Ok(()));
    if let Err(TracePlanError::TooManyOperators { .. }) =
        plan_search_request(&chain, &params, &tables, 64)
    {
        too_many += 1;
    }

    // The exhaustive destructure over the enum (`filter.rs:75-82`): a
    // new variant breaks this block until it is decided here.
    let witness_of = |error: &TracePlanError| match error {
        TracePlanError::UnsupportedField(_) => "unsupported-field",
        TracePlanError::TypeMismatch(_) => "type-mismatch",
        TracePlanError::MetricsPointCap { .. } => "metrics-point-cap",
        TracePlanError::TooManyOperators { .. } => "too-many-operators",
    };
    let _ = witness_of;

    assert!(
        unsupported_field >= 1,
        "no accept vector witnesses PlanError::UnsupportedField — expected e.g. \
         `{{}} | by(event:name)` (reference-accepted, refused by the search route)"
    );
    assert!(
        type_mismatch >= 1,
        "no accept vector witnesses PlanError::TypeMismatch — expected e.g. `{{}} | rate()` \
         (reference-accepted, the search route refuses metrics stages)"
    );
    assert_eq!(too_many, 1, "17 operators are refused once");
    assert!(
        point_cap >= 1,
        "no accept vector witnesses PlanError::MetricsPointCap — expected any valid metrics \
         expression against the huge range"
    );
}

/// The empty tenant (issue #738): every fixture here is pushed with no
/// `X-Scope-OrgID`.
#[allow(dead_code)]
fn empty_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("the empty tenant")
}

/// [`empty_tenant`]'s term, for a statement built outside an engine.
#[allow(dead_code)]
fn empty_term() -> &'static pulsus_read::traces::tenant_scope::TenantTerm {
    static TERM: std::sync::LazyLock<pulsus_read::traces::tenant_scope::TenantTerm> =
        std::sync::LazyLock::new(|| {
            pulsus_read::traces::tenant_scope::TenantTerm::of(&empty_tenant())
        });
    &TERM
}

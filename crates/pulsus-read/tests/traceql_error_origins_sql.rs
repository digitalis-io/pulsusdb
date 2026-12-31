//! Issue #871: the error-origins statement, byte-compared with the committed
//! files under `tests/golden/traceql_error_origins/`. Do not edit those by
//! hand: run the `#[ignore]` `regenerate_goldens` test and review the diff.

use pulsus_model::Tenant;
use pulsus_read::traces::tenant_scope::TenantTerm;
use pulsus_read::{ErrorGroup, ErrorOriginsRequest, GraphStep, GraphWindow, error_origins_sql};

/// Three hours over a UTC midnight, so the day bound names two days.
const WINDOW: GraphWindow = GraphWindow {
    start_ns: 1_699_999_980_000_000_000,
    end_ns: 1_700_010_840_000_000_000,
};

/// Each file's name and statement: one server, whole and by service, for a
/// named tenant; a cluster, by step and every group, for none.
fn cases() -> [(&'static str, String); 2] {
    let term = |name: Option<&str>| {
        let header = name.map(|name| http::HeaderValue::from_str(name).expect("a header"));
        TenantTerm::of(&Tenant::from_header(header.as_ref(), false).expect("a tenant"))
    };
    let whole = ErrorOriginsRequest {
        window: WINDOW,
        step: None,
        by: vec![ErrorGroup::Service],
    };
    let stepped = ErrorOriginsRequest {
        window: WINDOW,
        step: GraphStep::from_ns(420_000_000_000),
        by: vec![ErrorGroup::Kind, ErrorGroup::Service, ErrorGroup::Operation],
    };
    [
        (
            "single_node",
            error_origins_sql(
                &term(Some("acme")),
                &whole,
                "error_spans",
                whole.group_cap(),
            ),
        ),
        (
            "clustered_step_7m",
            error_origins_sql(
                &term(None),
                &stepped,
                "error_spans_dist",
                stepped.group_cap(),
            ),
        ),
    ]
}

/// A window wholly past retention reaches the builder empty: it reads no
/// children after it either.
#[test]
fn an_empty_window_reads_no_children() {
    let end_ns = WINDOW.end_ns;
    let request = ErrorOriginsRequest {
        window: GraphWindow {
            start_ns: end_ns,
            end_ns,
        },
        step: None,
        by: vec![ErrorGroup::Service],
    };
    let tenant = TenantTerm::of(&Tenant::from_header(None, false).expect("a tenant"));
    let sql = error_origins_sql(&tenant, &request, "error_spans", request.group_cap());
    let bounds = format!("start_ns >= {end_ns} AND start_ns < {end_ns}\n");
    assert_eq!(sql.matches(&bounds).count(), 3, "{sql}");
}

fn golden(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden/traceql_error_origins")
        .join(format!("{name}.sql"))
}

#[test]
fn every_case_matches_its_committed_golden_byte_for_byte() {
    for (name, sql) in cases() {
        let committed = std::fs::read_to_string(golden(name)).expect("a committed golden");
        assert_eq!(format!("{sql}\n"), committed, "{name}");
    }
}

#[test]
#[ignore = "regenerates the committed goldens; run explicitly, see the module doc"]
fn regenerate_goldens() {
    for (name, sql) in cases() {
        std::fs::write(golden(name), format!("{sql}\n")).expect("write the golden");
    }
}

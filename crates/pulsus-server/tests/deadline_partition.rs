//! Issue #471 M2: the request-deadline path partition, pinned as a
//! visible, checkable list.
//!
//! Hermetic — no server, no ClickHouse. Runs under the plain `ci` job's
//! `cargo test --workspace` / `cargo nextest run --workspace`, not behind
//! `PULSUS_TEST_CLICKHOUSE`.
//!
//! ## Why a list rather than a mechanism
//!
//! A request deadline is answered by the kind of route: the PromQL query
//! surface gets `503` plus the three-field JSON error envelope, the push
//! routes get a bare `503`, and the other query surfaces keep the bare
//! `408` they have always had. That is a claim about a **set**,
//! and its failure mode is a route added later landing silently on the
//! wrong side — which no assertion about one path can see. So the set is
//! written out here and compared against the route manifest in **both**
//! directions: no unclassified path, no extra path.
//!
//! `middleware::deadline_class` itself is not reachable from an
//! integration test (`pulsus-server` has no library target), so the link
//! between this list and production is `DEADLINE_PUSH_PATHS`, which is
//! source-scanned out of `middleware.rs` below and compared with the
//! manifest's own answer. The predicate that reads it is unit-tested
//! inside the crate by
//! `middleware::tests::deadline_class_partitions_every_mounted_api_v1_path`.
//!
//! ## The profiles query paths (issue #821)
//!
//! Two more classes: the profiles Connect paths answer the reference's
//! Connect error (`DEADLINE_CONNECT_PATHS`), and the profiles `GET`
//! paths answer as the reference's HTTP read handlers do
//! (`DEADLINE_PROFILES_HTTP_PATHS`). Both constants are source-scanned and
//! compared with the manifest's `ProfilesConnect` and `ProfilesQuery` rows
//! in both directions.
//!
//! ## Two things this cannot see, recorded rather than closed
//!
//! 1. **`route_manifest()` carries planned routes as well as mounted
//!    ones** — `/api/v1/rules` is `Planned` right now — so every filter
//!    here is on `RouteStatus::Mounted` and the tables describe **mounted**
//!    routes only.
//! 2. **A macro-generated route registration evades the source scanner by
//!    construction**, exactly as `route_inventory.rs`'s own threat model
//!    already records for itself. A route added that way is absent from
//!    the manifest, absent from these tables, and lands on the default
//!    side (bare `408`) with every gate green. That residual is written
//!    down deliberately instead of being chased with a further mechanism.

#[path = "support/manifest.rs"]
mod manifest;
#[path = "support/source_scan.rs"]
mod source_scan;

use std::collections::BTreeSet;

use manifest::{RouteStatus, Surface, route_manifest};
use source_scan::const_str_slice;

/// The twelve mounted `/api/v1/*` query routes, which answer a deadline
/// breach with `503` + the PromQL error envelope.
const ENVELOPE_PATHS: &[&str] = &[
    "/api/v1/query",
    "/api/v1/query_range",
    "/api/v1/labels",
    "/api/v1/label/{name}/values",
    "/api/v1/series",
    "/api/v1/metadata",
    "/api/v1/query_exemplars",
    "/api/v1/status/buildinfo",
    "/api/v1/status/config",
    "/api/v1/status/flags",
    "/api/v1/status/runtimeinfo",
    "/api/v1/status/tsdb",
];

/// The twelve HTTP push routes, which answer a deadline breach with a bare
/// `503` (issue #1107). `/api/v1/write` is the reason the envelope rule
/// cannot be a bare prefix test: it is remote-write **ingest**, not a query
/// surface.
const PUSH_PATHS: &[&str] = &[
    "/v1/logs",
    "/v1/metrics",
    "/v1/traces",
    "/v1development/profiles",
    "/api/v1/write",
    "/loki/api/v1/push",
    "/api/v2/spans",
    "/tempo/spans",
    "/push.v1.PusherService/Push",
    "/ingest",
    "/pyroscope/ingest",
    "/api/profiles/v1/ingest",
];

/// The languages by which a source delivers (issues #1043, #1146): the name
/// of each, what its paths begin with, the file that mounts them, and the rest
/// of each path with a deadline that it has beside [`DELIVERY_PATHS`].
const DELIVERY_LANGUAGES: [(&str, &str, &str, &[&str]); 2] = [
    ("CostQL", "/api/v1/cost", "costql_api/mod.rs", &[]),
    (
        "CarbonQL",
        "/api/v1/carbon",
        "carbonql_api.rs",
        &["/sources/{source_id}/held", "/sources/{source_id}/reads"],
    ),
];

/// The rest of each path with a deadline that every such language has, which answers it as the PromQL
/// paths do.
const DELIVERY_PATHS: [&str; 6] = [
    "/sources",
    "/sources/{source_id}/manifests/{mapping_version}",
    "/sources/{source_id}/imports",
    "/imports/{import_id}",
    "/imports/{import_id}/commit",
    "/imports/{import_id}/replay",
];

/// The one such path without a request deadline: a part may take longer than
/// that to arrive. It stands outside the deadline layer, whose class for it
/// is therefore never asked.
const DELIVERY_PATH_WITHOUT_DEADLINE: &str = "/imports/{import_id}/parts/{part}";

/// The paths with a deadline of the language whose paths begin with `prefix`.
fn with_deadline(prefix: &str, own: &[&str]) -> BTreeSet<String> {
    of_language(prefix, &[&DELIVERY_PATHS, own].concat())
}

/// The paths `rest` of the language whose paths begin with `prefix`.
fn of_language(prefix: &str, rest: &[&str]) -> BTreeSet<String> {
    rest.iter().map(|rest| format!("{prefix}{rest}")).collect()
}

fn set(paths: &[&str]) -> BTreeSet<String> {
    paths.iter().map(|p| (*p).to_string()).collect()
}

fn mounted_api_v1() -> Vec<&'static manifest::RouteSpec> {
    route_manifest()
        .iter()
        .filter(|r| r.status == RouteStatus::Mounted)
        .filter(|r| r.path.starts_with("/api/v1/"))
        .collect()
}

/// The string literals inside `middleware.rs`'s `DEADLINE_PUSH_PATHS`,
/// read out of the source rather than re-declared here
/// ([`source_scan::const_str_slice`]).
fn scanned_push_paths() -> BTreeSet<String> {
    const_str_slice(
        "crates/pulsus-server/src/middleware.rs",
        "DEADLINE_PUSH_PATHS",
    )
}

/// (a) Every mounted `Surface::PromApi` route is in the envelope list, and
/// every path in the envelope list is a mounted `Surface::PromApi` route.
#[test]
fn the_envelope_paths_are_exactly_the_mounted_prom_api_routes() {
    let from_manifest: BTreeSet<String> = mounted_api_v1()
        .iter()
        .filter(|r| r.surface == Surface::PromApi)
        .map(|r| r.path.to_string())
        .collect();
    assert_eq!(from_manifest, set(ENVELOPE_PATHS));
    assert_eq!(from_manifest.len(), 12);
}

/// (b) Every mounted `Surface::Ingest` route is in the push list, and vice
/// versa. This is the direction that catches a push route added without its
/// `503`.
#[test]
fn the_push_paths_are_exactly_the_mounted_ingest_routes() {
    let ingest: BTreeSet<String> = route_manifest()
        .iter()
        .filter(|r| r.status == RouteStatus::Mounted && r.surface == Surface::Ingest)
        .map(|r| r.path.to_string())
        .collect();
    assert_eq!(ingest, set(PUSH_PATHS));
    assert_eq!(ingest.len(), 12);
}

/// Issue #1043: the paths of deliveries are exactly the mounted ones, and
/// the router inside the deadline has those with one.
#[test]
fn the_delivery_paths_are_exactly_the_mounted_delivery_routes() {
    for (language, prefix, file, own) in DELIVERY_LANGUAGES {
        let inside = with_deadline(prefix, own);
        let outside = of_language(prefix, &[DELIVERY_PATH_WITHOUT_DEADLINE]);
        assert_eq!(mounted_in(file, "router"), inside, "{language}");
        assert_eq!(mounted_in(file, "upload_router"), outside, "{language}");
        let mounted = mounted_of(Surface::DeliveryApi(language));
        assert_eq!(mounted, &inside | &outside, "{language}");
    }
}

/// The paths that the function `name` of `file` mounts, read from its source.
fn mounted_in(file: &str, name: &str) -> BTreeSet<String> {
    let path = format!("{}/src/{file}", env!("CARGO_MANIFEST_DIR"));
    let source = std::fs::read_to_string(path).expect("the source of the routes");
    let (_, body) = source
        .split_once(&format!("fn {name}("))
        .unwrap_or_else(|| panic!("{file}: no function {name}"));
    let (body, _) = body.split_once("\n}\n").expect("the function's end");
    body.split('"')
        .filter(|text| text.starts_with("/api/"))
        .map(str::to_owned)
        .collect()
}

/// (c) The production constant agrees with (b). Without this the two
/// tables above would be a private opinion about a set that production
/// never reads.
#[test]
fn the_production_exclusion_constant_matches_the_manifest() {
    assert_eq!(scanned_push_paths(), set(PUSH_PATHS));
}

/// The partition is total and disjoint over the mounted `/api/v1/` set,
/// classified with production's own rule — prefix test minus the scanned
/// exclusion constant — rather than with a hand list.
#[test]
fn the_two_classes_partition_the_mounted_prefix_exactly_once() {
    let push = scanned_push_paths();
    let mut envelope = BTreeSet::new();
    let mut pushed = BTreeSet::new();
    for route in mounted_api_v1() {
        if route.path.ends_with(DELIVERY_PATH_WITHOUT_DEADLINE) {
            continue;
        } else if push.contains(route.path) {
            pushed.insert(route.path.to_string());
        } else {
            envelope.insert(route.path.to_string());
        }
    }
    let mut expected = set(ENVELOPE_PATHS);
    for (_, prefix, _, own) in DELIVERY_LANGUAGES {
        expected.extend(with_deadline(prefix, own));
    }
    assert_eq!(envelope, expected);
    assert_eq!(pushed, set(&["/api/v1/write"]));
    assert!(envelope.is_disjoint(&pushed));
    let distinct: BTreeSet<&str> = mounted_api_v1().iter().map(|route| route.path).collect();
    // And one path without a deadline for each language.
    let without = DELIVERY_LANGUAGES.len();
    assert_eq!(envelope.len() + pushed.len() + without, distinct.len());
}

/// Issue #821 (#823, #824, #827, #825 and #828 add two each; #830 ten paths
/// and four `{name}` templates; #831 eight): the profiles Connect paths, which answer a deadline breach with the Connect
/// `deadline_exceeded` body.
const CONNECT_PATHS: &[&str] = &[
    "/querier.v1.QuerierService/ProfileTypes",
    "/querier.v1.QuerierService/LabelNames",
    "/querier.v1.QuerierService/LabelValues",
    "/querier.v1.QuerierService/Series",
    "/api/profiles/v1/querier.v1.QuerierService/ProfileTypes",
    "/api/profiles/v1/querier.v1.QuerierService/LabelNames",
    "/api/profiles/v1/querier.v1.QuerierService/LabelValues",
    "/api/profiles/v1/querier.v1.QuerierService/Series",
    "/querier.v1.QuerierService/SelectMergeStacktraces",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
    "/querier.v1.QuerierService/SelectSeries",
    "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
    "/querier.v1.QuerierService/Diff",
    "/api/profiles/v1/querier.v1.QuerierService/Diff",
    "/querier.v1.QuerierService/SelectHeatmap",
    "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
    "/querier.v1.QuerierService/SelectMergeProfile",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
    "/api/profiles/v1/settings.v1.SettingsService/Get",
    "/settings.v1.SettingsService/Get",
    "/api/profiles/v1/settings.v1.SettingsService/Set",
    "/settings.v1.SettingsService/Set",
    "/api/profiles/v1/settings.v1.SettingsService/Delete",
    "/settings.v1.SettingsService/Delete",
    "/api/profiles/v1/querier.v1.QuerierService/GetProfileStats",
    "/querier.v1.QuerierService/GetProfileStats",
    "/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery",
    "/querier.v1.QuerierService/AnalyzeQuery",
    "/api/profiles/v1/settings.v1.RecordingRulesService/{name}",
    "/settings.v1.RecordingRulesService/{name}",
    "/api/profiles/v1/vcs.v1.VCSService/{name}",
    "/vcs.v1.VCSService/{name}",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload",
    "/adhocprofiles.v1.AdHocProfileService/Upload",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Get",
    "/adhocprofiles.v1.AdHocProfileService/Get",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/List",
    "/adhocprofiles.v1.AdHocProfileService/List",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Diff",
    "/adhocprofiles.v1.AdHocProfileService/Diff",
];

/// Issue #821 (#823 adds `/merge`, #824 `/select_series`, #828 `/export`, #829
/// the three render routes and their three compat paths, #830 `/stats`, #832
/// the compat paths under `/api/profiles/v1`): the seventeen profiles `GET`
/// routes, which answer it as the reference's HTTP read handlers do.
const PROFILES_HTTP_PATHS: &[&str] = &[
    "/api/profiles/v1/types",
    "/api/profiles/v1/labels",
    "/api/profiles/v1/label/{name}/values",
    "/api/profiles/v1/series",
    "/api/profiles/v1/merge",
    "/api/profiles/v1/select_series",
    "/api/profiles/v1/export",
    "/api/profiles/v1/render",
    "/api/profiles/v1/render-diff",
    "/api/profiles/v1/label-values",
    "/pyroscope/render",
    "/pyroscope/render-diff",
    "/pyroscope/label-values",
    "/api/profiles/v1/stats",
    "/api/profiles/v1/pyroscope/render",
    "/api/profiles/v1/pyroscope/render-diff",
    "/api/profiles/v1/pyroscope/label-values",
];

fn mounted_of(surface: Surface) -> BTreeSet<String> {
    route_manifest()
        .iter()
        .filter(|r| r.status == RouteStatus::Mounted && r.surface == surface)
        .map(|r| r.path.to_string())
        .collect()
}

/// (d) Issue #821: each profiles class is exactly its surface's mounted
/// routes, and each production constant names exactly those.
#[test]
fn the_connect_paths_are_exactly_the_mounted_profiles_query_routes() {
    let middleware = "crates/pulsus-server/src/middleware.rs";
    assert_eq!(mounted_of(Surface::ProfilesConnect), set(CONNECT_PATHS));
    assert_eq!(
        const_str_slice(middleware, "DEADLINE_CONNECT_PATHS"),
        set(CONNECT_PATHS)
    );
    assert_eq!(mounted_of(Surface::ProfilesQuery), set(PROFILES_HTTP_PATHS));
    assert_eq!(
        const_str_slice(middleware, "DEADLINE_PROFILES_HTTP_PATHS"),
        set(PROFILES_HTTP_PATHS)
    );
}

/// Issue #816: the four OTLP gRPC export paths, which answer a deadline
/// breach with a trailers-only `DEADLINE_EXCEEDED`.
const GRPC_PATHS: &[&str] = &[
    "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
    "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
    "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
    "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
];

/// (e) Issue #816: the gRPC class is exactly the mounted `OtlpGrpc` routes,
/// and the production constant names exactly those.
#[test]
fn the_grpc_paths_are_exactly_the_mounted_otlp_grpc_routes() {
    assert_eq!(mounted_of(Surface::OtlpGrpc), set(GRPC_PATHS));
    assert_eq!(
        const_str_slice(
            "crates/pulsus-server/src/middleware.rs",
            "DEADLINE_GRPC_PATHS"
        ),
        set(GRPC_PATHS)
    );
}

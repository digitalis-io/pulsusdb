# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
for the `pulsusdb` application. The Helm chart under `deploy/charts/pulsusdb/`
is versioned independently — see `deploy/charts/pulsusdb/Chart.yaml` and
`docs/releasing.md`.

## [Unreleased]

### Added

- CostQL: a bill source and the manifests of its files are registered and listed under `/api/v1/cost/sources`, in databases built with `PULSUS_COST_RETENTION_MONTHS` and `PULSUS_COST_REVISION_RETENTION_DAYS` (issue #1043). See `docs/api.md` §11.
- CostQL: a bill is sent as Parquet parts under `/api/v1/cost/sources/{source_id}/imports` and `/api/v1/cost/imports/{import_id}`, and each line is checked and stored; no query sees it yet (issue #1043). `PULSUS_DELIVERY_TENANT_PARTS` and `PULSUS_DELIVERY_SPOOL_BYTES` bound the parts under way. See `docs/api.md` §11.
- CostQL: a bill is committed with `POST /api/v1/cost/imports/{import_id}/commit` and then checked as a whole: its content hash, its control totals, its billing accounts and the FOCUS columns it has to have (issue #1043). A manifest can declare the `conditions` of FOCUS 1.5. See `docs/api.md` §11.
- CostQL: a bill that passes its check is published and replaces the earlier bill of its scope; a later bill is never replaced by an earlier one (issue #1043). `POST /api/v1/cost/imports/{import_id}/replay` tries again where its lines did not reach every server. See `docs/api.md` §11.
- CarbonQL: a cloud provider's emissions of one account's month are registered, sent in parts, checked and published under `/api/v1/carbon/sources` and `/api/v1/carbon/imports`, in databases built with `PULSUS_CARBON_RETENTION_MONTHS` and `PULSUS_CARBON_REVISION_RETENTION_DAYS` (issue #1146). See `docs/api.md` §12.
- CarbonQL: PromQL answers what the clouds emitted in the months of a range, by provider, account and month: `sum(sum_over_time(carbonql:emissions[$__range]))` (issue #1147). What is missing from a total is named in the warnings. `PULSUS_CARBON_MAX_SERIES` bounds an answer. See `docs/api.md` §3.10.
- CarbonQL: which accounts are missing from a month, and why: `sum_over_time(carbonql:coverage{state!="whole"}[$__range])` (issue #1148). A source says what became of a read that made no delivery with `POST /api/v1/carbon/sources/{source_id}/reads`, and asks what is held with `GET /api/v1/carbon/sources/{source_id}/held`. A create has to say when the month was read, `read_at`. See `docs/api.md` §3.10 and §12.5.
- A push made over OTLP/HTTP while ClickHouse is away is answered `503`, not `500`, so the OpenTelemetry Collector sends it again instead of dropping it (issue #1107). See `docs/api.md` §1.0.
- Request metrics per route on `/metrics`: `pulsus_http_requests_total{route, status}` and `pulsus_http_request_duration_seconds{route}`, labelled by route template (issue #838). See `docs/api.md` §7.
- A per-process read cache of PromQL range answers (issue #778 part 1).
- `service_name` discovery at log ingest, on both receivers (issue #379).
  A stream pushed without a `service_name` label now gains one, as Loki
  3.7.4 gives it one: on `/loki/api/v1/push` the first of thirteen
  configured names present with a non-empty value, scanned in the
  reference's list order, and `unknown_service` when none is; on
  `/otlp/v1/logs` the reference's separate, wire-ordered rule over the
  resource attributes it indexes. The discovered value also populates the
  physical `service` column that `log_samples`' ordering key leads on,
  which was `''` for every such stream before. Stream identities therefore
  change for every stream stored without an explicit `service_name`, and
  `{service_name="…"}` becomes a usable selector for them. Ships with the
  reference's empty-label rejection (`400 error at least one label pair is
  required per stream`), which its OTLP discovery rule makes reachable.
  See `docs/api.md` §8.2 and
  `docs/benchmarks/logs-differential-ledger.md`.
- Helm chart (`deploy/charts/pulsusdb/`) for deploying PulsusDB to
  Kubernetes: single all-mode or split writer/reader topologies, an
  optional bundled single-node or sharded ClickHouse (with a Keeper
  StatefulSet for the sharded case), an OpenTelemetry Collector for OTLP +
  Prometheus remote-write ingestion, and an optional Grafana Loki-compat
  datasource ConfigMap. Config is a subset of `docs/configuration.md` §9's
  YAML schema, rendered into a ConfigMap; credentials are Secret-managed and
  never appear in the ConfigMap. See `deploy/charts/pulsusdb/README.md`
  for the full values reference and topology/probe-contract documentation.
- `.github/workflows/helm-chart.yml`: per-PR `chart-lint` (helm lint
  --strict, `helm template` + kubeconform schema validation for both
  topologies, golden-snapshot drift check), `chart-unittest`
  (helm-unittest render/schema specs), and `chart-test-kind` (a pytest-bdd
  behavioural suite against a real Kind cluster — install/upgrade/
  uninstall lifecycle, split mode, sharded ClickHouse, a prolonged
  ClickHouse-outage resilience scenario, and an OCI package/push/pull
  round trip).
- `.github/workflows/helm-release.yml`: publishes the chart as an OCI
  artifact to `oci://ghcr.io/pulsusiq/charts/pulsusdb` on `helm-v*`
  tags, gated on an already-exists preflight guard and a digest-verified
  `helm pull` round trip.
- `CHANGELOG.md` (this file).
- Helm chart: a `pulsusdb.validateAuth` render-time guard rejects
  partial/ambiguous `pulsusdb.auth` combinations (one-sided `user`,
  one-sided password source, or `password`+`existingSecret` together);
  `image.digest` (preferred over `image.tag`) and validated optional
  `@sha256:` suffixes on `clickhouse.image`/`clickhouse.keeperImage`/
  `otelCollector.image` make every chart-rendered image digest-pinnable;
  `.github/workflows/helm-release.yml` and `.github/workflows/release.yml`
  now mechanically enforce, as their first post-checkout step, that a
  release tag is an ancestor of `origin/main`.

### Fixed

- A trace whose answer is over 1 MiB is returned whole instead of `500` (issue #1120).

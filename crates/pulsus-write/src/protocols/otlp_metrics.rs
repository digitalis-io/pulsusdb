//! OTLP metrics parser (issue #27 architect plan + amendment, docs/
//! architecture.md §4): a pure `bytes -> ExportMetricsServiceRequest ->
//! ParsedMetrics` pipeline with no I/O.
//!
//! **Naming and labelling follow Prometheus v3.13.0's OTLP receiver**
//! (issue #461), not the wire verbatim: metric names go through
//! [`MetricNamer`], attribute keys through [`LabelNamer`], resource
//! attributes become `job`/`instance` plus a `target_info` series rather
//! than per-sample labels, and the instrumentation scope is promoted only
//! behind `PULSUS_OTLP_PROMOTE_SCOPE_METADATA`. The label-set build is a
//! port of `createAttributes`
//! (`storage/remote/otlptranslator/prometheusremotewrite/helper.go:77-195 @
//! v3.13.0`) down to its collision-merge and empty-value-delete rules; see
//! [`build_attribute_labels`]. Keys are final by the time they reach
//! `pulsus-model`, so this module calls
//! [`LabelSet::from_verbatim`] — **not** `from_normalized`, whose
//! rename-and-pick-a-winner rule (issue #4, frozen) is the log and trace
//! rule — `from_normalized` for pushed stream labels, and the same collision
//! rule under the log name rule in `from_log_attribute_pairs` for OTLP log
//! attributes (issue #507) — and would re-resolve collisions the reference
//! has already merged with `;`.
//!
//! Fingerprints derive *only* via `pulsus-model`, never re-derived here.
//! `__name__` is never placed in a [`LabelSet`]: the metric name travels
//! only as `MetricPoint`/`SeriesRef`'s first-class `metric_name` column
//! (docs/architecture.md §2.3); the series ID `series_fingerprint` takes
//! the name as its own argument (issue #623). An OTLP attribute literally named `__name__` is dropped on its
//! RAW key before sanitization, exactly as `reservedLabelNames` does
//! (`helper.go:68-70, :96`).
//!
//! Gauge/Sum flatten to one series per data point; Histogram/
//! ExponentialHistogram flatten to cumulative `<name>_bucket{le}`/`_sum`/
//! `_count` series (a `+Inf` bucket always present, always equal to
//! `_count`); Summary flattens to `<name>{quantile}`/`_sum`/`_count`. See
//! each `emit_*` function's doc comment for the per-type mapping pinned by
//! the architect plan.
//!
//! **Expansion budget (issue #62):** the per-`ScopeMetrics` base label pairs
//! (`job`/`instance` ⊕ any promoted `otel_scope_*` labels) are cloned into
//! a fresh owned `LabelSet` for every emitted sample — gauge/sum one per
//! data point, histogram/summary one per bucket/quantile — so a body inside
//! the 64 MiB decompressed cap can fan a small resource out to gigabytes of
//! label-pair materialization. [`parse`] guards this with
//! [`MAX_EXPANDED_BYTES`]: an allocation-free, wire-length-based estimate
//! accumulated and checked **before** each materialization site (per-scope
//! before the base pairs are built, per-exponential-histogram before
//! [`exponential_bucket_pairs`], per-sample before [`LabelSet::from_verbatim`],
//! and once per `ResourceMetrics` before `target_info`'s own labels),
//! failing the whole request atomically with
//! [`LogsIngestError::OversizeMessage`] (HTTP 400 / `google.rpc.Status.code =
//! 3`) the moment the running total exceeds the budget — never a partial
//! write. Mirrors `otlp_traces`' budget mechanism verbatim. Reject-path
//! diagnostics are bounded by [`diag_snippet`]'s hard truncation instead
//! (they are not payload); the success-path `{name}_bucket`/`_count`/`_sum`
//! output-name construction is fingerprint-critical and never truncated.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, DataPointFlags, Exemplar, ExponentialHistogramDataPoint,
    HistogramDataPoint, Metric, NumberDataPoint, ScopeMetrics, SummaryDataPoint, exemplar, metric,
    number_data_point,
};
use prost::Message;
use pulsus_config::{ExpHistogramMode, OtlpTranslationStrategy};
use pulsus_model::{Date, Fingerprint, LabelSet, STALE_NAN_BITS, series_fingerprint};

use crate::error::LogsIngestError;
use crate::ingest::metrics::{
    ExemplarPoint, HistogramPoint, MetricMetadata, MetricPoint, ParsedMetrics, SeriesRef,
};
use crate::protocols::otlp_exp_histogram::to_native_histogram;
use crate::protocols::prom_metric_name::{
    IDENTIFYING_RESOURCE_ATTRS, LabelNamer, MetricKind, MetricNamer, UnitNamer, job_and_instance,
};
use crate::protocols::reserved_name::refuse_reserved;

/// The per-request cap on [`parse`]'s **estimated expanded output bytes**
/// (see the module doc's "Expansion budget" section). Own constant, same
/// value and derivation as `otlp_traces::MAX_EXPANDED_BYTES`: the
/// decompressed body is already capped at 64 MiB
/// (`crate::ingest::decompress::MAX_DECOMPRESSED_BYTES`); the metrics
/// multiplicative shape is base × datapoints × buckets, so 4× the body cap
/// (256 MiB) accommodates every legitimate batch with headroom while a
/// pathological fan-out trips within a bounded prefix. Byte-denominated
/// rather than sample-counted because each estimated sample carries a fixed
/// [`SAMPLE_ROW_OVERHEAD`]-byte floor at minimum, so the byte budget bounds
/// the sample count for free (≤ ~4M samples). An order-of-magnitude admission
/// DoS guard, deliberately distinct from the writer's exact `est_bytes`
/// queue reservation, which still runs at sink admission.
pub const MAX_EXPANDED_BYTES: usize = 4 * crate::ingest::decompress::MAX_DECOMPRESSED_BYTES;

/// Estimated fixed heap cost of one emitted sample beyond its label bytes:
/// the `MetricPoint` fixed columns (`metric_name` `Arc<str>` + fingerprint +
/// `unix_milli` + `value`) plus the optional per-distinct-series `SeriesRef`
/// containers, floored to a round constant.
const SAMPLE_ROW_OVERHEAD: usize = 64;

/// A descriptor as the within-request metadata dedup keys it (issue #500):
/// `(name, type, help, unit)`.
type SeenDescriptor = (Arc<str>, String, String, String);

fn seen_descriptor(metadata: &MetricMetadata) -> SeenDescriptor {
    (
        Arc::clone(&metadata.metric_name),
        metadata.metric_type.clone(),
        metadata.help.clone(),
        metadata.unit.clone(),
    )
}

/// Estimated per-`(bound, count)` heap cost of the intermediate Vec
/// [`exponential_bucket_pairs`] builds: `(f64, u64)` = 16 bytes. Bounded and
/// non-multiplicative (one entry per wire bucket count), charged before that
/// Vec is materialized so no site allocates uncharged.
const EXP_BUCKET_PAIR_BYTES: usize = 16;

/// Estimated per-entry heap cost of the transient histogram-wins dedup key
/// set [`dedup_histogram_wins`] builds — one `(&str, Fingerprint, i64)` slot
/// per native-histogram sample, floored to a round constant that also covers
/// the `HashSet`'s per-slot bookkeeping. Charged against the expansion budget
/// BEFORE the set is materialized so the native dedup path admits no
/// unbudgeted per-sample allocation (issue #120 code review), mirroring how
/// the classic path charges its per-sample series containers via
/// [`SAMPLE_ROW_OVERHEAD`] before `emit_sample` materializes them.
const HIST_DEDUP_KEY_BYTES: usize = 48;

/// The per-`ResourceMetrics` cap on emitted `target_info` samples (issue
/// #461). The reference emits one sample every `lookback/2` (150 s at the
/// default 5-minute lookback) across the resource's whole accepted
/// timestamp span and has no bound at all, so a single `ResourceMetrics`
/// whose points straddle the admitted `Date` domain (1970-01-01 …
/// 2106-02-06) would generate ≈28.6 M samples from one small resource.
/// 4096 × 150 s ≈ 7.1 days — a week of retention —
/// so no legitimate batch reaches it. Exceeding it is an
/// [`LogsIngestError::OversizeMessage`] whole-request 400, never a silent
/// truncation. Ledgered as `otlp-target-info-sample-cap`.
const MAX_TARGET_INFO_SAMPLES: usize = 4096;

/// The reference's resource-attribute carrier series
/// (`otlptranslator@v1.0.0/constants.go:388`, `helper.go:61`).
const TARGET_INFO_METRIC_NAME: &str = "target_info";

/// `target_info`'s fixed help text (`helper.go:531-537 @ v3.13.0`).
const TARGET_INFO_HELP: &str = "Target metadata";

/// The reference's `defaultLookbackDelta` in milliseconds
/// (`helper.go:62`, 5 minutes) — the fallback when the configured PromQL
/// lookback is zero, so the `target_info` cadence is `lookback / 2`.
const DEFAULT_LOOKBACK_MS: i64 = 300_000;

/// The maximum per-byte expansion `serde_json` string escaping can produce
/// (a control byte renders as its 6-byte `\uXXXX` escape) — the worst-case
/// multiplier for an array/kvlist-kind attribute whose stored `val` goes
/// through [`any_value_to_string`] → `serde_json::to_string`. Mirrors
/// `otlp_traces::MAX_JSON_ESCAPE_FACTOR`.
const MAX_JSON_ESCAPE_FACTOR: usize = 6;

/// The (ceiled) base64 expansion factor for a bytes-kind attribute's stored
/// `val` ([`base64_encode`] emits 4 output bytes per 3 input bytes) — same
/// undercharge class as [`MAX_JSON_ESCAPE_FACTOR`], smaller bound. Mirrors
/// `otlp_traces::BASE64_EXPANSION_FACTOR`.
const BASE64_EXPANSION_FACTOR: usize = 2;

/// Byte cap on any untrusted wire-derived string embedded in a rejection
/// message via [`diag_snippet`] — mirrors
/// `otlp_traces::DIAG_SNIPPET_MAX_BYTES`.
pub(super) const DIAG_SNIPPET_MAX_BYTES: usize = 128;

/// Truncates untrusted wire-derived text for embedding in a rejection
/// message (issue #62): reject-path message construction happens BEFORE any
/// [`charge_budget`] reservation, so it must never materialize unbounded
/// attacker-controlled content — a near-body-cap metric name would otherwise
/// expand into `rejected_message`, uncharged. Truncation lands on a `char`
/// boundary and names the elided byte count. Scoped to reject-path
/// diagnostics ONLY — never the success-path `{name}_bucket`/`_count`/`_sum`
/// output-name construction, whose bytes are fingerprint/identity critical.
/// Mirrors `otlp_traces::diag_snippet`.
pub(super) fn diag_snippet(text: &str, max: usize) -> Cow<'_, str> {
    if text.len() <= max {
        return Cow::Borrowed(text);
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    Cow::Owned(format!(
        "{}…[{} bytes truncated]",
        &text[..end],
        text.len() - end
    ))
}

/// One attribute's budget charge: its wire length, multiplied up to the
/// worst-case expansion its stored rendering can reach (array/kvlist at
/// [`MAX_JSON_ESCAPE_FACTOR`]×, bytes at [`BASE64_EXPANSION_FACTOR`]×,
/// strings/scalars at 1×). Allocation-free — `encoded_len` never allocates —
/// so the estimate can guard the render it describes. Mirrors
/// `otlp_traces::attr_budget_charge` byte-for-byte.
fn attr_budget_charge(kv: &KeyValue) -> usize {
    let wire = kv.encoded_len();
    match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
        Some(Value::ArrayValue(_) | Value::KvlistValue(_)) => {
            wire.saturating_mul(MAX_JSON_ESCAPE_FACTOR)
        }
        Some(Value::BytesValue(_)) => wire.saturating_mul(BASE64_EXPANSION_FACTOR),
        _ => wire,
    }
}

/// `Σ attr_budget_charge` over an attribute slice (allocation-free).
fn attrs_budget_charge(attrs: &[KeyValue]) -> usize {
    attrs
        .iter()
        .fold(0usize, |acc, kv| acc.saturating_add(attr_budget_charge(kv)))
}

/// `Σ (key + value)` over already-final label pairs — the byte cost of the
/// base pairs every sample in a scope clones. Allocation-free.
///
/// Issue #461 narrowed what this covers. Before, a sample cloned the whole
/// resource attribute set; now it clones only `job`/`instance` and, when
/// `promote_scope_metadata` is on, the `otel_scope_*` labels. The resource
/// attributes are charged **once per `ResourceMetrics`** instead, just
/// before `target_info` materializes them (see [`emit_target_info`]) —
/// keeping every allocation charged without pricing a 1 MiB resource
/// attribute into every sample that no longer carries it.
fn pairs_charge(pairs: &[(String, String)]) -> usize {
    pairs.iter().fold(0usize, |acc, (k, v)| {
        acc.saturating_add(k.len()).saturating_add(v.len())
    })
}

/// Adds `amount` to the running expansion estimate and fails the whole
/// request the moment it exceeds [`MAX_EXPANDED_BYTES`] — the single
/// charge/check point every materialization site reserves through before
/// allocating. Mirrors `otlp_traces::charge_budget`.
fn charge_budget(expanded_bytes: &mut usize, amount: usize) -> Result<(), LogsIngestError> {
    *expanded_bytes = expanded_bytes.saturating_add(amount);
    if *expanded_bytes > MAX_EXPANDED_BYTES {
        return Err(LogsIngestError::OversizeMessage {
            field: "expanded metric row bytes (estimated)",
            limit: MAX_EXPANDED_BYTES,
            actual: *expanded_bytes,
        });
    }
    Ok(())
}

/// What one exemplar costs the expansion budget (issue #501), read from its
/// wire form so it is charged before anything of it is converted: the point
/// itself, one label slot per filtered attribute, and the attributes at the
/// worst-case expansion of their rendering. Allocation-free.
fn exemplar_charge(ex: &Exemplar) -> usize {
    std::mem::size_of::<ExemplarPoint>()
        .saturating_add(
            ex.filtered_attributes
                .len()
                .saturating_mul(std::mem::size_of::<(String, String)>()),
        )
        .saturating_add(attrs_budget_charge(&ex.filtered_attributes))
}

/// Everything [`parse`] needs from `Config`, bundled into one value so a
/// new knob does not grow every call site (the same rationale
/// [`ScopeBase`]/[`DataPointContext`] already document).
#[derive(Debug, Clone, Copy)]
pub struct MetricIngestSettings {
    /// `PULSUS_METRICS_EXP_HISTOGRAM_MODE` (issue #120).
    pub exp_histogram_mode: ExpHistogramMode,
    /// `PULSUS_OTLP_TRANSLATION_STRATEGY` (issue #461).
    pub translation_strategy: OtlpTranslationStrategy,
    /// `PULSUS_OTLP_PROMOTE_SCOPE_METADATA` (issue #461).
    pub promote_scope_metadata: bool,
    /// The PromQL lookback in milliseconds (`PULSUS_PROMQL_LOOKBACK`).
    /// `target_info` samples are emitted every `lookback / 2`
    /// (`helper.go:560-567 @ v3.13.0`); `0` means the reference's
    /// `defaultLookbackDelta`, i.e. a 150 000 ms interval.
    pub promql_lookback_ms: i64,
}

impl Default for MetricIngestSettings {
    /// The reference's own OTLP defaults, plus this crate's pre-existing
    /// `Classic` exponential-histogram mode.
    fn default() -> Self {
        MetricIngestSettings {
            exp_histogram_mode: ExpHistogramMode::Classic,
            translation_strategy: OtlpTranslationStrategy::default(),
            promote_scope_metadata: false,
            promql_lookback_ms: DEFAULT_LOOKBACK_MS,
        }
    }
}

impl MetricIngestSettings {
    /// The `target_info` sample interval in milliseconds: `lookback / 2`,
    /// floored at 1 ms so the emission loop always makes progress
    /// (`helper.go:564-567`).
    fn target_info_interval_ms(&self) -> i64 {
        let lookback = if self.promql_lookback_ms <= 0 {
            DEFAULT_LOOKBACK_MS
        } else {
            self.promql_lookback_ms
        };
        (lookback / 2).max(1)
    }
}

/// Decodes a (decompressed) OTLP `/v1/metrics` request body. The sole
/// decode boundary: a malformed/truncated protobuf is a whole-request,
/// atomic failure (mirrors `otlp_logs::decode`) — never partially applied.
pub fn decode(body: &[u8]) -> Result<ExportMetricsServiceRequest, LogsIngestError> {
    // Wire pre-scan (issue #115, track 5): reject an over-cap / over-deep
    // request by walking the raw protobuf bytes BEFORE `decode` materializes
    // the amplified structure (malformed bodies deferred to `decode` below).
    crate::protocols::otlp_prescan::prescan_metrics(body)?;
    Ok(ExportMetricsServiceRequest::decode(body)?)
}

/// Decodes a (decompressed) OTLP/JSON (proto3-JSON) `/v1/metrics` request body
/// — the `Content-Type: application/json` sibling of [`decode`] (issue #76),
/// feeding the same [`parse`] as protobuf. Non-finite doubles (`"NaN"`/
/// `"Infinity"`/`"-Infinity"`) on any data-point field decode correctly via
/// the vendored+patched `opentelemetry-proto` special-double serde
/// (docs/decisions/0004); a malformed body maps to 400/code 3 via
/// [`LogsIngestError::DecodeJson`].
pub fn decode_json(body: &[u8]) -> Result<ExportMetricsServiceRequest, LogsIngestError> {
    // Issue #115 track 6c: bounded proto3-JSON building wrappers replace the
    // vendored derive's UNBOUNDED repeated-field decode, rejecting a DoS-shaped
    // body DURING deserialization at the SAME per-level / aggregate / depth
    // thresholds the protobuf wire pre-scan (`otlp_prescan`) enforces (mirrors
    // `otlp_traces::decode_json` / `otlp_logs::decode_json`, tracks 6a/6b).
    crate::protocols::otlp_json::metrics::decode_metrics(body)
}

/// Parses a decoded `ExportMetricsServiceRequest` into normalized rows.
/// Pure: a function of `req`, `now_ns` and `settings` only, no I/O, no
/// clock reads — the caller (the ingest handler) is the only clock/IO
/// boundary. `now_ns` becomes every metadata row's `updated_ns` (the
/// `ReplacingMergeTree` version column, issue #26 amendment).
///
/// `Err` (a whole-request, atomic 400/`code = 3` failure — never a partial
/// write) iff:
///
/// - the request's estimated expanded output exceeds
///   [`MAX_EXPANDED_BYTES`], or a `ResourceMetrics` would need more than
///   [`MAX_TARGET_INFO_SAMPLES`] `target_info` samples; or
/// - a metric name or an attribute key fails to normalize (issue #461).
///   The reference answers those `500` with a bare `text/plain` body;
///   PulsusDB answers `400`/`code = 3` with the identical message, the
///   `#259` precedent applied verbatim and ledgered as
///   `otlp-name-reject-status-400`.
///
/// Everything else (bad timestamps, count mismatches, delta temporality)
/// stays a per-point/per-metric partial-success rejection inside the `Ok`.
pub fn parse(
    req: &ExportMetricsServiceRequest,
    now_ns: i64,
    settings: MetricIngestSettings,
) -> Result<ParsedMetrics, LogsIngestError> {
    // Whole-request `AnyValue` recursion-depth guard (finding #54): reject a
    // maliciously deep attribute tree before any value is rendered or a
    // sample materialized, so the recursive `any_value_to_string` render
    // below can never overflow the stack.
    crate::protocols::otlp_depth::ensure_metrics_anyvalue_depth(req)?;

    let metric_namer = MetricNamer::from_strategy(settings.translation_strategy);
    let label_namer = LabelNamer::from_strategy(settings.translation_strategy);
    // The reference builds metadata units with `UnitNamer{}` — i.e.
    // `UTF8Allowed: false` — under every strategy (`metrics_to_prw.go:181`).
    let unit_namer = UnitNamer {
        utf8_allowed: false,
    };

    let mut out = ParsedMetrics::default();
    let mut expanded_bytes: usize = 0;
    // Dedups `SeriesRef` registration within this request by `(metric_name,
    // fingerprint)` (architect plan: "a labels carrier, not a per-sample
    // registration").
    let mut seen_series: HashSet<(Arc<str>, Fingerprint)> = HashSet::new();
    // Dedups `MetricMetadata` within this request by the whole descriptor
    // under its TRANSLATED family name (issue #500): `metric_metadata` keeps
    // every distinct `(name, type, help, unit)` (docs/schemas.md §2.1), so
    // one row per distinct descriptor per request is the correct write.
    // Consequence of translation: two distinct OTLP names can collapse to
    // one family (`a.b` and `a_b` both -> `a_b`), and each distinct
    // descriptor of the two is kept.
    let mut seen_metadata: HashSet<SeenDescriptor> = HashSet::new();
    // `seenTargetInfo` (`helper.go:569-585`): dedups `target_info` samples
    // by `(labels, timestamp)` across every `ResourceMetrics` in the batch.
    let mut seen_target_info: HashSet<(Fingerprint, i64)> = HashSet::new();

    for resource_metrics in &req.resource_metrics {
        let resource_attrs = resource_metrics
            .resource
            .as_ref()
            .map(|r| r.attributes.as_slice())
            .unwrap_or(&[]);
        // `setResourceContext` (`metrics_to_prw.go:408-441`): `job` and
        // `instance` are derived once per `ResourceMetrics` and are NOT
        // gated by the translation strategy.
        let (job, instance) = job_and_instance(resource_attrs);
        let mut resource_pairs: Vec<(String, String)> = Vec::with_capacity(2);
        if let Some(job) = job {
            resource_pairs.push(("job".to_string(), job));
        }
        if let Some(instance) = instance {
            resource_pairs.push(("instance".to_string(), instance));
        }

        // The accepted-point span for this resource's `target_info`, taken
        // over the samples actually emitted below (see `emit_target_info`).
        let samples_before = out.samples.len();
        let hist_samples_before = out.hist_samples.len();

        for scope_metrics in &resource_metrics.scope_metrics {
            // `setScopeContext` (`metrics_to_prw.go:446-475`): off by
            // default, and inert for an unnamed scope even when on.
            let scope_pairs =
                build_scope_pairs(scope_metrics, &label_namer, settings.promote_scope_metadata)?;

            // Charge the per-scope base rendering BEFORE materializing it —
            // mirrors otlp_traces' pre-render service charge. The same
            // `base_charge` is threaded down and re-charged per sample (each
            // sample clones the base pairs).
            let base_charge =
                pairs_charge(&resource_pairs).saturating_add(pairs_charge(&scope_pairs));
            charge_budget(&mut expanded_bytes, base_charge)?;

            let base = ScopeBase {
                resource_pairs: &resource_pairs,
                scope_pairs: &scope_pairs,
                charge: base_charge,
                settings,
                label_namer,
            };

            for metric in &scope_metrics.metrics {
                parse_metric(
                    &mut out,
                    &mut expanded_bytes,
                    &mut seen_series,
                    &mut seen_metadata,
                    metric,
                    &base,
                    &Namers {
                        metric: &metric_namer,
                        unit: &unit_namer,
                        now_ns,
                    },
                )?;
            }
        }

        // `target_info` (`helper.go:498-605`), emitted per `ResourceMetrics`
        // AFTER its metrics and only when at least one data point of that
        // resource was accepted.
        if let Some((earliest, latest)) = accepted_span(&out, samples_before, hist_samples_before) {
            emit_target_info(
                &mut out,
                &mut expanded_bytes,
                &mut seen_series,
                &mut seen_metadata,
                &mut seen_target_info,
                resource_attrs,
                &resource_pairs,
                label_namer,
                settings,
                (earliest, latest),
                now_ns,
            )?;
        }
    }

    // Within-request histogram-wins dedup (issue #120 Fix 4): a native
    // histogram and a float sample at the same `(metric_name, fingerprint,
    // unix_milli)` must never both be written — the histogram wins (matching
    // the read-side tie-break). This only fires on the pathological case
    // where one base name arrives as BOTH a gauge/sum float and a native
    // histogram at the same series+timestamp; classic/dual suffixed names
    // (`_bucket`/`_sum`/`_count`) have disjoint fingerprints, so Dual's own
    // output never trips this. Cross-request collisions are resolved by the
    // read path, not here (a stateless writer cannot prevent them).
    dedup_histogram_wins(&mut out, &mut expanded_bytes)?;

    Ok(out)
}

/// The min/max `unix_milli` over the samples this `ResourceMetrics` just
/// contributed — the accepted-data-point span `target_info` is emitted
/// across.
///
/// **Divergence, ledgered as `otlp-target-info-span-accepted-points-only`.**
/// The reference computes the span with `findMinAndMaxTimestamps`
/// (`metrics_to_prw.go:217`) over *every* data point of the resource,
/// including ones it later rejects. We use only accepted points, because a
/// data point our `Date` domain refuses (see [`resolve_timestamp_ms`])
/// could otherwise place a `target_info` sample outside the storable range
/// — a partition our own schema cannot hold. Only reachable on payloads we
/// already reject and the reference does not.
fn accepted_span(
    out: &ParsedMetrics,
    samples_before: usize,
    hist_samples_before: usize,
) -> Option<(i64, i64)> {
    let timestamps = out.samples[samples_before..]
        .iter()
        .map(|s| s.unix_milli)
        .chain(
            out.hist_samples[hist_samples_before..]
                .iter()
                .map(|h| h.unix_milli),
        );
    timestamps.fold(None, |acc: Option<(i64, i64)>, ms| match acc {
        None => Some((ms, ms)),
        Some((min, max)) => Some((min.min(ms), max.max(ms))),
    })
}

/// The per-request constants [`parse_metric`] needs: the two namers, and
/// the ingest timestamp every metadata row is versioned by. Bundled so
/// `parse_metric` stays within clippy's argument threshold, the same
/// rationale [`ScopeBase`]/[`DataPointContext`] already document.
struct Namers<'a> {
    metric: &'a MetricNamer,
    unit: &'a UnitNamer,
    /// `now_ns`: every `MetricMetadata`'s `updated_ns` (the
    /// `ReplacingMergeTree` version column, issue #26 amendment).
    now_ns: i64,
}

/// Drops any float sample whose `(metric_name, fingerprint, unix_milli)`
/// coincides with a native-histogram sample in the same request, counting
/// each drop in `rejected` (histogram-wins — issue #120 Fix 4).
///
/// The transient dedup key set is charged against the expansion budget BEFORE
/// it is materialized (issue #120 code review — do not add an unbudgeted
/// per-sample allocation on top of #62's undercount): one
/// [`HIST_DEDUP_KEY_BYTES`] slot per native-histogram sample. The keys borrow
/// `metric_name` as `&str` rather than `Arc::clone`-ing it, so no per-sample
/// refcount churn is incurred on either the build or the lookup side.
fn dedup_histogram_wins(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
) -> Result<(), LogsIngestError> {
    if out.hist_samples.is_empty() {
        return Ok(());
    }
    charge_budget(
        expanded_bytes,
        out.hist_samples.len().saturating_mul(HIST_DEDUP_KEY_BYTES),
    )?;
    // Borrow the two disjoint fields separately so the borrow checker permits
    // the immutable `hist_keys` borrow of `hist_samples` to coexist with the
    // `retain` mutation of `samples`.
    let hist_samples = &out.hist_samples;
    let samples = &mut out.samples;
    let hist_keys: HashSet<(&str, Fingerprint, i64)> = hist_samples
        .iter()
        .map(|h| (h.metric_name.as_ref(), h.fingerprint, h.unix_milli))
        .collect();
    let before = samples.len();
    samples.retain(|s| !hist_keys.contains(&(s.metric_name.as_ref(), s.fingerprint, s.unix_milli)));
    let dropped = (before - samples.len()) as u64;
    if dropped > 0 {
        out.rejected += dropped;
        if out.rejected_message.is_none() {
            out.rejected_message = Some(
                "float sample dropped: native histogram present at the same series and timestamp"
                    .to_string(),
            );
        }
    }
    Ok(())
}

/// Dispatches one `Metric` descriptor to its type-specific handler
/// (architect plan's per-type mapping table), after translating its name
/// and registering its (deduped) [`MetricMetadata`] row. A `Metric` with
/// no `data` oneof set carries no data points and is silently skipped —
/// the OTLP wire format allows this at the message-shape level even though
/// it is not a meaningful export.
///
/// The name is built by [`MetricNamer`] (issue #461), so a monotonic Sum
/// gains `_total`, a unit gains its suffix, and a dotted OTLP name becomes
/// a Prometheus-legal identifier. A name that cannot normalize fails the
/// **whole request** — see [`parse`].
fn parse_metric(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
    seen_series: &mut HashSet<(Arc<str>, Fingerprint)>,
    seen_metadata: &mut HashSet<SeenDescriptor>,
    metric: &Metric,
    base: &ScopeBase<'_>,
    namers: &Namers<'_>,
) -> Result<(), LogsIngestError> {
    let Some(data) = metric.data.as_ref() else {
        return Ok(());
    };

    // `TranslatorMetricFromOtelMetric` (`metrics_to_prw.go:132-155`).
    let kind = match data {
        metric::Data::Gauge(_) => MetricKind::Gauge,
        metric::Data::Sum(sum) => {
            if sum.is_monotonic {
                MetricKind::MonotonicCounter
            } else {
                MetricKind::NonMonotonicCounter
            }
        }
        metric::Data::Histogram(_) => MetricKind::Histogram,
        metric::Data::ExponentialHistogram(_) => MetricKind::ExponentialHistogram,
        metric::Data::Summary(_) => MetricKind::Summary,
    };

    let name: Arc<str> = Arc::from(
        namers
            .metric
            .build(&metric.name, &metric.unit, kind)
            .map_err(LogsIngestError::InvalidMetricName)?
            .as_str(),
    );
    refuse_reserved(&name)?;

    let metric_type = match data {
        metric::Data::Gauge(_) => "gauge",
        metric::Data::Sum(sum) => {
            if sum.is_monotonic {
                "counter"
            } else {
                "gauge"
            }
        }
        metric::Data::Histogram(_) | metric::Data::ExponentialHistogram(_) => "histogram",
        metric::Data::Summary(_) => "summary",
    };

    let descriptor = MetricMetadata {
        metric_name: Arc::clone(&name),
        metric_type: metric_type.to_string(),
        help: metric.description.clone(),
        // `unitNamer.Build(metric.Unit())` (`metrics_to_prw.go:244`) —
        // the metadata unit is translated too, so `s` is stored as
        // `seconds`.
        unit: namers.unit.build(&metric.unit),
        updated_ns: namers.now_ns,
    };
    if seen_metadata.insert(seen_descriptor(&descriptor)) {
        out.metadata.push(descriptor);
    }

    match data {
        metric::Data::Gauge(gauge) => {
            for dp in &gauge.data_points {
                emit_number_point(
                    out,
                    expanded_bytes,
                    seen_series,
                    Arc::clone(&name),
                    base,
                    dp,
                )?;
            }
        }
        metric::Data::Sum(sum) => {
            if is_delta(sum.aggregation_temporality) {
                reject_whole_metric(out, &metric.name, sum.data_points.len());
                return Ok(());
            }
            for dp in &sum.data_points {
                emit_number_point(
                    out,
                    expanded_bytes,
                    seen_series,
                    Arc::clone(&name),
                    base,
                    dp,
                )?;
            }
        }
        metric::Data::Histogram(hist) => {
            if is_delta(hist.aggregation_temporality) {
                reject_whole_metric(out, &metric.name, hist.data_points.len());
                return Ok(());
            }
            for dp in &hist.data_points {
                emit_histogram_point(out, expanded_bytes, seen_series, &name, base, dp)?;
            }
        }
        metric::Data::ExponentialHistogram(exp) => {
            if is_delta(exp.aggregation_temporality) {
                reject_whole_metric(out, &metric.name, exp.data_points.len());
                return Ok(());
            }
            // Issue #125: past this gate every accepted exponential-
            // histogram point is CUMULATIVE, and the OTLP data point
            // carries no monotonicity flag — so the built native
            // histograms always store `counter_reset_hint = 0` (Unknown;
            // `otlp_exp_histogram.rs`). `Gauge` (3) is reserved for a
            // future gauge-capable ingest surface (issue #140).
            // Dispatch on the configured exp-histogram mode (issue #120):
            // `Classic` (default) keeps the existing float flatten byte-
            // unchanged; `Native` stores only the sparse native histogram;
            // `Dual` emits the native row THEN the classic flatten (disjoint
            // fingerprints — base name vs `_bucket`/`_sum`/`_count`).
            for dp in &exp.data_points {
                match base.settings.exp_histogram_mode {
                    ExpHistogramMode::Classic => {
                        emit_exponential_histogram_point(
                            out,
                            expanded_bytes,
                            seen_series,
                            &name,
                            base,
                            dp,
                        )?;
                    }
                    ExpHistogramMode::Native => {
                        emit_native_exponential_histogram(
                            out,
                            expanded_bytes,
                            seen_series,
                            &name,
                            base,
                            dp,
                        )?;
                    }
                    ExpHistogramMode::Dual => {
                        emit_native_exponential_histogram(
                            out,
                            expanded_bytes,
                            seen_series,
                            &name,
                            base,
                            dp,
                        )?;
                        emit_exponential_histogram_point(
                            out,
                            expanded_bytes,
                            seen_series,
                            &name,
                            base,
                            dp,
                        )?;
                    }
                }
            }
        }
        metric::Data::Summary(summary) => {
            for dp in &summary.data_points {
                emit_summary_point(out, expanded_bytes, seen_series, &name, base, dp)?;
            }
        }
    }
    Ok(())
}

/// `true` when `temporality` is `AGGREGATION_TEMPORALITY_DELTA` (architect
/// plan: delta Sum/Histogram/ExponentialHistogram is rejected wholesale —
/// delta->cumulative conversion is stateful and deferred to M7).
/// `UNSPECIFIED`/`CUMULATIVE` (and any unrecognized enum value) are treated
/// as not-delta, i.e. stored as-is.
fn is_delta(temporality: i32) -> bool {
    temporality == AggregationTemporality::Delta as i32
}

/// Rejects every data point of a whole metric (delta temporality) into
/// partial success, naming the metric — never a per-bucket count (architect
/// plan: "increments `rejected`" once per data point, not once per sample).
fn reject_whole_metric(out: &mut ParsedMetrics, metric_name: &str, data_point_count: usize) {
    out.rejected += data_point_count as u64;
    if out.rejected_message.is_none() {
        // Lazy + truncated (issue #62): the embedded name is untrusted
        // wire content, kept only for the first rejection.
        // The wording is published by
        // docs/benchmarks/metrics-differential-ledger.md
        // (`otlp-delta-partial-success`), so it names what the client must
        // do rather than a milestone that has since shipped.
        out.rejected_message = Some(format!(
            "metric {}: delta temporality is not ingested; send cumulative",
            diag_snippet(metric_name, DIAG_SNIPPET_MAX_BYTES)
        ));
    }
}

/// Rejects a single data point into partial success. `message` is a lazy
/// closure (issue #62): a pathological all-reject request must not format
/// (and, for an untrusted metric name, amplify) one discarded message per
/// point — the closure runs only for the first rejection kept.
fn reject_point(out: &mut ParsedMetrics, message: impl FnOnce() -> String) {
    out.rejected += 1;
    if out.rejected_message.is_none() {
        out.rejected_message = Some(message());
    }
}

/// The per-`ScopeMetrics` base label pairs plus their [`MAX_EXPANDED_BYTES`]
/// charge, threaded together (issue #62) — bundled into one borrowed struct
/// so the per-type handlers stay within clippy's default argument threshold,
/// mirroring [`DataPointContext`]'s own bundling rationale.
struct ScopeBase<'a> {
    /// `job`/`instance`, already final, in the order the reference `Set`s
    /// them (`helper.go:140-146`) — after the attribute fold, so a data
    /// point attribute named `job` loses.
    resource_pairs: &'a [(String, String)],
    /// The promoted `otel_scope_*` labels, empty unless
    /// `promote_scope_metadata` is on and the scope is named. `Set` after
    /// `job`/`instance` (`helper.go:154-162`); an empty value is a delete,
    /// so an absent version or schema URL stores nothing.
    scope_pairs: &'a [(String, String)],
    charge: usize,
    settings: MetricIngestSettings,
    label_namer: LabelNamer,
}

/// `setScopeContext` (`metrics_to_prw.go:446-475 @ v3.13.0`): the
/// `otel_scope_*` labels for one `ScopeMetrics`, or empty when scope
/// promotion is off or the scope has no name. Scope attribute keys are
/// sanitized **with the `otel_scope_` prefix already attached**
/// (`:461`), so a key that fails to normalize fails the whole request.
fn build_scope_pairs(
    scope_metrics: &ScopeMetrics,
    label_namer: &LabelNamer,
    promote_scope_metadata: bool,
) -> Result<Vec<(String, String)>, LogsIngestError> {
    let Some(scope) = scope_metrics.scope.as_ref() else {
        return Ok(Vec::new());
    };
    if !promote_scope_metadata || scope.name.is_empty() {
        return Ok(Vec::new());
    }

    let mut pairs = Vec::with_capacity(scope.attributes.len() + 3);
    for kv in &scope.attributes {
        let name = label_namer
            .build(&format!("otel_scope_{}", kv.key))
            .map_err(LogsIngestError::InvalidLabelName)?;
        pairs.push((name, any_value_to_string(kv.value.as_ref())));
    }
    pairs.push(("otel_scope_name".to_string(), scope.name.clone()));
    pairs.push(("otel_scope_version".to_string(), scope.version.clone()));
    pairs.push((
        "otel_scope_schema_url".to_string(),
        scope_metrics.schema_url.clone(),
    ));
    Ok(pairs)
}

/// A port of Go's `labels.Builder` (`model/labels/labels_common.go` +
/// `labels.go` @ `v3.13.0`) restricted to the operations
/// `createAttributes` uses: `Reset`, `Get`, `Set` (whose empty-value case
/// is `Del`) and `Labels`.
///
/// Modelling it faithfully rather than with a plain map matters for one
/// observable case the reference exhibits: `Reset` records every base
/// label with an empty value as deleted, so `{a.b="", a_b="keep"}` stores
/// `a_b="keep"` while `{a.b="keep", a_b=""}` stores `a_b="keep;"` — the
/// trailing semicolon survives because the merge happens before the
/// delete is evaluated.
///
/// Go scans its `add`/`del` slices linearly and shifts `add` on every
/// delete, which is right for the handful of labels a real data point
/// carries. This port cannot afford either: a 64 MiB body can legitimately
/// decode to a data point (or a promoted scope) with a very large attribute
/// list, and the fold below performs a `get` and a `set` per attribute.
///
/// So `del` is a set, `add` is indexed by name, **and a delete leaves a
/// tombstone instead of removing from the vector**. The tombstone is the
/// load-bearing part: removing from a `Vec` is `O(n)` and every stored
/// index behind the hole then has to be rewritten, which made `n` promoted
/// labels followed by `n` empty-valued collisions quadratic. Measured on a
/// debug build, milliseconds, at `n` = 1000 / 2000 / 4000 / 8000, median
/// of three runs each (`examples/` probe, deleted after use):
///
/// ```text
/// Vec::remove   16.3   62.7  214.6  829.3   ratio 3.8, 3.4, 3.9 -> quadratic
/// tombstone       4.1    9.7   19.4   42.5   ratio 2.4, 2.0, 2.2 -> linear
/// ```
///
/// Semantics are unchanged: `add_index` still
/// holds exactly the live names, so `get` and `Labels()` cannot see a
/// tombstone, and `Set` after `Del` appends a fresh live slot exactly as
/// Go's append does.
#[derive(Debug, Default)]
struct LabelBuilder {
    base: Vec<(String, String)>,
    del: BTreeSet<String>,
    /// Append-only; `None` is a tombstone left by `Del`.
    add: Vec<Option<(String, String)>>,
    /// `name -> index of that name's LIVE slot in `add``, so `get`/`set`
    /// are `O(log n)` and a delete touches one entry.
    add_index: BTreeMap<String, usize>,
}

impl LabelBuilder {
    /// `Builder.Reset(base)`: adopt `base` and mark every empty-valued
    /// entry deleted.
    fn reset(base: Vec<(String, String)>) -> Self {
        let del = base
            .iter()
            .filter(|(_, value)| value.is_empty())
            .map(|(name, _)| name.clone())
            .collect();
        LabelBuilder {
            base,
            del,
            add: Vec::new(),
            add_index: BTreeMap::new(),
        }
    }

    /// `Builder.Get`: `add` first (because `Set` does not clear `del`),
    /// then `del`, then `base`. Absent is `""`.
    fn get(&self, name: &str) -> &str {
        if let Some(&index) = self.add_index.get(name) {
            // Infallible: `add_index` maps only to live slots — `Del`
            // removes the name from the index in the same statement that
            // tombstones the slot.
            return self.add[index]
                .as_ref()
                .map(|(_, value)| value.as_str())
                .expect("add_index points only at live slots");
        }
        if self.del.contains(name) {
            return "";
        }
        self.base
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    }

    /// `Builder.Set`, whose empty-value case is `Del`
    /// (`labels_common.go:187-192`).
    ///
    /// Named `set_label` rather than `set` on purpose: `pulsus-clickhouse`'s
    /// `injected_settings.rs` re-derives the workspace's injected
    /// ClickHouse settings by scanning every `.rs` file for the literal
    /// `.set("…"`, so a builder method called `set` with a literal label
    /// name in a test reads as a ClickHouse setting and breaks that gate.
    fn set_label(&mut self, name: &str, value: &str) {
        if value.is_empty() {
            if let Some(index) = self.add_index.remove(name) {
                // Tombstone, not `Vec::remove`: see the type's doc comment.
                self.add[index] = None;
            }
            self.del.insert(name.to_string());
            return;
        }
        if let Some(&index) = self.add_index.get(name) {
            self.add[index] = Some((name.to_string(), value.to_string()));
            return;
        }
        self.add_index.insert(name.to_string(), self.add.len());
        self.add.push(Some((name.to_string(), value.to_string())));
    }

    /// `Builder.Labels`: base entries that are neither deleted nor
    /// overridden, then everything added. Sorting is left to
    /// [`LabelSet::from_verbatim`], which sorts anyway.
    fn labels(self) -> Vec<(String, String)> {
        let LabelBuilder {
            base,
            del,
            add,
            add_index,
        } = self;
        let mut out: Vec<(String, String)> = base
            .into_iter()
            .filter(|(name, _)| !del.contains(name) && !add_index.contains_key(name))
            .collect();
        out.extend(add.into_iter().flatten());
        out
    }
}

/// A port of `createAttributes`
/// (`prometheusremotewrite/helper.go:77-195 @ v3.13.0`): the label set one
/// data point (or one `target_info` series) carries.
///
/// 1. Collect `(raw_key, rendered_value)` for every attribute whose **raw**
///    key is not in `ignore` — the filter runs before sanitization
///    (`:96`), so an attribute named `__name__` is dropped and one named
///    `__name.__` is not.
/// 2. Sort by raw key, byte-wise. Rust's sort is stable, so equal raw keys
///    keep wire order; Go's `ScratchBuilder.Sort` is `slices.SortFunc`,
///    unstable above 12 elements, so its own order there is unspecified.
///    Ledgered as `otlp-duplicate-attribute-key-order`.
/// 3. Fold into the builder under the sanitized key, joining a collision
///    with `;` (`:112-129`). Under a UTF-8-allowing strategy this whole
///    step is skipped (`:104-106`): raw keys are used verbatim, no label
///    name is validated, and nothing is merged.
/// 4. `Set` `job`/`instance`, then the promoted scope labels — plain
///    overwrites, so a data-point attribute named `job` loses.
///
/// `Err` on a label name that cannot normalize: a whole-request failure.
fn build_attribute_labels(
    attributes: &[KeyValue],
    ignore: &[&str],
    label_namer: &LabelNamer,
    resource_pairs: &[(String, String)],
    scope_pairs: &[(String, String)],
    collisions: &mut u64,
) -> Result<Vec<(String, String)>, LogsIngestError> {
    let mut sorted: Vec<(&str, String)> = attributes
        .iter()
        .filter(|kv| !ignore.contains(&kv.key.as_str()))
        .map(|kv| (kv.key.as_str(), any_value_to_string(kv.value.as_ref())))
        .collect();
    sorted.sort_by(|a, b| a.0.cmp(b.0));

    let mut builder = if label_namer.utf8_allowed {
        LabelBuilder::reset(
            sorted
                .into_iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect(),
        )
    } else {
        let mut builder = LabelBuilder::reset(Vec::new());
        for (raw, value) in sorted {
            let final_key = label_namer
                .build(raw)
                .map_err(LogsIngestError::InvalidLabelName)?;
            let existing = builder.get(&final_key);
            if existing.is_empty() {
                builder.set_label(&final_key, &value);
            } else {
                *collisions += 1;
                let merged = format!("{existing};{value}");
                builder.set_label(&final_key, &merged);
            }
        }
        builder
    };

    // `PromoteResourceAttributes` would be merged HERE, between the
    // attribute fold and `job`/`instance` (`helper.go:132-139 @ v3.13.0`).
    // Issue #461 puts that setting out of scope and exposes no knob, so
    // this port omits the branch — but the omission is not the same shape
    // as the reference's default, and the difference is worth writing down
    // before someone adds the knob:
    //
    // * The reference does **not** switch the branch off. `NewPromoteResource    //   Attributes` always returns a non-nil pointer (`metrics_to_prw.go:351-364`),
    //   so `if settings.PromoteResourceAttributes != nil` is always true and
    //   the branch runs with an empty selector, promoting nothing. "Off" and
    //   "runs and does nothing" are observationally identical only while the
    //   selector is empty.
    // * Its merge rule is **not** the one below. Promoted labels are set only
    //   `if c.builder.Get(l.Name) == ""` — they yield to a label the data
    //   point already carries — whereas `job`/`instance` overwrite
    //   unconditionally (`helper.go:141-146`). Reusing this loop for them
    //   would silently invert that.
    for (name, value) in resource_pairs {
        builder.set_label(name, value);
    }
    for (name, value) in scope_pairs {
        builder.set_label(name, value);
    }

    Ok(builder.labels())
}

/// The per-data-point context every `emit_sample` call within one data
/// point's handler shares: the data point's already-resolved label set, its
/// timestamp, and the budget charges — bundled to keep `emit_sample`'s own
/// argument count within clippy's default threshold rather than re-threading
/// unchanging arguments through every call site in a histogram/
/// exponential-histogram/summary data point.
///
/// The label set is built **once per data point**, matching the reference
/// (`baseLabels` in `helper.go`'s histogram/summary paths), so a label-name
/// rejection is decided once and a histogram's buckets do not re-sanitize
/// the same keys.
struct DataPointContext {
    base_labels: Vec<(String, String)>,
    unix_milli: i64,
    /// The per-scope base label charge (issue #62), re-charged per sample
    /// (each sample clones the base pairs into its own `LabelSet`). O(1) to
    /// read — never re-walks the base attrs per sample.
    base_charge: usize,
    /// This data point's own attribute charge (`Σ attr_budget_charge`),
    /// computed once per data point (issue #62).
    dp_attr_charge: usize,
}

impl DataPointContext {
    /// Builds the per-data-point context from the scope's [`ScopeBase`] and
    /// this data point's attributes/timestamp, charging the data point's own
    /// attributes once here (issue #62) rather than per sample.
    fn new(
        out: &mut ParsedMetrics,
        expanded_bytes: &mut usize,
        base: &ScopeBase<'_>,
        dp_attributes: &[KeyValue],
        unix_milli: i64,
    ) -> Result<Self, LogsIngestError> {
        // Charged BEFORE `build_attribute_labels` materializes anything
        // (issue #62's charge-before-allocate discipline): the label set is
        // built once per data point, so a data point with a pathological
        // attribute list must abort here rather than after its sanitized
        // keys and merged values are already on the heap. Re-read O(1) per
        // sample below.
        let dp_attr_charge = attrs_budget_charge(dp_attributes);
        charge_budget(expanded_bytes, dp_attr_charge)?;

        let mut collisions = 0u64;
        let base_labels = build_attribute_labels(
            dp_attributes,
            RESERVED_ATTRIBUTE_KEYS,
            &base.label_namer,
            base.resource_pairs,
            base.scope_pairs,
            &mut collisions,
        )?;
        out.collisions += collisions;
        Ok(DataPointContext {
            base_labels,
            unix_milli,
            base_charge: base.charge,
            dp_attr_charge,
        })
    }
}

/// `reservedLabelNames` (`helper.go:68-70 @ v3.13.0`): attribute keys the
/// receiver drops because the corresponding label is set separately. The
/// metric name is a first-class column here, so `__name__` never becomes a
/// label at all.
const RESERVED_ATTRIBUTE_KEYS: &[&str] = &[pulsus_model::METRIC_NAME_LABEL];

/// Gauge/Sum mapping (architect plan table): one sample named `{name}`,
/// labeled by the data point's own attributes (chained onto the scope's
/// base pairs) — no derived series.
fn emit_number_point(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
    seen_series: &mut HashSet<(Arc<str>, Fingerprint)>,
    name: Arc<str>,
    base: &ScopeBase<'_>,
    dp: &NumberDataPoint,
) -> Result<(), LogsIngestError> {
    let unix_milli = match resolve_timestamp_ms(dp.time_unix_nano) {
        Ok(ms) => ms,
        Err(message) => {
            reject_point(out, || {
                format!(
                    "metric {}: {message}",
                    diag_snippet(&name, DIAG_SNIPPET_MAX_BYTES)
                )
            });
            return Ok(());
        }
    };
    let value = match resolve_number_value(dp.value.as_ref()) {
        Some(raw) => stale_or(dp.flags, raw),
        // The reference appends its zero and then overwrites it with the
        // stale marker (`number_data_points.go:54-63 @ v3.13.0`): a flagged
        // point is the end-of-series marker whatever its value fields hold.
        None if is_stale(dp.flags) => f64::from_bits(STALE_NAN_BITS),
        None => {
            reject_point(out, || {
                format!(
                    "metric {}: data point has no recognized value field",
                    diag_snippet(&name, DIAG_SNIPPET_MAX_BYTES)
                )
            });
            return Ok(());
        }
    };
    let ctx = DataPointContext::new(out, expanded_bytes, base, &dp.attributes, unix_milli)?;
    let fingerprint = emit_sample(
        out,
        expanded_bytes,
        seen_series,
        Arc::clone(&name),
        &ctx,
        None,
        value,
    )?;
    attach_exemplars(out, expanded_bytes, &dp.exemplars, false, |_| {
        (Arc::clone(&name), fingerprint)
    })
}

/// Histogram mapping (architect plan + amendment): `{name}_bucket{le}` per
/// cumulative bucket + a `+Inf` bucket, `{name}_sum` (if present),
/// `{name}_count`. **Invariant**: `derived_count = sum(bucket_counts)` is
/// cross-checked against the reported `count`; on mismatch the whole data
/// point is rejected into partial success and emits no samples at all — a
/// self-inconsistent histogram must never produce a silently inconsistent
/// `_bucket`/`_count` series (amendment, Finding 2). The sum is computed
/// with [`checked_sum`]: an attacker-controlled payload whose bucket
/// counts would overflow `u64` when summed is rejected the same way as a
/// reported-count mismatch, rather than panicking (debug builds) or
/// silently wrapping to an under-count (release builds) — review finding
/// 1.
///
/// A data point with no bucket distribution (`bucket_counts` empty, legal
/// per the OTLP wire format — "count and sum are known" only) has no
/// invariant to check, but the AC's `_bucket{le="+Inf"} == _count`
/// invariant still holds unconditionally (review finding 2): the `+Inf`
/// bucket is emitted directly from the reported `count`.
fn emit_histogram_point(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
    seen_series: &mut HashSet<(Arc<str>, Fingerprint)>,
    name: &Arc<str>,
    base: &ScopeBase<'_>,
    dp: &HistogramDataPoint,
) -> Result<(), LogsIngestError> {
    let unix_milli = match resolve_timestamp_ms(dp.time_unix_nano) {
        Ok(ms) => ms,
        Err(message) => {
            reject_point(out, || {
                format!(
                    "metric {}: {message}",
                    diag_snippet(name, DIAG_SNIPPET_MAX_BYTES)
                )
            });
            return Ok(());
        }
    };
    let ctx = DataPointContext::new(out, expanded_bytes, base, &dp.attributes, unix_milli)?;
    let bucket_name: Arc<str> = Arc::from(format!("{name}_bucket").as_str());
    // Each emitted bucket's bound and series, for the exemplars (issue
    // #501); kept only when the point carries any, so a point with none
    // allocates nothing for them.
    let mut buckets: Vec<(f64, Fingerprint)> = Vec::new();

    if dp.bucket_counts.is_empty() {
        // No distribution to cross-check, but `_bucket{le="+Inf"}` must
        // still equal `_count` (review finding 2, AC).
        let fingerprint = emit_sample(
            out,
            expanded_bytes,
            seen_series,
            Arc::clone(&bucket_name),
            &ctx,
            Some(("le", "+Inf".to_string())),
            stale_or(dp.flags, dp.count as f64),
        )?;
        if !dp.exemplars.is_empty() {
            buckets.push((f64::INFINITY, fingerprint));
        }
    } else {
        let Some(derived_count) = checked_sum(dp.bucket_counts.iter().copied()) else {
            reject_point(out, || {
                format!(
                    "histogram {}: bucket counts overflow u64 while summing (rejected \
                     rather than silently wrapping/panicking)",
                    diag_snippet(name, DIAG_SNIPPET_MAX_BYTES)
                )
            });
            return Ok(());
        };
        if derived_count != dp.count {
            reject_point(out, || {
                format!(
                    "histogram {}: bucket counts sum to {derived_count} but count={reported}",
                    diag_snippet(name, DIAG_SNIPPET_MAX_BYTES),
                    reported = dp.count
                )
            });
            return Ok(());
        }

        let mut running: u64 = 0;
        for (i, &count) in dp.bucket_counts.iter().enumerate() {
            // Infallible: `derived_count` above is the checked total of
            // every entry in `bucket_counts`, so a prefix sum of the same
            // sequence can never itself overflow.
            running = running
                .checked_add(count)
                .expect("prefix sum is bounded by the already-checked total derived_count");
            let le = dp.explicit_bounds.get(i).copied().unwrap_or(f64::INFINITY);
            let value = stale_or(dp.flags, running as f64);
            let fingerprint = emit_sample(
                out,
                expanded_bytes,
                seen_series,
                Arc::clone(&bucket_name),
                &ctx,
                Some(("le", render_bound(le))),
                value,
            )?;
            if !dp.exemplars.is_empty() {
                buckets.push((le, fingerprint));
            }
        }
    }
    attach_exemplars(out, expanded_bytes, &dp.exemplars, false, |value| {
        (Arc::clone(&bucket_name), bucket_for(&buckets, value))
    })?;

    let count_name: Arc<str> = Arc::from(format!("{name}_count").as_str());
    emit_sample(
        out,
        expanded_bytes,
        seen_series,
        count_name,
        &ctx,
        None,
        stale_or(dp.flags, dp.count as f64),
    )?;
    if let Some(sum) = dp.sum {
        let sum_name: Arc<str> = Arc::from(format!("{name}_sum").as_str());
        emit_sample(
            out,
            expanded_bytes,
            seen_series,
            sum_name,
            &ctx,
            None,
            stale_or(dp.flags, sum),
        )?;
    }
    Ok(())
}

/// Sums `counts`, checked: an overflowing sum (only reachable via a
/// pathological/malicious payload — legitimate bucket counts are bounded
/// by real observation counts, never adversarially chosen near-`u64::MAX`
/// values) returns `None` rather than panicking (debug builds, where
/// `u64::sum()`'s internal `+` has overflow checks on) or silently
/// wrapping to an under-count (release builds, where it would not).
/// Shared by the classic- and exponential-histogram count-invariant checks
/// (review finding 1).
fn checked_sum(counts: impl IntoIterator<Item = u64>) -> Option<u64> {
    counts
        .into_iter()
        .try_fold(0u64, |acc, c| acc.checked_add(c))
}

/// Exponential-histogram flattening (architect plan amendment, pinned; full
/// accuracy corpus deferred to #33). For scale `s`, a positive bucket at
/// absolute index `k = positive.offset + j` has upper bound
/// `2f64.powf((k+1) as f64 * 2f64.powi(-s))`; a negative bucket at
/// `k = negative.offset + j` has upper bound
/// `-2f64.powf(k as f64 * 2f64.powi(-s))` (observations are `<= -base^k`);
/// the zero bucket's bound is `zero_threshold` (`0.0` if unset). Any
/// non-finite computed bound (overflow at coarse scale/high index) folds
/// into the `+Inf` overflow bucket rather than causing a rejection.
///
/// Same count-invariant cross-check as [`emit_histogram_point`]:
/// `derived_count = sum(bucket_counts) + zero_count`, cross-checked against
/// the reported `count` — mismatch rejects the whole data point, no
/// samples emitted.
fn emit_exponential_histogram_point(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
    seen_series: &mut HashSet<(Arc<str>, Fingerprint)>,
    name: &Arc<str>,
    base: &ScopeBase<'_>,
    dp: &ExponentialHistogramDataPoint,
) -> Result<(), LogsIngestError> {
    let unix_milli = match resolve_timestamp_ms(dp.time_unix_nano) {
        Ok(ms) => ms,
        Err(message) => {
            reject_point(out, || {
                format!(
                    "metric {}: {message}",
                    diag_snippet(name, DIAG_SNIPPET_MAX_BYTES)
                )
            });
            return Ok(());
        }
    };
    let ctx = DataPointContext::new(out, expanded_bytes, base, &dp.attributes, unix_milli)?;

    // Charge the intermediate `(bound, count)` Vec BEFORE building it
    // (issue #62). Bounded/non-multiplicative (one entry per wire bucket
    // count), but charged for completeness so no site allocates uncharged.
    let exp_bucket_charge = dp
        .positive
        .as_ref()
        .map(|b| b.bucket_counts.len())
        .unwrap_or(0)
        .saturating_add(
            dp.negative
                .as_ref()
                .map(|b| b.bucket_counts.len())
                .unwrap_or(0),
        )
        .saturating_add(1)
        .saturating_mul(EXP_BUCKET_PAIR_BYTES);
    charge_budget(expanded_bytes, exp_bucket_charge)?;

    let mut pairs = exponential_bucket_pairs(dp);
    let Some(derived_count) = checked_sum(pairs.iter().map(|(_, count)| *count)) else {
        reject_point(out, || {
            format!(
                "histogram {}: bucket counts overflow u64 while summing (rejected rather \
                 than silently wrapping/panicking)",
                diag_snippet(name, DIAG_SNIPPET_MAX_BYTES)
            )
        });
        return Ok(());
    };
    if derived_count != dp.count {
        reject_point(out, || {
            format!(
                "histogram {}: bucket counts sum to {derived_count} but count={reported}",
                diag_snippet(name, DIAG_SNIPPET_MAX_BYTES),
                reported = dp.count
            )
        });
        return Ok(());
    }

    // Non-finite bounds (scale/index overflow) fold into the `+Inf`
    // overflow bucket (architect plan) rather than being treated as a
    // distinct, unrenderable label.
    for (le, _) in pairs.iter_mut() {
        if !le.is_finite() {
            *le = f64::INFINITY;
        }
    }
    // Sorted ascending by bound, `total_cmp` rather than `partial_cmp`
    // (infallible: no NaN survives the non-finite fold above, but
    // `total_cmp` avoids ever panicking on a partial order regardless).
    pairs.sort_by(|a, b| a.0.total_cmp(&b.0));

    // Merge buckets whose *rendered* `le` collides (architect plan risk 3:
    // float rounding can map two distinct bucket bounds to the same
    // displayed label, which would otherwise emit two samples at the same
    // `(metric_name, fingerprint, timestamp)`).
    // Each entry keeps the numeric bound of its first pair beside its
    // label, for the exemplars (issue #501): the pairs it merges render the
    // same, so any of them would do.
    let mut merged: Vec<(String, f64, u64)> = Vec::with_capacity(pairs.len());
    for (le, count) in pairs {
        let label = render_bound(le);
        match merged.last_mut() {
            // Infallible: merging only regroups the same already-checked-
            // sum sequence (`derived_count` above), so this partial total
            // can never itself overflow `u64`.
            Some(last) if last.0 == label => {
                last.2 = last
                    .2
                    .checked_add(count)
                    .expect("merged total is bounded by the already-checked derived_count")
            }
            _ => merged.push((label, le, count)),
        }
    }

    let bucket_name: Arc<str> = Arc::from(format!("{name}_bucket").as_str());
    // As in [`emit_histogram_point`]: kept only when the point carries
    // exemplars.
    let mut buckets: Vec<(f64, Fingerprint)> = Vec::new();
    let mut running: u64 = 0;
    let mut emitted_inf = false;
    for (label, le, count) in &merged {
        // Infallible for the same reason as the merge step above.
        running = running
            .checked_add(*count)
            .expect("prefix sum is bounded by the already-checked total derived_count");
        let value = stale_or(dp.flags, running as f64);
        emitted_inf = label == "+Inf";
        let fingerprint = emit_sample(
            out,
            expanded_bytes,
            seen_series,
            Arc::clone(&bucket_name),
            &ctx,
            Some(("le", label.clone())),
            value,
        )?;
        if !dp.exemplars.is_empty() {
            buckets.push((*le, fingerprint));
        }
    }
    if !emitted_inf {
        // `running` already equals `derived_count` (every positive/
        // negative/zero bucket has been folded in above) — the `+Inf`
        // bucket is always present and always equals `_count` by
        // construction (architect plan invariant).
        let value = stale_or(dp.flags, running as f64);
        let fingerprint = emit_sample(
            out,
            expanded_bytes,
            seen_series,
            Arc::clone(&bucket_name),
            &ctx,
            Some(("le", "+Inf".to_string())),
            value,
        )?;
        if !dp.exemplars.is_empty() {
            buckets.push((f64::INFINITY, fingerprint));
        }
    }
    attach_exemplars(out, expanded_bytes, &dp.exemplars, false, |value| {
        (Arc::clone(&bucket_name), bucket_for(&buckets, value))
    })?;

    let count_name: Arc<str> = Arc::from(format!("{name}_count").as_str());
    emit_sample(
        out,
        expanded_bytes,
        seen_series,
        count_name,
        &ctx,
        None,
        stale_or(dp.flags, dp.count as f64),
    )?;
    if let Some(sum) = dp.sum {
        let sum_name: Arc<str> = Arc::from(format!("{name}_sum").as_str());
        emit_sample(
            out,
            expanded_bytes,
            seen_series,
            sum_name,
            &ctx,
            None,
            stale_or(dp.flags, sum),
        )?;
    }
    Ok(())
}

/// Native exponential-histogram ingest (issue #120, M7-A4): stores the data
/// point as one sparse native histogram in `hist_samples` (base metric name,
/// no `_bucket`/`_sum`/`_count` flatten), for the `Native`/`Dual` modes.
///
/// Rejects the whole data point into partial success (no sample emitted) on:
/// a zero/invalid timestamp; an [`ExpReject`](crate::protocols::otlp_exp_histogram::ExpReject)
/// from the OTLP→[`NativeHistogram`](pulsus_model::NativeHistogram) conversion
/// (scale, overflow, or the aggregate count-equality cross-check); or a
/// failed A3 `validate()` at the seam. The `#62` allocation budget is charged
/// **before** the `NativeHistogram`/`LabelSet` are materialized.
fn emit_native_exponential_histogram(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
    seen_series: &mut HashSet<(Arc<str>, Fingerprint)>,
    name: &Arc<str>,
    base: &ScopeBase<'_>,
    dp: &ExponentialHistogramDataPoint,
) -> Result<(), LogsIngestError> {
    let unix_milli = match resolve_timestamp_ms(dp.time_unix_nano) {
        Ok(ms) => ms,
        Err(message) => {
            reject_point(out, || {
                format!(
                    "metric {}: {message}",
                    diag_snippet(name, DIAG_SNIPPET_MAX_BYTES)
                )
            });
            return Ok(());
        }
    };

    // Charge the native path's expanded output BEFORE materializing anything
    // (issue #62 — do not worsen the pre-existing undercount): the fixed row
    // floor, the per-scope base pairs the one sample clones (`base.charge`),
    // this data point's own attributes, and a bounded per-wire-bucket floor
    // for the span/delta arrays the conversion allocates. Allocation-free;
    // aborts here before the `NativeHistogram`/`LabelSet` are built.
    let dp_attr_charge = attrs_budget_charge(&dp.attributes);
    let bucket_len = dp
        .positive
        .as_ref()
        .map(|b| b.bucket_counts.len())
        .unwrap_or(0)
        .saturating_add(
            dp.negative
                .as_ref()
                .map(|b| b.bucket_counts.len())
                .unwrap_or(0),
        );
    let native_charge = SAMPLE_ROW_OVERHEAD
        .saturating_add(base.charge)
        .saturating_add(dp_attr_charge)
        .saturating_add(bucket_len.saturating_mul(EXP_BUCKET_PAIR_BYTES));
    charge_budget(expanded_bytes, native_charge)?;

    // Convert (checked; includes the aggregate count-equality cross-check),
    // then A3 `validate()` at the seam — either failure rejects the point.
    let histogram = match to_native_histogram(dp) {
        Ok(histogram) => histogram,
        Err(reject) => {
            reject_point(out, || {
                format!(
                    "metric {}: {reject}",
                    diag_snippet(name, DIAG_SNIPPET_MAX_BYTES)
                )
            });
            return Ok(());
        }
    };
    if let Err(err) = histogram.validate() {
        reject_point(out, || {
            format!(
                "metric {}: invalid native histogram: {err}",
                diag_snippet(name, DIAG_SNIPPET_MAX_BYTES)
            )
        });
        return Ok(());
    }

    // One sample per data point, labeled exactly as a float sample of the
    // same data point would be (no synthetic `le`/`quantile` — the native
    // form carries no per-bucket label).
    let ctx = DataPointContext::new(out, expanded_bytes, base, &dp.attributes, unix_milli)?;
    let labels = LabelSet::from_verbatim(ctx.base_labels);
    let fingerprint = series_fingerprint(name, &labels);

    if seen_series.insert((Arc::clone(name), fingerprint)) {
        out.series.push(SeriesRef {
            metric_name: Arc::clone(name),
            fingerprint,
            labels,
        });
    }
    out.hist_samples.push(HistogramPoint {
        metric_name: Arc::clone(name),
        fingerprint,
        unix_milli,
        histogram,
    });
    attach_exemplars(out, expanded_bytes, &dp.exemplars, true, |_| {
        (Arc::clone(name), fingerprint)
    })
}

/// Builds the raw `(bound, count)` pairs for one exponential-histogram data
/// point — positive buckets, negative buckets, then the zero bucket
/// (unconditionally, even when `zero_count == 0`: it contributes nothing to
/// the cumulative sum in that case, keeping the invariant check simple and
/// total). Bounds are *not yet* folded to `+Inf` or sorted — that is
/// [`emit_exponential_histogram_point`]'s job, shared with the sum used for
/// the count-invariant check.
fn exponential_bucket_pairs(dp: &ExponentialHistogramDataPoint) -> Vec<(f64, u64)> {
    let mut pairs = Vec::new();
    if let Some(positive) = &dp.positive {
        for (j, &count) in positive.bucket_counts.iter().enumerate() {
            let k = bucket_index(positive.offset, j);
            pairs.push((exponential_upper_bound(k, dp.scale), count));
        }
    }
    if let Some(negative) = &dp.negative {
        for (j, &count) in negative.bucket_counts.iter().enumerate() {
            let k = bucket_index(negative.offset, j);
            pairs.push((exponential_lower_bound_negated(k, dp.scale), count));
        }
    }
    pairs.push((dp.zero_threshold, dp.zero_count));
    pairs
}

/// Widens `offset + j` (a bucket array index) to `i64` via checked/
/// saturating arithmetic — review finding 3: `j` never remotely approaches
/// `i64::MAX` in practice (bucket arrays are bounded by the 64 MiB
/// decompressed-body cap), but an adversarial/pathological `offset` near
/// `i32::MAX`/`MIN` combined with a crafted `j` must saturate rather than
/// wrap or panic. A saturated `k` still folds correctly: it feeds
/// [`exponential_upper_bound`]/[`exponential_lower_bound_negated`], whose
/// own overflow guard folds an extreme `k` to the `+Inf` bucket exactly
/// like a legitimate coarse-scale overflow.
fn bucket_index(offset: i32, j: usize) -> i64 {
    let j = i64::try_from(j).unwrap_or(i64::MAX);
    i64::from(offset).saturating_add(j)
}

/// `2f64.powi(-scale)` — the `2^-scale` factor inside the exponential-
/// histogram base formula (`base = 2^(2^-scale)`, both bound fns below).
/// `scale.checked_neg()` guards the one case unary negation on an `i32`
/// can overflow: `scale == i32::MIN` (legal on the wire — `scale` is a
/// `sint32`, no range restriction per the OTLP spec). That case is
/// mathematically `2^(2^31)` — astronomically large — so it maps directly
/// to `f64::INFINITY` rather than panicking on the negation (review
/// finding 3: no panic on any wire `scale` value). A resulting `0.0 *
/// f64::INFINITY` multiplication downstream (when `k`/`k+1` is exactly
/// `0`) produces `NaN`, not a panic — `NaN.is_finite()` is `false`, so the
/// caller's existing non-finite fold still routes it to the `+Inf`
/// overflow bucket correctly.
fn scale_factor(scale: i32) -> f64 {
    match scale.checked_neg() {
        Some(neg_scale) => 2f64.powi(neg_scale),
        None => f64::INFINITY,
    }
}

/// Positive-side upper bound of absolute bucket index `k` at `scale`:
/// `2f64.powf((k+1) as f64 * 2f64.powi(-scale))` (architect plan, pinned).
/// `k.checked_add(1)` guards the one integer operation in this expression
/// that could overflow (review finding 3); the `f64` arithmetic that
/// follows never panics — `powf`/`powi` saturate to `f64::INFINITY`/`0.0`
/// on overflow/underflow — so an overflowing `k + 1` folds directly to the
/// same `+Inf` outcome a legitimate coarse-scale overflow already produces
/// (this fn's caller's non-finite fold), rather than panicking.
fn exponential_upper_bound(index: i64, scale: i32) -> f64 {
    match index.checked_add(1) {
        Some(k_plus_one) => 2f64.powf(k_plus_one as f64 * scale_factor(scale)),
        None => f64::INFINITY,
    }
}

/// Negative-side bound of absolute bucket index `k` at `scale`, mirrored
/// and negated: `-2f64.powf(k as f64 * 2f64.powi(-scale))` — observations
/// in this bucket are `<= -base^k` (architect plan, pinned). No integer
/// addition here (unlike the positive-side `k + 1`), so the only overflow
/// guard needed is [`scale_factor`]'s — `k as f64` and the `f64`
/// operations that follow cannot panic.
fn exponential_lower_bound_negated(k: i64, scale: i32) -> f64 {
    -(2f64.powf(k as f64 * scale_factor(scale)))
}

/// Summary mapping (architect plan table): one `{name}` sample per
/// quantile (labeled with the synthetic `quantile` pair), plus `{name}_sum`
/// and `{name}_count` (both unconditional — `SummaryDataPoint::sum`/
/// `count` are non-optional on the wire, unlike a histogram's `sum`).
fn emit_summary_point(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
    seen_series: &mut HashSet<(Arc<str>, Fingerprint)>,
    name: &Arc<str>,
    base: &ScopeBase<'_>,
    dp: &SummaryDataPoint,
) -> Result<(), LogsIngestError> {
    let unix_milli = match resolve_timestamp_ms(dp.time_unix_nano) {
        Ok(ms) => ms,
        Err(message) => {
            reject_point(out, || {
                format!(
                    "metric {}: {message}",
                    diag_snippet(name, DIAG_SNIPPET_MAX_BYTES)
                )
            });
            return Ok(());
        }
    };
    let ctx = DataPointContext::new(out, expanded_bytes, base, &dp.attributes, unix_milli)?;

    for qv in &dp.quantile_values {
        emit_sample(
            out,
            expanded_bytes,
            seen_series,
            Arc::clone(name),
            &ctx,
            Some(("quantile", render_bound(qv.quantile))),
            stale_or(dp.flags, qv.value),
        )?;
    }

    let sum_name: Arc<str> = Arc::from(format!("{name}_sum").as_str());
    emit_sample(
        out,
        expanded_bytes,
        seen_series,
        sum_name,
        &ctx,
        None,
        stale_or(dp.flags, dp.sum),
    )?;
    let count_name: Arc<str> = Arc::from(format!("{name}_count").as_str());
    emit_sample(
        out,
        expanded_bytes,
        seen_series,
        count_name,
        &ctx,
        None,
        stale_or(dp.flags, dp.count as f64),
    )?;
    Ok(())
}

/// Builds one sample's final `LabelSet` (the data point's already-resolved
/// labels ⊕ an optional synthetic `le`/`quantile` pair), fingerprints it,
/// registers the `(metric_name, fingerprint)` series (deduped) and pushes
/// the sample.
///
/// The extra pair is `Set` **without** sanitization, exactly as `addLabels`
/// does (`helper.go:485-495 @ v3.13.0`) — `le` and `quantile` are already
/// valid label names, and the reference does not re-run the namer over
/// them.
fn emit_sample(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
    seen_series: &mut HashSet<(Arc<str>, Fingerprint)>,
    metric_name: Arc<str>,
    ctx: &DataPointContext,
    extra: Option<(&str, String)>,
    value: f64,
) -> Result<Fingerprint, LogsIngestError> {
    // Charge this sample's expanded output BEFORE materializing its
    // `LabelSet` (issue #62): the fixed row floor, the per-scope base
    // pairs it clones (`base_charge`, O(1) read — no re-walk), its own
    // attributes (`dp_attr_charge`), and the optional synthetic
    // `le`/`quantile` pair. Allocation-free; a pathological fan-out aborts
    // here before a single pair set is cloned.
    let extra_len = extra.as_ref().map(|(k, v)| k.len() + v.len()).unwrap_or(0);
    charge_budget(
        expanded_bytes,
        SAMPLE_ROW_OVERHEAD + ctx.base_charge + ctx.dp_attr_charge + extra_len,
    )?;

    let mut pairs = ctx.base_labels.clone();
    if let Some((key, value)) = extra {
        match pairs.iter_mut().find(|(k, _)| k == key) {
            Some(slot) => slot.1 = value,
            None => pairs.push((key.to_string(), value)),
        }
    }
    // Keys are already final (sanitized, merged and deduplicated by
    // `build_attribute_labels`), so the canonicalize-and-pick-a-winner rule
    // of `from_normalized` must NOT run here — it would re-resolve
    // collisions the reference has already merged with `;`.
    let labels = LabelSet::from_verbatim(pairs);
    let fingerprint = series_fingerprint(&metric_name, &labels);

    if seen_series.insert((Arc::clone(&metric_name), fingerprint)) {
        out.series.push(SeriesRef {
            metric_name: Arc::clone(&metric_name),
            fingerprint,
            labels,
        });
    }
    out.samples.push(MetricPoint {
        metric_name,
        fingerprint,
        unix_milli: ctx.unix_milli,
        value,
    });
    Ok(fingerprint)
}

/// The most characters an exemplar's ids and filtered attributes may come
/// to before the attributes are dropped (the reference's OTLP translator,
/// `getPromExemplars`).
const MAX_EXEMPLAR_RUNES: usize = 128;

/// Converts a data point's exemplars and attaches each to the series
/// `series_for` names for its value (issue #501). Each is charged from its
/// wire form before anything of it is converted; one with no value or a
/// time [`resolve_timestamp_ms`] refuses is dropped on its own, and its data
/// point is unaffected.
///
/// Called only once the data point's samples are stored, so a rejected data
/// point keeps none of its exemplars.
fn attach_exemplars(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
    exemplars: &[Exemplar],
    histogram: bool,
    series_for: impl Fn(f64) -> (Arc<str>, Fingerprint),
) -> Result<(), LogsIngestError> {
    for ex in exemplars {
        charge_budget(expanded_bytes, exemplar_charge(ex))?;
        let Ok(unix_milli) = resolve_timestamp_ms(ex.time_unix_nano) else {
            continue;
        };
        let value = match ex.value {
            Some(exemplar::Value::AsDouble(v)) => v,
            Some(exemplar::Value::AsInt(i)) => i as f64,
            None => continue,
        };
        // Any length but the id's own is stored as absent.
        let trace_id = <[u8; 16]>::try_from(ex.trace_id.as_slice()).unwrap_or([0; 16]);
        let span_id = <[u8; 8]>::try_from(ex.span_id.as_slice()).unwrap_or([0; 8]);
        let has_trace = trace_id != [0; 16];
        let has_span = span_id != [0; 8];

        // The ids count as their label name plus their hex text; every
        // attribute counts its key and rendered value, in characters.
        let mut runes = 0usize;
        if has_trace {
            runes += "trace_id".len() + 32;
        }
        if has_span {
            runes += "span_id".len() + 16;
        }
        let mut pairs: Vec<(String, String)> = Vec::new();
        for kv in &ex.filtered_attributes {
            runes = runes.saturating_add(kv.key.chars().count());
            if runes > MAX_EXEMPLAR_RUNES {
                break;
            }
            let rendered = any_value_to_string(kv.value.as_ref());
            runes = runes.saturating_add(rendered.chars().count());
            if runes > MAX_EXEMPLAR_RUNES {
                break;
            }
            // An attribute named for an id yields to the id it names.
            if (has_trace && kv.key == "trace_id") || (has_span && kv.key == "span_id") {
                continue;
            }
            pairs.push((kv.key.clone(), rendered));
        }
        if runes > MAX_EXEMPLAR_RUNES {
            pairs.clear();
        }

        let (metric_name, fingerprint) = series_for(value);
        out.exemplars.push(ExemplarPoint {
            metric_name,
            fingerprint,
            unix_milli,
            value,
            trace_id,
            span_id,
            labels: LabelSet::from_verbatim(pairs),
            histogram,
        });
    }
    Ok(())
}

/// The series of the first bucket whose bound `value` does not exceed,
/// tested against every bucket in bucket order; the last bucket, the
/// `+Inf` one, when none. `buckets` is never empty: every stored histogram
/// has at least one `_bucket` series.
fn bucket_for(buckets: &[(f64, Fingerprint)], value: f64) -> Fingerprint {
    buckets
        .iter()
        // `!(value > le)`: a NaN value is not above any bound.
        .find(|(le, _)| value.partial_cmp(le) != Some(std::cmp::Ordering::Greater))
        .or(buckets.last())
        .map(|(_, fingerprint)| *fingerprint)
        .expect("a stored histogram has at least one bucket series")
}

/// `addResourceTargetInfo` (`helper.go:498-605 @ v3.13.0`): the resource
/// attributes the metric series no longer carry, published as their own
/// `target_info` series.
///
/// Skipped when the resource carries nothing but the three identifying
/// attributes (`:509-519`) and when neither `job` nor `instance` was
/// derived (`:548-558`). One sample of value `1` at `earliest`, then every
/// `interval` while strictly before `latest`, then one at `latest`
/// (`:574-604`) — so a zero-width span emits exactly one.
///
/// Two deliberate departures from the reference, both ledgered:
/// [`MAX_TARGET_INFO_SAMPLES`] bounds the emission, and the span is taken
/// over accepted data points only (see [`accepted_span`]).
#[allow(clippy::too_many_arguments)]
fn emit_target_info(
    out: &mut ParsedMetrics,
    expanded_bytes: &mut usize,
    seen_series: &mut HashSet<(Arc<str>, Fingerprint)>,
    seen_metadata: &mut HashSet<SeenDescriptor>,
    seen_target_info: &mut HashSet<(Fingerprint, i64)>,
    resource_attrs: &[KeyValue],
    resource_pairs: &[(String, String)],
    label_namer: LabelNamer,
    settings: MetricIngestSettings,
    span: (i64, i64),
    now_ns: i64,
) -> Result<(), LogsIngestError> {
    // "If we only have job + instance, then target_info isn't useful"
    // (`helper.go:509-519`). Counted the reference's way: total attributes
    // minus the identifying ones that are present.
    let identifying_present = IDENTIFYING_RESOURCE_ATTRS
        .iter()
        .filter(|key| resource_attrs.iter().any(|kv| kv.key == **key))
        .count();
    if resource_attrs.len() <= identifying_present {
        return Ok(());
    }

    // The whole resource attribute set is charged exactly once here, right
    // before it is materialized — the charge a sample used to carry before
    // issue #461 stopped cloning resource attributes into every sample.
    charge_budget(expanded_bytes, attrs_budget_charge(resource_attrs))?;

    // `target_info` is resource-level and carries no scope labels
    // (`helper.go:539-544`), so the scope pairs are deliberately empty.
    let mut collisions = 0u64;
    let pairs = build_attribute_labels(
        resource_attrs,
        IDENTIFYING_RESOURCE_ATTRS,
        &label_namer,
        resource_pairs,
        &[],
        &mut collisions,
    )?;
    out.collisions += collisions;

    let has_identifier = pairs
        .iter()
        .any(|(name, _)| name == "job" || name == "instance");
    if !has_identifier {
        return Ok(());
    }

    let (earliest, latest) = span;
    let interval = settings.target_info_interval_ms();
    // The loop emits at `earliest`, `earliest + interval`, … while strictly
    // before `latest`; the final sample lands on `latest`.
    let before_latest = if latest > earliest {
        ((latest - earliest - 1) / interval) + 1
    } else {
        0
    };
    let sample_count = usize::try_from(before_latest)
        .unwrap_or(usize::MAX)
        .saturating_add(1);
    if sample_count > MAX_TARGET_INFO_SAMPLES {
        return Err(LogsIngestError::OversizeMessage {
            field: "target_info samples for one ResourceMetrics",
            limit: MAX_TARGET_INFO_SAMPLES,
            actual: sample_count,
        });
    }

    let labels = LabelSet::from_verbatim(pairs);
    charge_budget(
        expanded_bytes,
        sample_count.saturating_mul(SAMPLE_ROW_OVERHEAD.saturating_add(labels_byte_len(&labels))),
    )?;

    let name: Arc<str> = Arc::from(TARGET_INFO_METRIC_NAME);
    let descriptor = MetricMetadata {
        metric_name: Arc::clone(&name),
        metric_type: "gauge".to_string(),
        help: TARGET_INFO_HELP.to_string(),
        unit: String::new(),
        updated_ns: now_ns,
    };
    if seen_metadata.insert(seen_descriptor(&descriptor)) {
        out.metadata.push(descriptor);
    }

    let fingerprint = series_fingerprint(&name, &labels);
    if seen_series.insert((Arc::clone(&name), fingerprint)) {
        out.series.push(SeriesRef {
            metric_name: Arc::clone(&name),
            fingerprint,
            labels,
        });
    }

    let mut unix_milli = earliest;
    while unix_milli < latest {
        if seen_target_info.insert((fingerprint, unix_milli)) {
            out.samples.push(MetricPoint {
                metric_name: Arc::clone(&name),
                fingerprint,
                unix_milli,
                value: 1.0,
            });
        }
        unix_milli = unix_milli.saturating_add(interval);
    }
    if seen_target_info.insert((fingerprint, latest)) {
        out.samples.push(MetricPoint {
            metric_name: name,
            fingerprint,
            unix_milli: latest,
            value: 1.0,
        });
    }
    Ok(())
}

/// `Σ (key + value)` over a built [`LabelSet`] — the per-`target_info`
/// sample label cost, charged before those samples are materialized.
fn labels_byte_len(labels: &LabelSet) -> usize {
    labels.iter().fold(0usize, |acc, (k, v)| {
        acc.saturating_add(k.len()).saturating_add(v.len())
    })
}

/// Renders an OTLP attribute's `AnyValue` to its stored label-value form:
/// a string value verbatim; a scalar (bool/int/double) via `Display`; an
/// array/kvlist via `serde_json`; bytes as base64. Absent (`None`) or an
/// entirely unspecified `AnyValue` both render as `""`.
///
/// Duplicated from `otlp_logs::any_value_to_string` rather than shared:
/// `otlp_logs.rs` is a frozen, out-of-scope file for this parser, the same
/// precedent `otlp_logs::base64_encode`'s own doc comment already
/// establishes for this crate. `pub(crate)` so
/// [`crate::protocols::prom_metric_name::job_and_instance`] renders
/// `service.name` the identical way.
pub(crate) fn any_value_to_string(value: Option<&AnyValue>) -> String {
    let Some(value) = value.and_then(|v| v.value.as_ref()) else {
        return String::new();
    };
    match value {
        Value::StringValue(s) => s.clone(),
        Value::BoolValue(b) => b.to_string(),
        Value::IntValue(i) => i.to_string(),
        Value::DoubleValue(d) => d.to_string(),
        Value::ArrayValue(_) | Value::KvlistValue(_) => {
            serde_json::to_string(&any_value_to_json(value)).expect(
                "a JSON value tree built only from strings/numbers/bools/arrays/objects \
                 cannot fail to serialize",
            )
        }
        Value::BytesValue(bytes) => base64_encode(bytes),
        // Profiling-signal-only reference; non-profiling receivers treat
        // its presence as a non-fatal issue and process the value as
        // absent/empty (mirrors `otlp_logs::any_value_to_string`).
        Value::StringValueStrindex(_) => String::new(),
    }
}

/// Recursively renders an `AnyValue`'s `value` oneof to a `serde_json`
/// tree, used for the array/kvlist branch of [`any_value_to_string`].
fn any_value_to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::StringValue(s) => serde_json::Value::String(s.clone()),
        Value::BoolValue(b) => serde_json::Value::Bool(*b),
        Value::IntValue(i) => serde_json::Value::Number((*i).into()),
        Value::DoubleValue(d) => serde_json::Number::from_f64(*d)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::ArrayValue(array) => serde_json::Value::Array(
            array
                .values
                .iter()
                .map(|value| {
                    value
                        .value
                        .as_ref()
                        .map(any_value_to_json)
                        .unwrap_or(serde_json::Value::Null)
                })
                .collect(),
        ),
        Value::KvlistValue(kvlist) => {
            let mut map = serde_json::Map::with_capacity(kvlist.values.len());
            for entry in &kvlist.values {
                let rendered = entry
                    .value
                    .as_ref()
                    .and_then(|v| v.value.as_ref())
                    .map(any_value_to_json)
                    .unwrap_or(serde_json::Value::Null);
                map.insert(entry.key.clone(), rendered);
            }
            serde_json::Value::Object(map)
        }
        Value::BytesValue(bytes) => serde_json::Value::String(base64_encode(bytes)),
        Value::StringValueStrindex(_) => serde_json::Value::Null,
    }
}

/// Minimal RFC 4648 standard base64 encoder (with padding), duplicated from
/// `otlp_logs::base64_encode` for the same reason (see that fn's doc
/// comment): `pulsus-write` does not depend on `pulsus-server`, and
/// `otlp_logs.rs` is out of scope for this issue.
fn base64_encode(input: &[u8]) -> String {
    const CHARS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied();
        let b2 = chunk.get(2).copied();
        let bits =
            (u32::from(b0) << 16) | (u32::from(b1.unwrap_or(0)) << 8) | u32::from(b2.unwrap_or(0));
        out.push(CHARS[((bits >> 18) & 0x3F) as usize] as char);
        out.push(CHARS[((bits >> 12) & 0x3F) as usize] as char);
        out.push(if b1.is_some() {
            CHARS[((bits >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if b2.is_some() {
            CHARS[(bits & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Resolves a data point's `time_unix_nano` into `unix_milli` (truncating
/// integer division — ns is non-negative on the wire, docs/schemas.md
/// "verbatim at millisecond precision"). `Err` when `time_unix_nano == 0`
/// (task-manager resolution: a metric sample with no timestamp is
/// malformed, unlike a log record's `now_ns` fallback) or when the
/// resulting day falls outside the supported storage range (before
/// 1970-01-01 or after 2106-02-06, day 49_709): `metric_samples` /
/// `metric_hist_samples` partition on
/// `toDate(fromUnixTimestamp64Milli(unix_milli), 'UTC')` (issue #126, mirroring
/// #8's log/trace-path fix), so a day past the `Date` range would
/// silently orphan the sample into the wrong partition — and their
/// delete-TTL evaluates `intDiv(unix_milli, 1000)` in the 32-bit
/// `DateTime` domain (issue #137, mirroring #131's trace fix), so a day
/// in `49_710..=65_535` would partition correctly but exceed `u32::MAX`
/// in the TTL seconds arithmetic. Both are a per-point rejection (partial
/// success), not a whole-request failure.
///
/// The division-then-cast is infallible: `u64::MAX / 1_000_000 <
/// i64::MAX`, so any `u64` nanosecond value converts without truncation or
/// overflow once divided down to milliseconds.
fn resolve_timestamp_ms(time_unix_nano: u64) -> Result<i64, String> {
    if time_unix_nano == 0 {
        return Err("data point has time_unix_nano == 0".to_string());
    }
    let millis = time_unix_nano / 1_000_000;
    let millis = i64::try_from(millis)
        .expect("u64::MAX / 1_000_000 fits in i64 (see this fn's doc comment)");
    if Date::start_of_day_utc_ms_datetime_safe(millis).is_none() {
        return Err(format!(
            "data point timestamp {millis}ms is outside the supported storage time range \
             (1970-01-01 to 2106-02-06 UTC)"
        ));
    }
    Ok(millis)
}

/// `NumberDataPoint::value`'s `AsDouble`/`AsInt` union: `AsDouble` verbatim,
/// `AsInt` cast to `f64` (architect plan: precision loss beyond 2^53
/// accepted, matches Prometheus's own `float64` sample model). `None`
/// (neither oneof variant set) is an invalid data point per the OTLP spec's
/// own doc comment ("considered invalid when one of the recognized value
/// fields is not present") — the caller rejects it, unless the point is
/// flagged no-recorded-value, which makes it the stale marker.
fn resolve_number_value(value: Option<&number_data_point::Value>) -> Option<f64> {
    match value {
        Some(number_data_point::Value::AsDouble(d)) => Some(*d),
        // `AsInt` beyond +/-2^53 loses integer exactness on this cast —
        // documented, accepted (architect plan).
        Some(number_data_point::Value::AsInt(i)) => Some(*i as f64),
        None => None,
    }
}

/// `true` when `flags` carries `DataPointFlags::NoRecordedValueMask`
/// (Prometheus's staleness marker equivalent).
fn is_stale(flags: u32) -> bool {
    flags & DataPointFlags::NoRecordedValueMask as u32 != 0
}

/// `value` unless `flags` marks the data point stale, in which case the
/// canonical stale-NaN bit pattern ([`STALE_NAN_BITS`]) is substituted
/// (architect plan: "for histograms: `_sum`, `_count`, and every bucket" —
/// every sample this fn backs, on any stale-flagged data point).
fn stale_or(flags: u32, value: f64) -> f64 {
    if is_stale(flags) {
        f64::from_bits(STALE_NAN_BITS)
    } else {
        value
    }
}

/// Renders a bound (`le` or `quantile`) via Rust's `f64` `Display`
/// (`format!("{value}")`) — the shortest round-trip decimal, never
/// scientific notation, which is bit-for-bit what Go's
/// `strconv.FormatFloat(v, 'f', -1, 64)` produces (the OpenTelemetry
/// collector's `prometheusremotewrite` exporter's own rendering rule).
/// Fingerprint-identity critical (architect plan risk 1): any drift here
/// silently corrupts label resolution against a value written by a real
/// collector. Any non-finite value (the exponential-histogram overflow
/// fold) renders as the literal string `"+Inf"`, matching Prometheus's own
/// bucket label.
fn render_bound(value: f64) -> String {
    if value.is_finite() {
        format!("{value}")
    } else {
        "+Inf".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, InstrumentationScope, KeyValueList};
    use opentelemetry_proto::tonic::metrics::v1::exponential_histogram_data_point::Buckets;
    use opentelemetry_proto::tonic::metrics::v1::{
        ExponentialHistogram, Gauge, Histogram, ResourceMetrics, Sum, Summary,
        summary_data_point::ValueAtQuantile,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;

    /// Test shim (issue #120): every pre-A4 test asserts the default
    /// `Classic` mode, so this local `parse` shadows the glob-imported
    /// [`super::parse`] to keep those call sites byte-identical. The
    /// native/dual/collision tests below call `super::parse` with explicit
    /// [`MetricIngestSettings`].
    fn parse(
        req: &ExportMetricsServiceRequest,
        now_ns: i64,
    ) -> Result<ParsedMetrics, LogsIngestError> {
        super::parse(req, now_ns, MetricIngestSettings::default())
    }

    /// The reference OTLP defaults with one exponential-histogram mode
    /// substituted (issue #120's axis, unchanged by issue #461).
    fn hist_settings(exp_histogram_mode: ExpHistogramMode) -> MetricIngestSettings {
        MetricIngestSettings {
            exp_histogram_mode,
            ..MetricIngestSettings::default()
        }
    }

    fn kv(key: &str, value: Value) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue { value: Some(value) }),
            key_strindex: 0,
        }
    }

    fn request(resource_metrics: Vec<ResourceMetrics>) -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest { resource_metrics }
    }

    fn scope_metrics(metrics: Vec<Metric>) -> ScopeMetrics {
        ScopeMetrics {
            scope: None,
            metrics,
            schema_url: String::new(),
        }
    }

    fn one_metric_request(
        resource: Option<Resource>,
        metric: Metric,
    ) -> ExportMetricsServiceRequest {
        request(vec![ResourceMetrics {
            resource,
            scope_metrics: vec![scope_metrics(vec![metric])],
            schema_url: String::new(),
        }])
    }

    /// A unit-LESS gauge: issue #461's namer appends `_ratio` to a
    /// `unit == "1"` gauge and a unit token to every other unit, so this
    /// helper carries no unit and its names survive translation verbatim.
    /// The suffix rules have their own coverage in
    /// `protocols::prom_metric_name` and in the captured corpus
    /// (`tests/otlp_prom_translation.rs`).
    fn gauge_metric(name: &str, dp: NumberDataPoint) -> Metric {
        Metric {
            name: name.to_string(),
            description: "a gauge".to_string(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![dp],
            })),
        }
    }

    fn number_dp(time_unix_nano: u64, value: f64, attributes: Vec<KeyValue>) -> NumberDataPoint {
        NumberDataPoint {
            attributes,
            start_time_unix_nano: 0,
            time_unix_nano,
            exemplars: vec![],
            flags: 0,
            value: Some(number_data_point::Value::AsDouble(value)),
        }
    }

    // -- parse: empty / pure -------------------------------------------

    #[test]
    fn parse_of_empty_request_returns_empty_output() {
        let out = parse(&request(vec![]), 1_000).expect("within the expansion budget");
        assert_eq!(out, ParsedMetrics::default());
    }

    #[test]
    fn parse_is_a_pure_function_of_its_arguments() {
        let req = one_metric_request(
            None,
            gauge_metric("up", number_dp(1_700_000_000_000_000_000, 1.0, vec![])),
        );
        let a = parse(&req, 42).expect("within the expansion budget");
        let b = parse(&req, 42).expect("within the expansion budget");
        assert_eq!(a, b);
    }

    // -- decode -----------------------------------------------------------

    #[test]
    fn decode_rejects_malformed_bytes() {
        let err = decode(b"\xFF\xFF\xFF not a protobuf message").unwrap_err();
        assert!(matches!(err, LogsIngestError::Decode(_)));
    }

    #[test]
    fn decode_round_trips_an_encoded_request() {
        let req = one_metric_request(None, gauge_metric("up", number_dp(1, 1.0, vec![])));
        let bytes = req.encode_to_vec();
        let decoded = decode(&bytes).expect("valid protobuf decodes");
        assert_eq!(decoded, req);
    }

    // -- gauge / sum --------------------------------------------------

    #[test]
    fn gauge_data_point_flattens_to_one_sample_named_verbatim() {
        let req = one_metric_request(
            None,
            gauge_metric(
                "cpu_usage",
                number_dp(
                    1_700_000_000_000_000_000,
                    0.5,
                    vec![kv("host", Value::StringValue("a".into()))],
                ),
            ),
        );
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(out.samples.len(), 1);
        assert_eq!(&*out.samples[0].metric_name, "cpu_usage");
        assert_eq!(out.samples[0].value, 0.5);
        assert_eq!(out.samples[0].unix_milli, 1_700_000_000_000);
        assert_eq!(out.series.len(), 1);
        assert_eq!(out.series[0].labels.get("host"), Some("a"));
        assert_eq!(out.metadata.len(), 1);
        assert_eq!(&*out.metadata[0].metric_name, "cpu_usage");
        assert_eq!(out.metadata[0].metric_type, "gauge");
        assert_eq!(out.metadata[0].updated_ns, 0);
    }

    /// T6 of query plan 5.
    #[test]
    fn a_reserved_name_refuses_the_request() {
        let point = || number_dp(1_700_000_000_000_000_000, 1.0, vec![]);
        let parsed = |metrics: Vec<Metric>| {
            let sent = request(vec![ResourceMetrics {
                resource: None,
                scope_metrics: vec![scope_metrics(metrics)],
                schema_url: String::new(),
            }]);
            parse(&sent, 0)
        };
        let with = |data: metric::Data| Metric {
            data: Some(data),
            ..gauge_metric("costql:legacy", point())
        };
        let histogram = metric::Data::Histogram(Histogram {
            data_points: vec![],
            aggregation_temporality: 2,
        });
        let described = metric::Data::Gauge(Gauge {
            data_points: vec![],
        });
        for refused in [
            gauge_metric("costql:legacy", point()),
            with(histogram),
            with(described),
        ] {
            let refused = parsed(vec![gauge_metric("up", point()), refused]);
            let message = refused.expect_err("it is refused").to_string();
            assert_eq!(
                message,
                "metric name costql:legacy is reserved for cost names"
            );
        }
        let long = format!("costql:{}", "x".repeat(993));
        let refused = parsed(vec![gauge_metric(&long, point())]);
        let message = refused.expect_err("it is refused").to_string();
        let start = &long[..DIAG_SNIPPET_MAX_BYTES];
        let expected =
            format!("metric name {start}…[872 bytes truncated] is reserved for cost names");
        assert_eq!(message, expected);

        let stored = parsed(vec![gauge_metric("costql.legacy", point())]);
        let stored = stored.expect("it is stored");
        assert_eq!(&*stored.samples[0].metric_name, "costql_legacy");
    }

    #[test]
    fn sum_monotonic_metadata_type_is_counter() {
        let metric = Metric {
            name: "requests_total".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![number_dp(1, 1.0, vec![])],
                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                is_monotonic: true,
            })),
        };
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.metadata[0].metric_type, "counter");
    }

    #[test]
    fn sum_non_monotonic_metadata_type_is_gauge() {
        let metric = Metric {
            name: "queue_size".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![number_dp(1, 1.0, vec![])],
                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                is_monotonic: false,
            })),
        };
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.metadata[0].metric_type, "gauge");
    }

    #[test]
    fn sum_delta_temporality_rejects_every_data_point() {
        let metric = Metric {
            name: "requests_total".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![number_dp(1, 1.0, vec![]), number_dp(2, 2.0, vec![])],
                aggregation_temporality: AggregationTemporality::Delta as i32,
                is_monotonic: true,
            })),
        };
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 2);
        // The exact bytes: they are published by
        // docs/benchmarks/metrics-differential-ledger.md's
        // `otlp-delta-partial-success` row, so the row and the wire cannot
        // drift apart unnoticed.
        assert_eq!(
            out.rejected_message.as_deref(),
            Some("metric requests_total: delta temporality is not ingested; send cumulative")
        );
        assert!(out.samples.is_empty());
        // Metadata is still registered (type is knowable independent of
        // temporality support).
        assert_eq!(out.metadata.len(), 1);
    }

    #[test]
    fn number_data_point_with_zero_timestamp_is_rejected_as_partial_success() {
        let req = one_metric_request(None, gauge_metric("up", number_dp(0, 1.0, vec![])));
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
    }

    #[test]
    fn number_data_point_at_the_last_datetime_safe_day_is_accepted() {
        // Day 49_709 = 2106-02-06, the last UTC day fully inside the
        // 32-bit DateTime domain the metric delete-TTL evaluates in
        // (issue #137). Last ms within it (4_294_943_999_999) at ns scale.
        let ns: u64 = 4_294_943_999_999_000_000;
        let req = one_metric_request(None, gauge_metric("up", number_dp(ns, 1.0, vec![])));
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 0);
        assert_eq!(out.samples.len(), 1);
        assert_eq!(out.samples[0].unix_milli, 4_294_943_999_999);
    }

    #[test]
    fn number_data_point_at_the_first_datetime_unsafe_day_is_rejected_as_partial_success() {
        // Day 49_710 = 2106-02-07: partitions correctly (inside the u16
        // `Date` range) but its TTL seconds value exceeds u32::MAX — before
        // issue #137 this point was accepted with a wrap-prone timestamp.
        let ns: u64 = 4_294_944_000_000_000_000;
        let req = one_metric_request(None, gauge_metric("up", number_dp(ns, 1.0, vec![])));
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
        assert!(
            out.rejected_message.as_deref().unwrap().contains(
                "outside the supported storage time range (1970-01-01 to 2106-02-06 UTC)"
            )
        );
    }

    #[test]
    fn number_data_point_with_no_value_field_is_rejected() {
        let dp = NumberDataPoint {
            attributes: vec![],
            start_time_unix_nano: 0,
            time_unix_nano: 1,
            exemplars: vec![],
            flags: 0,
            value: None,
        };
        let req = one_metric_request(None, gauge_metric("up", dp));
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
    }

    #[test]
    fn as_int_value_casts_to_f64() {
        let dp = NumberDataPoint {
            attributes: vec![],
            start_time_unix_nano: 0,
            time_unix_nano: 1,
            exemplars: vec![],
            flags: 0,
            value: Some(number_data_point::Value::AsInt(42)),
        };
        let out = parse(&one_metric_request(None, gauge_metric("up", dp)), 0)
            .expect("within the expansion budget");
        assert_eq!(out.samples[0].value, 42.0);
    }

    #[test]
    fn no_recorded_value_flag_emits_the_stale_nan_bit_pattern() {
        let dp = NumberDataPoint {
            attributes: vec![],
            start_time_unix_nano: 0,
            time_unix_nano: 1,
            exemplars: vec![],
            flags: DataPointFlags::NoRecordedValueMask as u32,
            value: Some(number_data_point::Value::AsDouble(1.0)),
        };
        let out = parse(&one_metric_request(None, gauge_metric("up", dp)), 0)
            .expect("within the expansion budget");
        assert_eq!(out.samples[0].value.to_bits(), STALE_NAN_BITS);
    }

    /// A flagged point with no value field: what the collector's scrape
    /// receiver sends when a series disappears. It is the stale marker, not
    /// a refused point.
    fn value_less_stale_dp() -> NumberDataPoint {
        NumberDataPoint {
            attributes: vec![],
            start_time_unix_nano: 0,
            time_unix_nano: 1_700_000_000_000_000_000,
            exemplars: vec![],
            flags: DataPointFlags::NoRecordedValueMask as u32,
            value: None,
        }
    }

    #[test]
    fn a_value_less_gauge_point_flagged_no_recorded_value_is_a_stale_marker() {
        let req = one_metric_request(None, gauge_metric("up", value_less_stale_dp()));
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 0);
        assert_eq!(out.rejected_message, None);
        assert_eq!(out.samples.len(), 1);
        assert_eq!(out.samples[0].value.to_bits(), STALE_NAN_BITS);
        assert_eq!(out.series.len(), 1);
    }

    #[test]
    fn a_value_less_sum_point_flagged_no_recorded_value_is_a_stale_marker() {
        let req = one_metric_request(None, sum_metric("requests_total", value_less_stale_dp()));
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 0);
        assert_eq!(out.samples.len(), 1);
        assert_eq!(&*out.samples[0].metric_name, "requests_total");
        assert_eq!(out.samples[0].value.to_bits(), STALE_NAN_BITS);
    }

    // -- label normalization / fingerprint identity --------------------

    /// Issue #461 replaced the logs convention on this path. A resource
    /// `service.name` no longer becomes a `service_name` label at all: it
    /// becomes `job` (`metrics_to_prw.go:420-426 @ v3.13.0`), and every
    /// other resource attribute leaves the metric series entirely for
    /// `target_info`. The pre-#461 twin of this test asserted that
    /// `service.name` and `service_name` fingerprint identically; under the
    /// reference's rule they must NOT, because only the first is
    /// identifying.
    #[test]
    fn resource_service_name_becomes_job_and_is_not_promoted_as_a_label() {
        let resource_dot = Resource {
            attributes: vec![kv("service.name", Value::StringValue("checkout".into()))],
            dropped_attributes_count: 0,
            entity_refs: vec![],
        };
        let resource_underscore = Resource {
            attributes: vec![kv("service_name", Value::StringValue("checkout".into()))],
            dropped_attributes_count: 0,
            entity_refs: vec![],
        };
        let out_dot = parse(
            &one_metric_request(
                Some(resource_dot),
                gauge_metric("up", number_dp(1, 1.0, vec![])),
            ),
            0,
        )
        .expect("within the expansion budget");
        let out_underscore = parse(
            &one_metric_request(
                Some(resource_underscore),
                gauge_metric("up", number_dp(1, 1.0, vec![])),
            ),
            0,
        )
        .expect("within the expansion budget");

        let dot_series = out_dot
            .series
            .iter()
            .find(|s| &*s.metric_name == "up")
            .expect("the gauge series");
        assert_eq!(dot_series.labels.get("job"), Some("checkout"));
        assert_eq!(dot_series.labels.get("service_name"), None);

        // A non-identifying `service_name` attribute is not promoted
        // either — it reaches `target_info` and nothing else.
        let underscore_series = out_underscore
            .series
            .iter()
            .find(|s| &*s.metric_name == "up")
            .expect("the gauge series");
        assert_eq!(underscore_series.labels.iter().count(), 0);
        let target = out_underscore
            .series
            .iter()
            .find(|s| &*s.metric_name == "target_info");
        assert!(
            target.is_none(),
            "no job and no instance means no target_info"
        );

        assert_ne!(
            out_dot.samples[0].fingerprint,
            out_underscore.samples[0].fingerprint
        );
    }

    #[test]
    fn metric_name_never_enters_the_label_set() {
        let out = parse(
            &one_metric_request(
                None,
                gauge_metric("http_requests_total", number_dp(1, 1.0, vec![])),
            ),
            0,
        )
        .expect("within the expansion budget");
        assert_eq!(out.series[0].labels.get("__name__"), None);
    }

    #[test]
    /// Issue #461: scope metadata is promoted only behind
    /// `PULSUS_OTLP_PROMOTE_SCOPE_METADATA`, which is off by default —
    /// matching `metrics_to_prw.go:446-450 @ v3.13.0`, where an unset
    /// `PromoteScopeMetadata` clears the scope label cache outright. Before
    /// #461 we emitted `otel_scope_name`/`otel_scope_version`
    /// unconditionally.
    fn scope_identity_labels_are_absent_unless_scope_promotion_is_enabled() {
        let scoped = |metrics: Vec<Metric>| ScopeMetrics {
            scope: Some(InstrumentationScope {
                name: "my-scope".to_string(),
                version: "1.0.0".to_string(),
                attributes: vec![],
                dropped_attributes_count: 0,
            }),
            metrics,
            schema_url: String::new(),
        };
        let req = request(vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![scoped(vec![gauge_metric("up", number_dp(1, 1.0, vec![]))])],
            schema_url: String::new(),
        }]);

        let off = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(off.series[0].labels.get("otel_scope_name"), None);
        assert_eq!(off.series[0].labels.get("otel_scope_version"), None);

        let on = super::parse(
            &req,
            0,
            MetricIngestSettings {
                promote_scope_metadata: true,
                ..MetricIngestSettings::default()
            },
        )
        .expect("within the expansion budget");
        assert_eq!(on.series[0].labels.get("otel_scope_name"), Some("my-scope"));
        assert_eq!(on.series[0].labels.get("otel_scope_version"), Some("1.0.0"));
    }

    // -- histogram ------------------------------------------------------

    fn histogram_dp(
        time_unix_nano: u64,
        count: u64,
        sum: Option<f64>,
        bucket_counts: Vec<u64>,
        explicit_bounds: Vec<f64>,
    ) -> HistogramDataPoint {
        HistogramDataPoint {
            attributes: vec![],
            start_time_unix_nano: 0,
            time_unix_nano,
            count,
            sum,
            bucket_counts,
            explicit_bounds,
            exemplars: vec![],
            flags: 0,
            min: None,
            max: None,
        }
    }

    fn histogram_metric(
        name: &str,
        temporality: AggregationTemporality,
        dp: HistogramDataPoint,
    ) -> Metric {
        Metric {
            name: name.to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Histogram(Histogram {
                data_points: vec![dp],
                aggregation_temporality: temporality as i32,
            })),
        }
    }

    #[test]
    fn histogram_flattens_to_cumulative_buckets_and_inf_equals_count() {
        // bounds [1.0, 2.5], bucket_counts [2, 3, 5] -> cumulative [2, 5, 10]
        let dp = histogram_dp(
            1_700_000_000_000_000_000,
            10,
            Some(42.0),
            vec![2, 3, 5],
            vec![1.0, 2.5],
        );
        let metric = histogram_metric("latency", AggregationTemporality::Cumulative, dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");

        let buckets: Vec<_> = out
            .samples
            .iter()
            .filter(|s| &*s.metric_name == "latency_bucket")
            .collect();
        assert_eq!(buckets.len(), 3);

        let le = |sample: &MetricPoint| {
            out.series
                .iter()
                .find(|r| r.fingerprint == sample.fingerprint)
                .unwrap()
                .labels
                .get("le")
                .unwrap()
                .to_string()
        };
        let mut rendered: Vec<(String, f64)> = buckets.iter().map(|s| (le(s), s.value)).collect();
        rendered.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap());
        assert_eq!(
            rendered,
            vec![
                ("1".to_string(), 2.0),
                ("2.5".to_string(), 5.0),
                ("+Inf".to_string(), 10.0),
            ]
        );

        let count = out
            .samples
            .iter()
            .find(|s| &*s.metric_name == "latency_count")
            .unwrap();
        assert_eq!(count.value, 10.0);
        let sum = out
            .samples
            .iter()
            .find(|s| &*s.metric_name == "latency_sum")
            .unwrap();
        assert_eq!(sum.value, 42.0);
    }

    #[test]
    fn histogram_count_mismatch_rejects_the_whole_data_point_with_no_samples() {
        // bucket_counts sum to 10, but reported count is 99 -> mismatch.
        let dp = histogram_dp(1, 99, Some(1.0), vec![2, 3, 5], vec![1.0, 2.5]);
        let metric = histogram_metric("latency", AggregationTemporality::Cumulative, dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.rejected_message.as_ref().unwrap().contains("latency"));
        assert!(out.samples.is_empty());
    }

    /// Review finding 2: a bucketless histogram (legal OTLP shape — "count
    /// and sum are known" only) still emits `_bucket{le="+Inf"} == _count`
    /// unconditionally, alongside `_sum`/`_count` — three samples, not two.
    #[test]
    fn histogram_with_no_bucket_distribution_still_emits_inf_bucket_equal_to_count() {
        let dp = histogram_dp(1, 5, Some(12.5), vec![], vec![]);
        let metric = histogram_metric("latency", AggregationTemporality::Cumulative, dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.samples.len(), 3);

        let bucket = out
            .samples
            .iter()
            .find(|s| &*s.metric_name == "latency_bucket")
            .expect("+Inf bucket is emitted even with no explicit distribution");
        assert_eq!(bucket.value, 5.0);
        let bucket_series = out
            .series
            .iter()
            .find(|r| r.fingerprint == bucket.fingerprint)
            .unwrap();
        assert_eq!(bucket_series.labels.get("le"), Some("+Inf"));

        let count = out
            .samples
            .iter()
            .find(|s| &*s.metric_name == "latency_count")
            .unwrap();
        assert_eq!(count.value, 5.0);
        assert_eq!(bucket.value, count.value);
    }

    #[test]
    fn histogram_delta_temporality_rejects_the_whole_metric() {
        let dp = histogram_dp(1, 10, Some(1.0), vec![10], vec![]);
        let metric = histogram_metric("latency", AggregationTemporality::Delta, dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
    }

    // -- exponential histogram -------------------------------------------

    /// A base fixture (`time_unix_nano = 1`, scale 0, no buckets/sum) each
    /// test overrides via struct-update syntax — sidesteps an 8-argument
    /// helper function (`ExponentialHistogramDataPoint` derives `Default`
    /// via `prost::Message`, same convention `otlp_logs.rs`'s tests use for
    /// `LogRecord { ..Default::default() }`).
    fn exp_histogram_dp() -> ExponentialHistogramDataPoint {
        ExponentialHistogramDataPoint {
            time_unix_nano: 1,
            ..Default::default()
        }
    }

    fn exp_histogram_metric(name: &str, dp: ExponentialHistogramDataPoint) -> Metric {
        Metric {
            name: name.to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::ExponentialHistogram(ExponentialHistogram {
                data_points: vec![dp],
                aggregation_temporality: AggregationTemporality::Cumulative as i32,
            })),
        }
    }

    #[test]
    fn exponential_histogram_negative_zero_positive_buckets_sum_to_inf_equals_count() {
        // scale 0 (base = 2): positive offset 0, counts [1, 1] -> buckets
        // (0,1]->1 obs, (1,2]->1 obs; negative offset 0, counts [1] -> bucket
        // observations <= -1; zero bucket count 1. total = 1+1+1+1 = 4.
        let dp = ExponentialHistogramDataPoint {
            time_unix_nano: 1_700_000_000_000_000_000,
            count: 4,
            sum: Some(-3.5),
            zero_count: 1,
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![1, 1],
            }),
            negative: Some(Buckets {
                offset: 0,
                bucket_counts: vec![1],
            }),
            ..exp_histogram_dp()
        };
        let metric = exp_histogram_metric("size", dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");

        let count = out
            .samples
            .iter()
            .find(|s| &*s.metric_name == "size_count")
            .unwrap();
        assert_eq!(count.value, 4.0);

        // Find the +Inf-labeled bucket sample by cross-referencing its
        // series' labels, and assert it equals `_count` (the invariant).
        let inf_sample = out
            .samples
            .iter()
            .filter(|s| &*s.metric_name == "size_bucket")
            .find(|sample| {
                out.series.iter().any(|r| {
                    r.fingerprint == sample.fingerprint && r.labels.get("le") == Some("+Inf")
                })
            })
            .expect("a +Inf bucket is always present");
        assert_eq!(inf_sample.value, 4.0);
    }

    #[test]
    fn exponential_histogram_count_mismatch_rejects_the_whole_data_point() {
        let dp = ExponentialHistogramDataPoint {
            count: 99, // wrong: actual bucket total is 2
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![2],
            }),
            ..exp_histogram_dp()
        };
        let metric = exp_histogram_metric("size", dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
    }

    #[test]
    fn exponential_histogram_delta_temporality_rejects_the_whole_metric() {
        let dp = ExponentialHistogramDataPoint {
            count: 1,
            zero_count: 1,
            ..exp_histogram_dp()
        };
        let metric = Metric {
            name: "size".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::ExponentialHistogram(ExponentialHistogram {
                data_points: vec![dp],
                aggregation_temporality: AggregationTemporality::Delta as i32,
            })),
        };
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
    }

    #[test]
    fn exponential_upper_bound_matches_the_pinned_formula() {
        // scale 0: base = 2, bucket index k=0 upper bound = 2^(0+1) = 2.0
        assert_eq!(exponential_upper_bound(0, 0), 2.0);
        // k=1 -> 2^2 = 4.0
        assert_eq!(exponential_upper_bound(1, 0), 4.0);
    }

    #[test]
    fn exponential_bound_overflow_folds_to_positive_infinity() {
        // A very coarse negative scale drives the base itself to overflow.
        let huge = exponential_upper_bound(i64::MAX / 2, -10);
        assert!(!huge.is_finite());
    }

    // -- review finding 1: u64 overflow guards -----------------------------

    #[test]
    fn checked_sum_rejects_an_overflowing_total() {
        assert_eq!(checked_sum([u64::MAX, 1]), None);
        assert_eq!(checked_sum([1, 2, 3]), Some(6));
        assert_eq!(checked_sum(std::iter::empty()), Some(0));
    }

    #[test]
    fn histogram_bucket_counts_overflowing_u64_rejects_the_data_point_without_panicking() {
        // Two buckets whose sum overflows `u64` — a payload no legitimate
        // collector would ever produce, but an adversarial/corrupted one
        // could. Must reject via partial success, never panic (debug
        // builds) or silently wrap to an under-count (release builds).
        let dp = histogram_dp(1, 5, None, vec![u64::MAX, 1], vec![1.0]);
        let metric = histogram_metric("latency", AggregationTemporality::Cumulative, dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
        assert!(out.rejected_message.as_ref().unwrap().contains("overflow"));
    }

    #[test]
    fn exponential_histogram_bucket_counts_overflowing_u64_rejects_the_data_point_without_panicking()
     {
        let dp = ExponentialHistogramDataPoint {
            count: 5,
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![u64::MAX, 1],
            }),
            ..exp_histogram_dp()
        };
        let metric = exp_histogram_metric("size", dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
        assert!(out.rejected_message.as_ref().unwrap().contains("overflow"));
    }

    // -- review finding 3: extreme scale/offset never panics --------------

    #[test]
    fn extreme_positive_offset_and_index_fold_to_positive_infinity_without_panicking() {
        // `offset` at the very top of its `i32` range plus a further
        // index: `bucket_index` must saturate rather than overflow/panic,
        // and the resulting extreme `k` must still fold to a non-finite
        // (eventually `+Inf`) bound rather than panic.
        let k = bucket_index(i32::MAX, usize::MAX);
        let bound = exponential_upper_bound(k, 0);
        assert!(!bound.is_finite());
    }

    #[test]
    fn extreme_negative_offset_folds_without_panicking() {
        // At scale 0, `k = i32::MIN` drives the exponent to a huge
        // negative number, which underflows `2f64.powf` toward `0.0`
        // (not `+Inf` — the negative-bound formula has no `+1`, so this
        // extreme does not overflow the way the positive side's `k + 1`
        // can). The point under test is that computing it never panics;
        // the resulting `-0.0` is asserted as a concrete, non-panicking
        // outcome rather than a tautological "finite or not" check.
        let k = bucket_index(i32::MIN, 0);
        let bound = exponential_lower_bound_negated(k, 0);
        assert_eq!(bound, 0.0);
    }

    #[test]
    fn scale_i32_min_never_panics_on_negation() {
        // `scale.checked_neg()`'s one guarded case: `i32::MIN` has no
        // positive `i32` counterpart.
        assert!(scale_factor(i32::MIN).is_infinite());
        let bound = exponential_upper_bound(0, i32::MIN);
        // `0.0 * f64::INFINITY == NaN`, which is non-finite (never a
        // panic) and folds to `+Inf` at the call site exactly like any
        // other non-finite bound.
        assert!(!bound.is_finite());
    }

    /// A cheap, non-cryptographic, fixed-seed xorshift64 PRNG (same
    /// pattern as `pulsus-write::writer::table::XorShift64` and
    /// `pulsus-logql`'s `tests/fuzz_smoke.rs`) — deterministic so this
    /// test is reproducible in CI.
    struct XorShift64(u64);

    impl XorShift64 {
        fn new(seed: u64) -> Self {
            XorShift64(seed | 1)
        }

        fn next_u64(&mut self) -> u64 {
            let mut state = self.0;
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            self.0 = state;
            state
        }
    }

    /// Fuzz-smoke (review finding 4, "in the spirit of the fuzz-smoke
    /// precedent"): random `scale`/`offset`/`index` combinations,
    /// including the extremes, fed through every exponential-histogram
    /// bound/index helper. Only a panic fails this test — any `f64`
    /// output (finite or not) is an acceptable outcome.
    #[test]
    fn exponential_bound_helpers_never_panic_across_random_scale_offset_index() {
        let mut rng = XorShift64::new(0xD1CE_F00D);
        let extremes = [i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX - 1, i32::MAX];
        for _ in 0..2000 {
            let scale = extremes[(rng.next_u64() as usize) % extremes.len()]
                .wrapping_add((rng.next_u64() % 21).wrapping_sub(10) as i32);
            let offset = extremes[(rng.next_u64() as usize) % extremes.len()];
            let index = (rng.next_u64() % 1_000_003) as usize;

            let bucket = bucket_index(offset, index);
            let _ = exponential_upper_bound(bucket, scale);
            let _ = exponential_lower_bound_negated(bucket, scale);
            let _ = scale_factor(scale);
        }
        // Reaching here (no panic across 2000 pseudo-random combinations
        // spanning the full `i32` extremes) is the assertion.
    }

    // -- summary ----------------------------------------------------------

    fn summary_dp(
        time_unix_nano: u64,
        count: u64,
        sum: f64,
        quantiles: Vec<(f64, f64)>,
    ) -> SummaryDataPoint {
        SummaryDataPoint {
            attributes: vec![],
            start_time_unix_nano: 0,
            time_unix_nano,
            count,
            sum,
            quantile_values: quantiles
                .into_iter()
                .map(|(quantile, value)| ValueAtQuantile { quantile, value })
                .collect(),
            flags: 0,
        }
    }

    #[test]
    fn summary_flattens_to_quantile_sum_and_count_series() {
        let dp = summary_dp(
            1_700_000_000_000_000_000,
            3,
            6.0,
            vec![(0.5, 1.5), (0.99, 2.5)],
        );
        let metric = Metric {
            name: "req_duration".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Summary(Summary {
                data_points: vec![dp],
            })),
        };
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.samples.len(), 4); // 2 quantiles + sum + count
        assert_eq!(out.metadata[0].metric_type, "summary");

        let quantile_sample = |name_quantile: &str| {
            out.samples
                .iter()
                .find(|sample| {
                    &*sample.metric_name == "req_duration"
                        && out.series.iter().any(|r| {
                            r.fingerprint == sample.fingerprint
                                && r.labels.get("quantile") == Some(name_quantile)
                        })
                })
                .unwrap()
        };
        assert_eq!(quantile_sample("0.5").value, 1.5);
        assert_eq!(quantile_sample("0.99").value, 2.5);

        let sum = out
            .samples
            .iter()
            .find(|s| &*s.metric_name == "req_duration_sum")
            .unwrap();
        assert_eq!(sum.value, 6.0);
        let count = out
            .samples
            .iter()
            .find(|s| &*s.metric_name == "req_duration_count")
            .unwrap();
        assert_eq!(count.value, 3.0);
    }

    // -- render_bound golden ------------------------------------------

    #[test]
    fn render_bound_matches_the_go_strconv_format_float_f_neg1_64_convention() {
        for (value, expected) in [
            (0.005, "0.005"),
            (0.01, "0.01"),
            (2.5, "2.5"),
            (1e-9, "0.000000001"),
            (100.0, "100"),
        ] {
            assert_eq!(render_bound(value), expected, "value {value}");
        }
        assert_eq!(render_bound(f64::INFINITY), "+Inf");
        assert_eq!(render_bound(f64::NEG_INFINITY), "+Inf");
        assert_eq!(render_bound(f64::NAN), "+Inf");
    }

    // -- metadata dedup -------------------------------------------------

    #[test]
    fn metadata_is_deduped_within_a_request_by_base_name() {
        let metric_a = gauge_metric(
            "up",
            number_dp(1, 1.0, vec![kv("a", Value::StringValue("1".into()))]),
        );
        let metric_b = gauge_metric(
            "up",
            number_dp(2, 2.0, vec![kv("b", Value::StringValue("2".into()))]),
        );
        let out = parse(
            &request(vec![ResourceMetrics {
                resource: None,
                scope_metrics: vec![scope_metrics(vec![metric_a, metric_b])],
                schema_url: String::new(),
            }]),
            0,
        )
        .expect("within the expansion budget");
        assert_eq!(out.metadata.len(), 1);
        assert_eq!(out.samples.len(), 2);
    }

    /// Issue #500, T7: two resources each carrying gauge `m`, described "A"
    /// and "B", keep both descriptions.
    #[test]
    fn two_resources_keep_both_descriptions() {
        let described = |description: &str, time_ns: u64| {
            let mut metric = gauge_metric("m", number_dp(time_ns, 1.0, vec![]));
            metric.description = description.to_string();
            ResourceMetrics {
                resource: None,
                scope_metrics: vec![scope_metrics(vec![metric])],
                schema_url: String::new(),
            }
        };
        let out = parse(&request(vec![described("A", 1), described("B", 2)]), 0)
            .expect("within the expansion budget");
        let mut helps: Vec<&str> = out.metadata.iter().map(|m| m.help.as_str()).collect();
        helps.sort_unstable();
        assert_eq!(helps, ["A", "B"], "{:?}", out.metadata);
    }

    /// Issue #461 narrowed where a collision can arise: resource and scope
    /// attributes no longer become per-sample labels, so the only source is
    /// two data-point attribute keys that sanitize alike. The reference
    /// merges them with `;` rather than picking a winner, and each fold is
    /// counted.
    #[test]
    fn label_collisions_are_counted_and_merged_across_datapoint_attrs() {
        let dp = number_dp(
            1,
            1.0,
            vec![
                kv("a.b", Value::StringValue("dot".into())),
                kv("a_b", Value::StringValue("under".into())),
                kv("a-b", Value::StringValue("dash".into())),
            ],
        );
        let out = parse(&one_metric_request(None, gauge_metric("up", dp)), 0)
            .expect("within the expansion budget");
        assert_eq!(out.collisions, 2, "two folds onto one sanitized key");
        assert_eq!(out.series[0].labels.get("a_b"), Some("dash;dot;under"));
    }

    // -- the label builder (issue #461 code review) ----------------------

    /// A delete must **tombstone** its slot, never `Vec::remove` it. The
    /// assertion is scale-invariant on purpose — no wall-clock in CI — but
    /// it is exactly the property that makes `n` deletes linear instead of
    /// quadratic: nothing behind the hole moves, so no stored index has to
    /// be rewritten. Measured cost of getting this wrong is in
    /// [`LabelBuilder`]'s doc comment.
    #[test]
    fn deleting_an_override_tombstones_rather_than_shifting_the_vector() {
        let mut builder = LabelBuilder::reset(Vec::new());
        builder.set_label("a", "1");
        builder.set_label("b", "2");
        builder.set_label("c", "3");
        assert_eq!(builder.add.len(), 3);
        assert_eq!(builder.add_index.get("c"), Some(&2));

        builder.set_label("a", ""); // `Set` with an empty value is `Del`.

        assert_eq!(
            builder.add.len(),
            3,
            "the vector must not shrink — a delete leaves a tombstone"
        );
        assert_eq!(
            builder.add_index.get("c"),
            Some(&2),
            "no index behind the hole may be rewritten"
        );
        assert!(!builder.add_index.contains_key("a"));
        assert_eq!(builder.get("a"), "");
        assert_eq!(builder.get("c"), "3");
        assert_eq!(
            builder.labels(),
            vec![
                ("b".to_string(), "2".to_string()),
                ("c".to_string(), "3".to_string())
            ],
            "a tombstone is invisible to Labels()"
        );
    }

    /// `Set` after `Del` re-adds a live slot, as Go's append does — the
    /// tombstone must not make the name permanently deleted.
    #[test]
    fn setting_a_deleted_name_again_makes_it_live() {
        let mut builder = LabelBuilder::reset(Vec::new());
        builder.set_label("a", "1");
        builder.set_label("a", "");
        assert_eq!(builder.get("a"), "");
        builder.set_label("a", "2");
        assert_eq!(builder.get("a"), "2");
        assert_eq!(builder.labels(), vec![("a".to_string(), "2".to_string())]);
    }

    /// The semantics the tombstone must preserve, at a scale where the
    /// quadratic form was measurable: `n` promoted scope labels followed by
    /// `n` empty-valued collisions leave none of them, and the scope
    /// identity labels survive.
    #[test]
    fn many_promoted_labels_deleted_by_empty_collisions_resolve_correctly() {
        const ATTRIBUTE_COUNT: usize = 500;
        let mut attributes = Vec::with_capacity(ATTRIBUTE_COUNT * 2);
        for i in 0..ATTRIBUTE_COUNT {
            attributes.push(kv(&format!("a.{i:06}"), Value::StringValue("v".into())));
        }
        for i in 0..ATTRIBUTE_COUNT {
            attributes.push(kv(&format!("a_{i:06}"), Value::StringValue(String::new())));
        }
        let req = request(vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![kv("service.name", Value::StringValue("quad".into()))],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(InstrumentationScope {
                    name: "s".to_string(),
                    version: "1".to_string(),
                    attributes,
                    dropped_attributes_count: 0,
                }),
                metrics: vec![gauge_metric("q", number_dp(1, 1.0, vec![]))],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }]);

        let out = super::parse(
            &req,
            0,
            MetricIngestSettings {
                promote_scope_metadata: true,
                ..MetricIngestSettings::default()
            },
        )
        .expect("within the expansion budget");

        let labels: Vec<(&str, &str)> = out.series[0].labels.iter().collect();
        assert_eq!(
            labels,
            vec![
                ("job", "quad"),
                ("otel_scope_name", "s"),
                ("otel_scope_version", "1")
            ],
            "every promoted label is deleted by its empty-valued collision"
        );
    }

    // -- target_info (issue #461) ----------------------------------------

    /// **F5 (issue #623): every emitter IDs a series by its name and its
    /// labels.** One request: a gauge point, an exponential histogram point
    /// (native), and a resource that produces `target_info`, all with no
    /// point attributes of their own. Each emitted series carries
    /// `series_fingerprint(its name, its labels)`, so the three IDs differ
    /// even where two label sets are equal.
    #[test]
    fn every_emitter_ids_the_series_by_name_and_labels() {
        let ts = 1_700_000_000_000_000_000u64;
        let req = request(vec![ResourceMetrics {
            resource: Some(target_info_resource()),
            scope_metrics: vec![scope_metrics(vec![
                gauge_metric("g", number_dp(ts, 1.0, vec![])),
                exp_histogram_metric(
                    "h",
                    ExponentialHistogramDataPoint {
                        time_unix_nano: ts,
                        count: 1,
                        zero_count: 1,
                        ..Default::default()
                    },
                ),
            ])],
            schema_url: String::new(),
        }]);
        let out = super::parse(&req, 0, hist_settings(ExpHistogramMode::Native))
            .expect("within the expansion budget");
        let mut names: Vec<&str> = out.series.iter().map(|s| &*s.metric_name).collect();
        names.sort_unstable();
        assert_eq!(names, vec!["g", "h", "target_info"], "{:?}", out.series);
        for series in &out.series {
            assert_eq!(
                series.fingerprint,
                pulsus_model::series_fingerprint(&series.metric_name, &series.labels),
                "{}",
                series.metric_name
            );
        }
        let ids: std::collections::BTreeSet<_> = out.series.iter().map(|s| s.fingerprint).collect();
        assert_eq!(ids.len(), 3, "three series, three IDs: {:?}", out.series);
    }

    /// docs/configuration.md §6 (issue #506): three rewrites are not gated by
    /// the translation strategy and happen under every value. `job` comes
    /// from `service.namespace`/`service.name`, `instance` from
    /// `service.instance.id`, and the other resource attributes go to a
    /// `target_info` series rather than onto the metric's own. The histogram
    /// suffixes `_bucket`, `_sum` and `_count` are constants under every
    /// value.
    #[test]
    fn the_resource_rewrites_happen_under_every_translation_strategy() {
        const BASE_NS: u64 = 1_700_000_000_000 * 1_000_000;
        for strategy in [
            OtlpTranslationStrategy::NoUtf8EscapingWithSuffixes,
            OtlpTranslationStrategy::UnderscoreEscapingWithSuffixes,
            OtlpTranslationStrategy::UnderscoreEscapingWithoutSuffixes,
            OtlpTranslationStrategy::NoTranslation,
        ] {
            let mut req = one_metric_request(
                Some(Resource {
                    attributes: vec![
                        kv("service.namespace", Value::StringValue("shop".into())),
                        kv("service.name", Value::StringValue("cart".into())),
                        kv("service.instance.id", Value::StringValue("cart-1".into())),
                        kv("region", Value::StringValue("eu".into())),
                    ],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                gauge_metric("up", number_dp(BASE_NS, 1.0, vec![])),
            );
            req.resource_metrics[0].scope_metrics[0]
                .metrics
                .push(histogram_metric(
                    "lat",
                    AggregationTemporality::Cumulative,
                    histogram_dp(BASE_NS, 1, Some(1.0), vec![1], vec![]),
                ));
            let out = super::parse(
                &req,
                0,
                MetricIngestSettings {
                    translation_strategy: strategy,
                    ..MetricIngestSettings::default()
                },
            )
            .expect("within the expansion budget");
            let up = out
                .series
                .iter()
                .find(|s| &*s.metric_name == "up")
                .unwrap_or_else(|| panic!("{strategy:?}: no `up` series in {:?}", out.series));
            assert_eq!(up.labels.get("job"), Some("shop/cart"), "{strategy:?}");
            assert_eq!(up.labels.get("instance"), Some("cart-1"), "{strategy:?}");
            assert_eq!(
                up.labels.get("region"),
                None,
                "{strategy:?}: a resource attribute on the metric's own series"
            );
            let info = out
                .series
                .iter()
                .find(|s| &*s.metric_name == "target_info")
                .unwrap_or_else(|| panic!("{strategy:?}: no `target_info` series"));
            assert_eq!(info.labels.get("region"), Some("eu"), "{strategy:?}");
            for name in ["lat_bucket", "lat_sum", "lat_count"] {
                assert!(
                    out.series.iter().any(|s| &*s.metric_name == name),
                    "{strategy:?}: no `{name}` series in {:?}",
                    out.series
                );
            }
        }
    }

    /// A resource carrying a non-identifying attribute plus a `job`.
    fn target_info_resource() -> Resource {
        Resource {
            attributes: vec![
                kv("service.name", Value::StringValue("svc".into())),
                kv("k8s.pod.name", Value::StringValue("pod-a".into())),
            ],
            dropped_attributes_count: 0,
            entity_refs: vec![],
        }
    }

    /// One gauge whose data points sit at the given millisecond offsets
    /// from `base_ms`.
    fn spanning_request(base_ms: i64, offsets_ms: &[i64]) -> ExportMetricsServiceRequest {
        let data_points: Vec<NumberDataPoint> = offsets_ms
            .iter()
            .map(|offset| {
                number_dp(
                    ((base_ms + offset) as u64) * 1_000_000,
                    *offset as f64,
                    vec![],
                )
            })
            .collect();
        one_metric_request(
            Some(target_info_resource()),
            Metric {
                name: "span".to_string(),
                description: String::new(),
                unit: String::new(),
                metadata: vec![],
                data: Some(metric::Data::Gauge(Gauge { data_points })),
            },
        )
    }

    fn target_info_timestamps(out: &ParsedMetrics) -> Vec<i64> {
        let mut ts: Vec<i64> = out
            .samples
            .iter()
            .filter(|s| &*s.metric_name == "target_info")
            .map(|s| s.unix_milli)
            .collect();
        ts.sort_unstable();
        ts
    }

    /// `helper.go:560-604 @ v3.13.0`: a sample at `earliest`, then every
    /// `lookback / 2` while strictly before `latest`, then one at `latest`.
    /// At the default 5-minute lookback the interval is 150 s, so a 400 s
    /// span emits four samples and a zero-width span emits exactly one.
    #[test]
    fn target_info_sample_cadence_matches_the_reference() {
        const BASE: i64 = 1_700_000_000_000;
        let out =
            parse(&spanning_request(BASE, &[0, 400_000]), 0).expect("within the expansion budget");
        assert_eq!(
            target_info_timestamps(&out),
            vec![BASE, BASE + 150_000, BASE + 300_000, BASE + 400_000]
        );

        let single = parse(&spanning_request(BASE, &[0]), 0).expect("within the expansion budget");
        assert_eq!(target_info_timestamps(&single), vec![BASE]);

        // Value 1, metadata `gauge` / `Target metadata`, no unit.
        let metadata = single
            .metadata
            .iter()
            .find(|m| &*m.metric_name == "target_info")
            .expect("target_info metadata is registered");
        assert_eq!(metadata.metric_type, "gauge");
        assert_eq!(metadata.help, "Target metadata");
        assert_eq!(metadata.unit, "");
        assert!(
            single
                .samples
                .iter()
                .filter(|s| &*s.metric_name == "target_info")
                .all(|s| s.value == 1.0)
        );
    }

    /// The interval follows the configured PromQL lookback, and a lookback
    /// of `0` falls back to the reference's `defaultLookbackDelta`
    /// (`helper.go:564-566`).
    #[test]
    fn target_info_interval_follows_the_configured_lookback() {
        const BASE: i64 = 1_700_000_000_000;
        let req = spanning_request(BASE, &[0, 400_000]);
        let out = super::parse(
            &req,
            0,
            MetricIngestSettings {
                promql_lookback_ms: 100_000,
                ..MetricIngestSettings::default()
            },
        )
        .expect("within the expansion budget");
        assert_eq!(
            target_info_timestamps(&out),
            vec![
                BASE,
                BASE + 50_000,
                BASE + 100_000,
                BASE + 150_000,
                BASE + 200_000,
                BASE + 250_000,
                BASE + 300_000,
                BASE + 350_000,
                BASE + 400_000,
            ]
        );
        let fallback = super::parse(
            &req,
            0,
            MetricIngestSettings {
                promql_lookback_ms: 0,
                ..MetricIngestSettings::default()
            },
        )
        .expect("within the expansion budget");
        assert_eq!(
            target_info_timestamps(&fallback),
            vec![BASE, BASE + 150_000, BASE + 300_000, BASE + 400_000]
        );
    }

    /// [`MAX_TARGET_INFO_SAMPLES`] is a whole-request refusal, never a
    /// truncation: a span needing 4097 samples fails and `ParsedMetrics` is
    /// never returned. The reference has no such bound — ledgered as
    /// `otlp-target-info-sample-cap`.
    #[test]
    fn target_info_over_the_sample_cap_is_a_whole_request_400() {
        const BASE: i64 = 1_700_000_000_000;
        const INTERVAL_MS: i64 = 150_000;
        // The loop emits `ceil(span / interval)` samples plus the final
        // one, so `4096 * interval` is exactly at the cap and one more
        // millisecond is over it.
        let at_cap = parse(&spanning_request(BASE, &[0, 4095 * INTERVAL_MS]), 0)
            .expect("at the cap the request is accepted");
        assert_eq!(
            target_info_timestamps(&at_cap).len(),
            MAX_TARGET_INFO_SAMPLES
        );

        let err = parse(&spanning_request(BASE, &[0, 4095 * INTERVAL_MS + 1]), 0)
            .expect_err("one sample over the cap fails the whole request");
        let LogsIngestError::OversizeMessage {
            field,
            limit,
            actual,
        } = err
        else {
            panic!("unexpected error: {err}");
        };
        assert_eq!(field, "target_info samples for one ResourceMetrics");
        assert_eq!(limit, MAX_TARGET_INFO_SAMPLES);
        assert_eq!(actual, MAX_TARGET_INFO_SAMPLES + 1);
    }

    /// The span is taken over ACCEPTED data points only — a divergence from
    /// `findMinAndMaxTimestamps`, which runs before validation
    /// (`metrics_to_prw.go:217`). A point our `Date` domain refuses must
    /// not drag a `target_info` sample outside the storable range.
    /// Ledgered as `otlp-target-info-span-accepted-points-only`.
    #[test]
    fn target_info_span_ignores_rejected_data_points() {
        const BASE: i64 = 1_700_000_000_000;
        // The second point's day is past 2106-02-06, so `parse` rejects it
        // into partial success.
        let out = parse(&spanning_request(BASE, &[0, 5_000_000_000_000]), 0)
            .expect("the rejected point is a partial success, not a failure");
        assert_eq!(out.rejected, 1);
        assert_eq!(target_info_timestamps(&out), vec![BASE]);
    }

    /// **`target_info`'s first gate is arithmetic on ENTRIES, not set
    /// membership on keys.** `attributes.Len()` minus one per present
    /// identifying KIND (`helper.go:509-519 @ v3.13.0`: the loop is over
    /// the three kinds and `Get` is a membership test, so each kind
    /// decrements at most once).
    ///
    /// The discriminating pair is one `service.name` entry versus two, and
    /// nothing else. Both derive the same `job` and store the same metric
    /// series; only the second emits a `target_info`. A gate written as
    /// "is any key outside the identifying three present", or as a count
    /// of DISTINCT keys, answers both the same way and is wrong for the
    /// second — and would pass every other case in the corpus.
    #[test]
    fn target_info_gate_counts_attribute_entries_not_distinct_keys() {
        let one = |attributes: Vec<KeyValue>| {
            super::parse(
                &one_metric_request(
                    Some(Resource {
                        attributes,
                        dropped_attributes_count: 0,
                        entity_refs: vec![],
                    }),
                    gauge_metric("g", number_dp(1, 1.0, vec![])),
                ),
                0,
                MetricIngestSettings::default(),
            )
            .expect("within the expansion budget")
        };
        let target_info_labels = |out: &ParsedMetrics| -> Vec<Vec<(String, String)>> {
            out.series
                .iter()
                .filter(|s| &*s.metric_name == "target_info")
                .map(|series| {
                    series
                        .labels
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect()
                })
                .collect()
        };

        // One entry: 1 - 1 = 0, blocked.
        let single = one(vec![kv("service.name", Value::StringValue("DUP".into()))]);
        assert!(
            target_info_labels(&single).is_empty(),
            "one identifying entry leaves nothing non-identifying"
        );

        // Two entries of the SAME key: 2 - 1 = 1, admitted — and `job`
        // comes from the FIRST entry, as `pcommon.Map.Get` does.
        let duplicated = one(vec![
            kv("service.name", Value::StringValue("DUP".into())),
            kv("service.name", Value::StringValue("DUP-SECOND".into())),
        ]);
        assert_eq!(
            target_info_labels(&duplicated),
            vec![vec![("job".to_string(), "DUP".to_string())]],
            "a repeated identifying entry is still an entry, and the first value wins"
        );

        // The metric series is identical either way, so `target_info` is
        // the only observable difference between the two.
        let metric_labels = |out: &ParsedMetrics| {
            out.series
                .iter()
                .find(|s| &*s.metric_name == "g")
                .expect("the gauge series")
                .labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<Vec<_>>()
        };
        assert_eq!(metric_labels(&single), metric_labels(&duplicated));

        // Gate A and gate B are independent: two `service.namespace`
        // entries clear A (2 - 1 = 1) and are then blocked by B, because a
        // namespace with no name derives no `job` and there is no
        // `instance`.
        let namespace_only = one(vec![
            kv("service.namespace", Value::StringValue("NS-FIRST".into())),
            kv("service.namespace", Value::StringValue("NS-SECOND".into())),
        ]);
        assert!(
            target_info_labels(&namespace_only).is_empty(),
            "clearing the entry-count gate is not enough; an identifier is also required"
        );
    }

    /// `target_info` is deduplicated by `(labels, timestamp)` across the
    /// whole batch (`helper.go:569-585`), so two `ResourceMetrics` with the
    /// same resource at the same instant produce one sample, not two.
    #[test]
    fn target_info_is_deduplicated_across_resource_metrics() {
        const BASE: i64 = 1_700_000_000_000;
        let one = || ResourceMetrics {
            resource: Some(target_info_resource()),
            scope_metrics: vec![scope_metrics(vec![gauge_metric(
                "span",
                number_dp((BASE as u64) * 1_000_000, 1.0, vec![]),
            )])],
            schema_url: String::new(),
        };
        let out = parse(&request(vec![one(), one()]), 0).expect("within the expansion budget");
        assert_eq!(target_info_timestamps(&out), vec![BASE]);
    }

    // -- expansion budget (issue #62) -------------------------------------

    /// A body inside the wire cap whose base × data-point fan-out describes
    /// an over-budget expansion is rejected as a whole-request structural
    /// failure BEFORE the expansion is materialized (the `OversizeMessage`
    /// class the handler maps to 400/code 3). The `actual <= limit + one
    /// sample charge` bound proves charge-before-allocate: the abort fires
    /// at the tipping sample, not after summing all data points.
    #[test]
    fn expansion_budget_rejects_pathological_fan_out() {
        const MIB: usize = 1024 * 1024;
        // One ~1 MiB `service.name`, which issue #461 turns into the `job`
        // label that every data point's LabelSet clones — the per-sample
        // charge (~1 MiB) trips the budget within a few hundred data
        // points. Derived from the constant so a retune cannot silently
        // weaken this. (A plain resource attribute is no longer cloned per
        // sample; it is charged once, before `target_info`.)
        let resource = Resource {
            attributes: vec![kv("service.name", Value::StringValue("v".repeat(MIB)))],
            dropped_attributes_count: 0,
            entity_refs: vec![],
        };
        let dp_count = MAX_EXPANDED_BYTES / MIB + 2;
        let data_points: Vec<NumberDataPoint> = (0..dp_count)
            .map(|i| number_dp(1, i as f64, vec![]))
            .collect();
        let metric = Metric {
            name: "cpu".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Gauge(Gauge { data_points })),
        };

        let err = parse(&one_metric_request(Some(resource), metric), 0)
            .expect_err("pathological fan-out must trip the expansion budget");
        let LogsIngestError::OversizeMessage { limit, actual, .. } = err else {
            panic!("unexpected error: {err}");
        };
        assert_eq!(limit, MAX_EXPANDED_BYTES);
        assert!(actual > MAX_EXPANDED_BYTES);
        // One tipping sample's charge is ~1 MiB (base clone) + a small
        // fixed floor; 2 MiB is a generous one-sample bound. Materializing
        // all `dp_count` samples would instead reach ~hundreds of GiB.
        assert!(
            actual <= MAX_EXPANDED_BYTES + 2 * MIB,
            "abort must fire at the tipping sample charge, not after summing all {dp_count} \
             data points: actual={actual}"
        );
    }

    /// The per-scope base rendering is charged BEFORE the base pairs are
    /// materialized (issue #62), so a request with many big-`job` scopes
    /// and ZERO data points — no per-sample charge site anywhere, and no
    /// accepted point so no `target_info` either — still trips on the
    /// accumulated per-scope base charges alone.
    #[test]
    fn expansion_budget_charges_base_rendering_before_scope_pairs() {
        const MIB: usize = 1024 * 1024;
        let resource = Resource {
            attributes: vec![kv("service.name", Value::StringValue("v".repeat(MIB)))],
            dropped_attributes_count: 0,
            entity_refs: vec![],
        };
        let scope_count = MAX_EXPANDED_BYTES / MIB + 2;
        let req = request(
            (0..scope_count)
                .map(|_| ResourceMetrics {
                    resource: Some(resource.clone()),
                    // Deliberately data-point-less: the only materialization
                    // is the per-scope base rendering.
                    scope_metrics: vec![scope_metrics(vec![])],
                    schema_url: String::new(),
                })
                .collect(),
        );

        let err = parse(&req, 0)
            .expect_err("per-scope base charge must trip before any data point exists");
        assert!(
            matches!(
                err,
                LogsIngestError::OversizeMessage { limit, actual, .. }
                    if limit == MAX_EXPANDED_BYTES && actual > MAX_EXPANDED_BYTES
            ),
            "unexpected error: {err}"
        );
    }

    /// The budget is a whole-request bound, not a per-point truncation: a
    /// mixed gauge/histogram/summary request comfortably inside it parses
    /// `Ok` with samples/series/metadata intact.
    #[test]
    fn expansion_budget_admits_ordinary_request() {
        let gauge = gauge_metric("cpu", number_dp(1, 0.5, vec![]));
        let hist = histogram_metric(
            "latency",
            AggregationTemporality::Cumulative,
            histogram_dp(1, 10, Some(42.0), vec![2, 3, 5], vec![1.0, 2.5]),
        );
        let summary = Metric {
            name: "req_duration".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Summary(
                opentelemetry_proto::tonic::metrics::v1::Summary {
                    data_points: vec![summary_dp(1, 3, 6.0, vec![(0.5, 1.5)])],
                },
            )),
        };
        let req = request(vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![scope_metrics(vec![gauge, hist, summary])],
            schema_url: String::new(),
        }]);

        let out = parse(&req, 0).expect("ordinary request is within the budget");
        // gauge(1) + hist buckets(3) + hist count/sum(2) + summary q(1)/sum/count(2)
        assert_eq!(out.samples.len(), 1 + 3 + 2 + 1 + 2);
        assert_eq!(out.metadata.len(), 3);
    }

    /// [`attr_budget_charge`]'s per-kind multipliers, pinned directly:
    /// array/kvlist at [`MAX_JSON_ESCAPE_FACTOR`]×, bytes at
    /// [`BASE64_EXPANSION_FACTOR`]×, strings/scalars at 1×.
    #[test]
    fn attr_budget_charge_multiplies_rendered_expanding_kinds_only() {
        let string_kv = kv("k", Value::StringValue("plain".to_string()));
        assert_eq!(attr_budget_charge(&string_kv), string_kv.encoded_len());

        let int_kv = kv("k", Value::IntValue(42));
        assert_eq!(attr_budget_charge(&int_kv), int_kv.encoded_len());

        let array_kv = kv(
            "k",
            Value::ArrayValue(ArrayValue {
                values: vec![AnyValue {
                    value: Some(Value::StringValue("x".to_string())),
                }],
            }),
        );
        assert_eq!(
            attr_budget_charge(&array_kv),
            array_kv.encoded_len() * MAX_JSON_ESCAPE_FACTOR
        );

        let kvlist_kv = kv(
            "k",
            Value::KvlistValue(KeyValueList {
                values: vec![kv("nested", Value::StringValue("v".to_string()))],
            }),
        );
        assert_eq!(
            attr_budget_charge(&kvlist_kv),
            kvlist_kv.encoded_len() * MAX_JSON_ESCAPE_FACTOR
        );

        let bytes_kv = kv("k", Value::BytesValue(vec![0xFF; 9]));
        assert_eq!(
            attr_budget_charge(&bytes_kv),
            bytes_kv.encoded_len() * BASE64_EXPANSION_FACTOR
        );
    }

    /// [`diag_snippet`]'s contract: short input passes through borrowed (no
    /// allocation); over-cap input truncates on a `char` boundary (never
    /// splits a code point) and names the elided count.
    #[test]
    fn diag_snippet_truncates_on_char_boundaries_and_borrows_short_input() {
        let short = "ordinary-metric-name";
        assert!(matches!(
            diag_snippet(short, DIAG_SNIPPET_MAX_BYTES),
            Cow::Borrowed(s) if s == short
        ));

        let emoji = "\u{1F600}".repeat(64); // 256 bytes, 4-byte code points
        let snipped = diag_snippet(&emoji, 127);
        assert!(snipped.len() < emoji.len());
        assert!(snipped.contains("bytes truncated"));
        // Truncated at 124 (the last 4-byte boundary <= 127).
        assert!(snipped.starts_with(&"\u{1F600}".repeat(31)));
    }

    /// Reject-path amplifier fix (issue #62): a rejected data point on a
    /// metric with a near-body-cap name must NOT materialize the whole name
    /// into `rejected_message` — the embedded name is truncated via
    /// [`diag_snippet`]. Only the first rejection's (lazy) message is kept.
    #[test]
    fn reject_message_is_bounded_for_an_escape_dense_metric_name() {
        let big_name = "n".repeat(32 * 1024 * 1024); // near-body-cap
        // Zero timestamp rejects the data point (partial success).
        let req = one_metric_request(None, gauge_metric(&big_name, number_dp(0, 1.0, vec![])));
        let out = parse(&req, 0)
            .expect("a rejected data point is partial success, not a whole-request error");

        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
        let msg = out.rejected_message.expect("rejection message present");
        assert!(
            msg.len() <= DIAG_SNIPPET_MAX_BYTES + 256,
            "rejection message must be bounded by the snippet cap, got {} bytes",
            msg.len()
        );
        assert!(
            msg.contains("bytes truncated"),
            "over-cap name must be visibly truncated: {msg:?}"
        );
    }

    // -- native exponential-histogram ingest (M7-A4, issue #120) -------

    /// A scale-0 exp histogram (positive [1,2,1] at offset 0, count 4) as a
    /// one-metric request.
    fn native_exp_request() -> ExportMetricsServiceRequest {
        let dp = ExponentialHistogramDataPoint {
            time_unix_nano: 1_700_000_000_000_000_000,
            count: 4,
            sum: Some(5.0),
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![1, 2, 1],
            }),
            ..exp_histogram_dp()
        };
        one_metric_request(None, exp_histogram_metric("request_size", dp))
    }

    #[test]
    fn native_mode_stores_a_histogram_sample_and_no_flatten_floats() {
        let out = super::parse(
            &native_exp_request(),
            0,
            hist_settings(ExpHistogramMode::Native),
        )
        .expect("within the expansion budget");
        assert_eq!(out.hist_samples.len(), 1, "one native histogram sample");
        assert!(
            out.samples.is_empty(),
            "native mode emits no classic _bucket/_sum/_count floats"
        );
        let point = &out.hist_samples[0];
        assert_eq!(&*point.metric_name, "request_size");
        assert_eq!(point.histogram.count, 4);
        assert_eq!(point.histogram.positive_buckets, vec![1, 1, -1]);
        assert_eq!(point.unix_milli, 1_700_000_000_000);
        // The series is registered (labels carrier) exactly once.
        assert_eq!(out.series.len(), 1);
        assert_eq!(&*out.series[0].metric_name, "request_size");
    }

    #[test]
    fn native_mode_rejects_a_far_future_exp_histogram_point_and_writes_no_hist_sample() {
        // Same day-49_710 boundary as the number-point test, proving the
        // DateTime-safe gate also covers the `metric_hist_samples` path
        // (issues #126/#137).
        let far_future_ns: u64 = 4_294_944_000_000_000_000;
        let dp = ExponentialHistogramDataPoint {
            time_unix_nano: far_future_ns,
            count: 4,
            sum: Some(5.0),
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![1, 2, 1],
            }),
            ..exp_histogram_dp()
        };
        let req = one_metric_request(None, exp_histogram_metric("request_size", dp));
        let out = super::parse(&req, 0, hist_settings(ExpHistogramMode::Native))
            .expect("a rejected point is partial success, not a whole-request error");
        assert_eq!(out.rejected, 1);
        assert!(out.hist_samples.is_empty());
        assert!(out.samples.is_empty());
    }

    #[test]
    fn classic_mode_leaves_the_flatten_floats_unchanged_and_writes_no_hist_samples() {
        let classic = super::parse(
            &native_exp_request(),
            0,
            hist_settings(ExpHistogramMode::Classic),
        )
        .expect("within the expansion budget");
        assert!(
            classic.hist_samples.is_empty(),
            "classic mode never populates hist_samples"
        );
        // The classic flatten emits _bucket/_count (+ _sum) float series.
        assert!(
            classic
                .samples
                .iter()
                .any(|s| &*s.metric_name == "request_size_bucket")
        );
        assert!(
            classic
                .samples
                .iter()
                .any(|s| &*s.metric_name == "request_size_count")
        );
        assert!(
            classic
                .samples
                .iter()
                .any(|s| &*s.metric_name == "request_size_sum")
        );
    }

    #[test]
    fn dual_mode_emits_both_classic_floats_and_one_native_row() {
        let out = super::parse(
            &native_exp_request(),
            0,
            hist_settings(ExpHistogramMode::Dual),
        )
        .expect("within the expansion budget");
        assert_eq!(
            out.hist_samples.len(),
            1,
            "exactly one base-name native row"
        );
        assert_eq!(&*out.hist_samples[0].metric_name, "request_size");
        // Classic suffixed float series also present (disjoint fingerprints).
        assert!(
            out.samples
                .iter()
                .any(|s| &*s.metric_name == "request_size_bucket")
        );
        assert!(
            out.samples
                .iter()
                .any(|s| &*s.metric_name == "request_size_count")
        );
        // No collision dedup between them (suffixed vs base name).
        assert_eq!(out.rejected, 0);
    }

    #[test]
    fn native_mode_rejects_a_count_mismatch_with_absent_sum() {
        // buckets sum to 4 but count says 99, sum absent -> rejected, no
        // partial write.
        let dp = ExponentialHistogramDataPoint {
            time_unix_nano: 1_700_000_000_000_000_000,
            count: 99,
            sum: None,
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![1, 2, 1],
            }),
            ..exp_histogram_dp()
        };
        let req = one_metric_request(None, exp_histogram_metric("request_size", dp));
        let out = super::parse(&req, 0, hist_settings(ExpHistogramMode::Native))
            .expect("a rejected data point is partial success, not a whole-request error");
        assert_eq!(out.rejected, 1);
        assert!(out.hist_samples.is_empty(), "no partial write");
        assert!(out.samples.is_empty());
    }

    #[test]
    fn native_mode_rejects_an_aggregate_bucket_overflow() {
        let dp = ExponentialHistogramDataPoint {
            time_unix_nano: 1_700_000_000_000_000_000,
            count: 0,
            sum: None,
            zero_count: 1,
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![u64::MAX],
            }),
            ..exp_histogram_dp()
        };
        let req = one_metric_request(None, exp_histogram_metric("request_size", dp));
        let out = super::parse(&req, 0, hist_settings(ExpHistogramMode::Native))
            .expect("partial success");
        assert_eq!(out.rejected, 1);
        assert!(out.hist_samples.is_empty());
    }

    #[test]
    fn within_request_gauge_and_native_histogram_collision_drops_the_float() {
        // A gauge `foo{l=x}@T` and an ExponentialHistogram `foo{l=x}@T` in one
        // request share labels => same fingerprint, same (name, fp, ms). The
        // histogram wins: the float is dropped, rejected == 1.
        let attrs = vec![kv("l", Value::StringValue("x".into()))];
        let gauge = gauge_metric(
            "foo",
            number_dp(1_700_000_000_000_000_000, 1.0, attrs.clone()),
        );
        let exp_dp = ExponentialHistogramDataPoint {
            time_unix_nano: 1_700_000_000_000_000_000,
            count: 4,
            sum: Some(5.0),
            attributes: attrs,
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![1, 2, 1],
            }),
            ..exp_histogram_dp()
        };
        let exp = exp_histogram_metric("foo", exp_dp);
        let req = request(vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![scope_metrics(vec![gauge, exp])],
            schema_url: String::new(),
        }]);
        let out =
            super::parse(&req, 0, hist_settings(ExpHistogramMode::Native)).expect("within budget");
        assert_eq!(out.hist_samples.len(), 1, "the histogram is kept");
        assert!(
            out.samples.is_empty(),
            "the colliding float sample is dropped (histogram wins)"
        );
        assert_eq!(out.rejected, 1);
        assert!(
            out.rejected_message
                .as_deref()
                .unwrap_or_default()
                .contains("native histogram present"),
            "the drop is reported: {:?}",
            out.rejected_message
        );
    }

    /// The transient histogram-wins dedup key set is charged against the
    /// expansion budget BEFORE it is materialized (issue #120 code review):
    /// its per-native-sample cost is accounted, and — unlike the pre-fix code
    /// — cannot admit an unbudgeted allocation. Exercised directly on the
    /// private helper because the tipping point is unreachable through
    /// `parse` at production budget scale (each native sample already charges
    /// `SAMPLE_ROW_OVERHEAD`, so millions would be needed to approach it).
    #[test]
    fn dedup_histogram_wins_charges_its_key_set_against_the_budget() {
        // A real HistogramPoint plus a float that collides on (name, fp, ms).
        let parsed = super::parse(
            &native_exp_request(),
            0,
            hist_settings(ExpHistogramMode::Native),
        )
        .expect("within budget");
        let hist_sample = parsed.hist_samples[0].clone();
        let float = MetricPoint {
            metric_name: Arc::clone(&hist_sample.metric_name),
            fingerprint: hist_sample.fingerprint,
            unix_milli: hist_sample.unix_milli,
            value: 1.0,
        };

        // (a) With headroom: the float is dropped and the key set is charged.
        let mut out = ParsedMetrics {
            samples: vec![float.clone()],
            hist_samples: vec![hist_sample.clone()],
            ..Default::default()
        };
        let mut bytes = 0usize;
        super::dedup_histogram_wins(&mut out, &mut bytes).expect("headroom");
        assert!(out.samples.is_empty(), "the colliding float is dropped");
        assert_eq!(out.rejected, 1);
        assert_eq!(
            bytes, HIST_DEDUP_KEY_BYTES,
            "one native sample charges exactly one dedup key slot"
        );

        // (b) At the budget ceiling: the dedup key charge itself trips it,
        // proving the native dedup allocation is now accounted.
        let mut out = ParsedMetrics {
            samples: vec![float],
            hist_samples: vec![hist_sample],
            ..Default::default()
        };
        let mut bytes = MAX_EXPANDED_BYTES;
        let err = super::dedup_histogram_wins(&mut out, &mut bytes)
            .expect_err("the dedup key charge must trip a full budget");
        assert!(
            matches!(err, LogsIngestError::OversizeMessage { limit, .. } if limit == MAX_EXPANDED_BYTES),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn native_mode_stale_flag_stores_a_stale_marker() {
        let dp = ExponentialHistogramDataPoint {
            time_unix_nano: 1_700_000_000_000_000_000,
            count: 4,
            sum: Some(5.0),
            flags: DataPointFlags::NoRecordedValueMask as u32,
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![1, 2, 1],
            }),
            ..exp_histogram_dp()
        };
        let req = one_metric_request(None, exp_histogram_metric("request_size", dp));
        let out =
            super::parse(&req, 0, hist_settings(ExpHistogramMode::Native)).expect("within budget");
        assert_eq!(out.hist_samples.len(), 1);
        let histogram = &out.hist_samples[0].histogram;
        assert_eq!(histogram.count, 0, "stale marker carries no observations");
        assert_eq!(histogram.sum.to_bits(), STALE_NAN_BITS);
        assert!(histogram.positive_spans.is_empty());
    }

    /// Every other point kind in the shape the collector's scrape receiver
    /// sends when a series disappears (flag set, zero counts, no sum where
    /// the kind allows none). Each sample it produces is a stale marker.
    #[test]
    fn every_point_kind_in_the_collectors_stale_shape_is_stored_as_markers() {
        const TIME_NS: u64 = 1_700_000_000_000_000_000;
        let stale = DataPointFlags::NoRecordedValueMask as u32;
        // `(metric_name, le or quantile or "")` of every sample, sorted,
        // after asserting each one is the stale marker.
        let names = |out: &ParsedMetrics| -> Vec<(String, String)> {
            assert_eq!(out.rejected, 0, "{:?}", out.rejected_message);
            let mut names: Vec<(String, String)> = out
                .samples
                .iter()
                .map(|sample| {
                    assert_eq!(
                        sample.value.to_bits(),
                        STALE_NAN_BITS,
                        "{} is not the stale marker",
                        sample.metric_name
                    );
                    let labels = &out
                        .series
                        .iter()
                        .find(|r| r.fingerprint == sample.fingerprint)
                        .expect("every sample registers its series")
                        .labels;
                    let extra = labels
                        .get("le")
                        .or_else(|| labels.get("quantile"))
                        .unwrap_or("");
                    (sample.metric_name.to_string(), extra.to_string())
                })
                .collect();
            names.sort();
            names
        };
        let pairs = |expected: &[(&str, &str)]| -> Vec<(String, String)> {
            expected
                .iter()
                .map(|(n, e)| (n.to_string(), e.to_string()))
                .collect()
        };

        // Classic histogram: every bucket count 0, count and sum unset.
        let hist = HistogramDataPoint {
            flags: stale,
            ..histogram_dp(TIME_NS, 0, None, vec![0, 0, 0], vec![0.1, 1.0])
        };
        let req = one_metric_request(
            None,
            histogram_metric("h", AggregationTemporality::Cumulative, hist),
        );
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(
            names(&out),
            pairs(&[
                ("h_bucket", "+Inf"),
                ("h_bucket", "0.1"),
                ("h_bucket", "1"),
                ("h_count", ""),
            ])
        );

        // Summary: sum and count 0, each quantile present with value 0.
        let summary = SummaryDataPoint {
            flags: stale,
            ..summary_dp(TIME_NS, 0, 0.0, vec![(0.5, 0.0), (0.99, 0.0)])
        };
        let metric = Metric {
            name: "s".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Summary(Summary {
                data_points: vec![summary],
            })),
        };
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(
            names(&out),
            pairs(&[("s", "0.5"), ("s", "0.99"), ("s_count", ""), ("s_sum", ""),])
        );

        // Exponential histogram: count 0, sum unset, no buckets.
        let exp = ExponentialHistogramDataPoint {
            time_unix_nano: TIME_NS,
            count: 0,
            sum: None,
            flags: stale,
            ..exp_histogram_dp()
        };
        let req = one_metric_request(None, exp_histogram_metric("e", exp));
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(
            names(&out),
            pairs(&[("e_bucket", "+Inf"), ("e_bucket", "0"), ("e_count", "")])
        );

        let out = super::parse(&req, 0, hist_settings(ExpHistogramMode::Native))
            .expect("within the expansion budget");
        assert_eq!(out.rejected, 0, "{:?}", out.rejected_message);
        assert!(out.samples.is_empty());
        assert_eq!(out.hist_samples.len(), 1);
        let h = &out.hist_samples[0].histogram;
        assert_eq!(h.sum.to_bits(), STALE_NAN_BITS);
        assert_eq!(h.count, 0);
    }

    // -- AnyValue recursion-depth guard (finding #54) --------------------

    /// The inner `Value` of an `AnyValue` tree `levels` nodes deep (a scalar
    /// leaf wrapped in `levels - 1` `ArrayValue` containers). The `kv` helper
    /// wraps it back into the depth-1 root `AnyValue`, so the resulting
    /// attribute value tree is exactly `levels` `AnyValue` nodes deep. Built
    /// iteratively; used only at `levels <= MAX_ANYVALUE_DEPTH + 1`, so its
    /// `Drop` recursion is trivially safe.
    fn deep_value(levels: usize) -> Value {
        let mut value = AnyValue {
            value: Some(Value::StringValue("leaf".to_string())),
        };
        for _ in 1..levels {
            value = AnyValue {
                value: Some(Value::ArrayValue(ArrayValue {
                    values: vec![value],
                })),
            };
        }
        value.value.expect("nested value is present")
    }

    fn gauge_with_deep_attr(levels: usize) -> ExportMetricsServiceRequest {
        let dp = number_dp(
            1_700_000_000_000_000_000,
            1.0,
            vec![kv("deep", deep_value(levels))],
        );
        one_metric_request(None, gauge_metric("g", dp))
    }

    #[test]
    fn parse_accepts_data_point_attribute_nesting_at_the_depth_cap() {
        let req = gauge_with_deep_attr(crate::protocols::otlp_depth::MAX_ANYVALUE_DEPTH);
        let out = parse(&req, 0).expect("at-cap data-point attribute is within the depth guard");
        assert_eq!(out.samples.len(), 1);
    }

    #[test]
    fn parse_rejects_data_point_attribute_nesting_past_the_depth_cap() {
        // One container level deeper than the accepted case above — WITHOUT
        // the guard this parses identically (renders and yields one sample);
        // the guard makes it a whole-request reject before any sample is
        // materialized, proving the reject is non-vacuous.
        let req = gauge_with_deep_attr(crate::protocols::otlp_depth::MAX_ANYVALUE_DEPTH + 1);
        let err =
            parse(&req, 0).expect_err("over-depth data-point attribute is rejected whole-request");
        assert!(matches!(err, LogsIngestError::OversizeMessage { .. }));
    }
    // -- exemplars (issue #501) ------------------------------------------

    const T_NS: u64 = 1_700_000_000_000_000_000;

    fn trace_bytes() -> Vec<u8> {
        (1..=16u8).collect()
    }

    fn span_bytes() -> Vec<u8> {
        (17..=24u8).collect()
    }

    fn exemplar_at(time_unix_nano: u64, value: Option<exemplar::Value>) -> Exemplar {
        Exemplar {
            filtered_attributes: vec![],
            time_unix_nano,
            value,
            span_id: vec![],
            trace_id: vec![],
        }
    }

    fn double_exemplar(value: f64) -> Exemplar {
        exemplar_at(T_NS, Some(exemplar::Value::AsDouble(value)))
    }

    fn with_ids(ex: Exemplar) -> Exemplar {
        Exemplar {
            trace_id: trace_bytes(),
            span_id: span_bytes(),
            ..ex
        }
    }

    fn sum_metric(name: &str, dp: NumberDataPoint) -> Metric {
        Metric {
            name: name.to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![dp],
                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                is_monotonic: true,
            })),
        }
    }

    fn str_value(s: &str) -> Value {
        Value::StringValue(s.to_string())
    }

    /// The series ID of the sample named `name` whose `le` is `le`.
    fn bucket_fp(out: &ParsedMetrics, name: &str, le: &str) -> Fingerprint {
        out.series
            .iter()
            .find(|r| &*r.metric_name == name && r.labels.get("le") == Some(le))
            .unwrap_or_else(|| panic!("no {name}{{le={le:?}}} series"))
            .fingerprint
    }

    /// The `le` of the series an exemplar was attached to, or `None` when
    /// that series has no `le`.
    fn le_of(out: &ParsedMetrics, ex: &ExemplarPoint) -> Option<String> {
        out.series
            .iter()
            .find(|r| r.metric_name == ex.metric_name && r.fingerprint == ex.fingerprint)
            .unwrap_or_else(|| panic!("an exemplar on an unregistered series: {ex:?}"))
            .labels
            .get("le")
            .map(str::to_string)
    }

    /// **O1: a Sum's and a Gauge's exemplars go to their own sample's
    /// series**, with their time, value, ids and attributes.
    #[test]
    fn sum_and_gauge_points_carry_their_exemplars_to_their_own_series() {
        let mut sum_dp = number_dp(T_NS, 10.0, vec![]);
        sum_dp.exemplars = vec![Exemplar {
            filtered_attributes: vec![kv("user", str_value("alice"))],
            ..with_ids(exemplar_at(
                T_NS - 1_000_000_000,
                Some(exemplar::Value::AsDouble(0.5)),
            ))
        }];
        let mut gauge_dp = number_dp(T_NS, 20.0, vec![]);
        gauge_dp.exemplars = vec![exemplar_at(T_NS, Some(exemplar::Value::AsInt(3)))];
        let req = request(vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![scope_metrics(vec![
                sum_metric("requests", sum_dp),
                gauge_metric("temperature", gauge_dp),
            ])],
            schema_url: String::new(),
        }]);
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 0);
        assert_eq!(out.exemplars.len(), 2, "{:?}", out.exemplars);
        let sample = |value: f64| {
            out.samples
                .iter()
                .find(|s| s.value == value)
                .expect("the data point's sample")
        };
        let (sum, gauge) = (sample(10.0), sample(20.0));

        let exemplar = &out.exemplars[0];
        assert_eq!(exemplar.metric_name, sum.metric_name);
        assert_eq!(exemplar.fingerprint, sum.fingerprint);
        assert_eq!(exemplar.unix_milli, 1_700_000_000_000 - 1_000);
        assert_eq!(exemplar.value, 0.5);
        assert_eq!(exemplar.trace_id.to_vec(), trace_bytes());
        assert_eq!(exemplar.span_id.to_vec(), span_bytes());
        assert_eq!(
            exemplar.labels,
            LabelSet::from_verbatim([("user".to_string(), "alice".to_string())])
        );
        assert!(!exemplar.histogram);

        let exemplar = &out.exemplars[1];
        assert_eq!(exemplar.metric_name, gauge.metric_name);
        assert_eq!(exemplar.fingerprint, gauge.fingerprint);
        assert_eq!(exemplar.unix_milli, 1_700_000_000_000);
        assert_eq!(exemplar.value, 3.0);
        assert_eq!(exemplar.trace_id, [0; 16]);
        assert_eq!(exemplar.span_id, [0; 8]);
        assert!(exemplar.labels.is_empty());
        assert!(!exemplar.histogram);
    }

    /// **O2: a Histogram exemplar goes to the first bucket whose bound its
    /// value does not exceed**, whatever order the exemplars arrive in, and
    /// never to `_sum` or `_count`.
    #[test]
    fn a_histogram_exemplar_goes_to_the_first_bucket_its_value_does_not_exceed() {
        let mut dp = histogram_dp(T_NS, 4, Some(11.5), vec![2, 1, 1], vec![1.0, 5.0]);
        dp.exemplars = [7.0, 0.5, 3.0, 1.0].map(double_exemplar).to_vec();
        let metric = histogram_metric("latency", AggregationTemporality::Cumulative, dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.exemplars.len(), 4);
        let on = |le: &str| -> Vec<f64> {
            let fp = bucket_fp(&out, "latency_bucket", le);
            out.exemplars
                .iter()
                .filter(|e| e.fingerprint == fp && &*e.metric_name == "latency_bucket")
                .map(|e| e.value)
                .collect()
        };
        assert_eq!(on("1"), vec![0.5, 1.0]);
        assert_eq!(on("5"), vec![3.0]);
        assert_eq!(on("+Inf"), vec![7.0]);
        assert!(
            out.exemplars
                .iter()
                .all(|e| &*e.metric_name == "latency_bucket" && !e.histogram),
            "none on _sum or _count: {:?}",
            out.exemplars
        );
    }

    /// **O3: an exponential histogram's exemplar follows the form it is
    /// stored in**: the flattened bucket under `classic`, the native series
    /// under `native`, both under `dual`.
    #[test]
    fn an_exponential_histogram_exemplar_follows_the_stored_form() {
        let mut req = native_exp_request();
        let Some(metric::Data::ExponentialHistogram(exp)) =
            req.resource_metrics[0].scope_metrics[0].metrics[0]
                .data
                .as_mut()
        else {
            panic!("an exponential histogram");
        };
        exp.data_points[0].exemplars = vec![double_exemplar(3.0)];

        // Bounds 0, 2, 4, 8, +Inf: 4 is the first 3.0 does not exceed.
        let classic = super::parse(&req, 0, hist_settings(ExpHistogramMode::Classic))
            .expect("within the expansion budget");
        assert_eq!(classic.exemplars.len(), 1);
        let exemplar = &classic.exemplars[0];
        assert_eq!(&*exemplar.metric_name, "request_size_bucket");
        assert_eq!(
            exemplar.fingerprint,
            bucket_fp(&classic, "request_size_bucket", "4")
        );
        assert!(!exemplar.histogram);

        let native = super::parse(&req, 0, hist_settings(ExpHistogramMode::Native))
            .expect("within the expansion budget");
        assert_eq!(native.exemplars.len(), 1);
        let exemplar = &native.exemplars[0];
        assert_eq!(exemplar.metric_name, native.hist_samples[0].metric_name);
        assert_eq!(exemplar.fingerprint, native.hist_samples[0].fingerprint);
        assert!(exemplar.histogram);
        assert_eq!(exemplar.value, 3.0);

        let dual = super::parse(&req, 0, hist_settings(ExpHistogramMode::Dual))
            .expect("within the expansion budget");
        assert_eq!(dual.exemplars.len(), 2);
        let native_one: Vec<_> = dual.exemplars.iter().filter(|e| e.histogram).collect();
        assert_eq!(native_one.len(), 1);
        assert_eq!(native_one[0].fingerprint, dual.hist_samples[0].fingerprint);
        let classic_one: Vec<_> = dual.exemplars.iter().filter(|e| !e.histogram).collect();
        assert_eq!(classic_one.len(), 1);
        assert_eq!(
            classic_one[0].fingerprint,
            bucket_fp(&dual, "request_size_bucket", "4")
        );
    }

    /// **O4: filtered attributes are kept while they and the ids come to at
    /// most 128 characters**, counted in characters, not bytes; above that
    /// the attributes are dropped and the ids kept.
    #[test]
    fn filtered_attributes_are_kept_to_128_characters_with_the_ids() {
        let parse_one = |ex: Exemplar| {
            let mut dp = number_dp(T_NS, 1.0, vec![]);
            dp.exemplars = vec![ex];
            let out = parse(&one_metric_request(None, gauge_metric("g", dp)), 0)
                .expect("within the expansion budget");
            assert_eq!(out.exemplars.len(), 1, "the exemplar is kept either way");
            out.exemplars[0].clone()
        };
        // trace_id + 32 hex = 40, span_id + 16 hex = 23: 63 characters.
        let at = |value: String| Exemplar {
            filtered_attributes: vec![kv("k", Value::StringValue(value))],
            ..with_ids(double_exemplar(1.0))
        };

        // 63 + 1 + 64 = 128 characters, though the value alone is 128 bytes.
        let kept = parse_one(at("é".repeat(64)));
        assert_eq!(kept.labels.get("k"), Some("é".repeat(64).as_str()));
        assert_eq!(kept.trace_id.to_vec(), trace_bytes());

        // 129 characters: the attributes go, the ids stay.
        let dropped = parse_one(at("é".repeat(65)));
        assert!(dropped.labels.is_empty(), "{:?}", dropped.labels);
        assert_eq!(dropped.trace_id.to_vec(), trace_bytes());
        assert_eq!(dropped.span_id.to_vec(), span_bytes());

        // No ids: 1 + 127 = 128 characters, kept.
        let no_ids = parse_one(Exemplar {
            filtered_attributes: vec![kv("k", Value::StringValue("a".repeat(127)))],
            ..double_exemplar(1.0)
        });
        assert_eq!(no_ids.labels.get("k"), Some("a".repeat(127).as_str()));
    }

    /// **O5: an exemplar with no value or a time it cannot store is dropped
    /// on its own**: its data point is stored and nothing is rejected.
    #[test]
    fn an_exemplar_without_a_value_or_with_an_unstorable_time_is_dropped_alone() {
        // 2107-01-01T00:00:00Z, past the last storable day.
        let in_2107_ns: u64 = 4_323_283_200 * 1_000_000_000;
        let mut dp = number_dp(T_NS, 1.0, vec![]);
        dp.exemplars = vec![
            exemplar_at(T_NS, None),
            exemplar_at(0, Some(exemplar::Value::AsDouble(1.0))),
            exemplar_at(in_2107_ns, Some(exemplar::Value::AsDouble(2.0))),
            exemplar_at(T_NS, Some(exemplar::Value::AsDouble(3.0))),
        ];
        let req = request(vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![scope_metrics(vec![sum_metric("requests", dp)])],
            schema_url: String::new(),
        }]);
        let out = parse(&req, 0).expect("within the expansion budget");
        assert_eq!(out.samples.len(), 1);
        assert_eq!(out.rejected, 0);
        assert_eq!(out.rejected_message, None);
        assert_eq!(out.exemplars.len(), 1, "{:?}", out.exemplars);
        assert_eq!(out.exemplars[0].value, 3.0);
    }

    /// **O6: a rejected data point keeps none of its exemplars**, and a
    /// `dual` point whose native form is rejected keeps the exemplar of its
    /// stored classic form only.
    #[test]
    fn a_rejected_data_point_keeps_none_of_its_exemplars() {
        // Counts summing to 4 against a count of 99.
        let mut dp = histogram_dp(T_NS, 99, Some(1.0), vec![2, 1, 1], vec![1.0, 5.0]);
        dp.exemplars = vec![double_exemplar(3.0)];
        let metric = histogram_metric("latency", AggregationTemporality::Cumulative, dp);
        let out = parse(&one_metric_request(None, metric), 0).expect("within the expansion budget");
        assert_eq!(out.rejected, 1);
        assert!(out.samples.is_empty());
        assert!(out.exemplars.is_empty(), "{:?}", out.exemplars);

        // Scale -5 is below the native minimum: the native form is rejected
        // and the classic flatten is stored.
        let mut dp = ExponentialHistogramDataPoint {
            time_unix_nano: T_NS,
            count: 4,
            sum: Some(5.0),
            scale: -5,
            positive: Some(Buckets {
                offset: 0,
                bucket_counts: vec![1, 2, 1],
            }),
            ..exp_histogram_dp()
        };
        dp.exemplars = vec![double_exemplar(3.0)];
        let req = one_metric_request(None, exp_histogram_metric("request_size", dp));
        let out = super::parse(&req, 0, hist_settings(ExpHistogramMode::Dual))
            .expect("within the expansion budget");
        assert_eq!(out.rejected, 1, "the native form is rejected");
        assert!(out.hist_samples.is_empty());
        assert!(!out.samples.is_empty(), "the classic form is stored");
        assert_eq!(out.exemplars.len(), 1, "{:?}", out.exemplars);
        let exemplar = &out.exemplars[0];
        assert!(
            !exemplar.histogram,
            "no exemplar for the rejected native form"
        );
        assert_eq!(&*exemplar.metric_name, "request_size_bucket");
        // The first stored bound 3.0 does not exceed.
        let first_bound = out
            .series
            .iter()
            .filter(|r| &*r.metric_name == "request_size_bucket")
            .filter_map(|series| {
                let le = series.labels.get("le")?;
                let bound: f64 = le.parse().ok()?;
                (bound >= 3.0).then_some((bound, series.fingerprint))
            })
            .min_by(|a, b| a.0.total_cmp(&b.0))
            .expect("a bucket at or above 3.0");
        assert_eq!(exemplar.fingerprint, first_bound.1);
        assert_ne!(le_of(&out, exemplar).as_deref(), Some("+Inf"));
    }

    /// **O7: an attribute named for an id yields to the id**: dropped when
    /// that id is set, kept as a label when it is not.
    #[test]
    fn an_id_named_attribute_yields_to_the_id() {
        let parse_one = |ex: Exemplar| {
            let mut dp = number_dp(T_NS, 1.0, vec![]);
            dp.exemplars = vec![ex];
            let out = parse(&one_metric_request(None, gauge_metric("g", dp)), 0)
                .expect("within the expansion budget");
            assert_eq!(out.exemplars.len(), 1);
            out.exemplars[0].clone()
        };
        let attrs = vec![
            kv("trace_id", str_value("x")),
            kv("span_id", str_value("y")),
        ];
        let with = parse_one(Exemplar {
            filtered_attributes: attrs.clone(),
            ..with_ids(double_exemplar(1.0))
        });
        assert!(with.labels.is_empty(), "{:?}", with.labels);
        let without = parse_one(Exemplar {
            filtered_attributes: attrs,
            ..double_exemplar(1.0)
        });
        assert_eq!(
            without.labels,
            LabelSet::from_verbatim([
                ("span_id".to_string(), "y".to_string()),
                ("trace_id".to_string(), "x".to_string()),
            ])
        );
    }

    /// **O8: an exemplar's charge covers the point it builds**: the point
    /// itself, one label slot per attribute and the attributes' text.
    #[test]
    fn the_exemplar_charge_covers_the_point_it_builds() {
        let ex = Exemplar {
            filtered_attributes: vec![
                kv("user", str_value("alice")),
                kv("region", str_value("eu-west-1")),
            ],
            ..with_ids(double_exemplar(1.0))
        };
        let text = "user".len() + "alice".len() + "region".len() + "eu-west-1".len();
        assert!(
            exemplar_charge(&ex)
                >= std::mem::size_of::<ExemplarPoint>()
                    + 2 * std::mem::size_of::<(String, String)>()
                    + text,
            "charge {}",
            exemplar_charge(&ex)
        );
    }

    /// **O9: an exemplar's attribute is charged before it is converted.** A
    /// key-value list rendered at up to six times its wire length, larger
    /// than the budget allows, fails the request, though the 128-character
    /// rule would drop it.
    #[test]
    fn an_exemplar_attribute_is_charged_before_it_is_converted() {
        let len = MAX_EXPANDED_BYTES / MAX_JSON_ESCAPE_FACTOR + (1 << 20);
        let big = Value::KvlistValue(KeyValueList {
            values: vec![kv("v", Value::StringValue("a".repeat(len)))],
        });
        let mut dp = number_dp(T_NS, 1.0, vec![]);
        dp.exemplars = vec![Exemplar {
            filtered_attributes: vec![kv("big", big)],
            ..double_exemplar(1.0)
        }];
        let req = request(vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![scope_metrics(vec![sum_metric("requests", dp)])],
            schema_url: String::new(),
        }]);
        let result = parse(&req, 0);
        assert!(
            matches!(
                result,
                Err(LogsIngestError::OversizeMessage {
                    limit: MAX_EXPANDED_BYTES,
                    ..
                })
            ),
            "{:?}",
            result.as_ref().map(|out| out.exemplars.len())
        );
    }
}

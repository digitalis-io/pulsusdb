//! Data model fundamentals: labels, fingerprints, samples, series, and time
//! types shared across ingestion and query engines. See
//! docs/architecture.md §2.

mod canonical;
mod fingerprint;
mod float_histogram;
mod histogram;
mod labels;
mod matcher;
mod namespace;
mod sample;
mod tenant;
mod time;

pub use canonical::{
    METRIC_NAME_LABEL, SERVICE_NAME_LABEL, canonicalize_label_key, is_log_label_name,
    log_label_name,
};
pub use fingerprint::{
    SERIES_NAME_PREFIX_BITS, build_metric_buffer, build_series_buffer, build_stream_buffer,
    compose128, metric_fingerprint, raw_cityhash64, series_fingerprint, series_name_prefix,
    stream_fingerprint,
};
pub use float_histogram::{
    Bucket as FloatBucket, CombineOp, CombineOutcome, CounterResetHint, FloatHistogram,
    FloatHistogramOpError, KahanAddOutcome,
};
pub use histogram::{
    CUSTOM_BUCKETS_SCHEMA, EXPONENTIAL_SCHEMA_MAX, EXPONENTIAL_SCHEMA_MIN, HistogramColumns,
    HistogramError, NativeHistogram, SampleValue, Span, ValueType,
};
pub use labels::{LabelError, LabelSet, resolve_structured_metadata, retain_non_empty_values};
pub use matcher::{LabelMatcher, MatchOp};
pub use namespace::Namespace;
pub use sample::{LogSample, MetricSample, STALE_NAN_BITS, Series};
pub use tenant::{
    MAX_TENANT_BYTES, TENANT_HEADER, Tenant, TenantError, is_identifier, tenant_from_headers,
};
pub use time::{
    ACTIVITY_BUCKET_MS, Date, Fingerprint, FpArray, FpLiteral, FpSet, UnixMilli, UnixNano,
    floor_to_activity_bucket,
};

#[cfg(test)]
mod tests {
    #[test]
    fn crate_compiles() {}
}

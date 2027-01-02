//! A remote write of a few metrics, for the suites that ask about costs and
//! emissions beside metrics.

use prost::Message;
use pulsus_write::protocols::remote_write::{
    Exemplar, Label, MetricMetadataProto, Sample, TimeSeries, WriteRequest,
};

/// Of each `{job="a"}`: 0 a minute before `now`, in milliseconds, and its
/// value at `now`, with a description and an exemplar.
pub fn pushed(now: i64, metrics: &[(&str, f64)]) -> Vec<u8> {
    let label = |name: &str, value: &str| Label {
        name: name.to_owned(),
        value: value.to_owned(),
    };
    let sample = |(timestamp, value)| Sample { value, timestamp };
    let series = metrics.iter().map(|(name, value)| TimeSeries {
        labels: vec![label("__name__", name), label("job", "a")],
        samples: [(now - 60_000, 0.0), (now, *value)].map(sample).into(),
        histograms: Vec::new(),
        exemplars: vec![Exemplar {
            labels: vec![label("trace_id", "abc")],
            value: 1.0,
            timestamp: now,
        }],
    });
    let described = metrics.iter().map(|(name, _)| MetricMetadataProto {
        r#type: 2,
        metric_family_name: (*name).to_owned(),
        help: "h".to_owned(),
        unit: String::new(),
    });
    let request = WriteRequest {
        timeseries: series.collect(),
        metadata: described.collect(),
    };
    snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .expect("compress the write")
}

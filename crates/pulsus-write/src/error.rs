//! `LogsIngestError` taxonomy for the OTLP logs receiver (issue #8).
//! Every variant maps to exactly one whole-request `(HTTP status,
//! google.rpc.Status.code)` pair (architect plan amendment 2,
//! `src/ingest/http.rs`) — malformed/decompression/oversize classes to
//! HTTP 400 / `code = 3` (`INVALID_ARGUMENT`), the stream-less-request
//! class to HTTP 422 / `code = 3`, everything else here
//! (channel/body-read failures not attributable to the payload) to HTTP
//! 503 / `code = 14` (`UNAVAILABLE`) on the OTLP routes and HTTP 500
//! elsewhere (issue #1107). Sink backpressure (HTTP 429 / `code =
//! 8`, `RESOURCE_EXHAUSTED`) is deliberately not a variant of this enum —
//! it is carried by [`crate::ingest::Backpressure`], a distinct type,
//! because it originates from the sink seam, not from parsing the request.

use thiserror::Error;

/// Errors from decompressing/decoding an OTLP `/v1/logs` request body.
/// Follows the `pulsus-schema::SchemaError` style: one variant per
/// distinguishable failure, each carrying enough context for an actionable
/// error message.
#[derive(Debug, Error)]
pub enum LogsIngestError {
    /// The request body could not be read off the connection (e.g. the
    /// client disconnected mid-upload). Not a malformed-payload class
    /// error — the payload's shape was never established — so it maps to
    /// `UNAVAILABLE` (503) on the OTLP routes and to `500` elsewhere, not to
    /// `INVALID_ARGUMENT` (400).
    #[error("failed to read request body: {0}")]
    BodyRead(String),

    /// `Content-Encoding` names a scheme this receiver does not support.
    #[error("unsupported Content-Encoding {0:?}: expected identity, gzip, zstd, or snappy")]
    UnsupportedEncoding(String),

    /// Decompressing the body failed (gzip/zstd/snappy stream corrupt or
    /// truncated). `reason` is a message, not a boxed `std::error::Error`
    /// (deliberately not named `source` — `thiserror` treats a field named
    /// `source` as the error's `Error::source()`, which requires it to
    /// implement `std::error::Error` itself).
    #[error("failed to decompress {encoding} request body: {reason}")]
    Decompress {
        encoding: &'static str,
        reason: String,
    },

    /// The decompressed body exceeds the documented zip-bomb guard
    /// (`crate::ingest::decompress::MAX_DECOMPRESSED_BYTES`, architect plan
    /// amendment 2).
    #[error(
        "decompressed request body exceeds the {limit}-byte cap (zip-bomb guard, \
         docs/architecture.md §4)"
    )]
    OversizeBody { limit: usize },

    /// The (decompressed) request body is not a valid
    /// `ExportLogsServiceRequest` protobuf message. Whole-request atomic
    /// failure — never partially applied (architect plan amendment).
    #[error("malformed ExportLogsServiceRequest protobuf: {0}")]
    Decode(#[from] prost::DecodeError),

    /// The (decompressed) request body was sent with `Content-Type:
    /// application/json` but is not a valid OTLP/JSON (proto3-JSON) encoding
    /// of the signal's `Export*ServiceRequest` — malformed JSON, a wrong
    /// field shape, or a value form this receiver cannot resolve (e.g. an
    /// unknown enum name; both the integer and the proto3-JSON string-name
    /// enum forms are accepted — issues #76, #98).
    /// Same whole-request 400-class as [`Self::Decode`]: OTLP/JSON is a second
    /// wire encoding of the identical message, so a decode failure is the same
    /// structural error, never a partial apply.
    #[error("malformed OTLP/JSON request body: {0}")]
    DecodeJson(#[from] serde_json::Error),

    /// A decoded message's repeated-field count exceeds a documented
    /// structural bound (issue #28 code review hardening finding): a
    /// decode-time DoS guard against a body that decodes successfully
    /// (within the 64 MiB decompressed-size cap) but unpacks into a far
    /// larger in-memory structure via many minimal-length repeated
    /// submessages — e.g. millions of near-empty `TimeSeries`/`Label`
    /// entries, each only a few wire bytes but tens of heap-adjacent bytes
    /// once decoded. `field` names the exceeded repeated field, `limit`/
    /// `actual` make the whole-request `400` actionable. Structural class
    /// (same as [`Self::OversizeBody`]) — checked immediately after decode,
    /// before any further per-element processing.
    #[error("{field} count {actual} exceeds the documented limit of {limit}")]
    OversizeMessage {
        field: &'static str,
        limit: usize,
        actual: usize,
    },

    /// A Loki push body (issue #77) was structurally decodable but
    /// semantically malformed: bad JSON, a malformed Prometheus label-set
    /// literal in a `StreamAdapter.labels` string, or a non-numeric/
    /// overflowing entry timestamp. A whole-request 400-class failure (Loki
    /// has no partial-success channel) — same `(400, code = 3)` group as the
    /// structural/decode variants above, added to [`classify`]'s 400 arm
    /// (`ingest/http.rs`).
    ///
    /// [`classify`]: crate::ingest::http
    #[error("malformed Loki push request: {0}")]
    LokiDecode(String),

    /// A label name that the reference's ingest path refuses to name a label
    /// with at all (issue #259): an EMPTY structured-metadata / attribute
    /// name, or one that sanitizes to nothing but underscores. Both come from
    /// the single reference predicate
    /// `otlptranslator.LabelNamer.Build`
    /// (`vendor/github.com/prometheus/otlptranslator/label_namer.go:66-90 @
    /// v3.7.4`); see
    /// [`validate_label_name`](crate::protocols::label_name::validate_label_name)
    /// for the rule and its two call sites in the reference.
    ///
    /// The payload is the reference's error text, and the variant deliberately
    /// renders it with no envelope of OUR own (`#[error("{0}")]`) — every
    /// envelope in it belongs to the reference. Each transport puts a
    /// different one there, which is why the payload is built per seam:
    ///
    /// | seam | payload | reference |
    /// |---|---|---|
    /// | Loki push | `label name is empty` | bare error, `pkg/distributor/distributor.go:703-706 @ v3.7.4` |
    /// | OTLP | `symbolizer lookup: label name is empty` | `fmt.Errorf("symbolizer lookup: %w", …)`, `pkg/loghttp/push/otlp.go:613 @ v3.7.4` |
    ///
    /// **What is byte-identical, exactly.** On the Loki push transport the
    /// whole response BODY is: the reference's writer appends `\n`
    /// (`http.Error` -> `fmt.Fprintln`, `pkg/loghttp/push/push.go:606-608 @
    /// v3.7.4`) and so does ours
    /// ([`loki_error_response`](crate::ingest::http)) — measured, the same 20
    /// bytes `label name is empty\n`. On the OTLP transport the `message`
    /// STRING is byte-identical, but the enclosing `google.rpc.Status` is not:
    /// the reference omits the `code` field deliberately
    /// (`grpcstatus.New(0, errorStr)`, `push.go:571-582 @ v3.7.4`, "Status 0
    /// because we omit the Status.code field") while this receiver sets
    /// `code = 3` for every 400-class failure on every signal (issue #8/#15
    /// architect plan amendment 2) — a pre-existing, receiver-wide contract,
    /// not something this variant chose. A third, narrow difference lives
    /// inside the normalization message on both transports: the offending
    /// name is echoed through each runtime's debug quoter, which spell an
    /// escape differently for an unprintable name (see
    /// [`validate_label_name`](crate::protocols::label_name::validate_label_name)
    /// for the exhaustive bound and docs/api.md §8.2 for the ledger entry).
    ///
    /// Whole-request 400-class failure — the reference has no partial-success
    /// channel on either affected transport — so it joins [`classify`]'s 400
    /// arm (`ingest/http.rs`). That is a DELIBERATE, measured divergence on
    /// one of the two transports: the reference answers this same condition
    /// `400` on its OTLP receiver (the error surfaces during request parsing,
    /// `pkg/loghttp/push/otlp.go:611-614 @ v3.7.4` -> `pkg/distributor/http.go:88-98`)
    /// but `500` on its Loki-push receiver, where the error escapes the
    /// validation closure carrying no gRPC status
    /// (`pkg/distributor/distributor.go:703-706 @ v3.7.4`) and falls into
    /// `pushHandler`'s status-less `else` branch
    /// (`pkg/distributor/http.go:170-180`). Every sibling failure in that same
    /// loop is client-classified through `validationErrors` ->
    /// `httpgrpc.Errorf(http.StatusBadRequest, ...)`, and the `return err` was
    /// added mechanically when the upstream `Build` grew an `error` return
    /// (Loki commit `09d831ea85`, "chore: upgrade Prometheus to
    /// 208187eaa19b"). The input is entirely client-controlled and no retry
    /// can succeed, while `5xx` is precisely the class log agents retry, so
    /// PulsusDB answers `400` on both transports (docs/api.md §8.2).
    ///
    /// [`classify`]: crate::ingest::http
    #[error("{0}")]
    InvalidLabelName(String),

    /// An OTLP **metric** name that Prometheus v3.13.0's `MetricNamer`
    /// refuses (issue #461): normalization produced an empty name, or a
    /// name made entirely of underscores
    /// (`otlptranslator@v1.0.0/metric_namer.go:158-177`). The message is
    /// the reference's, byte for byte, modulo the quoting difference
    /// recorded for [`InvalidLabelName`].
    ///
    /// Whole-request 400-class failure, joining [`classify`]'s 400 arm for
    /// the same reason `InvalidLabelName` does: the reference answers
    /// `500` with a bare `text/plain` body
    /// (`storage/remote/write_handler.go`'s `default:` arm, reached because
    /// `FromMetrics` joins the error into `errs`,
    /// `metrics_to_prw.go:235-239 @ v3.13.0`), the input is entirely
    /// client-controlled, no retry can succeed, and a client that resends
    /// after `500` does so for nothing. Ledgered as
    /// `otlp-name-reject-status-400` in
    /// docs/benchmarks/metrics-differential-ledger.md.
    ///
    /// [`classify`]: crate::ingest::http
    /// [`InvalidLabelName`]: LogsIngestError::InvalidLabelName
    #[error("{0}")]
    InvalidMetricName(String),

    /// A Zipkin v2 JSON span array (issue #75, `POST /api/v2/spans`) was not
    /// decodable into the span model: malformed JSON, or a span carrying a
    /// non-hex / wrong-length `traceId`/`id`/`parentId` or an
    /// unrepresentable (i64-overflowing) microsecond timestamp. A
    /// whole-request 400-class failure (Zipkin has no partial-success
    /// channel — the whole span list is accepted or rejected) — same
    /// `(400, code = 3)` group as the structural/decode variants above,
    /// added to [`classify`]'s 400 arm (`ingest/http.rs`).
    ///
    /// [`classify`]: crate::ingest::http
    #[error("malformed Zipkin v2 request: {0}")]
    ZipkinDecode(String),

    /// An OTLP profiles request refused before admission: a version
    /// mismatch the pre-scan or the JSON decoder found, a profile that does
    /// not convert, or the profile model's refusal. The message is the
    /// whole answer, so the `Display` adds nothing. `400`, `code = 3`.
    #[error("{0}")]
    ProfilesRequest(String),

    /// A log push carried no streams at all (issue #374). The reference
    /// answers this before it validates anything: `PushWithResolver` returns
    /// `httpgrpc.Errorf(http.StatusUnprocessableEntity,
    /// validation.MissingStreamsErrorMsg)` for a converted push request with
    /// `len(req.Streams) == 0` (`pkg/distributor/distributor.go:580-581 @
    /// v3.7.4`), and the message is `validation.MissingStreamsErrorMsg`
    /// verbatim (`pkg/validation/validate.go:15 @ v3.7.4`) — hence no
    /// PulsusDB prefix on the `Display` impl, the same reason the per-stream
    /// bound messages carry none.
    ///
    /// **422, not 400** — this is the only variant in the enum outside the
    /// 400/500 split, because the reference deliberately puts a stream-less
    /// push outside the malformed-payload class: the body decoded fine, it
    /// just carries nothing to ingest. Measured on
    /// `grafana/loki@sha256:87f0a067…` (buildinfo `3.7.4` / `b318f282`):
    /// `{"streams":[]}` and `{}` on `/loki/api/v1/push`, and an OTLP body
    /// whose `logRecords` are empty (or absent) on `/otlp/v1/logs`, all
    /// answer `422` with this message; a stream that carries labels but no
    /// entries answers `204`, because it is still a stream.
    #[error("error at least one valid stream is required for ingestion")]
    MissingStreams,

    /// A sync-mode ([`crate::ingest::LogSink::admit_flush`]) request's
    /// completion future resolved with an error the writer core did not
    /// classify further (e.g. the writer shut down mid-flush without
    /// confirming). Not attributable to the request payload, so this maps
    /// to `UNAVAILABLE` (503) on the OTLP routes and to `500` elsewhere.
    #[error("flush did not complete: {0}")]
    FlushFailed(String),
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn unsupported_encoding_message_names_the_value() {
        let err = LogsIngestError::UnsupportedEncoding("br".to_string());
        assert!(err.to_string().contains("br"));
    }

    #[test]
    fn decompress_message_names_the_encoding_and_reason() {
        let err = LogsIngestError::Decompress {
            encoding: "gzip",
            reason: "unexpected eof".to_string(),
        };
        let message = err.to_string();
        assert!(message.contains("gzip"));
        assert!(message.contains("unexpected eof"));
    }

    #[test]
    fn oversize_body_message_names_the_limit() {
        let err = LogsIngestError::OversizeBody {
            limit: 64 * 1024 * 1024,
        };
        assert!(err.to_string().contains("67108864"));
    }

    #[test]
    fn oversize_message_names_the_field_and_both_counts() {
        let err = LogsIngestError::OversizeMessage {
            field: "timeseries",
            limit: 1_000_000,
            actual: 1_000_001,
        };
        let message = err.to_string();
        assert!(message.contains("timeseries"));
        assert!(message.contains("1000000"));
        assert!(message.contains("1000001"));
    }

    #[test]
    fn decode_error_converts_via_from() {
        // A minimal real `prost::Message` impl, decoded from garbage bytes,
        // to obtain a genuine `DecodeError` rather than
        // `prost::DecodeError::new` (an internal-use-only, deprecated
        // constructor).
        #[derive(Clone, PartialEq, ::prost::Message)]
        struct Dummy {
            #[prost(string, tag = "1")]
            field: String,
        }
        let decode_err = Dummy::decode(&b"\xFF\xFF\xFF"[..]).unwrap_err();
        let err: LogsIngestError = decode_err.into();
        assert!(matches!(err, LogsIngestError::Decode(_)));
    }

    #[test]
    fn body_read_message_names_the_source() {
        let err = LogsIngestError::BodyRead("connection reset".to_string());
        assert!(err.to_string().contains("connection reset"));
    }

    #[test]
    fn flush_failed_message_names_the_source() {
        let err = LogsIngestError::FlushFailed("writer shut down".to_string());
        assert!(err.to_string().contains("writer shut down"));
    }
}

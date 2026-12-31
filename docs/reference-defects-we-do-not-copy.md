# Where the reference implementations are wrong, and what we do instead

**Parts of this document describe the previous trace search engine, which issue #602 part 2c-2b deleted — its test binaries, goldens and benches in part 2c-2b-1, its code and the unit tests inside it in part 2c-2b-2; the search route's design is `docs/TraceQL/sql-schema.md` §5.2–§5.3.** PulsusDB is built to answer LogQL, PromQL and TraceQL queries the way
Grafana Loki, Prometheus and Grafana Tempo answer them. The standing rule
is parity **except where the reference is wrong**. This file is the list
of those exceptions: every place we found the reference behaving
incorrectly on its own terms and deliberately did not copy it.

**This is not the list of all our differences.** Most of the ways
PulsusDB differs from the three reference systems come from running Rust
instead of Go, from the defaults of the libraries we use, or from storing
data in ClickHouse instead of in their own file formats. Those are
recorded in the divergence ledgers and do not belong here.

## What "wrong" means here

A behaviour is listed below only if it fails at least one of these four
tests. Each entry names the test or tests it meets.

| code | test |
|---|---|
| **A** | **Internally inconsistent** — it works something out one way and then uses it as if it had been worked out another way, or two of its own paths answer the same question differently. |
| **B** | **Contradicts its own documentation or its own code comments.** |
| **C** | **Silently corrupts or fabricates data** — stores a value nobody sent, wraps a counter round, or drops part of an input without saying so. |
| **D** | **Produces a result that no reading of its stated intent supports.** |

Being coarser, slower, differently designed, or simply another reasonable
choice is **not** wrong, and none of that is here.

## What was read, and at which version

Every claim below was checked against the reference's own source at the
version PulsusDB is built against, not taken from the ledger row that
records it. File and line numbers are from these trees.

| product | version | commit | how it is pinned here |
|---|---|---|---|
| Grafana Loki | v3.7.4 | `b318f2829f0ae2094ab3a1e90780450e9e4b03be` | `.github/workflows/ci.yml`, image `grafana/loki@sha256:87f0a067673756a3cede1bcbf0c74875f7df9b09fddb53e399d0c576f756cfcc` |
| Grafana Loki (end-to-end oracle) | 3.4.2 | `4fa045d3807f4de0543b06e6ce79b89afb741adc` | `deploy/e2e/compose.single.yaml`, image `grafana/loki:3.4.2@sha256:58a6c186ce78ba04d58bfe2a927eff296ba733a430df09645d56cdc158f3ba08` |
| Grafana Tempo | v3.0.2 | `0c4b926d09234186de39833e9c7ecb5b7614c8b9` | `deploy/e2e/compose.single.yaml`, image `grafana/tempo:3.0.2@sha256:cda87c212d8c584dc0b89e337e7ed648a5100feb657e5d528480ee4fa03dbbe3` |
| Prometheus | v3.13.0 | `40af9c2cdc0eda00f3622e867a27f6359f7295f3` | `deploy/e2e/compose.single.yaml`, image `prom/prometheus:v3.13.0` |
| profiles reference | v2.4.3 | `860ef8d7093f9b6c824a7528010b15d782645e4f` | `.github/workflows/ci.yml`, image `grafana/pyroscope@sha256:bf667534cd403320573063894e3faba20a5a5d1bfb92eddaecfabeb2446c502b` |

Where a line number below sits in a `vendor/` path, it is a library the
reference ships inside its own binary, so it is the reference's behaviour
even though it is not the reference's code.

**This file explains and indexes. The ledgers hold the evidence.** Every
entry links to the ledger row that carries the full measurement, the
fixtures and the tests. Nothing is moved out of a ledger, and nothing here
replaces one.

## The list

| # | product | surface | test | what goes wrong for a user |
|---|---|---|---|---|
| [1](#1-a-query-with-a-typo-in-it-answers-no-logs-matched) | Loki | queries | A, D | A query with a mistake in it answers "no logs matched" instead of "your query is broken", if the time range ends more than three hours ago. |
| [2](#2-asking-for-more-fields-returns-fewer-fields) | Loki | queries | C | Asking for 4,294,967,296 fields returns zero fields. Asking for one returns one. |
| [3](#3-a-response-key-appears-or-disappears-depending-on-how-many-shards-answered) | Loki | queries | A | The `jsonPath` key is in the answer on a one-machine deployment and gone on a bigger one, for the same query and the same data. |
| [4](#4-a-range-query-returns-points-outside-the-range-it-was-asked-for) | Loki | queries | A | A graph gets data points from before the start time and after the end time the client asked for. |
| [5](#5-a-size-threshold-is-compared-at-display-precision) | Loki | queries | A | `\| size >= 1KiB` is parsed as 1024 bytes and then compares against 1000. |
| [6](#6-a-large-offset-moves-the-window-to-an-unrelated-instant) | Loki | queries | C | A very large `offset` silently relocates the query window instead of failing. |
| [7](#7-a-variants-query-reports-a-number-that-is-simply-wrong) | Loki | queries | D | A `variants(...)` query reports 2 where the true answer is 58. |
| [8](#8-a-range-variants-query-at-exactly-the-limit-loses-the-whole-variant) | Loki | queries | A | At exactly 500 series a range `variants(...)` query drops a whole variant that the same query as an instant query serves. |
| [9](#9-a-label-name-the-parser-accepts-is-reprinted-as-a-query-the-parser-refuses) | Loki | queries | A | A query using a non-English label name is accepted, then fails inside the system with a parse error, or never answers at all. |
| [10](#10-one-encoder-repairs-a-character-the-next-encoder-refuses) | Loki | queries | A | The same valid result is served on one route and returns 500 on another, because two response encoders disagree about one character. |
| [11](#11-the-same-rejected-name-is-a-500-on-one-endpoint-and-a-400-on-the-other) | Loki | ingest | A | A log shipper retries forever on a body that can never be accepted. |
| [12](#12-a-logfmt-extraction-is-skipped-because-the-check-is-applied-to-the-wrong-name) | Loki | queries | A | `sum by (a) (... \| logfmt a="b_c" ...)` reports an empty `a` for a line that carries `b.c=4`. |
| [13](#13-when-two-extractions-name-one-source-key-a-coin-flip-decides-which-gets-the-value) | Loki | queries | D | `\| logfmt a="x", b="x"` puts the value in `a` on one run and in `b` on the next, from the same line. |
| [14](#14-a-live-tail-with-no-filter-silently-drops-a-stream-label) | Loki | queries | A, C | Live tail rows are missing a label that the same query's catch-up rows keep. |
| [15](#15-whether-a-push-is-accepted-depends-on-how-the-client-split-it-into-tcp-writes) | Loki | ingest | D | The same bytes are accepted from one client and rejected from another. |
| [16](#16-the-operator-swaps-its-operands-on-the-integer-path) | Tempo | queries | A, D | `2 ^ 10` answers 100. `2.0 ^ 10` answers 1024. |
| [17](#17-three-parts-of-the-same-system-read-a-spans-events-three-different-ways) | Tempo | queries | A | A span matches or does not match depending on which of its events happens to be first. |
| [18](#18-a-traces-duration-wraps-round-past-497-days) | Tempo | queries | C | A 60-day trace is reported as 10.3 days — a plausible number that is simply wrong. |
| [19](#19-quantile-exemplars-are-placed-against-numbers-the-series-never-carries) | Tempo | queries | A, B | An exemplar dot can be attached to a percentile line whose drawn value is nowhere near it. |
| [20](#20-an-otlp-point-with-no-value-is-stored-as-zero) | Prometheus | ingest | C | A data point that carries no value is stored as `0`, which reads as a real measurement. |
| [21](#21-a-histogram-is-stored-whose-buckets-cannot-add-up-to-its-own-count) | Prometheus | ingest | C | A histogram is stored with one bucket count silently thrown away and a total that contradicts the buckets. |
| [22](#22-a-fault-that-can-never-be-fixed-by-retrying-is-answered-500) | Prometheus | ingest | B | A client that resends after `500` sends again a payload that can never be accepted. |
| [23](#23-a-grouping-after-a-select-puts-every-span-into-one-group-called-nil) | Tempo | queries | A, D | A query grouping four named spans by their name answers one group called `nil`, in a response that prints each span's name beside it. |
| [24](#24-a-groups-sum-and-avg-over-one-attribute-give-different-answers-depending-on-which-span-arrived-first) | Tempo | queries | C, D | A group's `sum` and `avg` over one attribute give different answers depending on which span arrived first. |
| [25](#25-a-json-line-with-a-space-before-it-is-not-read-by-one-form-of--json-and-is-read-by-the-other) | Loki | queries | A | A JSON line with a space before it is not read by `\| json <id>="<path>"` or `\| unpack`, while the bare `\| json` reads it. |
| [26](#26-text-after-a-json-value-is-read-as-if-it-were-json) | Loki | queries | C, D | `{"a":1}trailing` answers `a="1"`: labels come out of a line that is not JSON, and `\| __error__=""` keeps it. |
| [27](#27-the-targeted--json-reports-nothing-for-a-line-that-is-not-json) | Loki | queries | A | `\| json latency="latency"` counts `{garbage` as a line with an empty field, where `\| json` refuses the same line. |
| [28](#28-the-targeted--json-refuses-a-line-that-is-json-and-accepts-an-empty-line) | Loki | queries | A, D | An empty line passes the targeted `\| json` and `\| unpack` with no error, while the JSON line `5` is refused. |
| [29](#29-the-targeted--logfmt-stops-reading-a-line-at-a-renamed-destination) | Loki | queries | C | On a stream carrying `code`, `\| logfmt code="a", code_extracted="b"` over `a=x b=z` answers `code_extracted=""`: the line's `b=z` is never read. |
| [30](#30-text-inside-a-quoted-logfmt-value-comes-back-as-labels) | Loki | queries | C | A quote inside a logfmt value turns the rest of the value into labels: `msg="user "bob" role=admin now"` answers `role="admin"`. |
| [31](#31-a-logfmt-value-holding-a-replacement-character-is-changed-to-hold-a-space) | Loki | queries | C | A logfmt value holding U+FFFD comes back with a space in its place. |
| [32](#32-a-grouped-avg_over_time-fails-on-a-line-its-own-ungrouped-form-ignores) | Loki | queries | A | `avg_over_time … by (a)` fails on a line that is not JSON, where the same average without `by` and the grouped sum ignore it. |
| [33](#33-rate_counter-reads-nanoseconds-as-milliseconds) | log reference | queries | A | `rate_counter` over a counter that rose by 60 in a one-minute window answers 1.000006 per second instead of 2. |
| [34](#34-spanchildcount-is-accepted-and-answers-nothing) | trace reference | queries | A, D | A query on a span's child count answers "nothing matched", in every position. |
| [35](#35-past-the-series-limit-a-drilldown-answer-gains-series-with-no-labels) | log reference | queries | C | A partial answer past the series limit can carry extra series with no labels, holding points of series it was dropping. |
| [36](#36-one-pattern-series-can-carry-two-samples-at-one-timestamp) | log reference | queries | A | A `/patterns` series can answer `[[t,1],[t,1]]` where it means `[[t,2]]`. |
| [37](#37-a-one-element-array-is-read-as-its-element-and-an-empty-one-as-no-value) | trace reference | queries | C | A span sent `["z"]` answers `"z"`, and one sent `[]` answers as if it held nothing. |
| [38](#38-one-span-missing-an-operand-fails-a-whole-grouped-query) | trace reference | queries | A | `by(-span.x)` fails every trace when one span lacks `x`, where `by(span.x / 1000)` groups that span under `false`. |
| [39](#39-an-attribute-quantile-drops-every-integer-below-2) | trace reference | queries | C, D | `quantile_over_time(span.n, .01)` over `-4`, `1` and `7` answers from `7` alone. |
| [40](#40--over-a-condition-the-store-can-filter-answers-nothing-on-search-and-is-ignored-on-metrics) | trace reference | queries | A, D | `{ !(status = error) }` answers no span on search and the error spans' count on metrics. |
| [41](#41-a-function-named-other-that-survives-the-flame-graph-cut-loses-its-cut-siblings-values) | profiles reference | queries | C, D | A flame graph whose function named `other` survives the cut reports a total below the samples' sum. |
| [42](#42-the-time-series-ignores-aggregation-and-the-call-site) | profiles reference | queries | A, C | A time series asked for the average answers the sum, and one asked for a call site answers every stack's total. |
| [43](#43-a-folded-line-of-64-kib-ends-the-push-and-drops-the-rest) | profiles reference | ingest | C | A folded push with one stack of 65,536 bytes or more stores the lines before it, drops the rest, and answers `200`. |
| [44](#44-a-push-whose-name-carries-profile_id-stores-nothing-and-answers-200) | profiles reference | ingest | C | `name=app{profile_id=p1}` with folded stacks answers `200` and stores nothing. |
| [45](#45-speedscope-values-are-truncated-before-they-are-scaled) | profiles reference | ingest | A, C | A speedscope weight of `0.5` s stores 0, a parent's self time is 100 times too small, and a `nanoseconds` file stores nothing. |
| [46](#46-two-tree-siblings-of-one-name-keep-only-the-later-ones-value) | profiles reference | ingest | C | A tree body with two children named `b` under `a` stores only the second one's value. |
| [47](#47-a-jfr-lock-delay-is-stored-as-its-clock-ticks) | profiles reference | ingest | C | A JFR lock or park delay is stored as its clock-tick count labelled nanoseconds: 2.3 times too large in the library's own test recording. |
| [48](#48-a-jfr-wall-clock-samples-count-is-carried-into-every-later-event) | profiles reference | ingest | C | In a JFR recording holding wall-clock samples, every later CPU, allocation or lock event counts as the last wall-clock sample's count. |
| [49](#49-label-values-drops-the-label-it-is-asked-for) | profiles reference | queries | C | `/pyroscope/label-values?label=service_name` answers `400` instead of the values of `service_name`. |
| [50](#50-a-render-timeline-from-before-a-tenants-first-profile-leaves-the-windows-grid) | profiles reference | queries | A | A render window that starts before a tenant's first profile puts that profile's sample one step earlier than the same window does once older data exists. |
| [51](#51-the-pprof-export-writes-a-period-nobody-pushed) | profiles reference | queries | C | A CPU profile pushed with a 10 ms period is exported stating a 1 s period. |
| [52](#52-the-pprof-exports-cut-keeps-a-frame-below-its-threshold-and-drops-unsymbolised-stacks-addresses) | profiles reference | queries | C, D | An export with a node limit keeps a function the limit cut, and replaces every stack of unsymbolised addresses with `other`. |
| [53](#53-selectmergestacktraces-answers-a-dot-request-with-a-flame-graph) | profiles reference | queries | B, C | Asking `SelectMergeStacktraces` for the DOT format answers the flame graph and the tree. |
| [54](#54-an-uploaded-pprofs-frames-are-looked-up-by-position-not-by-id) | profiles reference | queries | C | An uploaded pprof whose ids are not their positions draws its stacks with the wrong frames. |
| [55](#55-a-perf-scripts-last-event-is-dropped-when-the-file-does-not-end-in-a-blank-line) | profiles reference | queries | C | An uploaded perf script that does not end in a blank line loses its last event. |

---

## 1. A query with a typo in it answers "no logs matched"

**Loki v3.7.4 · queries · tests A, D**

### What the reference does

Loki decides whether a query is valid in two stages. A plain syntax
error is caught when the query text is parsed. A different class of
mistake — a bad `ip()` pattern, an unterminated `line_format` template, a
duplicated `label_format` target, an unparseable `| json` or `| logfmt`
extraction expression — is only caught later, when the pipeline of
processing stages is **built**.

That build step sits behind a short circuit. When the end of the
requested time range is older than `querier.query_ingesters_within`
(three hours by default), the live ingesters leave the query's path
(`pkg/querier/intervals.go:32-40`) and only the stored chunks are read.
The store then returns an empty iterator as soon as no chunk matches:

```go
// pkg/storage/store.go, v3.7.4
491:	if len(lazyChunks) == 0 {
492:		return iter.NoopEntryIterator, nil
493:	}
...
500:	pipeline, err := expr.Pipeline()
```

The return at line 491 happens before the pipeline is built at line 500,
so the mistake in the query is never noticed.

```
                     3 hours ago                              now
   ---------------------|--------------------------------------|-->
                        |                                      |
   window ends here:    |  window ends here:                   |
   ingesters not asked  |  ingesters asked                     |
   store returns empty  |  pipeline is built                   |
   pipeline never built |  error is raised                     |
        =>  200, no results         =>  400, "invalid pattern"
```

### Why that is wrong rather than different

The same query text gets two different verdicts from the same server
depending only on which dates the user picked (**A**). And an empty
`200` is read by every client and every human as "there is no data",
which is a statement the server has not established and has no reason to
believe (**D**). Loki's own answer to the identical query over a recent
window proves it knows the query is broken.

### What PulsusDB does

`plan()` and `CompiledPipeline::compile` both run before any I/O, so a
malformed query is a `400` in every window. Owner ruling, 2026-08-06.

### Evidence

Measured over six windows on the pinned v3.7.4 container, and over
seventeen query shapes that split into the two classes. Ledger row:
`malformed-query-refused-in-every-window` in
docs/benchmarks/logs-differential-ledger.md. User-facing statement:
docs/features.md.

---

## 2. Asking for more fields returns fewer fields

**Loki v3.7.4 · queries · test C**

### What the reference does

`/loki/api/v1/detected_fields` reads its `limit` as a machine-word
integer, checks it is positive, and then converts it to a 32-bit number
with no range check:

```go
// pkg/loghttp/params.go, v3.7.4
49:func detectedFieldsLimit(r *http.Request) (uint32, error) {
...
61:	if l <= 0 {
62:		return 0, errors.New("limit must be a positive value")
63:	}
64:	return uint32(l), nil
```

A value above 4,294,967,295 keeps only its bottom 32 bits.
`lineLimit` at `:38-46` has the same shape.

### Why that is wrong rather than different

The user asks for more and is given less, with a `200` and no warning
(**C**). Measured on a fixture with 41 fields: `limit=4294967295`
returns 41 fields, `limit=4294967296` returns **0**, and
`limit=4294967297` returns **1**. The same wrap on `line_limit` means
`line_limit=4294967396` is *served*, at the wrapped value, after
`line_limit=4294967295` was rejected as too large.

### What PulsusDB does

The field limit saturates: anything above the maximum runs at the
maximum. `line_limit` refuses before any conversion. Nothing wraps, at
any magnitude. Owner ruling on #253: "someone who asks for more and
receives nothing has been given a wrong answer, not a different one."

### Evidence

Ledger row: `detected-fields-limit-saturates-not-wraps`. Gated by
`parse_field_limit_saturates_where_the_reference_wraps` and
`parse_line_limit_matches_the_reference_atoi_surface` in
`crates/pulsus-server/src/logs_api/params.rs`.

---

## 3. A response key appears or disappears depending on how many shards answered

**Loki v3.7.4 · queries · test A**

### What the reference does

A `/detected_fields` response carries a `jsonPath` for each field. When
one machine answers, the field object is built with it:

```go
// pkg/querier/queryrange/detected_fields.go, v3.7.4
66:					fields[fieldCount] = &logproto.DetectedField{
67:						Label:       k,
68:						Type:        v.fieldType,
69:						Cardinality: v.Estimate(),
70:						Parsers:     p,
71:						JsonPath:    v.jsonPath,
72:					}
```

When several shards answer, the merge rebuilds every field and the key is
not set:

```go
// pkg/storage/detected/fields.go, v3.7.4
92:		detectedField := &logproto.DetectedField{
93:			Label:       field.Label,
94:			Type:        field.Type,
95:			Cardinality: field.Sketch.Estimate(),
96:			Parsers:     field.Parsers,
97:			Sketch:      nil,
98:		}
```

The key then vanishes from the JSON entirely, because it is marked
`omitempty`.

### Why that is wrong rather than different

The same query over the same data returns a different response shape
depending on the size of the deployment (**A**). Nothing marks it
intentional: the neighbouring field, `Parsers`, *is* carried across the
merge, so `JsonPath` reads as an omission from when it was added.

### What PulsusDB does

`jsonPath` is emitted on every response, for every JSON-flattened field,
however the answer was assembled. Dropping a documented, usable field on
some responses and not others would be worse for the client than the
parity break: `jsonPath` is exactly what lets a client turn a detected
field into a working `| json <expr>` selector.

### Evidence

Ledger row: `detected-fields-jsonpath-survives-merge`. Gated by
`logs_detected_live.rs`'s per-field `jsonPath` assertions.

---

## 4. A range query returns points outside the range it was asked for

**Loki v3.7.4 · queries · test A**

### What the reference does

Loki's query frontend cuts a range query into hour-long pieces so it can
run them in parallel. Those pieces have to line up on a grid, so before
the engine sees the request the frontend rewrites the range: the start is
rounded **down** and the end is rounded **up** to whole multiples of
`step`, counted from the Unix epoch.

```go
// pkg/querier/queryrange/splitters.go, v3.7.4
236:	start, end := s.alignStartEnd(r.GetStep(), lokiReq.StartTs, lokiReq.EndTs)
...
308:func (s *metricQuerySplitter) alignStartEnd(step int64, start, end time.Time) (time.Time, time.Time) {
309:	// step align start and end time of the query. Start time is rounded down and end time is rounded up.
```

It is unconditional — it runs even when the query produces a single
piece. The result is handed back as-is; nothing puts it back on the
timestamps the caller asked for.

```
   requested:        |<---------------------------->|
                   start                            end

   grid the frontend uses:
       ...----+----------+----------+----------+----------+----...
              |          |          |          |          |
        floor(start)                                  ceil(end)
              ^                                          ^
              |                                          |
      a point BEFORE the caller's start          a point AFTER the caller's end
```

### Why that is wrong rather than different

Loki's own query engine, `pkg/logql`, evaluates on a grid anchored at the
requested start. The frontend's rewrite contradicts it, and one tenant
setting (`split_queries_by_interval: 0`) switches the rewrite off — so
the same binary answers the same request two different ways depending on
configuration (**A**). Returning samples outside `[start, end]` also
breaks the Prometheus `query_range` contract that this endpoint mirrors.

### What PulsusDB does

Points are emitted on the grid `{start + k·step ≤ end}`, so every point
lies inside the window the caller requested. The step derivation itself
is the reference's own.

### Evidence

Measured on the pinned image: a 501-second window returned **252 points
ending 502 s after the start** there against our **251 ending at 500 s**.
Measured again at the client: Grafana 13.2.0 with datasource plugin
13.1.0 over a six-hour panel sends a step-aligned start, so the only
difference a real user sees is one extra trailing point 7.2 s past the
requested end, drawn off the edge of the panel. Ledger rows:
`frontend-step-alignment` and `range-step-grid-start-anchored`. Owner
ruling 2026-08-12, upheld on challenge.

---

## 5. A size threshold is compared at display precision

**Loki v3.7.4 · queries · test A**

### What the reference does

`| size >= 1KiB` parses `1KiB` as 1024 bytes — `KiB` is one of the units
Loki's own reference lists (`docs/sources/query/log_queries/_index.md:232`
@ v3.7.4), and `humanize.ParseBytes` gives the binary prefix its usual
value. The comparison in
`BytesLabelFilter.Process` uses the parsed value directly
(`pkg/logql/log/label_filter.go:190-202`). But the printed form of that
same filter goes through a human-readable formatter:

```go
// pkg/logql/log/label_filter.go, v3.7.4
217:func (d *BytesLabelFilter) String() string {
218:	b := strings.Map(func(r rune) rune {
...
223:	}, humanize.Bytes(d.Value)) // TODO: discuss whether this should just be bytes, B, to be more accurate.
224:	return fmt.Sprintf("%s%s%s", d.Name, d.Type, b)
```

`humanize.Bytes` formats in powers of a **thousand**, with suffixes
`B, kB, MB, ...`, to one decimal place below ten
(`vendor/github.com/dustin/go-humanize/bytes.go:68-91 @ v3.7.4`). So
`humanize.Bytes(1024)` is `"1.0 kB"`, which parses back as **1000**, and
`humanize.Bytes(1536)` is `"1.5 kB"`, which parses back as **1500**.
Those are exactly the quantization steps that were measured. The query
frontend does print the parsed query and send the text onward
(`pkg/querier/queryrange/shard_resolver.go:268` and `:275`).

### Why that is wrong rather than different

Loki parses `1KiB` as 1024 and then measurably compares against 1000, so
the parse and the comparison disagree about the same value (**A**).
Measured: a 1000-byte line passes
`size >= 1KiB`; `1024B` and `1025B` behave as 1000; `1536B` behaves as
1500; round decimal values like `3kB` compare exactly. Zero-valued
literals are unserveable, and the error names `0B`, a spelling the query
never contained. The formatter's own source comment
("discuss whether this should just be bytes, B, to be more accurate")
records the unease.

The round-trip through `String()` reproduces every measured step and
every observed error spelling arithmetically, but it is **not traced end
to end** — the ledger says so, and this file repeats it. The
measurements are the pinned facts; the round trip is the reading they
support.

### What PulsusDB does

Every accepted literal compares at its parsed value. `1KiB` is 1024.

### Evidence

Ledger row: `byte-literal-render-quantization`. Pinned by
`b8_byte_parity.test`'s 1KiB boundary row, marked as a pinned divergence
rather than a captured container answer.

---

## 6. A large `offset` moves the window to an unrelated instant

**Loki v3.7.4 · queries · test C**

### What the reference does

`offset` shifts the evaluation window once, in plain 64-bit integer
nanoseconds:

```go
// pkg/logql/range_vector.go, v3.7.4
50:	if offset != 0 {
51:		start = start - offset
52:		end = end - offset
53:	}
```

and inverts the shift when emitting (`:195`). Go's signed integer
subtraction wraps round on overflow rather than failing, so a shift that
leaves the representable range lands on an unrelated instant.

### Why that is wrong rather than different

The query is then evaluated over a time window nobody asked for and the
answer is returned with a `200` (**C**). Nothing in the response says the
window moved.

### What PulsusDB does

The same one-shift-at-the-boundary structure, evaluated with checked
arithmetic. When the shift leaves the representable range the query
answers **empty**. It neither wraps nor clamps onto the end of the range.
No new rejection is introduced: a large, negative or out-of-range offset
is a `200` answering nothing, never a `400`.

### Evidence

Ledger row: `offset-domain-edge-exact-arithmetic`, which also enumerates
the residual cases where our empty answer differs from the exact one, and
the five-year span cap that made all but one of them unreachable. Pinned
by one test per branch in
`crates/pulsus-read/tests/logql_metric_agg_golden.rs`.

---

## 7. A `variants(...)` query reports a number that is simply wrong

**Loki v3.7.4 · queries · test D**

### What the reference does

A `variants(...)` query runs several aggregations over one read. Each
result sample is tagged with which variant produced it, by **adding** a
`__variant__` label:

```go
// pkg/logql/log/consolidated_variant_extractor.go, v3.7.4
76:func appendVariantLabel(lbls LabelsResult, variantIndex int) LabelsResult {
77:	newLblsBuilder := labels.NewScratchBuilder(lbls.Stream().Len() + 1)
78:
79:	lbls.Stream().Range(func(l labels.Label) {
80:		newLblsBuilder.Add(l.Name, l.Value)
81:	})
82:
83:	newLblsBuilder.Add(constants.VariantLabel, strconv.Itoa(variantIndex))
84:	newLblsBuilder.Sort()
```

`Add` appends; it does not replace. If the query's common pipeline
already set `__variant__` — with `| label_format __variant__="..."`,
which is ordinary user input — the label set now carries **two**
`__variant__` entries. Samples are later routed to a variant by reading
that label back as a single string
(`p.Metric.Get(constants.VariantLabel)`, `pkg/logql/engine.go:489`).

### Why that is wrong rather than different

The reference answers `200` with a number that is not the answer to the
question (**D**). Measured: a `bytes_over_time` variant reported **2**
where the true value was **58**. A non-integer collision value gives an
empty `200`. Both are stable within a run, so a client has no way to
notice.

### What PulsusDB does

`append_variant_label` **overrides** — the variant index wins — so the
label is single-valued and the values are always correct. The corpus
commits in advance (in `b13_variants.test`'s header, not afterwards) to
setting no `__variant__` in a common pipeline, and the override is gated
without a container.

### Evidence

Ledger row: `variants-label-collision-and-fanout-bounds`, part (a).

---

## 8. A range `variants(...)` query at exactly the limit loses the whole variant

**Loki v3.7.4 · queries · test A**

### What the reference does

Loki has two nearly identical functions that fold sample vectors into
series under a limit. The plain one checks the limit **only when the
series is new**:

```go
// pkg/logql/engine.go, v3.7.4 — vectorsToSeriesWithLimit
449:		series, ok = sm[hash]
450:
451:		// create a new series if under the limit
452:		if !ok && !limitExceeded {
453:			// Check if adding a new series would exceed the limit
454:			if maxSeries > 0 && len(sm) >= maxSeries {
```

Its variants sibling tests the limit **before** looking the series up at
all, and deletes the entire variant when it trips:

```go
// pkg/logql/engine.go, v3.7.4 — multiVariantVectorsToSeries
500:		if len(sm[variantLabel]) >= maxSeries {
501:			skippedVariants[variantLabel] = struct{}{}
...
505:			delete(sm, variantLabel)
...
507:			continue
508:		}
509:
510:		series, ok = sm[variantLabel][hash]
```

So a point belonging to a series that has **already been counted**
deletes the whole variant. That needs at least two grid points, because
the delete can only fire when a later point revisits a counted series.

```
   grid point 1:  500 distinct series arrive -> variant now holds 500
   grid point 2:  the first of those series comes back
                  len(sm[variant]) >= 500  ->  variant deleted
                  (the sibling function would have found it already present
                   and appended to it)

   instant query = one grid point   ->  500 series served
   range query   = two grid points  ->  variant skipped with a warning
```

### Why that is wrong rather than different

The reference's own instant path serves 500 series and its own range path
skips them, from the same limit, on the same data (**A**), and the guard
that would fix it is present in the sibling function immediately above it
in the same file.

### What PulsusDB does

Applies "more than 500" uniformly, instant and range alike. Every query
the reference serves, we serve; we additionally serve a range variant of
exactly 500 series. That is an over-acceptance in the safe direction.

### Evidence

Measured on the pinned container over 501 groups: at 500 series, instant
is served and `range 60s→120s step 30s` is skipped, while
`range 60s→60s step 30s` — a single grid point — is served. Ledger row:
`variants-label-collision-and-fanout-bounds`, part (d). Gated by
`range_variant_at_the_cap_is_served_where_the_reference_skips_it`.

---

## 9. A label name the parser accepts is reprinted as a query the parser refuses

**Loki v3.7.4 · queries · test A**

### What the reference does

Loki's LogQL scanner accepts any Unicode letter in an identifier, so
`{éx="m"}` tokenises. The query frontend then prints the parsed query
back out as text and passes that text onward
(`pkg/querier/queryrange/shard_resolver.go:268`, `:275`). The printer for
a label matcher quotes any name outside `[A-Za-z_][A-Za-z0-9_]*`:

```go
// vendor/github.com/prometheus/prometheus/model/labels/matcher.go, v3.7.4
86:	if m.shouldQuoteName() {
87:		b.Write(strconv.AppendQuote(b.AvailableBuffer(), m.Name))
...
97:func (m *Matcher) shouldQuoteName() bool {
98:	for i, c := range m.Name {
99:		if c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (i > 0 && c >= '0' && c <= '9') {
100:			continue
101:		}
102:		return true
```

That produces `{"éx"="m"}`, and LogQL's grammar has no production for a
quoted matcher name.

### Why that is wrong rather than different

A system that prints its own parsed query into text its own parser
refuses is inconsistent with itself (**A**). The proof that it is the
round trip and not the lexer is that `{"éx"="m"}` — the printed form,
typed by hand — returns the byte-identical error at the identical column
as `{éx="m"}`: `parse error at line 1, col 2: syntax error: unexpected
STRING, expecting IDENTIFIER or }`.

Two further positions in the same family were measured:

- `{app="x"} | éx="v"` — the rewritten query reaches the querier, returns
  `500`, and the frontend retries it. Across five probes: one `500` after
  28 s and four with no HTTP status at all after ~37 s each, with the
  container log showing `try=0` through `try=4` and then
  `failed to enqueue request`.
- `{app="x"} | logfmt éx="b"` with a matching stream — a `500`,
  `could not write JSON response: 1:75: parse error: unexpected
  character inside braces: 'é'`, because the response encoder re-parses
  the label set it has just rendered. See entry 10, which is the same
  class at a different call site.

The extraction destination itself is fine on both sides: the reference
validates the identifier rather than sanitising it
(`pkg/logql/log/parser.go:518`), and PulsusDB matches that.

### What PulsusDB does

Serves all three. Owner ruling, 2026-08-10: adopting a
`shouldQuoteName`-shaped refusal would be reproducing a defect on purpose.

### Evidence

Ledger row: `lexer-identifier-charset`, residuals 1 and 2 and the third
recorded behaviour. Censused as `over-acceptance` rows in
`crates/pulsus-logql/tests/case_folding.rs`.

---

## 10. One encoder repairs a character the next encoder refuses

**Loki v3.7.4 · queries · test A**

### What the reference does

Loki has two paths that turn a stream's labels into a response. One
replaces the Unicode replacement character (U+FFFD) with a space, and
says why in its own comment:

```go
// pkg/util/marshal/query.go, v3.7.4
25:var (
26:	// The rune error replacement is rejected by Prometheus hence replacing them with space.
27:	removeInvalidUtf = func(r rune) rune {
28:		if r == utf8.RuneError {
29:			return 32 // rune value for space
30:		}
31:		return r
32:	}
33:)
...
87:func NewStreams(s logqlmodel.Streams) (loghttp.Streams, error) {
...
92:		if strings.ContainsRune(stream.Labels, utf8.RuneError) {
93:			stream.Labels = string(bytes.Map(removeInvalidUtf, []byte(stream.Labels)))
94:		}
```

The other re-parses the label string with the Prometheus metric parser
and fails:

```go
// pkg/util/marshal/query.go, v3.7.4 — encodeStream
416:	lbls, err := parser.NewParser(parser.Options{}).ParseMetric(stream.Labels)
417:	if err != nil {
418:		return err
419:	}
```

### Why that is wrong rather than different

The same valid query over the same data is served or refused depending on
which encoder runs (**A**), and one of the two encoders already knows the
repair is needed. Measured:

- `| json o="o"` over `{"o":{"k":"x\u{FFFD}y"}}` is `HTTP 500 could not
  write JSON response: 1:4: parse error: invalid UTF-8 rune` under the
  default frontend encoding, and `200` with the character mapped to a
  space under protobuf frontend encoding. One setting, two answers, and
  neither is a rejection the user could have anticipated.
- On `/loki/api/v1/tail`, a U+FFFD in a stream label produces **no
  frame**: WebSocket close `1011`, `could not write JSON tail response:
  1:41: parse error: invalid UTF-8 rune`. The stream is killed.
- At ingest, `{a_b="1", a_b="p�"}` is a `204` push whose read is a
  `500`: `failed to parse series labels to categorize labels: 1:6: parse
  error: invalid UTF-8 rune`. The write path stores what its own read
  path cannot serve. (This third site is measured; its call site was not
  read.)

### What PulsusDB does

Answers `200` with the value in every case. We follow the repairing
branch — the one whose own comment states the reason — on the query
response, and keep tail label bytes verbatim.

### Evidence

Ledger rows: `template-output-budget` (the `query_range` and `tail`
tables), `json-nonvalidating-scan-residual` (the configuration split),
and `structured-metadata-collision-resolution` residual B (the ingest
case). Pinned by
`crates/pulsus-server/tests/logs_utf8_substitution_live.rs`.

---

## 11. The same rejected name is a 500 on one endpoint and a 400 on the other

**Loki v3.7.4 · ingest · test A**

### What the reference does

A structured-metadata name that normalises to nothing is refused. On
`POST /otlp/v1/logs` that is a `400`. On `POST /loki/api/v1/push` it is a
`500`, for the identical input.

The reason is visible in the source. The normalisation error escapes the
per-stream validation loop as a bare error with no attached HTTP status:

```go
// pkg/distributor/distributor.go, v3.7.4
693:					validationErrors.Add(err)
694:					continue
...
702:				for _, lbl := range entry.StructuredMetadata {
703:					normalized, err = labelNamer.Build(lbl.Name)
704:					if err != nil {
705:						return err
706:					}
```

Lines 693 and 694 are a **sibling** failure in the same loop: it is
collected into `validationErrors`, which the distributor classifies as a
client error and answers `400`. Line 705 returns the error straight out
of the loop instead, carrying no status of any kind.

The HTTP layer then cannot classify it:

```go
// pkg/distributor/http.go, v3.7.4
162:	resp, ok := httpgrpc.HTTPResponseFromError(err)
163:	if ok {
...
172:		errorWriter(w, body, int(resp.Code), logger)
173:	} else {
...
181:		errorWriter(w, err.Error(), http.StatusInternalServerError, logger)
182:	}
```

### Why that is wrong rather than different

Two of the reference's own transports answer the same condition
differently (**A**), and the `500` is accidental rather than designed:
every sibling failure in that same loop goes through `validationErrors`
and comes out a `400`. The provenance agrees — the `if err != nil {
return err }` arrived in a mechanical dependency bump, adding the minimum
needed to compile once `Build` grew an error return. Before it, the same
input produced no error at all.

The practical cost is real: `5xx` is exactly the class log agents retry,
so a well-behaved shipper retries an unfixable body forever and books it
against server-error budgets.

### What PulsusDB does

`400` on both transports. The response body is byte-identical to the
reference's, terminating newline included.

### Evidence

Ledger row: `inadmissible-label-name-status`. Gated by
`loki_inadmissible_structured_metadata_name_is_400_on_both_encodings` and
`otlp_inadmissible_attribute_key_returns_400_with_status_code_3`.

---

## 12. A logfmt extraction is skipped because the check is applied to the wrong name

**Loki v3.7.4 · queries · test A**

### What the reference does

`| logfmt a="b_c"` means "read the line key `b_c` and call the result
`a`". Loki keeps a map from the **new** name to the **source** key, and
seeds the new name with an empty value before reading the line:

```go
// pkg/logql/log/parser.go, v3.7.4
544:	keys := make(map[string]string, len(l.expressions))
545:	for id, paths := range l.expressions {
546:		keys[id] = fmt.Sprintf("%v", paths...)
547:		if !lbs.BaseHas(id) && !lbs.HasInCategory(id, StructuredMetadataLabel) {
548:			lbs.Set(ParsedLabel, id, "")
549:		}
550:	}
552:	// alwaysExtract checks whether a key should be extracted regardless of other
553:	// conditions.
554:	alwaysExtract := func(key string) bool {
555:		// Any key in the expression list should always be extracted.
556:		_, ok := keys[key]
557:		return ok
558:	}
```

As an optimisation, a key is only read if the rest of the query needs it:

```go
// pkg/logql/log/parser.go, v3.7.4
580:			if !alwaysExtract(sanitized) && !lbs.ParserLabelHints().ShouldExtract(sanitized) {
581:				return "", false
582:			}
```

and the rename from source key to new name happens **after** that check:

```go
// pkg/logql/log/parser.go, v3.7.4
594:		for id, orig := range keys {
595:			if key == orig {
596:				key = id
597:				break
598:			}
599:		}
```

`ShouldExtract` answers true only for a label the rest of the query
requires (`pkg/logql/log/parser_hints.go:73-85`). `alwaysExtract` looks
its argument up in `keys`, which is keyed by the **new** name. So the
line key `b_c` matches neither: it is not a new name, and it is not
itself required — only `a` is.

### Why that is wrong rather than different

The optimisation asks "does the query need `b_c`?" when the question it
must answer is "does the query need what `b_c` becomes?" (**A**). The
seeded empty value then survives to the result, so the query returns a
label with an empty value for a line that carries the data.

Measured on the pinned container, line `b=1 a-b=2 x=3 b.c=4`:

| query | reference | PulsusDB |
|---|---|---|
| `sum by (a) (count_over_time(… \| logfmt a="b_c" [5m]))` | `{a=""}` | `{a="4"}` |
| `sum by (a,x) (count_over_time(… \| logfmt a="x" [5m]))` | `{a="3"}` | `{a="3"}` |

The second row is the control: adding the source key to the `by` clause
makes it required, `ShouldExtract` returns true, and the reference then
reads and renames it correctly. So the divergence is exactly the hint,
not the rename, not the seed and not the sanitiser.

### What PulsusDB does

Extracts every key, always, so the value is present whatever the rest of
the query needs.

### Evidence

Ledger row: `logfmt-expression-parser-hints-unmodelled`, which also
records what closing it on our side would cost (threading the required
label set into every parser stage, which changes the per-row cost model
for all of them).

---

## 13. When two extractions name one source key, a coin flip decides which gets the value

**Loki v3.7.4 · queries · test D**

### What the reference does

`| logfmt a="x", b="x"` asks for the same source key under two names. The
reference picks one by walking a Go map:

```go
// pkg/logql/log/parser.go, v3.7.4
594:		for id, orig := range keys {
595:			if key == orig {
596:				key = id
597:				break
598:			}
599:		}
```

Go deliberately randomises map iteration order on every pass.

### Why that is wrong rather than different

This is not an unspecified *order* in a list — it decides **which label
holds the data** (**D**). The same query against the same line answers
`{a="3", b=""}` sometimes and `{a="", b="3"}` other times, both `200`,
with nothing to indicate the answer is one draw of two.

Measured on the pinned container, one line `x=3 y=4`, each query issued
30 times:

| query | outcome A | outcome B | split |
|---|---|---|---|
| `a="x", b="x"` | `{a="3", b=""}` | `{a="", b="3"}` | 29 / 1 |
| `b="x", a="x"` | `{a="", b="3"}` | `{a="3", b=""}` | 21 / 9 |
| `a="x", b="y", c="x"` | `{a="3", b="4", c=""}` | `{a="", b="4", c="3"}` | 23 / 7 |

The splits do not converge across runs and are not the point. The point
is that both outcomes occur for every shape.

A repeated *identifier* (`a="x", a="y"`) is a different case: the
reference resolves it deterministically at construction
(`parser.go:521`, last declaration wins) and PulsusDB copies that exactly.

### What PulsusDB does

Query order. The first-declared name whose source key matches wins, so
the answer is predictable from the text the user typed and is the same on
every repeat, every replica and every version.

### Evidence

Ledger row: `logfmt-expression-duplicate-source-key-tiebreak`. Gated by
`two_identifiers_sharing_a_source_key_are_broken_by_query_order`.

---

## 14. A live tail with no filter silently drops a stream label

**Loki v3.7.4 · queries · tests A, C**

### What the reference does

When a tail query carries no filtering pipeline, the ingester skips
processing entirely and hands back the raw stream:

```go
// pkg/ingester/tailer.go, v3.7.4
181:func (t *tailer) processStream(stream logproto.Stream, lbs labels.Labels) []*logproto.Stream {
182:	// Optimization: skip filtering entirely, if no filter is set
183:	if log.IsNoopPipeline(t.pipeline) {
184:		return []*logproto.Stream{&stream}
185:	}
```

That skip also skips the step that renames a metadata key colliding with
a stream label. So the rendered frame loses the stream label and carries
the colliding metadata key unrenamed.

### Why that is wrong rather than different

The condition is exactly "no pipeline **and** delivered live". The same
query, delivered as catch-up rather than live, keeps the label and
renames the metadata key correctly — measured in all eight cells of the
pipeline × delivery-path × header grid. So the reference contradicts half
its own behaviour (**A**), and the difference is a label being dropped
from the answer with nothing to say so (**C**).

Adding one line filter to the query restores the label, which is what
isolates the pipeline as the variable rather than the delivery path.

### What PulsusDB does

Categorises uniformly on every tail query and every row age, so we answer
what the reference's own catch-up path answers. A response whose shape
changes because of an unrelated detail of the query is not a contract.

### Evidence

Ledger row: `categorize-tail-noop-pipeline`, with its witness, contrast
and control probes named. Close condition: the reference stops
short-circuiting the no-pipeline case on the live path.

---

## 15. Whether a push is accepted depends on how the client split it into TCP writes

**Loki v3.7.4 · ingest · test D**

### What the reference does

A JSON push body may contain values under keys the decoder does not read.
Those are skipped. For a run of digits, the skip is a scan over the
decoder's **current read buffer** only:

```go
// vendor/github.com/json-iterator/go/iter_skip_strict.go, jsoniter v1.1.12
24:func (iter *Iterator) trySkipNumber() bool {
25:	dotFound := false
26:	for i := iter.head; i < iter.tail; i++ {
...
57:	}
58:	return false
```

If the number runs past the end of that buffer the function returns
`false`, and the caller then *parses* the number and range-checks it
against a 64-bit float:

```go
// vendor/github.com/json-iterator/go/iter_skip_strict.go, jsoniter v1.1.12
10:func (iter *Iterator) skipNumber() {
11:	if !iter.trySkipNumber() {
12:		iter.unreadByte()
...
16:		iter.ReadFloat64()
```

The buffer is 512 bytes. Where its boundary falls depends on the byte
offset of the token in the body and on how the client chunked its writes.

```
   read buffer:  [.................512 bytes.................]
                                                     |
   case 1   ... "k": 99999999999999999999 ...        |     token ends inside
                 -> trySkipNumber succeeds -> skipped, never evaluated -> 204

   case 2   ... "k": 9999999999999999999999999999999|999... token crosses
                 -> trySkipNumber fails -> parsed -> out of range -> 400

   Same bytes. Different TCP framing. Different verdict.
```

### Why that is wrong rather than different

A JSON decoder's verdict on a document must be a function of the
document. Here it is a function of the transport (**D**). Measured on the
pinned container with the identical bytes: 400 digits written in one
piece is `204`, in 512-byte chunks is `204`, and in 256-byte chunks is
**`400`**. Moving the same run from byte offset 111 to 112 flips it the
same way.

### What PulsusDB does

A run of digits with at most one dot, under a key we do not read, is
accepted whatever its length. Our acceptance surface stays a function of
the request.

**The boundary of this entry is worth stating.** There is a sibling quirk
in the same file — a token whose first byte is `0` is range-checked
against a 32-bit float rather than a 64-bit one
(`vendor/github.com/json-iterator/go/iter_skip.go:83-87`), so `0.35e39`
is refused and `3.5e38` and `-0.35e39`, the same magnitude, are accepted.
That one is deterministic on the request, so PulsusDB **copies** it
rather than listing it here. Only the framing-dependent half is a defect
we decline.

### Evidence

Ledger row: `ingest-label-bounds`, residual 10, with an eleven-row
framing and offset table and a raw-socket probe harness
(`number_route_probe.py`) that writes each body in four framings at three
offsets and exits non-zero on a cell that moves.

---

## 16. The `^` operator swaps its operands on the integer path

**Tempo v3.0.2 · queries · tests A, D**

### What the reference does

TraceQL's power operator has two implementations. The integer one
transposes its arguments at the call site:

```go
// pkg/traceql/ast_execute.go, v3.0.2
485:		case OpPower:
486:			return NewStaticInt(intPow(rhsN, lhsN)), nil
...
940:func intPow(base, exp int) int {
941:	return int(math.Pow(float64(base), float64(exp)))
942:}
```

(the same transposition again in the array-element path at `:741`). The
float catch-all does not:

```go
// pkg/traceql/ast_execute.go, v3.0.2
651:	case OpPower:
652:		result = NewStaticFloat(math.Pow(lhs.Float(), rhs.Float()))
```

Which path runs is decided by how the operands are **spelled**.

### Why that is wrong rather than different

Two paths of the same operator disagree (**A**), and a user writing
`2 ^ 10` means 1024 (**D**). Measured on the pinned container:

| query | reference | `lhs ^ rhs` would be |
|---|---|---|
| `2 ^ 10` | 100 | 1024 |
| `10 ^ 2` | 1024 | 100 |
| `5 ^ 0` | 0 | 1 |
| `0 ^ 5` | 1 | 0 |
| `3 ^ 4` | 64 | 81 |
| `3.0 ^ 4` | **81.0** | 81 |
| `2.0 ^ 10`, `2 ^ 10.0`, `2.0 ^ 10.0` | 1024.0 | 1024 |

The condition matters: this is not a blanket swap, and writing it as one
would be false for `2.0 ^ 10`.

### What PulsusDB does

`lhs ^ rhs` on every path. `2 ^ 10` is 1024.

One consequence looks like a regression and is not: `{ .a = 2 ^ 3 ^ 2 }`
is **512** here and **64** there. Grouping agrees — both are
right-associative — and only the operator diverges. An earlier PulsusDB
version answered 64 by combining a *left*-associative `^` with a correct
operator; two independent errors cancelled for that one input.

### Evidence

Ledger row: `traceql-pow-integer-operand-swap`. User-facing statement:
docs/api.md §4.2 operator precedence.

---

## 17. Three parts of the same system read a span's events three different ways

**Tempo v3.0.2 · queries · test A**

### What the reference does

A span can carry many events. Three different readers of the same span
answer "what is `event:name`?" differently:

| reader | which event | source, v3.0.2 |
|---|---|---|
| the storage condition iterator (`{ event:name = "evZ" }`) | **any** | matches any event row — measured |
| `AttributeFor` (used when a field is compared against another field) | **the first** | `tempodb/encoding/vparquet4/block_traceql.go:128-152`, a first-match scan, reached for intrinsics at `:228-246` |
| `AllAttributes` (the response projection) | **the last** | `block_traceql.go:66-104`, a map, so the last write wins |

One event is appended per event row (`block_traceql.go:3681-3692`), so
the "first" is a property of a linear scan over a flat list.

### Why that is wrong rather than different

All three are reachable from ordinary user queries, and they disagree
(**A**). The first-event answer is also indefensible from the user's
side: adding an **older** event to a span would change whether it
matches, though the event asked about did not change.

Measured on the pinned container with a fixture that varies *which* event
matches — one positive example cannot tell "any" from "first" from "all":

| events on the span | the matching one | reference | PulsusDB |
|---|---|---|---|
| `evX, evY, evZ` | last | no match | **match** |
| `evP, evQ, evR` | first | **match** | **match** |
| `ev1, evM, ev2` | middle | no match | **match** |
| `ev7, ev8` | none | no match | no match |

The negated form confirms it from the other side, and every event name is
individually queryable, so the data is present and indexed.

### What PulsusDB does

Compared against another field, a span matches if **any** of its events
satisfies the comparison, and `!=`/`!~` match only when every one does — so
a span with no such key is returned. Against a literal, `!=`/`!~` match a
span with any event that differs and no span without one, as the reference
does (issue #493, owner decision 2026-10-23).

Copying the first-event behaviour is also not implementable on our
storage without a breaking schema change: event rows carry the span's
timestamp with no event ordinal, and the table collapses two events with
the same name on one span into one row, so the ordering information is
destroyed by construction rather than merely unrecorded.

### Evidence

Ledger rows: `traceql-event-link-operand-any-match` and
`traceql-array-element-rule`. Owner decisions, 2026-08-05 and 2026-10-23
(which replaced 2026-09-18's).

---

## 18. A trace's duration wraps round past 49.7 days

**Tempo v3.0.2 · queries · test C**

### What the reference does

A search result's `durationMs` is a 32-bit unsigned integer on the wire
(`pkg/tempopb/tempo.proto:139`), filled with an unchecked conversion:

```go
// pkg/traceql/engine.go, v3.0.2
295:		DurationMs:        uint32(spanset.DurationNanos / 1_000_000),
```

A trace longer than about 49.7 days keeps only the bottom 32 bits.

### Why that is wrong rather than different

The reported duration is a plausible-looking number that is not the
duration, with no indication (**C**). A 60-day trace reports
`889032704` ms — 10.3 days, indistinguishable from a genuinely short
trace.

Two captured inputs make the wrap visible:

| trace width | reference | PulsusDB |
|---|---|---|
| 9,007,199,254,740,993 ns | `417264662` | `4294967295` |
| 9,223,372,036,854,775,807 ns | `2077252342` | `4294967295` |

The reference's two values differ; ours are equal, which is the whole
discriminator between a wrapping renderer and a saturating one.

### What PulsusDB does

Saturates. Below zero renders zero; above the maximum renders the
maximum. Saturation preserves a lower bound and wrapping does not: a
consumer can act on "at least 49.7 days", and there is nothing to do with
a plausible number that is simply wrong. The same rule covers the three
other integers the response carries.

The wider reason this divergence is worth having is the rest of the same
change: a strict protobuf-JSON client decodes the search body with no
per-field recovery, so one out-of-range integer returns an error instead
of results and **one bad trace discards every trace in that response**.

### Evidence

Ledger row: `traceql-search-duration-ms-saturates-not-wraps`. This is the
same rule, for the same reason, as entry 2 above — which is what makes it
a rule rather than a one-off call.

---

## 19. Quantile exemplars are placed against numbers the series never carries

**Tempo v3.0.2 · queries · tests A, B**

### What the reference does

A `quantile_over_time` query returns one line per requested percentile
(`p=0.5`, `p=0.9`, …), each with a value per time interval. Exemplars —
individual spans shown as dots on the graph — have to be attached to one
of those lines.

The reference computes the **placement targets** from a distribution
pooled across every series and every interval in the window:

```go
// pkg/traceql/engine_metrics.go, v3.0.2
1933:	// Aggregate buckets across all series and time intervals for better quantile calculation
1934:	aggregatedBuckets := make(map[float64]int) // bucketMax -> totalCount
1936:	for _, in := range h.ss {
1938:		for _, hist := range in.hist {
1939:			for _, bucket := range hist.Buckets {
1940:				aggregatedBuckets[bucket.Max] += bucket.Count
...
1960:	for i, q := range h.qs {
1961:		quantileValues[i] = Log2Quantile(q, buckets)
```

but the value each line actually **carries** is computed per interval:

```go
// pkg/traceql/engine_metrics.go, v3.0.2
1993:				ts.Values[i] = Log2Quantile(q, in.hist[i].Buckets)
```

and the placement then compares the exemplar against the pooled numbers:

```go
// pkg/traceql/engine_metrics.go, v3.0.2
1997:			for _, exemplar := range in.exemplars {
1998:				if h.assignExemplarToQuantile(exemplar.Value, quantileValues, buckets) == qIdx {
```

```
   window:      interval 1        interval 2        interval 3
                (quiet)           (quiet)           (busy)

   p=0.9 line   drawn: 12 ms      drawn: 11 ms      drawn: 900 ms
                   ^                 ^                 ^
                   |                 |                 |
   placement basis:  ONE pooled number for the whole window
                     (dominated by interval 3)  ~  850 ms

   an exemplar of 12 ms in interval 1 is compared against 850 ms,
   not against the 12 ms the line is drawing beside it.
```

### Why that is wrong rather than different

It chooses which line an exemplar belongs to using numbers it never draws
(**A**). Where load varies across the window, an exemplar is attached to
a line whose value at that timestamp is nowhere near the exemplar's own
duration. There is no reading of "attach the exemplar to the nearest
line" under which the comparison basis should be numbers that are not
that line's values.

Second, the placement function does not do what its own comment says
(**B**):

```go
// pkg/traceql/engine_metrics.go, v3.0.2
2010:// assignExemplarToQuantile determines which quantile (if any) an exemplar should be assigned to.
2011:// Returns the quantile index, or -1 if the exemplar doesn't fit any quantile reasonably well.
2012:// This uses a simple closest-match strategy with reasonable bucket validation.
2013:func (h *HistogramAggregator) assignExemplarToQuantile(exemplarValue float64, quantileValues []float64, buckets []HistogramBucket) int {
2014:	if len(quantileValues) == 0 || len(buckets) == 0 {
2015:		return -1
2016:	}
```

There is no "doesn't fit reasonably well" return — the only `-1` is the
empty-input guard — and there is no bucket validation: the `buckets`
argument is never used again after the emptiness check at line 2014. The
path reads as unfinished rather than designed.

### What PulsusDB does

Per-bucket placement. Each exemplar is compared against the quantile
values of **its own bucket** — the numbers the panel draws beside it —
and attaches to the nearest, with ties going to the lowest `p`.

Where one bucket holds a single span, every quantile of that bucket
equals that span's duration, so every candidate ties and the lowest `p`
wins. That is a property of degenerate input, not a defect.

### Evidence

Issue #477. Owner ruling, comment 5506170373, reversing an earlier ruling
that had told us to match the reference. This entry's ledger row is being
written on that issue; the source citations above were re-read directly
from the v3.0.2 tree for this document.

Related: `2026-08-05-traceql-quantile-over-time-tdigest` already
establishes that our `p=` values are computed differently from the
reference's. Our placement being coherent with our own values follows
from that ruling and is not a new decision.

---

## 20. An OTLP point with no value is stored as zero

**Prometheus v3.13.0 · ingest · test C**

### What the reference does

OTLP number data points carry a value type. Prometheus switches on it
with no default arm:

```go
// storage/remote/otlptranslator/prometheusremotewrite/number_data_points.go, v3.13.0
54:		var val float64
55:		switch pt.ValueType() {
56:		case pmetric.NumberDataPointValueTypeInt:
57:			val = float64(pt.IntValue())
58:		case pmetric.NumberDataPointValueTypeDouble:
59:			val = pt.DoubleValue()
60:		}
...
66:		if _, err = c.appender.Append(0, labels, st, ts, val, nil, nil, appOpts); err != nil {
```

A point whose value type is neither leaves `val` at its zero and appends
`0`.

### Why that is wrong rather than different

A value nobody sent is stored, and reads back as an ordinary measurement
(**C**). Measured: `noval_g{job="novalcase"}` = `0`. A zero is a
particularly bad guess — it silently drags down rates, averages and
alert thresholds, and a caller cannot tell it apart from a real zero.

### What PulsusDB does

Rejects that data point and answers `200` with an OTLP partial-success
message naming it. Every other data point in the request is stored.
A point with no value that carries the no-recorded-value flag is not this
case: the reference replaces its zero with the stale marker
(`number_data_points.go:61-63 @ v3.13.0`), and PulsusDB stores the same
marker.

### Evidence

Metrics ledger, `## Fault classification`, row `value-less-number-point`,
in docs/benchmarks/metrics-differential-ledger.md.

---

## 21. A histogram is stored whose buckets cannot add up to its own count

**Prometheus v3.13.0 · ingest · test C**

### What the reference does

An OTLP explicit-bucket histogram carries a list of boundaries, a list of
bucket counts, and a total count. OTLP's own data model says there is one
more bucket count than boundary. Prometheus converts it to cumulative
buckets like this:

```go
// storage/remote/otlptranslator/prometheusremotewrite/helper.go, v3.13.0
271:		var cumulativeCount uint64
...
274:		for i := 0; i < pt.ExplicitBounds().Len() && i < pt.BucketCounts().Len(); i++ {
...
280:			cumulativeCount += pt.BucketCounts().At(i)
...
293:			val := float64(cumulativeCount)
...
299:			if _, err := c.appender.Append(0, bucketLabels, startTimestamp, timestamp, val, nil, nil, appOpts); err != nil {
...
305:		// Add le=+Inf bucket.
306:		val = float64(pt.Count())
```

Three things follow, and there is no check for any of them.

```
   sent:   bounds       = [1]
           bucketCounts = [4, 6]
           count        = 99
           sum          = 5

   loop bound: i < len(bounds) == 1, so only i = 0 runs.

   stored:  _bucket{le="1"}    = 4       <- from bucketCounts[0]
            _bucket{le="+Inf"} = 99      <- from count, not from the buckets
            _count             = 99
            _sum               = 5

   the 6 is never read.  4 + 6 != 99 is never noticed.
```

1. The loop is bounded by the *shorter* of the two lists, so a trailing
   bucket count is read by nobody and reported nowhere.
2. The `+Inf` bucket is taken from the sent `count`, not from the sum of
   the buckets, so the stored histogram can be arithmetically impossible.
3. `cumulativeCount` is an unchecked unsigned 64-bit addition, which
   wraps round in Go rather than failing, and is then converted to a
   64-bit float at line 293, which loses precision above 2^53. Measured
   with `bucketCounts=[18446744073709551615, 1]` and `count=0`:
   `_bucket{le="1"}` reads back as `18446744073709552000`, and `_count`
   as `0`.

### Why that is wrong rather than different

The stored histogram is corrupt on its own terms — its buckets cannot sum
to its count — and part of the input has been discarded with no error
(**C**). A caller gets a number rather than a rejection, and every
percentile computed from that histogram afterwards is wrong in a way
nobody can detect.

### What PulsusDB does

Rejects the data point and answers `200` with an OTLP partial-success
message. Every other point in the request is stored. A wrong value a
client cannot detect loses to a refusal it can.

### Evidence

Metrics ledger, `## Fault classification`, rows
`inconsistent-classic-histogram` and `u64-bucket-overflow`, with the
reasoning under "Why we keep the strict side of the four `accept` rows".

---

## 22. A fault that can never be fixed by retrying is answered 500

**Prometheus v3.13.0 · ingest · test B**

### What the reference does

Prometheus has one OTLP metrics admission path. Every error rolls the
whole request back, and one switch decides the HTTP status:

```go
// storage/remote/write_otlp_handler.go, v3.13.0
177:	switch {
178:	case err == nil:
179:	case errors.Is(err, storage.ErrOutOfOrderSample), errors.Is(err, storage.ErrOutOfBounds), errors.Is(err, storage.ErrDuplicateSampleForTimestamp), errors.Is(err, storage.ErrTooOldSample):
180:		// Indicated an out of order sample is a bad request to prevent retries.
181:		http.Error(w, err.Error(), http.StatusBadRequest)
182:		return
183:	default:
184:		h.logger.Error("Error appending remote write", "err", err.Error())
185:		http.Error(w, err.Error(), http.StatusInternalServerError)
186:		return
187:	}
```

Four storage conditions get `400`. Everything else gets `500` — including
a metric name that normalises to nothing, an empty label name, a label
name that normalises to an invalid one, and a delta-temporality metric.

### Why that is wrong rather than different

The comment at line 180 states the rule the branch exists for: a bad
request is answered `400` **to prevent retries**. Every condition listed
above is entirely client-controlled and permanent — a delta-temporality
metric never becomes cumulative, and a name that normalises to nothing
never normalises to something. None of them can succeed on retry, and all
of them fall to the `default` arm and get `500` (**B**).

A client that resends after `500` does so for nothing. So the reference
invites a retry of a payload that can never be accepted, while also
discarding every valid metric sent alongside it.

### What PulsusDB does

A fault in the request's shape or naming is a whole-request `400` with
`google.rpc.Status { code: 3 }` and the reference's own message text. A
fault in one data point's data is a `200` carrying OTLP partial success,
naming the rejected points, with every valid sibling stored. The dividing
rule is published to clients in docs/api.md §1.1.

### Evidence

Metrics ledger rows `otlp-name-reject-status-400`,
`otlp-request-atomic-faults` and `otlp-delta-partial-success` in
docs/benchmarks/metrics-differential-ledger.md. Adjudication on issue
#259, applied verbatim. Note that Loki has the same defect on one of its
own push endpoints, from a different mechanism — entry 11 above.

---

## 23. A grouping after a `select()` puts every span into one group called nil

**Tempo v3.0.2 · queries · tests A, D**

### What the reference does

A `| by(<key>)` stage puts each span into the group named by that key's
value. Written after a `| select(...)`, it puts **every** span into one
group whose key is the string `nil` — while the same response prints each
span's real value for that very key.

Measured 2026-09-04 against
`grafana/tempo@sha256:aa8df8d069f77b82e978464daf55169bb8d135852ad58700aa96880653c3d8f7`
(the digest `.github/workflows/ci.yml` pins), started for that run with
`ci/tempo/tempo-compare.yaml` unmodified, over a four-span trace whose
spans are named `a`, `a`, `a`, `b`:

```
{ resource.service.name = "grp492" } | select(name) | by(name)
  -> 200, ONE spanSet
     attributes: [{"key":"by(name)","value":{"stringValue":"nil"}}]
     matched: 4, spans: 01 name=a, 02 name=a, 03 name=a, 04 name=b

{ resource.service.name = "grp492" } | by(name) | select(name)
  -> 200, TWO spanSets
     by(name)=a over spans 01,02,03   and   by(name)=b over span 04
```

The mechanism is an ordering one. A `select()` switches every LATER
pipeline element to the second pass:

```go
// pkg/traceql/ast.go, v3.0.2
198:func (p Pipeline) extractConditions(req *FetchSpansRequest) {
199:	forceSecondPass := false
201:	for _, element := range p.Elements {
202:		if forceSecondPass {
203:			extractToSecondPass(req, element)
...
211:		if _, ok := element.(SelectOperation); ok {
212:			forceSecondPass = true
```

and the second-pass columns are read only **after** the pipeline has run
— the fetch builds the first-pass iterator, wraps it in the bridge that
calls the pipeline, and only then creates the iterator that reads the
second-pass columns:

```go
// tempodb/encoding/vparquet4/block_traceql.go, v3.0.2
1601:	iter, err := createAllIterator(ctx, nil, req.Conditions, req.AllConditions, ...)
1606:	if req.SecondPass != nil {
1607:		iter = newBridgeIterator(newRebatchIterator(iter), req.SecondPass)
1609:		iter, err = createAllIterator(ctx, iter, req.SecondPassConditions, ...)
```

(`req.SecondPass` is the whole pipeline: `pkg/traceql/engine.go:98-129`.)
So the grouping executes its key expression against a span whose key has
not been read yet (`GroupOperation.evaluate`,
`pkg/traceql/ast_execute.go:14-55`), every span answers nil, and they all
land in the one group that nil maps to.

### Why that is wrong rather than different

The response contradicts itself: it says the group key is `nil` for four
spans and prints `a`, `a`, `a`, `b` as those spans' values for that same
key, in the same body (**A**). And no reading of "group these spans by
their name" supports one group called nil when the spans have names
(**D**) — the reference's own grouping code copies the resolved value
into the group attribute, so the label it publishes is the value it
grouped on, and that value is wrong rather than merely unavailable.

Nothing about the query is ambiguous or unsupported: written in the other
order the same instance answers correctly, from the same data, in the same
request shape.

### What PulsusDB does

Answers by the key, whichever side of the `select()` it is written on:
two spanSets, `by(name)=a` over spans 1–3 and `by(name)=b` over span 4 —
the same answer as the query without the `select()`. Our projection is
resolved from values already fetched for the matched spans, so no pipeline
stage can be evaluated against an unread column. The rule is published in
docs/api.md §4.2.

### Evidence

Ledger row `traceql-select-before-by-nil-group-key` in
docs/benchmarks/traces-differential-ledger.md carries the capture, both
orderings and our own measured answer. The ordered-fold semantics this
entry contrasts with are pinned by
`crates/pulsus-read/src/traces/search_eval.rs::tests::nested_by_stages_accumulate_attributes`
and by the live two-system differential
`crates/pulsus-read/tests/traces_search_grouping_differential.rs`
(issue #492 item 2).

---

## 24. A group's `sum` and `avg` over one attribute give different answers depending on which span arrived first

**Grafana Tempo v3.0.2 · queries · tests C, D**

### What the reference does

A TraceQL pipeline aggregate — `sum(.v)`, `avg(.v)` — walks the matched
spans and folds each span's value for the key into a running total. The
values arrive as typed cells, and the fold keeps ONE type: whichever the
FIRST contributor had. A later value of a different type is skipped
without a word. `avg` then divides that partial sum by the count of
**all** contributors, including the ones whose values were dropped.

Nothing checks that the values agree in type, and nothing reports that
some were discarded.

```
   stored:  span 01  v = int 2
            span 02  v = double 3.5

   sum(.v):  running total starts as an int at 2.
             3.5 is a double, so it is skipped.
             answer: intValue "2"

   avg(.v):  the same partial sum, 2, divided by 2 contributors.
             answer: doubleValue 1

   now push the SAME two values in the other order:

   sum(.v):  running total starts as a double at 3.5.
             2 is an int, so it is skipped.
             answer: doubleValue 3.5

   avg(.v):  3.5 / 2.
             answer: doubleValue 1.75
```

Four different answers for two numbers, decided by which span the
collector happened to see first.

### Why that is wrong rather than different

Two tests are met.

**C — part of the input is discarded with no error.** One of the two
values never reaches the answer and the response says nothing about it.
The number the user gets is not a coarser answer or a differently
rounded one; it is an answer computed over a subset of the data that
nobody chose and nobody is told about.

**D — no reading of the stated intent supports it.** `sum` over a set of
numbers means the total of those numbers. There is no interpretation of
"sum" under which `2 + 3.5 = 2`, and none under which the same two
values sum to `2` one way round and `3.5` the other. The mean is worse
again: it divides a partial numerator by a complete denominator, so it
is not the mean of anything — not of the values it kept, and not of the
values it was given.

The order dependence is what makes it undetectable in practice. A user
who re-runs the query gets the same answer, because the stored order
does not change; only a different ingest run gives a different number,
and by then there is nothing to compare it with.

### What PulsusDB does

Sums every numeric contributor, whatever type it was stored as, and
divides by the same count it summed. Both push orders give `5.5` and
`2.75`. A string or a boolean is not a number here, in any order. The
reference's fold keeps one when it arrives first, so the answer is not a
number, and counts it in the mean's divisor when it arrives later: an int
`500` pushed before the string `"x"` averages `250` there and `500` here
(issue #493 part 2).

The wire ARM still follows the stored types — `sum(.attr)` is an
`intValue` only when EVERY contributor was stored `int` — so a mixed-type
sum is reported as the double it is rather than as an integer it is not.

### Evidence

Traces ledger, `traceql-spanset-aggregate-mixed-type-attribute` in
docs/benchmarks/traces-differential-ledger.md, with both orders measured
on a SEPARATE reference instance each — one order cannot show order
dependence. Exercised live in both orders by the fixtures
`mixed_type_int_first_sum`, `mixed_type_float_first_sum`,
`mixed_type_int_first_avg` and `mixed_type_float_first_avg` in
`crates/pulsus-read/tests/traces_search_grouping_differential.rs`, whose
own hermetic guard fails if either order is deleted.

---

## 25. A JSON line with a space before it is not read by one form of `| json` and is read by the other

**Grafana Loki v3.7.4 · queries · test A**

### What the reference does

`| json <id>="<path>"` and `| unpack` test ONE raw byte, the line's first,
before they read anything (`isValidJSONStart`,
`pkg/logql/log/parser.go:724-731`; `UnpackParser.Process`, `:759`).
Whitespace is not skipped. The bare `| json` hands the line to a scanner
that skips whitespace before the opening brace
(`vendor/github.com/grafana/jsonparser/parser.go:1086-1093`).

```
line: ` {"latency":5,"a":"x"}`      (one space, then an object)

| json                     -> reads latency="5", a="x"
| json latency="latency"   -> __error__="JSONParserErr", nothing read
| unpack                   -> __error__="JSONParserErr", nothing read
```

### Why that is wrong rather than different

Two of the reference's own paths give opposite verdicts on one line
(**A**). RFC 8259 §2 allows whitespace before a JSON value, so the line is
JSON, and the bare form agrees.

### What PulsusDB does

Every `| json` form and `| unpack` start the JSON text after at most one
leading byte-order mark and then JSON whitespace (space, tab, LF, CR).
Nothing else is skipped. Ignoring a leading mark is allowed by RFC 8259 §8.1
and is the owner's choice, not a claim about the reference.

`sum_over_time({…} | json latency="latency" | unwrap latency [1m])` over
`{"latency":5}` and ` {"latency":7}` in one window: the reference `5`,
PulsusDB `12`.

### Evidence

Ledger row `json-leading-whitespace-and-byte-order-mark` in
docs/benchmarks/logs-differential-ledger.md (s01–s14, both answers).
Pinned by `json_expression_reads_one_json_text` and
`unpack_reads_one_json_text` in
`crates/pulsus-read/tests/logql_pipeline_golden.rs`.

---

## 26. Text after a JSON value is read as if it were JSON

**Grafana Loki v3.7.4 · queries · tests C, D**

### What the reference does

The scanner returns the moment it reaches the first value's closing brace
and never looks at the rest of the line
(`vendor/github.com/grafana/jsonparser/parser.go:1108-1112,1155-1160`).
So `{"a":1}trailing` answers `a="1"` on `| json`, `| json <id>="<path>"` and
`| unpack` alike, and `{"latency":1}{"latency":2}` answers `latency="1"`.

### Why that is wrong rather than different

RFC 8259 §2 defines a JSON text as one value with optional whitespace
around it; `{"a":1}trailing` is not one. Labels are extracted from a line
that is not JSON and no error says so (**C**), and no reading of "parse
this line as JSON" supports a successful parse of a line that is not JSON
(**D**). `| __error__=""`, the documented way to keep only lines that
parsed, keeps it.

### What PulsusDB does

A line with anything but whitespace after its value is not JSON on every
form: `__error__="JSONParserErr"` with the bare form's details, nothing
extracted.

`count_over_time({…} | json [1m])` over `{"latency":1,"a":"x"}trailing`:
the reference `{a="x",latency="1"} 1`, PulsusDB `400 pipeline error:
'JSONParserErr'`.

### Evidence

Ledger row `json-text-is-one-value` (s20–s31, s43, s44). Pinned by
`json_flatten_refuses_bytes_after_the_value`,
`json_expression_refuses_bytes_after_the_value` and
`unpack_refuses_bytes_after_the_value` in
`crates/pulsus-read/tests/logql_pipeline_golden.rs`, and the
`b23_json_raw_read.test` rows carrying
`# provenance: divergence(json-text-is-one-value)`.

---

## 27. The targeted `| json` reports nothing for a line that is not JSON

**Grafana Loki v3.7.4 · queries · test A**

### What the reference does

Past its first-byte test the targeted form runs a scan that does not
validate, and every path it did not find is filled with `""`
(`pkg/logql/log/parser.go:684-719`). A line such as `{garbage` passes the
first-byte test, so it answers `latency=""` with no error. The bare form
refuses the same line with `__error__="JSONParserErr"`.

```
line: `{garbage`

count_over_time({…} | json [1m])                      -> 400 JSONParserErr
count_over_time({…} | json latency="latency" [1m])    -> {latency=""} 1
```

### Why that is wrong rather than different

The two forms of one parser disagree about whether one line is JSON
(**A**). A user who switches from `| json` to `| json latency="latency"`
for speed silently starts counting lines that are not JSON as lines with
an empty field.

### What PulsusDB does

The targeted form reports a line that is not one JSON text exactly as the
bare form does: the error pair, no fill. `{garbage` answers
`400 pipeline error: 'JSONParserErr'` on both forms, and
`| json latency="latency" | __error__=""` drops it.

### Evidence

Ledger row `json-targeted-line-that-does-not-parse` (s32, s34, s35,
p01.06). Pinned by `json_expression_reads_one_json_text` and the
`b23_json_raw_read.test` rows carrying
`# provenance: divergence(json-targeted-line-that-does-not-parse)`.

---

## 28. The targeted `| json` refuses a line that is JSON and accepts an empty line

**Grafana Loki v3.7.4 · queries · tests A, D**

### What the reference does

The targeted form returns with no label and no error for an empty line
(`pkg/logql/log/parser.go:672-674`), and `| unpack` does the same
(`:754-756`), where the bare form reports `JSONParserErr` for it. Its
first-byte test admits only `"`, `{` and `[` (`:724-731`), so the line `5`,
which is a JSON text, is refused with `JSONParserErr`.

| line | query | reference |
|---|---|---|
| (empty) | `count_over_time({…} \| json level="level" [1m])` | `{} 1` |
| (empty) | `count_over_time({…} \| json [1m])` | `400 JSONParserErr` |
| (empty) | `count_over_time({…} \| unpack [1m])` | `{} 1` |
| `5` | `count_over_time({…} \| json level="level" [1m])` | `400 JSONParserErr` |

### Why that is wrong rather than different

The forms disagree about the empty line (**A**). An empty line is not a
JSON text under RFC 8259 §2 and `5` is one; a test that refuses the second
and admits the first is not a JSON test under any reading (**D**).

### What PulsusDB does

An empty line is not JSON on every form (`400 pipeline error:
'JSONParserErr'` for both `count_over_time` queries above and for
`| unpack`). `5` is JSON; the path `level` does not resolve in it, so the
targeted form fills `level=""`, as it does for `[1,2]`:
`{level=""} 1`.

### Evidence

Ledger row `json-targeted-line-that-does-not-parse` (s38, s40, s41, s42).
Pinned by `json_expression_reads_one_json_text` and
`unpack_reads_one_json_text`.

---

## 29. The targeted `| logfmt` stops reading a line at a renamed destination

**Grafana Loki v3.7.4 · queries · test C**

### What the reference does

In `| logfmt <id>="<key>", …`, a destination whose name the stream already
carries is renamed to `<id>_extracted`. When that renamed name is already
written on the line, the parser leaves its scan loop
(`pkg/logql/log/parser.go:601-607`, the `break` under "Don't extract
duplicates if we don't have to"), so every later pair on the line is lost,
including pairs for other destinations. A name counts as written as soon as
the parser's own pre-fill sets it to `""` before the line is read
(`:545-550`; `LabelsBuilder.Set` records it, `pkg/logql/log/labels.go:378-386`),
so in the first row below the scan ends at `a=x`.

A stream carrying `code="s"`, the query
`{…} | logfmt code="a", code_extracted="b"`:

| line | reference |
|---|---|
| `a=x b=z` | `{code="s", code_extracted=""}` |
| `b=z a=x` | `{code="s", code_extracted="z"}` |

### Why that is wrong rather than different

The line holds `b=z`, and the query asks for `b` as `code_extracted`. The
answer depends on whether an unrelated pair came first, and the value is
dropped with no error (**C**).

### What PulsusDB does

The renamed repeat is skipped and the scan reads on: both lines answer
`{code="s", code_extracted="z"}`.

### Evidence

Ledger row `logfmt-expression-renamed-repeat` (c13, c14).

---

## 30. Text inside a quoted logfmt value comes back as labels

**Grafana Loki v3.7.4 · queries · test C**

### What the reference does

The logfmt decoder returns a quoted pair the moment its closing quote
arrives and starts the next key at the very next byte, whatever that byte
is (`pkg/logql/log/logfmt/decode.go:151-186`). After a malformed token it
skips to the next byte at or below a space with no notion of quotes
(`:140-149`). So the text of a value that holds a quote is split and read
as pairs:

```
line: level=info msg="user "bob" role=admin now" status=200

reference  {level="info", msg="user ", role="admin", status="200"}
PulsusDB   {level="info", status="200"}
```

### Why that is wrong rather than different

`role="admin"` is not a pair the producer wrote; it is text inside `msg`'s
value, and `msg` itself is cut at the inner quote to `user `. Both are
labels nobody sent, returned with no error (**C**). A query filtering on
`role="admin"` counts this line.

### What PulsusDB does

A token is `key`, `key=`, `key=value` or `key="quoted value"` in full, and a
closing quote must be followed by a separator or the end of the line;
anything else contributes nothing, and `--strict` stops at it. After a
malformed token the scan skips to the next separator outside a quoted
value, so no label is read from inside a value however the token broke.
The cost: a producer that omits the space after a quoted value loses those
pairs (`time="…"level=info msg=ok` keeps only `msg`), where the reference
guesses the boundary.

### Evidence

Ledger row `logfmt-quoted-value-ends-its-token` (x01, x02, u01, u02, v01,
v02, v04, w01, m02, m03, m14–m16, and the 91 generated line–mode pairs by
id). Pinned by `b27_logfmt_token_scan.test` and
`logfmt_a_malformed_token_contributes_nothing_and_the_scan_resumes` in
`crates/pulsus-read/tests/logql_pipeline_golden.rs`.

---

## 31. A logfmt value holding a replacement character is changed to hold a space

**Grafana Loki v3.7.4 · queries · test C**

### What the reference does

The implicit `| logfmt` replaces each U+FFFD in a value with a space
(`pkg/logql/log/parser.go:419-421`, `removeInvalidUtf` at `:45-50`), with
the stated reason that the character "is rejected by Prometheus".

| line | reference | PulsusDB |
|---|---|---|
| `a=` U+FFFD ` d=2` | `{a=" ", d="2"}` | `{a="<U+FFFD>", d="2"}` |
| `a="\ud800" c=2` | `{a=" ", c="2"}` | `{a="<U+FFFD>", c="2"}` |

### Why that is wrong rather than different

The line holds U+FFFD, a valid Unicode scalar value that encodes as valid
UTF-8, and a label value may hold it. The space is a value no producer
wrote, returned with no error (**C**).

### What PulsusDB does

The value keeps the character the line holds, in all three modes.

### Evidence

Ledger row `logfmt-replacement-character-value` (x09, x22). Pinned by the
x09 and x22 rows of `b27_logfmt_token_scan.test`, each carrying
`# provenance: divergence(logfmt-replacement-character-value)`.

---

## 32. A grouped `avg_over_time` fails on a line its own ungrouped form ignores

**Grafana Loki v3.7.4 · queries · test A**

### What the reference does

The query planner rewrites a grouped
`avg_over_time(<log range> | unwrap x [r]) by (L)` into
`sum by (L) (sum_over_time(… | unwrap x [r])) / sum by (L) (count_over_time(… [r]))`
and strips the unwrap from the count side
(`pkg/logql/shardmapper.go:476-534`, `case syntax.OpRangeTypeAvg`,
`expr.Left.WithoutUnwrap()`). The count side then counts every line that
survives the pipeline, including a line with no value and a line whose
parser failed:

| query | lines | reference |
|---|---|---|
| `avg_over_time({…} \| json \| unwrap latency [1m]) by (a)` | `{garbage`, `{"latency":3,"a":"x"}` | `400 JSONParserErr` |
| `avg_over_time({…} \| json \| unwrap latency [1m])` | the same | `{a="x"} 3` |
| `sum_over_time({…} \| json \| unwrap latency [1m])` | the same | `{a="x"} 3` |
| `avg_over_time({…} \| json c="code", lat="latency" \| unwrap lat [1m]) by (c)` | `{"latency":3,"code":"a"}`, `{"code":"a"}` | `{c="a"} 1.5` |

### Why that is wrong rather than different

One average gives three answers depending on whether a grouping is
written: it fails on a line its own ungrouped form and its grouped sum
ignore, and it divides by a line that carried no value (**A**). The last
row's mean of the one value `3` is `3`, not `1.5`.

### What PulsusDB does

Computes the reducer's own recurrence whether or not the query is grouped;
a line with no readable value for the unwrapped label contributes no
sample and no error, for every range aggregation. All four rows above
answer `{a="x"} 3` or `{c="a"} 3`.

### Evidence

Ledger row `grouped-avg-over-time-unexplained` (the id predates the
mechanism; b04, b13, b16, b20, b23, a11 and the `54.25` rows). The
ungrouped recurrence is pinned by the `service_name="avgr"` rows of
`crates/pulsus-read/tests/logqltest/corpus/b18_range_agg_grouping.test`.

---

## 33. `rate_counter` reads nanoseconds as milliseconds

**The log reference · queries · test A**

### What the reference does

`extrapolatedRate` (`pkg/logql/range_vector.go:286-353`) holds sample
times in nanoseconds and divides every span by 1,000
(`durationMilliseconds`, `:355`), as if they were milliseconds. It also
anchors the window on its first sample: `rangeStart = first.T -
selRange_ms` and `rangeEnd = last.T`, so the time before the first sample
is always the range divided by 1,000 and the time after the last is 0.

| query | samples | reference |
|---|---|---|
| `rate_counter({…} \| logfmt \| unwrap c [1m])` at 60 s | `c=200` at 25 s, `c=260` at 35 s | `1.000006` |

### Why that is wrong rather than different

The same arithmetic in its own units answers `2.0`: the counter rose by
60, each edge of the window is more than 1.1 times the 10 s spacing away,
so each extends half of it, and `60 * 20 / 10 / 60 = 2`. The reference's
`1.000006` enters the 60 s range as 0.06 s; no rule of its own produces
it (**A**).

### What PulsusDB does

Measures every span in seconds from the edges of the window `(t - range,
t]`, and keeps the rest of the reference's arithmetic in its order; one
sample still answers 0. The row above answers `2.0`.

### Evidence

Ledger row `rate-counter-window-anchored`, which names the corpus rows and
the four end-to-end cases that carry it. Pinned by
`crates/pulsus-read/tests/logql_metric_agg_golden.rs`'s `rate_counter`
tests.

---

## 34. `span:childCount` is accepted and answers nothing

**The trace reference · queries · tests A, D**

### What the reference does

Its grammar accepts `span:childCount`. Its default block format (`tempodb/encoding/versioned.go:98-100`) refuses any
condition on it as unsupported (`tempodb/encoding/vparquet4/block_traceql.go:1103-1105`), and a search skips a block
that answers unsupported (`modules/livestore/instance_search.go:257-259`). Measured: `{ span:childCount > 0 }`
returns no spans; `{} | count_over_time() by(span:childCount)` and `avg_over_time(span:childCount)` answer no series.

### Why that is wrong rather than different

Its next block format stores the count and serves the same condition (`tempodb/encoding/vparquet5/block_traceql.go:1073`):
two of its own paths answer one query differently (**A**). A query naming a field the language defines answers "nothing
matched" with no error (**D**).

### What PulsusDB does

A span's direct children, `0` for a leaf, those outside the window counted — in a search filter, a metrics filter, a
`by()` key and a target.

### Evidence

Ledger rows `traceql-matched-span-multi-field-leaf-not-projected` and `traceql-metrics-child-count-counted`. Pinned by
`child_counts_are_direct_children` and `the_seven_filter_metrics` in `crates/pulsus-read/tests/traces_query_v2_live.rs`.

---

## 35. Past the series limit, a drilldown answer gains series with no labels

**The log reference · queries · test C**

### What the reference does

A range query from the logs drilldown app that reaches the series limit is served partially
(`pkg/logql/engine.go:536-591`). On the step where the limit is reached, the first new series is skipped. Each further
new series in that step skips creation too, so its point is appended to an empty series and stored under its own hash
(`pkg/logql/engine.go:452-469`). The answer carries those as series with an empty label set.

### Why that is wrong rather than different

It returns points under a label set nobody sent, for series it had decided to drop (**C**). Read from the source; not
measured.

### What PulsusDB does

Exactly 500 series, each with its own labels and its points up to the step where the walk stops, and the reference's
warning.

### Evidence

Ledger row `logql-drilldown-partial-series`. Pinned by `the_series_cap_answers_as_the_reference` in
`crates/pulsus-server/tests/loki_push_live.rs`.

---

## 36. One pattern series can carry two samples at one timestamp

**The log reference · queries · test A**

### What the reference does

`/patterns` merges its per-stream, per-level iterators in a tree ordered by timestamp, then pattern
(`pkg/pattern/iter/merge.go:30-48`), and sums two samples only when they arrive one after the other with equal
timestamp, pattern **and level** (`pkg/pattern/iter/merge.go:50-78`). Among iterators with equal timestamp and
pattern the order is not defined; a stream's level iterators come from a map walk (`pkg/pattern/stream.go:133`).
So when streams hold one pattern at two levels in one step, a level's samples can arrive with the other level's
between them and stay unsummed, and the series, filed by level and pattern with every sample appended
(`pkg/pattern/iter/batch.go:9-38`), carries two samples at one timestamp. Which samples are summed can change from
one request to the next. The querier merges the ingesters' answers again under the same order
(`pkg/pattern/ingester_querier.go:68`), which can sum some of these and leave others.

### Why that is wrong rather than different

It sums samples that share a key, ordered by part of the key, so whether two are summed depends on what sorts
between them (**A**). Read from the source; not measured.

### What PulsusDB does

One sample per timestamp in each series, the sum over streams.

### Evidence

Ledger row `logql-patterns-step-fill`. Pinned by
`patterns_fill_empty_steps_within_a_stream_as_the_reference_does` in `crates/pulsus-server/tests/loki_push_live.rs`.

---

## 37. A one-element array is read as its element, and an empty one as no value

**The trace reference · queries · test C**

### What the reference does

Its attribute reader decides what a stored value is from how many elements each typed buffer holds and does not
read the array flag stored beside them, as its own comment says (`encoding/vparquet4/block_traceql.go:3595`).
One element comes back as a scalar (`:3598-3605`), two or more as an array (`:3606-3613`), and none as an empty
value, which the projection skips (`:66-105`) and `by()` groups under `nil`.

### Why that is wrong rather than different

The sender's value was an array; the read returns another type, or nothing, and says nothing (**C**). Read from
the source; the two `by()` answers are measured in CI by the fixtures below.

### What PulsusDB does

An array stays an array of its elements, one and none included, in the `arrayValue` arm.

### Evidence

Ledger row `traceql-search-response-values-against-the-reference`. Pinned by `array_one_element_by` and
`array_empty_by` in `crates/pulsus-read/tests/traces_search_grouping_differential.rs`.

---

## 38. One span missing an operand fails a whole grouped query

**The trace reference · queries · test A**

### What the reference does

`by(span.x / 1000)` groups a span lacking `x` under `false` (`pkg/traceql/ast_execute.go:414-419`), but
`by(-span.x)` fails the whole query for the same span (`:858-862`), as does an integer zero divisor
(`:466-472`) and an array operand (`:537-540`).

### Why that is wrong rather than different

Two of its own paths answer the same question — this span has no value for the key — one with a group and one
by failing every trace (**A**). Measured against the pinned image.

### What PulsusDB does

The span groups under `false` in every case.

### Evidence

Ledger row `traceql-by-expression-key`. Pinned by `a_by_expression_answers_as_decided` in
`crates/pulsus-read/tests/traces_query_v2_live.rs`.

---

## 39. An attribute quantile drops every integer below 2

**The trace reference · queries · tests C, D**

### What the reference does

`quantile_over_time` over an attribute counts a span in the log2 bucket of its integer value
(`pkg/traceql/ast_metrics.go:192-202`, `bucketizeAttribute`). A value below 2 has no such bucket, and the
function returns no bucket for it (`:198-200`); a double gets none either (`:209-212`, "Add support for floats").
The quantile is then computed over the bucketed spans only.

### Why that is wrong rather than different

The floor is a rule of the bucketing, not a quantile's meaning: the reference rejects every integer below 2
before bucketing it (`:198-200`), and its bucket function does the same (`engine_metrics.go:2039-2041`). Those
spans are dropped with no error (**C**). The 1st percentile of `-4`, `1` and `7` is `-4` under PulsusDB's
estimator and `-3.9` under linear interpolation between order statistics at position (n − 1)p; no reading of a
low percentile gives `7`, which is what the reference answers from the one span it keeps (**D**). A span set whose integers are all below 2
answers no series at all. Measured on the pinned reference (§1 corpus of issue #493 part 2,
`by(resource.case)`): integers `-2`, `-4`, and an int `1` beside `2.5`, give no series there.

### What PulsusDB does

Counts every integer value, below 2 included, as `min_over_time` and `max_over_time` do; a double is not
counted (`docs/api.md` §4.4). `histogram_over_time` keeps the reference's floor: its buckets are the
reference's by design (§4.4.1).

### Evidence

Ledger row `traceql-metrics-attribute-quantile-below-2`. Pinned by `an_attribute_quantile_counts_every_integer`
in `crates/pulsus-read/tests/traces_query_v2_live.rs`, which fails if the floor is restored.

---

## 40. `!` over a condition the store can filter answers nothing on search and is ignored on metrics

**The trace reference · queries · tests A, D**

### What the reference does

`UnaryOperation.extractConditions` hands the store the operand's conditions with their own operators
(`pkg/traceql/ast_conditions.go:127-146`), under a `TODO when Op is Not` saying it should not
(`:128`). The store returns only the spans where the operand holds. Search then applies the `!` to
those and keeps none. On the metrics routes `optimize` drops the pass that applies the `!` when the
filter has one condition or only intrinsic ones (`pkg/traceql/engine_metrics.go:1140-1204`), so the count is the
operand's. Measured: over three spans that are not errors and one that is, `{ !(status = error) }`
returns no span on search and counts 1 on metrics.

### Why that is wrong rather than different

Its search and metrics routes answer the same filter differently (**A**). Neither answer is the
negation of the operand (**D**).

### What PulsusDB does

The expression's value on every route: `{ !(status = error) }` matches the three.

### Evidence

Ledger row `traceql-negation-of-a-filtered-condition`. Pinned by
`an_intrinsic_presence_answers_on_every_route` in `crates/pulsus-read/tests/traces_query_v2_live.rs`.

---

## 41. A function named `other` that survives the flame-graph cut loses its cut siblings' values

**The profiles reference · queries · tests C, D**

### What the reference does

Building a flame graph's tree with a node limit, the reference cuts every child whose total is below the
limit's value and sums the cut ones into a stub it names `other` (`pkg/model/stacktraces.go:255-273`).
It inserts the stub into the parent before the kept children, and inserting a name the parent already
holds returns that child (`pkg/model/tree.go:345-366`). When a kept child is itself named `other`, its
insert finds the stub and overwrites its self, total and children with its own
(`pkg/model/stacktraces.go:355-358`). The stub's sum is gone.

### Why that is wrong rather than different

The cut values are dropped without a word (**C**): the graph's total falls below the sum of the selected
samples. The stub exists to keep the cut values in the graph; no reading of that intent supports losing
them because a function happens to share its name (**D**). On the rows `main→a` 10, `main→b` 1 and
`main→other` 5 with a limit of 3, `b` is cut and the reference answers a total of 15 for samples summing
to 16.

### What PulsusDB does

The kept node named `other` takes the stub's sum: its self and its total each grow by it. The example
answers 16, with `other` 6 (`docs/api.md` §5). The diff (issue #827) trims each side the same way, so its
side ticks and `total` are the samples' sums.

### Evidence

Ledger row `flamegraph-named-other-keeps-cut-values` (the profiles differential's ledger, issue #822).
Pinned by `f5_a_named_other_keeps_its_cut_siblings` in `crates/pulsus-read/src/profiles/flamegraph.rs`.

---

## 42. The time series ignores `aggregation` and the call site

**The profiles reference · queries · tests A, C**

### What the reference does

`SelectSeries` takes an `aggregation`, the sum or the average of each step's profiles, and a
`stack_trace_selector`, whose call site keeps only the samples on stacks beginning with those frames.
The current query path builds its query from the step, the grouping, the limit and the exemplar type
alone, so the selector never reaches the backend
(`pkg/frontend/readpath/queryfrontend/query_select_time_series.go:78-83`), and the backend builds every
series with the sum (`pkg/querybackend/query_time_series.go:240-243`). The older query path passes both
on: the aggregation to its series builder (`pkg/querier/querier.go:1101`) and the selector to its
store query (`pkg/querier/querier.go:1142`).

### Why that is wrong rather than different

The two paths of the same product answer one request differently (**A**). On the current path both
fields are dropped without a word (**C**): a request for the average gets the sum, and a request for one
call site gets every stack's total.

### What PulsusDB does

`TIME_SERIES_AGGREGATION_TYPE_AVERAGE` answers the mean of the step's profile totals, and a call site
restricts each profile's total to the samples on its stacks before the step's value is taken
(`docs/api.md` §5).

### Evidence

Ledger rows `series-average-is-the-mean` and `series-call-site-filters-the-totals` (the profiles
differential's ledger, issue #822). Pinned by cases L2 and L3 of
`the_time_series_answers_its_tenants_totals` in `crates/pulsus-read/tests/profiles_series_live.rs`.

---

## 43. A folded line of 64 KiB ends the push and drops the rest

**The profiles reference · ingest · test C**

### What the reference does

`/ingest` reads a folded body with a line scanner whose largest line is 65,536 bytes
(`pkg/og/convert/parser.go:42-67`). A longer line stops the scan, and the loop never reads the
scanner's error after it ends. The lines before the long one are stored, the long line and every
line after it are dropped, and the push answers `200`.

### Why that is wrong rather than different

Part of the input is dropped without a word (**C**). A stack of 33,000 two-byte frames is one such
line. The same reference's `lines` format reads its scanner's error and refuses
the push.

### What PulsusDB does

Every line is read, however long; the 256 MiB body limit bounds it (`docs/api.md` §1.3).

### Evidence

Ledger row `ingest-folded-long-line-is-read` (the profiles differential's ledger, issue #822). Pinned
by `f6_a_folded_line_of_any_length_is_read` in
`crates/pulsus-write/src/protocols/profileql_legacy/folded.rs`.

---

## 44. A push whose `name` carries `profile_id` stores nothing and answers `200`

**The profiles reference · ingest · test C**

### What the reference does

The ingester adapter returns before converting anything when the push's label set holds a non-empty
`profile_id` (`ingest_adapter.go:78-80`). The folded, lines, trie, tree and speedscope
paths all pass through it; pprof and JFR do not. The push answers `200`.

### Why that is wrong rather than different

The whole push is dropped and the client is told it was stored (**C**).

### What PulsusDB does

The profile is stored, and `profile_id` is a series label like any other (`docs/api.md` §1.3).

### Evidence

Ledger row `ingest-profile-id-push-is-stored` (the profiles differential's ledger, issue #822).
Pinned by `f10_a_profile_id_label_is_stored_as_a_label` in
`crates/pulsus-write/src/protocols/profileql_legacy/mod.rs`.

---

## 45. Speedscope values are truncated before they are scaled

**The profiles reference · ingest · tests A, C**

### What the reference does

The speedscope parser multiplies each value by 100 to keep two decimal places
(`pkg/og/convert/speedscope/units.go:45-54`), and gets it wrong three ways:

- a weight or a time gap is converted to an integer first and multiplied after
  (`pkg/og/convert/speedscope/parser.go:182,227`), so a weight of `0.5` stores 0;
- the time before a child frame opens is added to the parent without the multiplier
  (`parser.go:188`), while the time at a close takes it (`parser.go:182`);
- the `nanoseconds` unit's sample rate is `100 × 10^9` in 32-bit arithmetic
  (`units.go:28`), which wraps to 1,215,752,192, so the period `10^9 / 1,215,752,192` is 0 and every
  value is 0.

### Why that is wrong rather than different

The multiplier exists to keep fractions, and the first defect discards them before it applies
(**C**). The parser times open and close gaps two ways (**A**): on `O a@0, O b@3, C b@5, C a@6` in
unit `none`, `a` runs alone for 4 units and `b` for 2, and the reference stores `b` as 20,000,000 and
`a` as 10,300,000, where 40,000,000 is `a` at `b`'s scale. A `nanoseconds` file stores nothing and answers `200` (**C**).

### What PulsusDB does

A value is multiplied before it is truncated, both gaps take the multiplier, and `nanoseconds` has
the multiplier 1 and the rate `10^9`, so each nanosecond is stored as one (`docs/api.md` §1.3).

### Evidence

Ledger row `ingest-speedscope-values-computed-before-truncation` (the profiles differential's
ledger, issue #822). Pinned by `s5_speedscope_values_are_computed_correctly` in
`crates/pulsus-write/src/protocols/profileql_legacy/speedscope.rs`.

---

## 46. Two tree siblings of one name keep only the later one's value

**The profiles reference · ingest · test C**

### What the reference does

Reading a tree body, each node is inserted under its parent by name, and inserting a name the
parent already holds returns that child (`pkg/og/storage/tree/tree.go:158-171`). The node's self
value is then assigned, not added (`pkg/og/storage/tree/serialize.go:41-43`), so the second sibling's
value replaces the first's.

### Why that is wrong rather than different

The first sibling's samples are dropped without a word (**C**).

### What PulsusDB does

Siblings of one name sum, as the same stack sent twice in any other format does (`docs/api.md`
§1.3).

### Evidence

Ledger row `ingest-tree-same-name-siblings-sum` (the profiles differential's ledger, issue #822).
No test of its own: the tree reader adds every node to the stack set that every format shares
(`crates/pulsus-write/src/protocols/profileql_legacy/tree.rs`), and the set sums equal stacks.

---

## 47. A JFR lock delay is stored as its clock ticks

**The profiles reference · ingest · test C**

### What the reference does

A JFR `jdk.JavaMonitorEnter` or `jdk.ThreadPark` event's `duration` is a timespan in the recording's
clock ticks. The JFR library the reference pins adds it to the `delay` sample type, unit
`nanoseconds`, as it is (`pprof/parser.go:121,131` of that library at `v0.19.0`); the chunk header's
ticks per second is read and never used (`parser/header.go:25`).

### Why that is wrong rather than different

The value stored is not the value its unit names (**C**). The library's own test recording runs at
2,303,974,730 ticks per second, so its 13 contentions store 18,443,760,794 "nanoseconds" for
8,005,192,311; the reference's own agent captures run at 2.8 × 10⁹ ticks per second.

### What PulsusDB does

Each event's duration is converted with its chunk's rate, `ticks × 10⁹ / ticks per second`,
truncated, before it is added; a chunk naming no rate keeps the tick count (`docs/api.md` §1.3).
Owner decision, 2026-11-18: "Convert to ns".

### Evidence

Ledger row `ingest-jfr-delay-in-nanoseconds` (the profiles differential's ledger, issue #822).
Pinned by `j5_lock_and_park_delays_are_nanoseconds` and `j1_example_becomes_the_references_four_profiles`
in `crates/pulsus-write/src/protocols/profileql_legacy/jfr/mod.rs`.

---

## 48. A JFR wall-clock sample's count is carried into every later event

**The profiles reference · ingest · test C**

### What the reference does

One two-value array serves every event of a recording. A `profiler.WallClockSample` sets its first
value to the sample's `samples` count, and nothing resets it, so every later CPU sample, allocation,
lock and live-object event adds that count where it means one event (`pprof/parser.go:57,78,84` of the
JFR library at `v0.19.0`).

### Why that is wrong rather than different

An allocation counted 5 times, or a CPU sample weighted 5 periods, is a value nobody sent (**C**). It
meets recordings holding wall-clock and other events together: the library's `wall.jfr` has 195 wall
samples with a count above 1.

### What PulsusDB does

Every event other than a wall-clock sample counts once; a wall-clock sample counts its `samples`
(`docs/api.md` §1.3). Owner decision, 2026-11-18: "Count 1".

### Evidence

Ledger row `ingest-jfr-event-count-not-carried` (the profiles differential's ledger, issue #822).
Pinned by `j6_an_allocation_counts_once_after_a_wall_sample` in
`crates/pulsus-write/src/protocols/profileql_legacy/jfr/mod.rs`.

---

## 49. `label-values` drops the label it is asked for

**The profiles reference · queries · test C**

### What the reference does

`GET /pyroscope/label-values?label=<name>` reads `label`, and for any name but `__name__` sends
`LabelValues` with an empty request (`pkg/querier/http.go:57`): no name, no matchers and no window.
The method refuses an empty name, so the route answers `400` for every label.

### Why that is wrong rather than different

The one input the route takes is dropped before it is used (**C**), so the route answers no label's
values.

### What PulsusDB does

The label's values over the last hour, with no matchers (`docs/api.md` §5).

### Evidence

Ledger row `label-values-passes-the-name` (the profiles differential's ledger, issue #822).
Pinned by case C37 of `crates/pulsus-server/tests/profileql_differential.rs`.

---

## 50. A render timeline from before a tenant's first profile leaves the window's grid

**The profiles reference · queries · test A**

### What the reference does

The time series behind a render timeline is read in steps from the window's start, each point at
the end of its step. When the window starts before the tenant's oldest profile, the read is split
there (`pkg/frontend/readpath/router.go:92-113`): the part from the oldest profile on starts its own
steps at that profile's time, so each point sits at that grid instead of the window's, and a
profile falls one timeline slot earlier than the window's own grid puts it.

### Why that is wrong rather than different

One request answers on two grids (**A**): the same window over the same profiles puts a sample in
one slot while the tenant's data begins inside the window, and in the next slot once older data
exists.

### What PulsusDB does

The series always steps from the window's start, as the timeline's own `durationDelta` says
(`docs/api.md` §5).

### Evidence

Ledger row `render-timeline-keeps-the-window-grid` (the profiles differential's ledger, issue #822).
Pinned by case C38 of `crates/pulsus-server/tests/profileql_differential.rs`. Owner decision,
2026-11-19: "Record the difference".

---

## 51. The pprof export writes a period nobody pushed

**The profiles reference · queries · test C**

### What the reference does

The merged profile's header is given the selected profiles' period and then a guess from the profile
type's name replaces it: 1,000,000,000 for `process_cpu`, 524,288 for `memory`, and 1 for any other type
(`pkg/pprof/pprof.go:1302-1315`). The code's own comment calls it a guess.

### Why that is wrong rather than different

The period written is a value no client sent (**C**). A CPU profile pushed with a period of 10,000,000
nanoseconds is exported stating 1,000,000,000.

### What PulsusDB does

Each sample row stores its profile's pushed period, and the export writes the largest period among the
samples it merges, so the filters that select the samples select the period (`docs/api.md` §5). Owner
decision, 2026-11-19: "Write the pushed period".

### Evidence

Ledger row `pprof-period-is-the-pushed-one` (the profiles differential's ledger, issue #822). Pinned by
`p9_period` in `crates/pulsus-read/src/profiles/pprof.rs` and by LP2c and LP2d in
`crates/pulsus-read/tests/profileql_pprof_live.rs`.

---

## 52. The pprof export's cut keeps a frame below its threshold and drops unsymbolised stacks' addresses

**The profiles reference · queries · tests C, D**

### What the reference does

With a node limit, the reference marks every function node whose total is below the limit's value
(`pkg/phlaredb/symdb/resolver_pprof_tree.go:135-146`) and replaces each stack's marked frames, from the
leaf, with a location named `other`. Its cut walks the stack's locations from the root while the frames
it has not passed number at least the marked ones (`:212-229`), so one marked frame stays below the last
kept one, and a location whose inlined lines are partly marked stays whole. A stack with no function at
all, every location an address with no symbols, counts as wholly cut (`:150-157`, `:185-197`).

### Why that is wrong rather than different

The answer keeps a node the limit cut (**D**): on the fixture of the profiles differential with a limit
of 3, the stack `e d main` is answered as `other d main`, though `d`'s total of 4 is below the limit's
10. And addresses the limit never measured are dropped without a word (**C**): the exploration app sends
a limit of 16,384 with every export, so every stack of an unsymbolised library becomes `other`.

### What PulsusDB does

A stack is cut at its first kept function from the leaf: the locations holding only cut functions go, a
location holding cut and kept lines keeps its kept lines, and a location `other` takes the leaf's place;
a stack with no function is kept as it is (`docs/api.md` §5). Owner decision, 2026-11-19: "Cut exactly".

### Evidence

Ledger row `pprof-cut-keeps-max-nodes-exactly` (the profiles differential's ledger, issue #822). Pinned
by `p2_cut_three`, `p3_cut_16384` and `p11_inlined_lines_count_as_frames` in
`crates/pulsus-read/src/profiles/pprof.rs`, and in the DOT format by case C52 of
`crates/pulsus-server/tests/profileql_differential.rs`.

---

## 53. `SelectMergeStacktraces` answers a DOT request with a flame graph

**The profiles reference · queries · tests B, C**

### What the reference does

The query frontend has its own handler for `PROFILE_FORMAT_DOT`: it reads the merged profile and
answers its DOT text in `dot` (`pkg/frontend/readpath/queryfrontend/query_select_merge_stacktraces.go:26-28`,
`:57-98`). The served read path never reaches it. Its router sets every `SelectMergeStacktraces`
request's format to `PROFILE_FORMAT_TREE` before the query, and, the format having changed, answers
the flame graph built from the tree, with the tree beside it
(`pkg/frontend/readpath/query_service_handler.go:93-116`). A DOT request is answered byte for byte as a
request with no format.

### Why that is wrong rather than different

The one input that names the answer is dropped without a word (**C**): a client asking for a DOT graph
gets a flame graph it did not ask for. And the router's own comment says the opposite of what it does
(**B**): "We always query data in the tree format and return it in the format requested by the client"
(`pkg/frontend/readpath/query_service_handler.go:93-94`).

### What PulsusDB does

`PROFILE_FORMAT_DOT` answers `dot` alone, the text `render?format=dot` writes for the same selection
(`docs/api.md` §5).

### Evidence

Ledger row `dot-format-answers-dot` (the profiles differential's ledger, issue #822). Pinned by case
C53 of `crates/pulsus-server/tests/profileql_differential.rs`.

---

## 54. An uploaded pprof's frames are looked up by position, not by id

**The profiles reference · queries · test C**

### What the reference does

An ad hoc upload's pprof is converted by `PprofToProfile`, which reads location `id` at index
`id − 1` of the location table and function `id` at index `id − 1` of the function table
(`pkg/og/structs/flamebearer/convert/convert.go:255-263`).

### Why that is wrong rather than different

The pprof format makes ids identifiers, not positions (`profile.proto`): a profile whose tables are
listed in another order is a valid profile. The reference draws it with other frames than it holds
(**C**): an upload of the stacks `main → a` and `main → b`, its locations listed id 2, 1, 3, is drawn
as `a → main` and `a → b`. A location id past the table's end is refused, and a function id past it
stops the request.

### What PulsusDB does

Each location and function is found by its id; an id no entry has is refused,
`invalid location ID <id> in sample <i>` or `invalid function ID <id>` (`docs/api.md` §5).

### Evidence

Ledger row `adhoc-pprof-ids-by-id` (the profiles differential's ledger, issue #831). Pinned by case
C77 of `crates/pulsus-server/tests/profileql_differential.rs`.

---

## 55. A perf script's last event is dropped when the file does not end in a blank line

**The profiles reference · queries · test C**

### What the reference does

An ad hoc upload's perf script is read by `ScriptParser.ParseEvents`. `ParseEvent` reads an event's
frames until an empty line; when the text ends first, it returns end of input from inside the
event, and `ParseEvents` stops on end of input without keeping that event
(`pkg/og/convert/perf/script.go:37-85`).

### Why that is wrong rather than different

Input is dropped without a word (**C**): a script whose last event is not followed by a blank line,
which is how a file cut by hand or by a tool usually ends, loses that event's sample.

### What PulsusDB does

An event ends at the end of the text, and is kept (`docs/api.md` §5).

### Evidence

Ledger row `adhoc-perf-last-event-kept` (the profiles differential's ledger, issue #831). Pinned by
case C78 of `crates/pulsus-server/tests/profileql_differential.rs`.

---

## Two mechanisms that produce several of these

Worth stating because a reader meeting one entry will meet the others.

**Printing a parsed query and reading it back.** Loki's query frontend
turns the parsed query back into text and passes that text onward
(`pkg/querier/queryrange/shard_resolver.go:268`, `:275`). Two entries are
that round trip failing to round-trip: entry 9, where the printed form of
a label name is text the same grammar refuses; and entry 5, where the
printed form of a byte threshold is a different number from the one that
was parsed. Anything whose printed form is not a faithful, re-readable
form of itself is a candidate for the same failure.

**Re-parsing a label set that has already been rendered.** Loki has
several places that take a rendered label string and hand it back to a
parser: the response encoder (entry 10), the tail frame encoder (entry
10), and the categorize-labels read path (entry 10's third site). Each is
a chance for the writer and the reader to disagree about what is a legal
label, and they do.

## What is deliberately not in this list

These are differences from the reference that are **not** defects, and
they are named so nobody adds them later.

- **Unspecified order.** Go leaves map iteration order unspecified and
  randomises it, so several reference answers have no reproducible order:
  the `fields` array of `/detected_fields`, tag and scope lists on
  Tempo's discovery routes, the members of an equal-value run in a
  `sort`, `compare()`'s top-N survivors at a tie, the projected
  attributes of a matched span, and the echoed `encodingFlags` array.
  PulsusDB pins a deterministic order in every one of those, which is a
  refinement, not a correction — there is nothing to match. Entry 13 is
  the exception, and it is here because the map walk changes **which
  label holds a value**, not the order of a list.
- **Estimates and coarser answers.** Loki reports `/detected_fields` and
  `/detected_labels` cardinality from a HyperLogLog sketch where we count
  exactly; Tempo computes `quantile_over_time` from a log2 histogram, so
  its answer is one of about 64 values. Both are less exact than ours.
  Neither is wrong: they are consistent with their own model, and the
  traces ledger says so explicitly.
- **Missing limits.** The reference has no bound on template output, on
  JSON key expansion, on `label_replace` amplification, or on regular
  expression compilation cost, and can be made to exhaust memory. Adding
  a bound where there is none is our choice, not their error.
- **Status codes we prefer.** We answer `400` where Loki answers `500`
  for a query-time vector-matching failure, and `429` where Tempo answers
  `500` for backpressure; the result-size cap answers `400` as the reference
  does since issue #605. These are judgements about which code describes the
  condition better. They are recorded in the ledgers and are not defects
  on the reference's part. Entries 11 and 22 are different: each has a
  self-contradiction or a violated stated intent behind it, not just a
  code we would have chosen differently.
- **Three heatmap choices (issue #825; the first two the owner's
  decision of 2026-11-17).** The reference answers a `SelectHeatmap`
  without a query type with `500` `valid heatmap query type must be
  specified` when the window holds data, and with an empty answer when it
  holds none (`pkg/querybackend/query_heatmap.go:170-181`); PulsusDB
  answers `400` with that text on every window. Below the limit, the
  reference orders the heatmap's series by the text of internal reference
  numbers written in hex (`pkg/model/heatmap/merger.go:88-106`,
  `:122-131`), which follows no label or value order; PulsusDB orders
  them by their labels. With `HEATMAP_QUERY_TYPE_SPAN`, the reference
  adds a span's samples without their profile
  (`pkg/querybackend/query_heatmap.go:121-128`) and merges equal
  millisecond, span and trace keys within a series group
  (`pkg/model/heatmap/points_builder.go:39-86`), so two profiles carrying
  one span count as one value when they share a millisecond and as two
  when they are a millisecond apart. PulsusDB counts one value per profile
  and span either way, so the count does not depend on whether two
  timestamps coincide (`docs/api.md` §5).
- **Exemplar choices (issue #826).** The reference answers a
  `SelectHeatmap` whose exemplar type does not match its query type with
  `500` when the window holds data, and with an empty answer when it holds
  none (`pkg/querybackend/query_heatmap.go:143-159`); PulsusDB answers
  `400` with the same texts on every window, as for an absent query type
  above. The reference sums the parts of a profile whose samples carry
  differing labels into one exemplar with the labels the parts share
  (`pkg/model/timeseries/exemplar_builder.go:80-113`); PulsusDB keeps one
  candidate per series, each with its own total and labels, as it counts
  the heatmap's values (`docs/api.md` §5).
- **Everything that follows from our architecture.** Storing spans and
  log lines as ClickHouse rows rather than in the reference's own file
  formats decides a great deal — which parameters are meaningful, what
  can be pushed into the scan, what a window prunes. None of it is the
  reference behaving incorrectly.
- **Our own gaps and our own bugs.** The ledgers record several places
  where the reference is right and we are not yet, or where we refuse
  something it serves. Those belong there and not here.
- **`otlp-target-info-span-accepted-points-only`, examined and rejected.**
  The metrics ledger row used to read as a Prometheus defect: it computes
  the `target_info` emission span before validation, so a point it later
  rejects still stretches the span. The first half is true
  (`metrics_to_prw.go:217` runs ahead of the checks at `:218-233` and
  `:235-239`), but on any rejection the deferred block at
  `write_otlp_handler.go:132-138` rolls the appender back and stores
  nothing at all — so the widened span has no consumer and there is no
  defect to decline. The row was corrected on 2026-09-02 and keeps the
  superseded sentence beside the correction.
- **`Diff` answering every side failure as `invalid_argument`, examined
  and rejected.** The function that does so
  (`pkg/frontend/readpath/queryfrontend/query_diff.go:65-67`) is not the
  mounted handler; the read-path router's `Diff`
  (`pkg/frontend/readpath/query_service_handler.go:212-251`) returns a
  side's error as it is.

## A claim recorded elsewhere that this file deliberately does not make

It is a real measurement and it is in the traces ledger. It is not here,
because the reference's behaviour was observed but its mechanism was never
located in the reference's source, and this file only lists defects that
were confirmed against the source. (A grouped `avg_over_time` answering
differently from an ungrouped one used to be listed here for the same
reason; issue #507 located its mechanism in the query planner, and it is
entry 32.)

- **Tempo under-reports a narrowed tag-value list.** Measured on the
  captured corpus, the reference's own three answers contradict each
  other: a value present on a matching span was absent from the narrowed
  list. Reproduced on two independent container runs. The ledger states
  that the mechanism was not established. Row:
  `traceql-tag-values-narrowed-set-complete-here` in the traces ledger.
- **The reference answers `{ -1 < nestedSetParent }` with no span.** Measured once, on the matched-span projection
  corpus, where the same instance answered `{ -1 = nestedSetParent }` with the root; the comparison was not
  located in the reference's source. Row: `traceql-literal-first-parent-comparison-answers-nothing-there` in the
  traces ledger.

# PulsusDB API Reference

PulsusDB exposes two API surfaces:

1. **The PulsusDB API** — the primary, always-on surface. Product-neutral paths under `/api/{logs,traces,profiles,rules}/v1/...`, the standard Prometheus HTTP API for metrics, and standard OTLP paths for ingestion. This is the API PulsusDB documents, versions, and guarantees.
2. **Compatibility endpoints** — optional aliases and foreign-protocol receivers matching third-party API surfaces (log/trace/profile datasources, legacy push protocols). Disabled by default; enabled with `PULSUS_COMPAT_ENDPOINTS=true`. They map onto the same handlers and add no new semantics.

**Ingestion model:** the OpenTelemetry Collector is the expected shipper for all signals — logs, metrics, traces, and profiles arrive via OTLP (metrics alternatively via the collector's Prometheus remote-write exporter). Foreign push protocols exist only behind the compatibility flag.

Conventions:

- Default listener: `0.0.0.0:3100`. All endpoints relative to that root.
- Timestamps: the log APIs read an integer `start`/`end`/`time` as unix **seconds** when the value is **ten characters or fewer** and as unix **nanoseconds** otherwise — the test is the length of the string, not the magnitude of the number, so `1786342706` is 2026 and `01786342706` is 1970 (§2). A value containing `.` is seconds with a fraction, rounded to milliseconds, at any length; anything else is RFC3339. Metrics APIs use RFC3339 or unix seconds; trace APIs read them by the same rule as the log APIs — ten characters or fewer is seconds, longer is nanoseconds, a value containing `.` is seconds with a fraction rounded to milliseconds, anything else RFC3339 — which is the trace reference's own rule. The profiles query API (§5) reads `start` and `end` as unix milliseconds on its Connect paths, and `from` and `until` on its `GET` routes by the rule §5 states.
- Errors: the log query API (§2) and the trace query API (§4) return a bare `text/plain` body carrying the message and nothing else — but not the same container: §2 also sets `X-Content-Type-Options: nosniff` and §4 does not, because their references differ (see §2.3 and §4). The metrics API (§3) returns a `{"status":"error","errorType":...,"error":...}` JSON envelope, because upstream Prometheus does. The profiles query API (§5) returns its errors as `application/json` `{"code":"<code>","message":"<text>"}`, with three exceptions: a request `Content-Type` a Connect path does not read is `415` with an empty body; with `PULSUS_AUTH_USER` and `PULSUS_AUTH_PASSWORD` set, a request without that pair is `401` with `WWW-Authenticate: Basic` and the plain-text body `unauthorized`; and a method a path does not serve is `405` with an empty body. `429` on ingest backpressure; `400` for malformed queries.
- Compression: requests may be `gzip`, `snappy`, or `zstd` (`Content-Encoding`); responses gzip when accepted, at compression level 7 of 9, except the admin UI's pages and its `/admin/api/v1/*` routes, which are never compressed.
- Regular expressions: RE2 in every query language — §9 documents the dialect and the measured differences from Loki/Prometheus/Tempo.
- Parity: PulsusDB answers as Loki, Prometheus and Tempo answer, **except where they are wrong**. The places where that exception applies — and why each one is a defect rather than a different choice — are listed in docs/reference-defects-we-do-not-copy.md; the full divergence record, defects and non-defects alike, is in the four ledgers under docs/benchmarks/.

## Request headers (all optional)

| Header | Applies to | Effect |
|--------|-----------|--------|
| `X-Pulsus-Database` | ingest + query | route to an alternate ClickHouse database (retention is per-database configuration; there is no per-write TTL override in v1) |
| `X-Pulsus-Async` | ingest | `1` = give the **asynchronous answer** once admitted: `202`, but `200` on the push route of §8.2's profile receiver and `OK` over gRPC. It means accepted, not stored — except a log push some of whose streams fail their label checks, which is answered `400` (§1.0). A log, trace or profiles push is then held in memory until its batch's insert settles — its wait in the queue, up to `PULSUS_LANDING_BATCH_MS` while its batch forms, then the insert and its resends, within 120 s of the admission of its batch's oldest push — and a process that ends without its drain loses it until that insert's first attempt is sent; a failure is reported to nobody. `0` = answer once the insert that answers the push has settled (§1.0) (default from config) |
| `X-Scope-OrgID` | log, metric, trace and profile ingest, and query | the tenant (issues #635, #653, #738). No header is the empty tenant, the single-tenant deployment; 1 to 150 bytes of `[A-Za-z0-9_.-]` is that tenant; an empty value, a longer one, any other byte, or the header given twice is `400` (`invalid X-Scope-OrgID`), read before any other parameter, and nothing is stored or read. Every write stores the tenant and every read answers that tenant's rows alone; a trace id stored only under another tenant is absent to this one |
| `X-Pulsus-Explain` | query | `1` = include generated SQL, plan, and `exactness` in the response envelope. `exactness` is `"raw-exact"`, or `"rollup"` when a rollup level served part of a selector (§3.6). `only` = list the statements the request would send and send none (§3.7); accepted on the routes §3.7 lists, `400` on every other route. |
| `X-Loki-Response-Encoding-Flags` | log query (`query`, `query_range`, `tail`) | comma-separated encoding flags. `categorize-labels` switches the `streams` result to the three-element `values` shape — see §2.1. Unknown flags are echoed back and change nothing. Absent, the response is exactly what it was before the header existed |
| `Idempotency-Key` | log, metric, trace and profile ingest | issue #494, extended to the trace push by issue #586. Namespaces a push's identity in the writer process's suppression index (§1.0), while that index is on and still holds the key — until `PULSUS_INGEST_DEDUP_WINDOW` has passed: two requests with **different** keys are then two pushes whatever they carry, and the same key with the same content is one push. The same key carrying **different** content is then a client error — `400`, and nothing is stored. At another writer process, after the window, or with `PULSUS_INGEST_DEDUP=false`, the key decides nothing. Absent, a push is identified by its own content. Two tenants' identical log, metric, trace or profiles pushes, with or without one key, are two pushes. A metrics push's deduplication token in ClickHouse never reads the key, so when a metrics push and an earlier one of the same parsed content each had their samples insert travel alone in its batch, its samples, series and exemplars are stored once whatever its key, while ClickHouse still remembers the token (§1.0). Read on every ingest route, `/v1/traces` and the Zipkin receiver included |
| `Retry-Attempt` | log, metric, trace and profile ingest | issue #494, extended to the trace push by issue #586. The attempt number, `1` upward. **Never a suppression key** — there is nothing stored to match a bare marker against, and suppressing on one would drop a push with no record of having accepted it. It sets the `declared` label on `pulsus_ingest_duplicate_pushes_total` and nothing else |
| `Authorization` | all | Basic auth. On `/admin/…`, the `PULSUS_ADMIN_USER` pair (`admin` / `admin` unless set). Elsewhere, when `PULSUS_AUTH_USER` is set, its pair on every request but two kinds: a request to `/ready` or `/metrics` by any method but `OPTIONS` (one other than `GET` or `HEAD` answers `405`), and any `OPTIONS` request to a path that is not an admin route, which the CORS layer answers before routing |

## Response headers

| Header | Sent by | Meaning |
|--------|---------|---------|
| `X-Pulsus-Query-Id` | every route but `/ready` and `/metrics`, and not on a CORS preflight (`OPTIONS`), which the CORS layer answers before any route runs; none of the three runs a statement (issues #587, #614) | 32 lowercase hex characters, one per request, on every response, errors included — the authentication layer's `401` and the request deadline's `503` or `408` as well. Every statement a PromQL (§3), LogQL (§2, the tail included), TraceQL (§4) or profiles query API (§5) read issues carries it as `log_comment`, so `system.query_log` filtered on it returns that request's statements and no other's; TraceQL statements are also numbered `<id>-1`, `<id>-2`, … as their `query_id`. A route that reads nothing (the `/api/v1/status/*` routes, `/config`, `/buildinfo`, and `/api/v1/query_exemplars` for a `query` with no selector) names an empty set, and so does a write route: its statements carry no request's id |
| `X-Pulsus-Read-Cache` | `/api/v1/query_range` | `hit`: the read cache held points for this query whose kept interval ends no earlier than one `step` before `start`, kept by this process or copied from another member, and the points after them were evaluated (§3.2); `miss`: evaluated in full, and what can no longer change was kept; `bypass`: evaluated in full and nothing kept. Sent on successful responses only; an error response carries neither read-cache header. With the cache off every successful response says `bypass`. Not sent on an explain-only response (§3.7). |
| `X-Pulsus-Read-Cache-Through` | `/api/v1/query_range` | with `hit` or `miss`, the time in milliseconds of the last point the read cache keeps for this query (§3.2) |
| `X-Pulsus-Recent` | `/api/v1/query`, `/api/v1/query_range` | on a server keeping recent samples (§3.1), how this request's memory route ended: `served`, or the reason it went to ClickHouse, one of the `outcome` values of `pulsus_recent_requests_total` (`pulsus_recent_range_requests_total` for a range request) ([architecture.md §8](architecture.md)); absent when the query reads no selector, and on `/api/v1/query_range` when the read cache answered every point and nothing was evaluated. Sent on successful responses only. Not sent on an explain-only response (§3.7). |

## A query stopped because memory is short

When the process is close to its memory limit (`PULSUS_MEMORY_LIMIT_BYTES`, [configuration.md §1](configuration.md)), the read request that holds the most can be ended with an error and the others go on. [architecture.md §5.7](architecture.md) says how it is chosen. Every query, label, tag and catalog route can answer this way:

| API | Status | Body |
|---|---|---|
| Metrics (§3) | `422` | `{"status":"error","errorType":"execution","error":"<message>"}` |
| Logs (§2, §8.1) | `422` | the message as `text/plain`, with `X-Content-Type-Options: nosniff` |
| Traces (§4, §8.1) | `422` | the message as `text/plain` |
| Profiles (§5) | `429` | `{"code":"resource_exhausted","message":"<message>"}` |

The message is `query stopped: the server is short of memory (limit 2415919104 bytes, PULSUS_MEMORY_LIMIT_BYTES) and this query held the most; select fewer series or a shorter range`. A query that is stopped because what it needs next does not fit says `needs more than is left` in place of `held the most`. The same query can be answered at a quieter moment.

An answer that is complete is sent, and one being sent is not cut off. A live tail can be refused before its `101`, and not after it. Pushes, the profile routes that store something and requests with `X-Pulsus-Explain: only` are never stopped.

---

## 1. Ingestion

A push that passes the request deadline, `PULSUS_QUERY_TIMEOUT`, is answered an empty `503`, whatever error body its route's section states; over gRPC it is `DEADLINE_EXCEEDED` (§1.1).

### 1.0 A retried push is stored once (issue #494)

A client that retries a push after a network timeout used to store its
entries, samples or spans twice. For logs and metrics that doubled
`count_over_time`/`sum_over_time` while `rate` looked right, so two panels
over the same data disagreed and neither reported an error.

**A push a writer has already accepted, and still remembers, is not stored
twice by that writer.** The window is `PULSUS_INGEST_DEDUP_WINDOW` (`5m`);
`PULSUS_INGEST_DEDUP=false` turns this index off, which restores the old behaviour for logs, traces and profiles; a metrics push keeps the guard in ClickHouse described below only when its samples insert and the original's each travel alone in their batch.

| what arrives | what happens |
|---|---|
| a content-identical push, **same writer process**, inside the window | decided by the original push's claim when it arrives — the retry table below |
| the same push after the window has elapsed | stored — it is a new push. A metrics push is not stored again only when its samples insert and the original's each travelled alone in their batch and ClickHouse still remembers the token (below) |
| the same push at a **different** writer process | stored, except a metrics push whose samples insert and the original's each travelled alone in their batch while ClickHouse still remembers the token (below). The index is per process; this is a declared limit, not an oversight |
| two identical lines inside **one** push | both stored |
| concurrent identical requests at one writer | exactly one is stored |

**The retry table.** A content-identical push that reaches the same writer process inside the window is decided by the original push's claim when it arrives. The claim is **pending** until the original's insert settles. It then becomes **committed** if any of its inserts committed — for logs and profiles, also if an insert's fate is unknown — or **released** if none did; an attempt whose connection was refused sent nothing. For metrics, a failed or uncertain insert of the one insert that answers the push (§1.0, how a metrics push is written) releases it; the push's other insert carries no claim. For traces, any failed insert releases it, and a trace push with no rows is released at once. A claim still pending at its deadline, two minutes after `PULSUS_BATCH_MS`, becomes **expired**; a claim the window has passed is **absent**. A settled claim carries the answer the original's sync caller got: **success** or **failure** (a push with no rows: success). An admitted repeat is handled and answered as a new push.

| # | the claim is | its answer | the repeat | admitted | response |
|---|---|---|---|---|---|
| 1 | absent | — | sync | yes | its own outcome |
| 2 | absent | — | async | yes | the asynchronous answer |
| 3 | absent, and the index is full of claims it may not evict | — | either | no | `429`; a retry is answered normally once it drains |
| 4 | pending | settles to success | sync | no | success, once it settles |
| 5 | pending | settles to failure, or expires | sync | no | `500` (`503` on §1.1's routes), once it does |
| 6 | pending | leaves the index first: the original was refused, or the window passed | sync | no | `500` (`503` on §1.1's routes) |
| 7 | pending, and the waiters' budget is full | any | sync | no | `429` |
| 8 | pending | any | async | no | the asynchronous answer, at once |
| 9 | committed | success | sync | no | success |
| 10 | committed | failure | sync | no | `500` (`503` on §1.1's routes) |
| 11 | committed | either | async | no | the asynchronous answer |
| 12 | released | either | sync | yes | its own outcome |
| 13 | released | either | async | yes | the asynchronous answer |
| 14 | expired | failure | sync | no | `500` (`503` on §1.1's routes) |
| 15 | expired | failure | async | no | the asynchronous answer |
| 16 | pending, committed, released or expired, under the same `Idempotency-Key` with different content (an absent key is rows 1-3) | — | either | no | `400` |

**How trace reads see a span stored more than once.** A span stored more than once under one `(trace id, start time, span id, kind)` — a retry after the window, a push to another writer, or a later export of the same span — is held as one row per copy until the store merges them, and the merge keeps the copy stored last. Copies with identical contents are read once by every search, metrics and fetch request. Copies whose contents differ are read as this table states; before the merge, a request whose answer depends on which copy it reads can answer differently each time it is sent.

| read | before the merge | after the merge |
|---|---|---|
| a search filter, on either side of a structural operator too | the span matches when any of its copies matches, and is returned once, carrying one of the copies that matched; which one is not defined | the copy stored last |
| a spanset aggregate or `by()` | one copy per span, chosen as above; a trace can be returned with no matched span | the copy stored last |
| `count_over_time()`, `rate()` | the span counts once when any copy matches; grouped, once in each series a matching copy falls in | the copy stored last |
| every other metrics function, and `compare()` | one copy per span, chosen as above | the copy stored last |
| a query reading `nestedSetLeft`, `nestedSetRight` or `nestedSetParent`, in a condition, `select()` or `by()`, other than the next row's | the copy stored last | the copy stored last |
| a `nestedSetParent` condition only a root satisfies, such as `nestedSetParent < 0` or `nestedSetParent = -1`, in a query reading no other nested-set field | as a search filter: the span matches when any copy has no parent | the copy stored last |
| trace by id (§4.1) | one span per span id and kind, carrying one of its copies; which one is not defined | the copy stored last |
| a query answered from the error-span table (§4.2) | as a search filter, over the copies that are errors | the last copy that was an error, so a span stored again without an error is still found, carrying that copy |
| a trace's duration, root name and root service | combine every copy: the trace ends at the latest end any copy reported | the same |
| tag names in an attribute scope, or with no scope (§4.3) | every copy's | every copy's |
| tag names in the `intrinsic` and `trace` scopes, and the values of an intrinsic other than `name` | a fixed answer that reads no stored span, so copies do not change it | the same |
| attribute values with no narrowing `q`, unscoped or in any scope | every copy's | every copy's |
| `span.<key>`, or `resource.<key>` other than `resource.service.name`, whose `q` is exactly one `resource.service.name` condition: the window's whole 5-minute buckets, unless a whole bucket of the `span.` key has overflowed | every copy's | every copy's |
| `name` values, with or without `q`; every other narrowed attribute lookup — unscoped, `event.`, `link.`, `instrumentation.`, `resource.service.name`, or a `q` other than the row above's; the partial first and last buckets of the row above; and the whole window of a `span.` key a bucket of which has overflowed | the values of every copy that matches `q` | the copy stored last |
| the service graph (§4.5) | as §4.5 states | as §4.5 states |
| the error origins (§4.6) | the span counts once, as the last copy that was an error; every parent that one of its error copies names is passed on | the last copy that was an error, and the parent it names |

**What it costs.** `PULSUS_INGEST_DEDUP_MAX_BYTES` (`16MiB` per signal)
bounds the whole index. It is a hard bound rather than a target: the index
reserves its collections once at construction and never grows them.

**What an error answer to a push means.** When a push is answered as failed because its insert failed, or at the request deadline, all, some or none of its rows may be stored, and some may still come. Only rows that are missing in the end are lost; a sender that gives up removes nothing.

- At the request deadline (an empty `503`; `DEADLINE_EXCEEDED` over gRPC), a push the writer had already taken in can still be stored. One it had not taken in is not.
- When it is unknown whether the insert of a log or profiles push was made, a writer that remembers the push stores nothing from a resend and answers a synchronous one as failed, also once ClickHouse is back. It forgets the push after `PULSUS_INGEST_DEDUP_WINDOW`, at a restart, or sooner if its index needs the room. From then on, and at any other writer, a resend is a new push and can store rows a second time.
- An asynchronous push is answered before it is stored, so its answer says nothing about its insert.
- A sender resends only for so long and holds only so much: by default the collector gives up on a batch after 5 minutes and queues 1,000.

**A synchronous log push can be answered `500`, or `503` on §1.1's routes, after part of it is stored.** On `POST /v1/logs` and the log push of §8.2, a failure inside ClickHouse after the push's landing rows are written can leave some of its entries, and some of what is derived from them, stored while the push is answered as failed. A resend the client makes that is stored as a new push (see the tables above) carries a new token and can store that part again.

**How a log, trace, profiles or metrics push is written.** A log, trace or profiles push's rows, and a metrics push's samples insert (below), go in one insert into `log_landing`, `trace_landing`, `profile_landing` or `metric_landing`, which it shares with the other pushes of its signal that its writer gathers into the same **batch**; a metrics push's descriptors insert is never shared. A batch takes queued pushes for up to `PULSUS_LANDING_BATCH_MS` after a worker takes its first push, which may itself have waited in the queue, and closes sooner when the next push would bring its rows to `PULSUS_LOG_LANDING_MAX_ROWS`, `PULSUS_TRACE_LANDING_MAX_ROWS`, `PULSUS_PROFILE_LANDING_MAX_ROWS` or `PULSUS_METRICS_LANDING_MAX_ROWS`, its estimate above `PULSUS_BATCH_BYTES` or its inclusive UTC-date span above `100` days, at once when one of its pushes would otherwise reach its 120 s landing budget, and at shutdown ([configuration.md](configuration.md)). A metrics batch holds at most two pushes and closes once it holds two, or at once when its first push has 8,000 rows or more (samples, histogram samples, exemplars and registrations). It waits for a second push only while its writer has not yet seen a gap between two pushes, or while pushes have been arriving on average 100 ms or more apart, and then for at most `min(PULSUS_LANDING_BATCH_MS, 300 ms)` after a worker takes its first push; otherwise it takes only pushes already queued. A log, trace or profiles push is first checked: a writer shutting down, or a suppression index or its waiters at their bound, answers `429`; a reused `Idempotency-Key` answers `400`, except for a log push some of whose streams fail their label checks, which the suppression index does not see; a push over its size ceiling, or a log or trace push over `100` UTC dates, answers `413` over HTTP, except that a profiles push over its size ceiling answers `400` on the profile push route and on `/ingest`'s folded, lines, trie and tree forms (§1.3, §8.2); over gRPC either is answered `200` with gRPC status `3` (`INVALID_ARGUMENT`, §1.1); each makes no insert. Otherwise:

| the push | inserts | answered by |
|---|---|---|
| with rows | its batch's one insert | that insert's outcome, shared by every push in the batch: if one push's rows make it fail, every push in the batch fails |
| nothing to insert, and not a recognised repeat | none | success |
| a log push some of whose streams fail their label checks, the rest carrying rows — unchanged by this batching | its batch's one insert, holding the passing streams' rows | synchronous: `400` naming the failed streams once that insert has committed, or the insert's error if it failed; with `X-Pulsus-Async: 1`: `400` naming them at admission, and its passing streams' rows are still stored when the batch commits. The suppression index does not see such a push, so sending it again can store the passing streams' rows again |
| a log push every stream of which fails — unchanged by this batching | none | `400` naming the failed streams |
| a repeat the writer's suppression index recognises (above) | none | the original push's answer, once the original's batch has settled |
| a push whose rows cannot be reserved in the queue | none | `429` |

A synchronous push is answered once its batch's insert has settled, up to one window later than it would be alone; one sent with `X-Pulsus-Async: 1` gets the asynchronous answer once admitted, but for the partly failing log push above. Every row of a batch carries its first push's receive time, so on a cluster a log, trace or profiles batch is one block on one shard, and the writer's resend of it, under the batch's token, reaches the same shard. A batch takes its oldest push's 120 s landing deadline, so a push in a batch can end, sent or not, at an older push's deadline. With `PULSUS_LANDING_BATCH_MS=0` every push is its own batch. A batch holding one metrics samples insert is sent under that insert's own token (below); a larger one under a token minted for it.

**How a metrics push is written.** A metrics push makes zero, one or two inserts into `metric_landing`. Its samples, histogram samples and exemplars, with their series' registrations, are its **samples insert**, which may share its insert with one other push's samples insert (above); descriptors in the request that its writer does not hold as sent in the hour are **due** (a metrics insert of that writer that ends without a commit empties the descriptors and series registrations it holds, and each later insert that commits records the ones it stored), and go in its **descriptors insert**, whether or not the request's points were accepted. A push is first checked against the writer's state and its size: a writer shutting down, or a suppression index or its waiters at their bound, answers `429`; a reused `Idempotency-Key` answers `400`; a push over its size ceiling or over `100` UTC dates answers `413`; each makes no insert. Otherwise:

| the push | inserts | answered by |
|---|---|---|
| samples, nothing due | the samples insert | its outcome |
| samples and due descriptors | both; the descriptors insert after the samples insert | the samples insert's outcome; a failure of the descriptors insert does not fail the push, and the writer sends those descriptors again with its next push that carries them, unless an insert that committed in between recorded them |
| due descriptors only, every point rejected or none sent | the descriptors insert | its outcome |
| nothing to insert | none | success |
| a repeat the writer's suppression index recognises (above), nothing due | none | the original push's answer, once the original has settled |
| a repeat, with due descriptors, and room in the queue for their insert | the descriptors insert, which the answer does not wait for | the original push's answer, once the original has settled |
| a repeat, with due descriptors, and no room for their insert | none | `429` |
| any other push whose inserts cannot be reserved in the queue | none | `429` |

A synchronous push is answered as the last column says. Its writer bounds only the wait for a partner: at most `min(PULSUS_LANDING_BATCH_MS, 300 ms)` from the moment a worker takes its batch's first push, and a descriptors insert taken while a batch waits is sent after that batch. The time a push spends queued before that take, and the inserts themselves, come on top. One sent with `X-Pulsus-Async: 1` gets the asynchronous answer once admitted. On a cluster ClickHouse divides the samples insert into one block per shard its series select, and the descriptors insert is one block on one shard.

**A metrics push has a second guard, in ClickHouse.** Its samples insert's `insert_deduplication_token` is derived from its tenant and the sample, histogram sample and exemplar rows it inserts, every column of them with the receive time set to zero, and never from `Idempotency-Key`. **When the original's and the resend's samples inserts each travel alone in their batch**, the same content sent again, to any writer process, after `PULSUS_INGEST_DEDUP_WINDOW` or with `PULSUS_INGEST_DEDUP=false`, stores no sample, histogram sample, exemplar or series a second time while ClickHouse still remembers the token ([configuration.md](configuration.md), `PULSUS_METRICS_DEDUP_WINDOW`), and two pushes of identical parsed content store their samples, histogram samples, exemplars and series once; their descriptors may be stored twice, and `/api/v1/metadata` shows one. The staging table `metric_landing`, whose rows no query returns (its readers are the first rollup level's build, which removes the copies, and the label cache's registration feed, which keeps one entry per series), may hold a resend received in a later hour a second time until `PULSUS_METRICS_LANDING_RETENTION_HOURS` drops it. If a shard refuses its block of a samples insert, a synchronous push is answered `500`, or `503` on §1.1's routes, and one sent with `X-Pulsus-Async: 1` has already been answered at admission, and either way the other shards may keep theirs; sending the same push again stores the refused part without storing the kept part twice, within the same limit, only when its samples insert and the original's each travelled alone in their batch. The descriptors insert carries a token minted for it. The writer sends a descriptor about once an hour and after it restarts; a metrics insert of that writer that ends without a commit empties the descriptors it holds, so a later push carrying one sends it again unless an insert that committed in between recorded it; so the stored table may hold a descriptor more than once until ClickHouse merges the copies; `/api/v1/metadata` reports each descriptor once, and a descriptor a client keeps sending never expires. Otherwise a resend the suppression index above does not answer is stored a second time. This includes a push whose samples shared a batch that one shard stored and another refused: sent again to the same writer, it is stored again on the shard that kept it. A second copy changes no query answer, since a read drops equal (timestamp, value) pairs; it does count toward `PULSUS_PROMQL_MAX_SAMPLES`, which a read charges before it drops them.

### 1.1 OTLP (primary)

Standard OTLP/HTTP paths, always enabled:

```
POST /v1/logs                    ExportLogsServiceRequest
POST /v1/metrics                 ExportMetricsServiceRequest
POST /v1/traces                  ExportTraceServiceRequest
POST /v1development/profiles     ExportProfilesServiceRequest (OTLP profiles, experimental signal)
Content-Type: application/x-protobuf   (default; OTLP/JSON via application/json since M6)
```

**OTLP over gRPC.** The same four exports are served as OTLP/gRPC unary calls, on the same port:

```
POST /opentelemetry.proto.collector.logs.v1.LogsService/Export
POST /opentelemetry.proto.collector.metrics.v1.MetricsService/Export
POST /opentelemetry.proto.collector.trace.v1.TraceService/Export
POST /opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export
Content-Type: application/grpc
```

- The listener speaks HTTP/1.1 and HTTP/2. Without TLS a gRPC client connects with HTTP/2 directly (h2c, the exporter's `tls: { insecure: true }`); with `PULSUS_TLS_CERT` set it negotiates `h2` over TLS ([configuration.md](configuration.md)). A client that offers both `http/1.1` and `h2` gets `http/1.1`.
- Each call is answered by the matching `/v1/*` route above, with the message bytes as sent: the same checks, the same rows, the same answers. gRPC metadata are read as the HTTP headers of the same name: `X-Scope-OrgID`, `Idempotency-Key`, `Retry-Attempt`, `X-Pulsus-Async`, `OTLP-Profiles-Development-Version` and `Authorization`.
- `grpc-encoding: gzip` and `identity` are accepted; another encoding is `UNIMPLEMENTED`. One message per call; a cut-off message or a second one is `INTERNAL`.
- The route's HTTP status becomes the gRPC status, with the route's error message as `grpc-message`:

  | route answer | gRPC status | retried by the collector's exporter |
  |---|---|---|
  | `200`, `202` | `OK` | — |
  | `400`, `413` | `INVALID_ARGUMENT` | no |
  | `429` | `RESOURCE_EXHAUSTED`, with a `google.rpc.RetryInfo` detail | yes |
  | `503` | `UNAVAILABLE` | yes |
  | any other | `INTERNAL` | no |
  | missing or wrong credentials (`PULSUS_AUTH_USER`, `PULSUS_AUTH_PASSWORD`) | `UNAUTHENTICATED`, answered on these paths instead of the `401` every other path gets | no |
  | the request deadline, `PULSUS_QUERY_TIMEOUT` | `DEADLINE_EXCEEDED` | yes |

  The exporter retries `RESOURCE_EXHAUSTED` only when it carries a `RetryInfo`, so every `RESOURCE_EXHAUSTED` carries one, with no delay; the exporter backs off as it does after an HTTP `429`. `grpc-timeout` is not read.
- Limits are the HTTP route's: 64 MiB as sent and once decompressed for logs, metrics and traces, `PULSUS_PROFILE_MAX_BODY_BYTES` for profiles (the 5-byte gRPC prefix is not counted), and the push ceilings below. HTTP/2 allows 200 concurrent calls per connection and 16 KiB of headers.
- The paths are mounted in `writer` and `all` modes, as the HTTP ingest routes are; in `reader` mode a call is `UNIMPLEMENTED`.

- Content negotiation: the body encoding is selected by `Content-Type` — `application/json` decodes the body as OTLP/JSON (proto3-JSON: hex `trace_id`/`span_id`, camelCase fields, u64 timestamps as strings, non-finite doubles as `"NaN"`/`"Infinity"`/`"-Infinity"`); anything else (including absent, or `application/x-protobuf`) decodes as protobuf. Both encodings feed the identical parse/row path, so they are byte-identical downstream. A field at its proto3 default may be omitted, as proto3-JSON writes it — an empty `arrayValue` or `kvlistValue` (`{}`), an `AnyValue` with no value (`{}`), a `KeyValue` with no `key`, an `EntityRef` with no `schemaUrl` or `type` — and decodes to that default, as the protobuf encoding does. A `values`, `key` or `value` given twice in one object is still `400`; an `AnyValue` naming two value arms keeps the last, as it did before. Enum fields are accepted as either the integer form (the form real OTLP/JSON emitters send) or the proto3-JSON string name (e.g. `"kind": "SPAN_KIND_SERVER"`); an unknown enum name is rejected `400`. `Content-Encoding` (gzip/zstd/snappy) applies to a JSON body unchanged.

- **Logs, traces.** A log's resource attributes become its stream labels under the canonical label model ([architecture.md §2.3](architecture.md)), their keys renamed at ingest by the log rule of architecture.md §2.3 (`service.name` → `service_name`, `a..b` → `a_b`, `9zone` → `key_9zone`); its scope's name, version and attributes become the line's structured metadata, and its record attributes are not stored. Trace resource, scope and span attributes keep their OTel names verbatim and are queried as such in TraceQL. Log body → line; each span → a row of the trace tables, its fields in their own columns; the protobuf is not kept.
- **Metrics follow Prometheus v3.13.0's OTLP receiver, not the log convention** (issue #461). `POST /v1/metrics` rewrites what it stores, and the rewrite is the reference's, value for value:
  - the **metric name** is escaped to `[a-zA-Z0-9:_]` and gains its unit and type suffixes — `app.checkout.request.count` (unit `1`, monotonic Sum) is stored as `app_checkout_request_count_total`, `http.server.duration` (unit `s`) as `http_server_duration_seconds`, `cpu.utilization` (unit `1`, Gauge) as `cpu_utilization_ratio`;
  - **attribute keys** are escaped to `[a-zA-Z0-9_]`, with the reference's `key`/`key_` prefix where the result would start with `_` or a digit (`9lives` → `key_9lives`, `_priv` → `key_priv`), and two keys that escape alike merge into one label whose values are joined with `;` in raw-key byte order;
  - an attribute with an **empty value** stores nothing;
  - **resource attributes are not promoted onto the metric series.** `service.namespace`/`service.name` become `job`, `service.instance.id` becomes `instance`, and everything else becomes a `target_info` series carrying those same identifiers — so `service.name` does **not** appear as a `service_name` label here, which is the one place the metrics path departs from the log convention. The override is **conditional**, and the condition is on the composite: `job` is `<service.namespace>/<service.name>` whenever the **namespace key is present**, whatever either value holds, and the label is set only when that composite is non-empty. So `{name: "", namespace: "ns"}` stores `job="ns/"`, `{name: "svc", namespace: ""}` stores `job="/svc"`, and two empty values still store `job="/"` — all three override a caller's own `job`. Only when `service.name` is absent altogether, or present with no namespace key and an empty value, does the derivation yield nothing and a caller's own `job`/`instance` attribute survive intact — and a caller-supplied `job` on the resource is itself enough to make that resource eligible for a `target_info` series;
  - the **instrumentation scope** is promoted to `otel_scope_*` labels only when `PULSUS_OTLP_PROMOTE_SCOPE_METADATA` is on (off by default, as in the reference).

  The naming strategy is `PULSUS_OTLP_TRANSLATION_STRATEGY`, which takes the reference's own four values at the reference's own default ([configuration.md §5](configuration.md)). `job`/`instance` synthesis and `target_info` are **not** gated by it and happen under every value. Every deliberate difference from the reference on this route is recorded in [benchmarks/metrics-differential-ledger.md](benchmarks/metrics-differential-ledger.md).

- **Which faults are whole-request, and which are per-point.** A fault in the request's **shape or naming** is whole-request: `400` with `google.rpc.Status.code = 3`, and nothing from the request is stored. A fault in **one data point's data** is per-point: the rest of the request is handled as if that point were absent, and its success answer carries `partial_success.rejected_data_points` and `error_message` — `200` once the rest is stored or, to an asynchronous push, `202` before it is.

  The two are not the same kind of thing. A naming fault changes **series identity** — there is nothing to partially accept, because the series the request describes is not a series we can name. A bad data point is genuinely per-point: the rest of the request is well-formed and independently valid. Collapsing them into one model would mean either discarding good data because one point was bad, or accepting a request whose series identity is wrong. Prometheus v3.13.0 has one model rather than two — it rolls the whole request back on any error — so both halves are ledgered, as `otlp-request-atomic-faults` and `otlp-delta-partial-success`.
- **`POST /v1/traces` bounds the bytes one request may expand into, at a fixed 256 MiB.** It is not configurable and it is not `PULSUS_INGEST_QUEUE_BYTES`, which is the separate queue bound that still applies after admission. What it counts, and when, is [configuration.md §5](configuration.md): every attribute once where it is stored, and every span with what it copies, each charged before it is built. A breach is the whole-request `400` with `google.rpc.Status.code = 3` described above; the alternate ingest receiver shares the same bound but not the same envelope (§8.2).

  **A second whole-request `400` on this route is the stored JSON path count** (issue #586). A span attribute's value is stored as a `JSON` column, whose binary wire form admits at most `100000` paths in one value — the server's own `format_binary_max_object_size` default, which this build pins. A span whose span attributes, scope attributes, or any event's or link's attributes would carry more than that many stored paths is refused at **decode**, with `google.rpc.Status.code = 3`, naming the count and the limit. It is refused there rather than at admission because the insert would otherwise fail after the block had been sent, leaving the caller an uncertain ending for a push that could never have succeeded. The Zipkin receiver cannot reach it: that receiver refuses above `65536` tags per span and a Zipkin tag's value is a string, so its path count cannot exceed its tag count.
- **`POST /v1/metrics`, `POST /v1/logs` and `POST /v1/traces` refuse a push over its size ceiling, whole (issues #603 and #586).** A log or trace push is stored in one `INSERT` of one block into one table, which may carry other pushes of its signal (§1.0); how a metrics push is written is §1.0's. No push's samples, lines or spans are divided among inserts: two inserts of them could commit a prefix, and a prefix is not all-or-nothing. A push is refused when its landing rows **reach** the signal's row ceiling — `PULSUS_METRICS_LANDING_MAX_ROWS`, `PULSUS_LOG_LANDING_MAX_ROWS` or `PULSUS_TRACE_LANDING_MAX_ROWS`, all `1048576` — or its estimated landing bytes **exceed** `PULSUS_BATCH_BYTES` (`16MiB`), shared by all three signals. Both are counted over every row one push produces: for metrics, one per sample, one per native-histogram sample, one per exemplar per series it is attached to, one per series registration its writer does not hold for that activity bucket, and one per metric descriptor; for logs, one per log line, one per stream its writer does not hold as registered in that month (§2.3), and one per distinct stream, 10s bucket, extracted pattern and level; for traces, one per span, one per distinct resource and UTC day in the push, one per distinct attribute key in any of the five scopes, and one per distinct attribute value ([configuration.md §5](configuration.md) defines the keys). The answer is **`413`** with `google.rpc.Status.code = 8` and the message

  ```
  push does not fit one block: <rows> rows (limit <row limit>), <bytes> estimated bytes (limit <byte limit>)
  ```

  rendered from that push's own four numbers, and nothing from the request is stored. **It is not backpressure**, which is `429`: the same request sent again is refused again, so a client that retries it unchanged never stores it. Send fewer points per request, or raise the limit it crossed.

  **`POST /v1/metrics`, `POST /v1/logs` and `POST /v1/traces` have a third ceiling, and it refuses on the shape of a push's timestamps rather than on its size** (issues #586 and #494). A log line's timestamp, a metric sample's, histogram sample's or exemplar's, and a span's start each feed at least one table partitioned by UTC day, so one view's insert there produces one part per date the push's rows fall on, and the server refuses a block above `100` partitions — its own `max_partitions_per_insert_block` default, which this build pins on every landing insert. A push whose rows fall on more than `100` distinct UTC dates of those timestamps is therefore refused `413` at admission, with `google.rpc.Status.code = 8` and the message

  ```
  push covers too many UTC dates for one block: <dates> dates (limit <limit>)
  ```

  `100` dates is admitted and `101` is refused. The reference accepts a trace push covering any span of dates, so this is a deliberate difference and is recorded in [benchmarks/traces-differential-ledger.md](benchmarks/traces-differential-ledger.md). A sender whose one request carries more than a hundred distinct UTC dates has to split it; nothing splits for it, because a split push is not one block.
- Responses: `200`, or `202` to an asynchronous push, with OTLP partial-success message when applicable; `429` on backpressure; on `/v1/metrics`, `/v1/logs` and `/v1/traces`, `413` for a push over its size ceiling (above), and on all three also for a push covering more than `100` UTC dates. On `/v1/logs` only, a request carrying **no log records at all** is `422` rather than an empty `200` — the log receivers' stream-less-push rule, §8.2 — unless that same body also nests an `AnyValue` past the depth cap, which is charged during decode and answers `400` first (§8.2). A synchronous push whose insert fails after its resends, and any push whose body cannot be read, is `503` with `google.rpc.Status.code = 14` and no `Retry-After`: the exporter sends it again.
- A metric data point whose `time_unix_nano` resolves to a UTC day outside the supported storage time range (before 1970-01-01 or after 2106-02-06) is rejected per-point as OTLP partial success, matching the Zipkin unrepresentable-timestamp precedent (§8.2) — a day past 2106-02-06 would wrap in the 32-bit `DateTime` domain the `metric_samples`/`metric_hist_samples` delete-TTL evaluates in (and a day past 2149-06-06 additionally falls outside the `Date` domain the tables partition on), so such a point cannot be stored safely (docs/schemas.md §2.1, issue #137).
- A metric data point flagged `NoRecordedValue` — what a collector sends when a scraped series disappears — is stored as the stale marker `0x7FF0000000000002` on every sample it produces, whether or not it carries a value, for Gauge, Sum, Histogram, ExponentialHistogram and Summary alike (issue #909). It is read as a remote-write stale marker is (§1.2): an instant selector evaluated at or after the marker no longer returns the series until a newer sample arrives, while a range function such as `count_over_time` still returns a result from the samples before the marker that fall in its window, and skips the marker itself.
- **Exemplars (issue #501).** Every exemplar on a Sum, Gauge, Histogram or ExponentialHistogram data point is written in the push's samples insert (§1.0, how a metrics push is written), and a materialized view copies it into `metric_exemplars`, kept for `PULSUS_RETENTION_DAYS`: its time, value, trace and span id and filtered attributes. As for every metric table, that copy is not a transaction with the others: [ingest-one-source-table.md](ingest-one-source-table.md) §9, D1, says what is left when one view fails. A Histogram exemplar goes to the first `_bucket` series whose `le` its value does not exceed, and never to `_sum` or `_count`, whatever order the exemplars arrive in. Above every bound it goes to `+Inf`; on a Histogram with fewer bucket counts than bounds plus one, to the last stored bucket. An exponential histogram's exemplars go to the native series when it is stored native, to the `_bucket` series by the same rule when it is flattened, and to both under `dual`. Filtered attributes are dropped, and the ids kept, when together they exceed 128 characters, as the reference does. An exemplar with no value, a time of zero or a time outside the supported range is dropped and the data point is still stored. The reference does not keep a Gauge's exemplars; PulsusDB does.
- **`POST /v1development/profiles` reads OTLP profiles development version 1**, as protobuf or OTLP/JSON, at the path the OTLP specification gives the profiles signal while it is in development. The `OTLP-Profiles-Development-Version` header is read after the tenant and before the body:

  | header | answer |
  |---|---|
  | absent | read as version 1, with the checks for a request without it below |
  | `1` | read |
  | sent twice or more | `400`, `OTLP-Profiles-Development-Version must be sent once; it was sent <n> times` |
  | not a positive integer without leading zeros | `400`, `malformed OTLP-Profiles-Development-Version "<v>": a positive integer without leading zeros is required` |
  | another version | `400`, `unsupported OTLP-Profiles-Development-Version <v>: this server reads version 1` |

  - The body may be at most `PULSUS_PROFILE_MAX_BODY_BYTES` (`256MiB`, `0` is no cap) as sent and again once decompressed; a larger one is `413` in plain text ([configuration.md](configuration.md)).
  - Success is `200`, or `202` under `X-Pulsus-Async: 1`, with an empty `ExportProfilesServiceResponse` in protobuf whatever the request's encoding; a request whose profiles hold no samples stores nothing and succeeds.
  - A body that does not decode is `400` in plain text, `Failed to parse protobuf request` or `Failed to parse JSON request`, as the reference answers.
  - A push whose landing rows reach `PULSUS_PROFILE_LANDING_MAX_ROWS`, or whose estimated landing bytes exceed `PULSUS_BATCH_BYTES`, is `413` with `google.rpc.Status.code = 8` and the `push does not fit one block` message above; backpressure is `429`; a reused `Idempotency-Key` is `400` (§1.0).
  - Every other refusal is the whole-request `400` with `google.rpc.Status.code = 3`: a missing dictionary and a profile that does not convert, which the reference answers `500` in plain text, and the checks every profile passes before it is stored (§1.3).
  - A sample index outside its dictionary table refuses the request with or without the header.

  A request's profiles are stored as follows:

  | OTLP | Stored as |
  |---|---|
  | resource attributes, then scope attributes | series labels under their OTel names, unchanged; of two equal keys the first is kept; a value that is not a non-empty string, an integer, or a one-element array of either adds no label |
  | `service.name` | from the sample's attributes, else the resource's, as `service_name`; with neither, `unknown_service`, followed by `:<value>` for each `process.executable.name` on the resource |
  | the sample's other attributes | labels added to its series: a name the resource or scope already gives keeps that value, of two attributes of one name the first is kept, and an empty value adds nothing; samples that add different labels are different series. An attribute named `span_id`, `profile_id` or `trace_id` adds no label: the first `span_id` or `profile_id` of 16 hex digits is the sample's span id, the first `trace_id` of 32 hex digits its trace id, and any other value of the three is dropped |
  | the sample's link | the sample's span id and trace id where its attributes give none, stored with the sample, not as series labels; `spanSelector` and `traceIdSelector` select by them (§5) |
  | sample type `samples` `count` with period type `cpu` `nanoseconds` and a period | series `process_cpu`, sample type `cpu` `nanoseconds`, the sample's value (the `values` row) multiplied by the period, held at `-9223372036854775808` or `9223372036854775807` when the product would pass either |
  | sample type `off_cpu` `nanoseconds` with a period of 0 or no period type | series `off_cpu` |
  | any other sample type | the series named by the period type; a period of 0, or no period type, leaves `__name__` empty, which the checks refuse (§1.3) |
  | `values` | their sum, each addition held at `-9223372036854775808` or `9223372036854775807` when it would pass either; with no `values`, the number of `timestamps_unix_nano`; both present with different lengths is refused, `sample values length mismatch <values> <timestamps>` |
  | `time_unix_nano` 0, `duration_nano` 0 | the receive time; 10 s |
  | `profile_id` | the profile id; all zero is none |
  | — | `__delta__="false"` and `__otel__="true"` on every series |

  **The oldest supported OpenTelemetry Collector is v0.148.0.** Earlier releases put a sample's values, attributes and link under other protobuf field numbers. A request without the header is read as version 1, so it is first checked against the layouts earlier releases send, and refused `400` before anything is stored when a field could only be theirs:

  | Collector release | Header | Protobuf | OTLP/JSON |
  |---|---|---|---|
  | v0.163.0 and later | `1` | read | read |
  | v0.148.0 to v0.162.0 | none | read as version 1, the layout these releases send | read |
  | v0.140.0 to v0.147.0 | none | refused, unless every sample carries timestamps and no values, attributes or link; such a request is encoded as version 1 encodes it, and is stored | read: their JSON names are version 1's; a sample with attributes and timestamps but no values is still refused (below) |
  | before v0.140.0 | none | not supported; refused by the checks below wherever a field differs from version 1 in number or wire type | not supported; refused, because their profiles carry keys version 1 does not define, such as `sample` for `samples` |

  | Check on a request without the header | Message |
  |---|---|
  | a protobuf field version 1 does not define | `OTLP profiles: <message> field <n> is not defined in development version 1.` |
  | a protobuf field sent with another wire type than version 1 sends | `OTLP profiles: <message> field <n> has wire type <w>; development version 1 sends wire type <v>.` |
  | an OTLP/JSON key version 1 does not define, in a profiles message | `OTLP profiles: <message> has no field "<key>" in development version 1.` |
  | a sample with attributes and timestamps but no values | `failed to convert otel profile: a sample with attributes and timestamps but no values is refused without OTLP-Profiles-Development-Version, because earlier versions encode values in that field` |

  On a request without the header, each of these messages, and every `failed to convert otel profile` refusal, ends with `A request without OTLP-Profiles-Development-Version is read as development version 1. Send the header, or use an OpenTelemetry Collector at v0.148.0 or later.`

### 1.2 Prometheus remote write

```
POST /api/v1/write
Content-Type: application/x-protobuf, Content-Encoding: snappy
```

`prompb.WriteRequest`. Supported as a first-class alternative for metrics because the OTel Collector's `prometheusremotewrite` exporter is a common metrics pipeline. `__name__` becomes `metric_name`; remaining labels are fingerprinted (xxhash64, sorted `k\xffv\xff` serialization). Stale markers (NaN `0x7FF0000000000002`) stored verbatim. A sample whose timestamp resolves to a UTC day outside the supported storage time range (before 1970-01-01 or after 2106-02-06, same cutoff and 32-bit-`DateTime` delete-TTL rationale as OTLP metrics above; docs/schemas.md §2.1, issue #137) is dropped and counted in `rejected_total`, not surfaced in the response body; the server's log names it (§1.4). Success: `204`, or `202` to an asynchronous push.

**Measured `Content-Type` difference (issue #385, accepted as-is).** The reference answers **415** `expected application/x-protobuf as the first (media) part, got application/json` when a request's `Content-Type` is not protobuf (measured on `prom/prometheus:v3.13.0`); PulsusDB does not consult `Content-Type` on this endpoint at all and answers **400** once the unconditional snappy decode fails. Prometheus's own sender cannot reach that case — it always sets `Content-Type: application/x-protobuf` (`storage/remote/client.go:274` @ v3.13.0), captured on the wire on every request of a live send run. Other remote-write senders (the OTel Collector's `prometheusremotewrite` exporter, Grafana Alloy, vmagent) were not checked, so this is **not** a claim that no sender emits it.

<!-- copied-rule:rw-backpressure:start -->
Sink backpressure answers **`429`** with a plain-text body. The reference has no
`429` on this endpoint at all — Prometheus's remote-write receiver does not rate-limit,
and every error it writes goes through one `http.Error` call
(`exp/api/remote/remote_api.go:611` @ client_golang/exp `3537b20ac86b`, the module
`prometheus` v3.13.0 pins at `go.mod:67`). A **default-configured** Prometheus sender
treats `429` as non-recoverable and **drops** the batch, where it would retry a `5xx`
indefinitely (`storage/remote/client.go:321-324` @ v3.13.0; `retry_on_http_429` is
absent from `DefaultQueueConfig` and so defaults to false). That data loss is
deliberate and is what backpressure asks for: shedding load is the designed response
to a rate-limit signal, and answering `5xx` instead would tell the sender we are broken
and make it retry into a queue we are already failing to drain. Senders that prefer to
retry set `retry_on_http_429: true`, which flips exactly this branch. `Retry-After` is
never sent, matching the reference, which never sets it either.
<!-- copied-rule:rw-backpressure:end -->

**A push over its size ceiling, or over `100` UTC dates, is `413` here too** (§1.1, the same limits and the same messages), in this endpoint's own container rather than OTLP's: the message and the endpoint's terminating newline as `text/plain; charset=utf-8` with `X-Content-Type-Options: nosniff`, through the one error writer every error on this endpoint goes through. Nothing is stored, and it is permanent rather than transient — a sender that treats it as a rate limit retries a push that can never fit.

**Native histograms (issue #140).** Integer native histograms (`TimeSeries` tag 4, the RW-1.0 `Histogram` message) are decoded and stored to `metric_hist_samples`; the wire form is already the stored integer shape (spans + delta-encoded buckets), copied verbatim, including NHCB (schema −53 + `custom_values`). The per-sample `ResetHint` maps `GAUGE` → `counter_reset_hint = 3` and everything else (UNKNOWN/YES/NO and forward-compatible unknown values) → `0` (Unknown) — YES/NO are deliberately not persisted (per-sample reset hints are unreliable across sender resharding; the read side re-detects counter resets, so only the series-level gauge property is stored). Float-flavor histograms (`count_float`/`zero_count_float`/`*_counts`) are structurally unstorable in the integer-delta columns and are dropped per-point into `rejected_total`, as are histograms whose `timestamp` fails the same storage-time-range gate as samples. A float sample colliding with a native histogram at the same `(series, timestamp)` within one request loses to the histogram (histogram-wins, matching OTLP ingest and the read-side tie-break). **Exemplars (tag 3, issue #501)** are stored as OTLP's are (§1.1): on the series they are sent with, in the same insert, kept for `PULSUS_RETENTION_DAYS`, a series sent with only exemplars registered by them. A label `trace_id` whose value is 32 lowercase hex characters, not all `0`, and a label `span_id` whose value is 16 lowercase hex characters, not all `0`, are stored as the exemplar's ids; any other value stays a label, as sent. An exemplar is dropped, and the request still succeeds, when its labels' names and values come to more than 128 characters (labels with an empty value are dropped first), as the reference does, or when its timestamp is outside the supported storage range (1970-01-01 to 2106-02-06), which is this store's own limit. Every other exemplar is kept, including those the reference refuses against its series' newest exemplar — one with an earlier time (at the reference's default out-of-order window of 0), one at the same time with a lower value, or one at the same time and value whose labels hash lower — so a panel can show a marker the reference would not; an exemplar identical to one already stored is shown once. A series with more than 100,000 exemplars, or an exemplar with more than 256 labels, refuses the request whole, as a series past its label or sample cap does. RW-2.0 remains unsupported.

### 1.3 Profile ingest (native)

```
POST /api/profiles/v1/ingest?name=<app>{tags}&from=<ts>&spyName=<spy>&sampleRate=<hz>&format=<format>
Content-Type: multipart/form-data | binary/octet-stream+trie | binary/octet-stream+tree | any
```

The reference's `/ingest`, also mounted at `/ingest` and `/pyroscope/ingest` (§8.2), in every format. A pprof body, raw or gzipped (found by its magic bytes; `Content-Encoding` is not read), becomes one profile. A folded, lines, trie or tree body becomes one profile, a speedscope file one profile for each profile it holds, and a JFR recording one profile for each kind of sample it holds (below). Each is validated and stored as a push to `POST /push.v1.PusherService/Push` is (§8.2). Each push is one insert into `profile_landing` and no read, a speedscope file or a JFR recording of several profiles included: its profiles are stored together or not at all, except when the insert fails (§1.0).

| Parameter | Absent | Used |
|---|---|---|
| `name` | refused | `<service>{k=v,...}`: the service name is `service_name` unless the set holds one, and each label not starting `__` is a series label (`profile_id` included), with `__session_id__` too on the folded, lines, trie, tree and speedscope paths. On those paths the service's last `.` part is the profile type (below). A bad name is `400` `name: <error>` |
| `from` | now | pprof: the profile's time when its own is in 1970; the other formats: the profile's time. Unix seconds, milliseconds (13 digits), microseconds (16) or nanoseconds (19), `YYYYMMDD`, or `now-1h`-style offsets |
| `until` | now | JFR: the profile's end, so its duration is `until` − `from`; read as `from` is. Not read on the other paths |
| `spyName` | `unknown` | the spy label; on the pprof path `pyspy`, `rbspy` and `scripting` name each function `"<file> <name>"`, and `dotnetspy` repairs .NET function ids |
| `sampleRate` | 100 | not read on the pprof path. Elsewhere, a `process_cpu` or `wall` profile at a rate other than 0 is stored in nanoseconds: each value is multiplied by the period `10^9 / sampleRate`, so 3 samples at 100 store 30,000,000. A value that is not an integer, or is negative, is 100 |
| `format` | — | below |
| `units`, `aggregationType` | — | not read |

| Condition, first match wins | Body | Answer |
|---|---|---|
| `format=trie`, or `Content-Type: binary/octet-stream+trie` | the trie binary: per node a varint name length, the name appended to the key, a varint value and a varint descendant count; a value adds to the stack its key spells, split on `;` | stored |
| `format=tree`, or `Content-Type: binary/octet-stream+tree` | the tree binary: per node, depth first, a varint name length (at most 65,535), the name, a varint self value and a varint child count (at most 16,000); a self value adds to the stack of the names below the root. Two siblings of one name sum | stored |
| `format=lines` | one stack per line, `a;b;c`, each line counted; empty lines are skipped, and a line of 65,536 bytes or more refuses the push | stored |
| `format=jfr` | a JFR recording: the whole body, not gunzipped; or, when `Content-Type` contains `multipart/form-data`, the first `jfr` file part, gunzipped when it starts `1f 8b` (at most 4,194,304 bytes after), with the `labels` file part, gzipped or not, naming each sample's context labels | stored |
| `format=pprof` | the whole body is one pprof profile | stored |
| `format=speedscope` | a speedscope JSON file, evented or sampled profiles (below) | stored |
| `Content-Type` contains `multipart/form-data` | the `profile` file part; `sample_type_config` (type name to `{"display-name": ...}`) names the series; `prev_profile` is refused | stored |
| otherwise, any other `format` value included | folded stacks, `a;b;c <count>` per line: the stack before the last space, the count after it, summed per stack. A line without a space is skipped; a line of any length is read; a trailing `;` adds no frame | stored |

On the pprof path the series name comes from the sample types: `wall`; else the first type whose name, or its display name, contains `cpu` (`process_cpu`), `alloc_` or `inuse_` or is `space` or `objects` (`memory`), `mutex_` (`mutex`), `block_` (`block`) or `goroutines` (`goroutines`); else the last type. The default display names are `samples` to `cpu`, `goroutine` to `goroutines`, `contentions` to `mutex_count` and `delay` to `mutex_duration`; a `sample_type_config` replaces them whole.

On the other paths the type is the service's last `.` part, and the service name is what precedes it: `checkout.alloc_space` is type `alloc_space` of `checkout`, and a name without a `.` is type `cpu`. Any other type is refused.

| Type | Series name | Sample type |
|---|---|---|
| `cpu`, `itimer` | `process_cpu` | `samples` `count` |
| `wall`, `seconds`, `nanoseconds`, `microseconds`, `milliseconds` | `wall` | `samples` `count` |
| `inuse_objects`, `alloc_objects`, `alloc_in_new_tlab_objects`, `alloc_outside_tlab_objects`, `live` | `memory` | the type, `count` |
| `inuse_space`, `alloc_space`, `alloc_in_new_tlab_bytes`, `alloc_outside_tlab_bytes` | `memory` | the type, `bytes` |
| `bytes` | `memory` | `samples` `bytes` |
| `goroutines` | `goroutine` | `goroutines` `count` |
| `mutex_count`, `mutex_duration` | `mutex` | `contentions` `count`, `delay` `nanoseconds` |
| `block_count`, `lock_count`, `block_duration`, `lock_duration` | `block` | `contentions` `count`, `delay` `nanoseconds` |
| `exceptions` | `exceptions` | `samples` `count` |

At a `sampleRate` other than 0, a `process_cpu` profile's sample type is `cpu` `nanoseconds` and a `wall` profile's `wall` `nanoseconds`, with the period type `cpu` `nanoseconds`. The series is labelled `service_name` with the service name, or, when `name` holds a `service_name`, `app_name` unless it holds that too.

A speedscope file's profiles of one name, type, unit and start are merged. A file of more than one profile after the merge names each `<service>.<unit>`, so the unit is its type, and every profile carries its name, when it has one, as `profile_name`. At the default `sampleRate` each unit takes its own rate: `nanoseconds` 10^9, `microseconds` 10^8, `milliseconds` 10^5, `seconds` 100, `none` 10^4, `bytes` 0. Each weight and each time between events is multiplied by 100 (by 1 for `nanoseconds` and `bytes`) before it is truncated to an integer.

A JFR recording's events become these profiles, each one series per sample type, named by its own type rather than by `name`'s last `.` part. The recording's last `event` setting is the `jfr_event` label.

| Event | Taken when | Series name | Sample types | Period type | Each event adds |
|---|---|---|---|---|---|
| `jdk.ExecutionSample` | its thread state is known and not `STATE_SLEEPING` | `process_cpu` | `cpu` `nanoseconds` | `cpu` `nanoseconds` | the period `10^9 / sampleRate` |
| `jdk.ExecutionSample` | the `event` setting is `wall` | `wall` | `wall` `nanoseconds` | `wall` `nanoseconds` | the period |
| `profiler.WallClockSample` | its state is `STATE_RUNNABLE` and the setting is `wall` | `process_cpu` | as above | as above | its `samples` times the period |
| `profiler.WallClockSample` | always | `wall` | as above | as above | its `samples` times the period |
| `jdk.ObjectAllocationInNewTLAB` | always | `memory` | `alloc_in_new_tlab_objects` `count`, `alloc_in_new_tlab_bytes` `bytes` | `space` `bytes` | 1 and its TLAB size |
| `jdk.ObjectAllocationOutsideTLAB` | always | `memory` | `alloc_outside_tlab_objects` `count`, `alloc_outside_tlab_bytes` `bytes` | `space` `bytes` | 1 and its size |
| `jdk.JavaMonitorEnter` | always | `mutex` | `contentions` `count`, `delay` `nanoseconds` | `mutex` `count` | 1 and its duration in nanoseconds |
| `jdk.ThreadPark` | always | `block` | `contentions` `count`, `delay` `nanoseconds` | `block` `count` | 1 and its duration in nanoseconds |
| `profiler.LiveObject` | always | `memory` | `live` `count` | `objects` `count` | 1 |
| `jdk.ObjectAllocationSample` | always | `memory` | `alloc_sample_objects` `count`, `alloc_sample_bytes` `bytes` | `space` `bytes` | 1 and its weight |
| `profiler.Malloc` | always | `memory` | `malloc_objects` `count`, `malloc_bytes` `bytes` | none | 1 and its size |

A frame is `<class>.<method>` at its line, and generated class names are merged: `App$$Lambda$4/1283928880` is stored as `App$$Lambda_`. A sample carries its context's labels from the `labels` part, `profile_id` from its span id, `span_name` and `trace_id`, so a sample of each thread is its own series. Each series is labelled with every `name` label not starting `__` (and `__session_id__`), `jfr_event`, the spy label, and `service_name` set to the whole service name, or `app_name` when `name` holds a `service_name`, unless `name` already holds that label. At `sampleRate=0` CPU and wall values are 0.

Success is `200` with an empty body and no `Content-Type`; under `X-Pulsus-Async: 1` it is `202`, admitted without waiting for the insert. A body with no profile (empty, a form without `profile`, stacks whose values are all 0, or a recording with no sample) is `200` and stores nothing. Every error is `application/json` with the body `{"code":"<code>","message":"<message>"}`. Most are the reference's plain-HTTP form, with `X-Content-Type-Options: nosniff` and a newline, the code named from the status:

| Case | Status | Code | Message |
|---|---|---|---|
| `X-Scope-OrgID` | 400 | `invalid_argument` | `invalid X-Scope-OrgID` |
| `name` | 400 | `invalid_argument` | `name: <error>` |
| body over 256 MiB | 413 | `invalid_argument` | `request body too large: ...` |
| body read failed | 408 | `unknown` | the read error |
| a bad multipart form | 422 | `unknown` | `parsing IngestInput-pprof failed failed to parse pprof /ingest multipart form <error>` |
| a profile that does not decode | 422 | `unknown` | `parsing IngestInput-pprof failed invalid_argument: <error>` |
| a profile the checks refuse | 422 | `unknown` | `pushing IngestInput-pprof failed push series with index 0 and id  failed: invalid_argument: <error>` |
| a JFR recording or form that does not read | 422 | `unknown` | `parsing IngestInput-pprof failed <error>`: the reader's error, such as `jfr parser ParseEvent error: error reading chunk header: unexpected EOF`, or `jfr field is required`, `loadJFRFromForm failed to decompress jfr: <error>`, `failed to parse labels form field: <error>` |
| a JFR recording that would need more memory than 16 bytes per body byte plus 1 MiB, or 64 MiB in all | 422 | `unknown` | `parsing IngestInput-pprof failed jfr parser ParseEvent error: the recording needs more memory than its size allows` |
| a JFR profile the checks refuse | 422 | `unknown` | `pushing IngestInput-pprof failed push series with index 0 and id  failed: invalid_argument: <error>` |
| a folded, lines, trie, tree or speedscope body that does not parse | 422 | `unknown` | the parser's error, such as `strconv.Atoi: parsing "x": invalid syntax`, `bufio.Scanner: token too long`, `EOF`, `tree node children count 16001 exceeds maximum 16000` or `Unknown schema: <schema>` |
| backpressure | 429 | `resource_exhausted` | `sink is applying backpressure: buffers are full` |
| a reused `Idempotency-Key` | 400 | `invalid_argument` | §1.0 |
| a push over its size ceiling | 413 | `invalid_argument` | §1.1 |
| the insert failed | 500 | `unknown` | the error |

A parsed folded, lines, trie or tree body that is then refused answers in the push route's form instead (§8.2): no newline, no `nosniff`. A speedscope file keeps the plain-HTTP form. `<adapter>` is the reference adapter's type name, which these texts carry:

| Case | Folded, lines, trie, tree | Speedscope |
|---|---|---|
| an unknown type | `400` `invalid_argument` `<adapter> failed to convert metadata: unknown profile type: <type>` | `422` `unknown` `invalid_argument: <adapter> failed to convert metadata: unknown profile type: <type>` |
| a frame name that is not UTF-8 | `400` `invalid_argument` `<adapter> failed to marshal pprof: string field contains invalid UTF-8` | — (JSON text is UTF-8) |
| a profile over 4 MiB | `400` `invalid_argument` `uncompressed profile payload size exceeds limit of 4.2 MB` | `422` `unknown` `<adapter> failed to push: invalid_argument: ` and the same |
| a profile the checks refuse | `400` `invalid_argument` the check's text | `422` `unknown` `<adapter> failed to push: invalid_argument: <text>` |
| backpressure | `429` `resource_exhausted` | as above |
| a reused `Idempotency-Key` or a push over its size ceiling | `400` `invalid_argument` | as above |
| the insert failed | `500` `internal` | `500` `unknown` |

Six behaviours differ from the reference on purpose: a folded line of 65,536 bytes or more is read, a `name` carrying `profile_id` is stored, speedscope values are computed as described above, tree siblings of one name sum, a JFR lock or park delay is stored in nanoseconds rather than clock ticks, and each JFR CPU, allocation or lock event counts once rather than as the last wall-clock sample's count (`docs/reference-defects-we-do-not-copy.md` entries 43 to 48). A JFR recording's profiles are stored together or not at all, except when the insert fails (§1.0), where the reference stores each series on its own.

**The checks every profile passes**, whichever receiver takes it (§1.1, this section, §8.2), in this order, before anything is stored. A profile that fails one refuses its whole request, with the message below in that receiver's refusal form:

| Check | Refused with |
|---|---|
| the profile has a sample type | `empty profile`; an OTLP profile with samples and without one is refused before these checks, as a profile that does not convert (§1.1): `failed to convert otel profile: sample type is missing` |
| its time, when it has one, is after the receive time minus 1 hour and before the receive time plus 10 minutes; a profile without one takes the receive time | `profile with labels '<labels>' is outside of ingestion window (profile timestamp: <t>, the ingestion window starts at <from> and ends at <to>)` |
| the profile, as decoded and re-encoded, is at most 4,194,304 bytes: the encoded length of the OTLP profile message on `POST /v1development/profiles` and its gRPC call, and of the pprof profile the body decodes or converts to elsewhere, not the bytes received; the push route and `/ingest` can refuse a larger one earlier, with the message their own tables give | `the profile with labels '<labels>' exceeds the size limit (max_profile_size_byte, actual: <n>, limit: 4194304)` |
| at most 16,000 samples | `the profile with labels '<labels>' exceeds the samples count limit (max_profile_stacktrace_samples, actual: <n>, limit: 16000)` |
| at most 100 labels on a sample | `the profile with labels '<labels>' exceeds the sample labels limit (max_profile_stacktrace_sample_labels, actual: <n>, limit: 100)` |
| no location or function id is 0 | `location id is 0`, `function id is 0` |
| each sample has one value per sample type | `sample value length mismatch` |
| the string table starts with `""`, and no string index is at or past its end | `string 0 should be empty string`, or a message naming the field, such as `sample label string index out of range` |
| no sample type name contains `-` | `sample type contains -` |
| each series has at most 30 labels | `profile series '<labels>' has <n> label names; limit 30` |
| each series has a `__name__` | `invalid labels '<labels>' with error: invalid metric name` |
| each label name is 1 to 1,024 bytes and appears once; each value is at most 2,048 bytes | `profile with labels '<labels>' has label name too long: '<name>'`, `profile with labels '<labels>' has label value too long: '<value>'`, `invalid labels '<labels>' with error: invalid label name ''`, `profile with labels '<labels>' has duplicate label name: '<name>'` |

`<labels>` is the series' labels, sorted, as `{name="value", …}`. Two limits cut rather than refuse: a stack deeper than 1,000 frames keeps the 1,000 nearest its root, and a string longer than 65,535 bytes keeps at most its last 65,535 bytes, starting at a character boundary.

### 1.4 A push stored in part is logged (issue #901)

When the server stores a push but refuses some of its items, it writes one `WARN` line to its own log — for an asynchronous push at admission, before the rest is stored. Two answers mean that:

- **Items refused, the rest stored, answered as success** — on `POST /v1/metrics`, `POST /v1/logs`, `POST /v1/traces`, their three gRPC exports (§1.1) and `POST /api/v1/write`. On the OTLP routes the answer's partial success counts the refused items; on remote write the answer is empty (§1.2), so this line is the only place the reason appears.
- **Streams refused by their label checks, the rest stored, answered `400`** — on `POST /v1/logs`, its gRPC export and the log push of §8.2. These streams are not counted in `pulsus_ingest_rejected_total`.

The line is:

```
<signal> push on <route>: <refused> of <total> <unit> rejected (<reason>) from <address>[ (X-Forwarded-For "<value>")][, user agent "<value>"][; <n> more pushes like it were not logged]
```

For example:

```
WARN metrics push on /v1/metrics: 37 of 4812 data points rejected (metric http_requests: delta temporality is not ingested; send cumulative) from <address>:<port>, user agent "<sender>/1.0"
```

| part | what it is |
|---|---|
| `<signal>` | `logs`, `metrics` or `traces`, as the `signal` label of `pulsus_ingest_rejected_total` |
| `<route>` | the request's path; on gRPC, the method's path, such as `/opentelemetry.proto.collector.metrics.v1.MetricsService/Export` |
| `<unit>` | `data points` on OTLP metrics; `samples` on remote write, counting samples and native histograms; `log records`; `streams` when streams were refused, which a log push then reports instead of its records; `spans` |
| `<total>` | how many of `<unit>` the push carried; for `streams`, the refused streams and the distinct streams stored |
| `<reason>` | the first refusal's message: the answer's `error_message`, or the first stream's message of the `400`; on remote write, the message the empty answer leaves out |
| `<address>` | the connection's address, as `ip:port`. Behind a proxy it is the proxy's, so the request's `X-Forwarded-For` follows it when present, as sent |
| user agent | the request's `User-Agent` when present; on gRPC, the client library's |

**At most one line a minute for each route and reason.** The first push refused on a route for a reason is logged. Pushes refused on that route for the same reason within the next 60 seconds are counted and not logged; the next line for that route and reason after the minute ends with `; <n> more pushes like it were not logged`. A count is reported only by that next line, and is kept until it is. At most 64 route and reason pairs are tracked at once for the routes of §1.1 and §1.2, and 64 for the log push of §8.2; a pair is let go once its minute is over and it holds no count. While 64 are held, a new reason shares one line a minute with every other such reason on its route, so a reason that embeds a value cannot flood the log.

Nothing else is logged. A push refused whole — a `4xx` before anything is stored, a `413`, a `429` or a `5xx` — writes no line: its answer carries the reason. That covers both span routes of §8.2 and every profile route, which store all of a push or none of it, except when its insert fails (§1.0), and a log push all of whose streams fail their checks, which stores nothing. The line changes neither the answer nor `pulsus_ingest_rejected_total`; a retried push the writer suppresses (§1.0) is logged like any other, though the counter does not count it again.

---

## 2. Logs query API

M1 ships the five core endpoints below (§2.1-2.3); `/tail` (§2.4) and
`/stats` (§2.5) ship M6, and the drilldown endpoints (§2.6) ship M7.

**A stream without a label reads as having it empty** (issue #793). A matcher that matches the empty string also selects the streams that lack its label: `{host=~".+", unit=~".*"}` selects every `host` stream, with or without `unit`, and `{host=~".+", unit=""}` selects exactly those without `unit`. The same rule makes `unit!=""` and `unit!~".*"` require the label. It holds on every endpoint in this section that takes a selector, `/tail` included. A selector needs at least one matcher that does not match the empty string, or it is rejected `400`: `{unit=~".*"}`, `{unit=""}` and `{unit!="x"}` are refused, while `{unit!=""}` and `{unit=~".+"}` are served. Whether a pattern matches the empty string is decided as the database reads it (§9.1).

**A present-but-empty scalar parameter is an absent one** (issue #391).
`?limit=` is answered exactly as `limit` omitted altogether — same status,
byte-identical body — and the same holds for every scalar parameter in
§2.1-§2.6: `query`, `start`, `end`, `time`, `step`, `limit`, `direction`,
`delay_for`, `aggregateBy`, `targetLabels`, `line_limit`, `field_limit`.
This is the reference's rule and not a PulsusDB one: it reads scalar
parameters through Go's `r.Form.Get`, which returns `""` for an absent key
and for an empty one alike and so cannot tell them apart, and every parse
helper behind it defaults on `""` (`parseInt`, `parseTimestamp`,
`parseDirection` — `pkg/loghttp/params.go:152-159` @ grafana/loki v3.7.4 =
`b318f2829f0ae2094ab3a1e90780450e9e4b03be`). Three details of the rule,
each container-measured against `grafana/loki:3.7.4` rather than inferred:

- **Only the literal empty string counts.** `?limit=` collapses, and so
  does a bare `?limit` with no `=` (which decodes to the empty string).
  `?limit=%20`, `?limit=+` (a space), `?limit=%09` and `?limit=%00` are
  **values**, and are rejected `400` as the malformed values they are.
- **Duplicate keys are first-wins, and the collapse applies afterwards.**
  `?limit=&limit=5` uses the *first* occurrence, finds it empty and falls
  back to the default — it does not skip ahead to `5`. `?limit=5&limit=`
  uses `5`.
- **A required parameter is still required.** An empty `query=` is a `400`
  identical to omitting `query` (§2.1-§2.2, §2.5, §2.6), because absent is
  what empty means here.

The one exception is `match` / `match[]`, the only **repeated** parameters
on this surface — see §2.3.

**Timestamps: ten characters or fewer means unix seconds** (issue #406).
`?start=1786341082&end=1786341542` — the form a Prometheus-style client
sends by default — is a 460-second window, not a 460-nanosecond one.
`parseTimestamp` (`pkg/loghttp/params.go:161-186` @ grafana/loki v3.7.4
`b318f2829f0ae2094ab3a1e90780450e9e4b03be`) switches on `len(value) <= 10`,
which is the length of the **string**: `01786342706` is eleven characters
because of the leading zero and is read as nanoseconds, landing in 1970.
A value containing `.` is seconds with a fraction whatever its length, and
the fraction is rounded to **three decimal places** before it becomes
nanoseconds (`1786342706.123456` is `…26.123`). Anything else is RFC3339.
One deviation: PulsusDB's whole timestamp domain is `i64` nanoseconds, so
it ends at **2262-04-11T23:47:16.854775807Z** (and begins at
1677-09-21T00:12:43.145224192Z). A seconds value past that — `9999999999`,
which the reference reads as the year 2286 — is a `400`, exactly as the
RFC3339 spelling of that same instant always was. The largest accepted
ten-character seconds value is `9223372036`. Registered as
`logs-timestamp-i64-nanosecond-domain` in
`docs/benchmarks/logs-differential-ledger.md`.

**`since` sets the default `start`** (issue #406). Read on every route in
§2.1 and §2.3-§2.6 — everything carrying a `start`/`end` pair, i.e. all but
§2.2's instant `/query` — as a duration literal defaulting to `1h`, and
used **only when `start` is absent**. An unparseable value is a `400`, not
silently ignored. The default is `min(end, now) - since`, not
`end - since`: a future `end` does not drag the default `start` into the
future with it (the reference's `endOrNow`, `params.go:105-111`).

**`end` before `start` is a `400`** on `/query_range`, `/labels`,
`/label/{name}/values`, `/series`, `/stats`, `/volume`, `/detected_labels`
and `/detected_fields` — `invalid time range: 'end' precedes 'start'` —
where it used to be a silently empty `200`. The reference deliberately
does **not** apply the check on `/query` (an instant query has no range)
or on `/patterns`, and neither do we — both exemptions verified against a
reference whose `/patterns` can actually answer (it needs
`pattern_ingester.enabled: true`, or the route 404s and nothing about it
can be measured). `end == start` is served everywhere: every one of the
reference's call sites spells `End.Before(Start)`, despite its message's
"or equal".

**A `POST` reads the URL query alongside the body.** `POST
/query_range?limit=5` with a body carrying no `limit` serves 5 entries, not
the 100 it serves without one at the default setting. Go's `ParseForm` copies the parsed body into `r.Form` and
then appends the URL query per key, so on a collision the **body wins** for
a scalar parameter (`?limit=7` + body `limit=5` serves 5) and a **repeated**
parameter takes **both, concatenated** (`?match[]={app="b"}` + body
`match[]={app="a"}` returns both series). An empty body value is still the
body's value and still collapses to the default — `?limit=5` + body
`limit=` serves 100 at the default setting, not 5.

**A `POST`'s `Content-Type` decides whether its BODY is read, not whether
the request is served.** The body is parsed as form pairs only under
`application/x-www-form-urlencoded` (case-insensitively, parameters such as
`; charset=UTF-8` allowed). Under **any other** well-formed media type —
`application/json`, `text/plain`, `multipart/form-data`, a bare token like
`garbage`, or **no `Content-Type` header at all** — the body is not read,
and the request is answered from its URL query alone. So a POST carrying
every parameter in its URL is served whatever the client labels the body,
which matters because plenty of HTTP clients send `application/json` by
default. What *is* rejected `400` is a `Content-Type` that cannot be
**parsed**: an empty subtype (`application/`), a missing type (`;`,
`/json`), trailing content after the subtype (`application/json/x`), or a
malformed parameter (`application/json; charset`, or a repeated parameter
whose values disagree — `; a=1; a=2`; a repeat whose values *agree* is
allowed, as is one trailing `;`). This is the reference's rule throughout,
in its own `mime.ParseMediaType`/`ParseForm` terms; the rejection message
prose is PulsusDB's.

**"Not read" means the upload is never awaited.** The `Content-Type` is
examined before any of the body is consumed, so a POST that is answerable
from its URL is answered while the client may still be sending — a client
that advertises a large body it did not need to send does not pay for the
transfer. The one place PulsusDB stops short of the reference here is a
form `Content-Type` with a **malformed parameter**
(`application/x-www-form-urlencoded; bogus`): the reference reads and
parses the whole body before returning the error it had already decided on,
where PulsusDB returns it immediately. Same `400`, same body, less
transfer. A body-size limit still applies on the branch that *does* read
the body: over roughly 2 MiB the request is rejected `413` (the reference's
own form cap is 10 MiB and it answers `400` — a difference in a limit, not
in the parameter surface).

**How `| json`, `| unpack` and `| logfmt` read a line** (issue #507).
A line is JSON only when it is one JSON text (RFC 8259 §2):

```
line  = [BOM] [ws*] value [ws*]        ws = 20 09 0A 0D     BOM = EF BB BF, at most one, first
value = one JSON value, nested at most 127 levels (serde_json's limit, unchanged)
bare | json, | unpack : the value must be an object
| json l="path"       : any JSON value; a path that does not resolve gives l="" (as `[1,2]`)
anything else         = not JSON -> __error__="JSONParserErr",
                        __error_details__="Value looks like object, but can't find closing '}' symbol",
                        nothing extracted
      (empty line, whitespace only, a first byte no value starts with, a parse error,
       128 levels or more, any byte after the value other than ws)
```

The depth limit is a protection and stays whatever the reference does:
`sum_over_time({…} | json latency="latency" | unwrap latency [1m])` over
`{"latency":5,"a":` + 126 × `[` + 126 × `]` + `}` (127 levels) answers `5`;
over the same body with 127 × `[` and `]` (128 levels) it answers no series,
and `count_over_time({…} | json latency="latency" [1m])` answers
`400 pipeline error: 'JSONParserErr'`, the answer for `{garbage`. The
reference answers `5` at 128 levels. The reference's first-byte tests and its
reading past trailing text are recorded as entries 25–28 of
docs/reference-defects-we-do-not-copy.md.

A line with no readable value for the unwrapped label (absent, empty, or a
line that is not JSON) contributes no sample and no error, for every range
aggregation, grouped or not.

A JSON number written with an exponent reads as its value under
`| unwrap bytes(x)`: `{"x":1e3}` answers 1000, where the reference fails the
line with `SampleExtractionErr`, because it converts the number's text `1e3`.
Recorded as `unwrap-bytes-json-exponent` in
docs/benchmarks/logs-differential-ledger.md.

`rate_counter` extrapolates in seconds from the edges of each window
`(t - range, t]`; a window with one sample answers 0.
`rate_counter({…} | logfmt | unwrap c [1m])` at 60 s over `c=200` at 25 s
and `c=260` at 35 s answers `2`, where the reference, which reads its
nanosecond spans as milliseconds and anchors the window on the first
sample, answers `1.000006`: entry 33 of
docs/reference-defects-we-do-not-copy.md.

A `sum` directly above `count_over_time`, `bytes_over_time`, `rate`,
`bytes_rate` or `sum_over_time` groups at the range step, so a `__error__`
label outside its grouping does not fail the query unless the line's own
error set it; `__preserve_error__="true"` lets an error series through.

One exception is a documented limit (issues #614 and #624 part 8, owner
decisions): a non-empty `__error__` in a line's structured metadata does not
fail the query, and the line is counted, when the query is
`count_over_time`, `bytes_over_time`, `rate` or `bytes_rate` whose pipeline
holds nothing but line filters with no `ip(…)` alternative, directly under a
bare `sum` or a `sum by (…)` whose every name is a stream label of every
selected stream and none starts with `__` or ends with `_extracted`, and the
database counts it. The reference fails such a query. Where a range query
of that shape reads the lines instead — its statement ran out of memory, or
its grid could not be rendered — the line fails it as the reference does.

`| logfmt` reads a line one token at a time. A token is `key`, `key=`,
`key=value` or `key="quoted value"` in full, and a closing quote must be
followed by a byte at or below a space or by the end of the line. Any other
token contributes nothing, not even the `key=value` before the byte that
breaks it, and the scan resumes at the next byte at or below a space outside
a quoted value, so no label is read from inside a quoted value however the
token is malformed; `--strict` reports `LogfmtParserErr` at the first such
token, at its 1-based byte position. `level=info msg="user "bob" role=admin now" status=200`
answers `{level="info", status="200"}`, where the reference also answers
`msg="user "` and `role="admin"`. A value holding U+FFFD keeps that
character, where the reference replaces it with a space. Both are recorded
as entries 30 and 31 of docs/reference-defects-we-do-not-copy.md, with
ledger rows `logfmt-quoted-value-ends-its-token` and
`logfmt-replacement-character-value`.


**Explain only.** `X-Pulsus-Explain: only` (§3.7) is accepted on every route of this section but `/tail`, and on
their §8.1 aliases. `stages` are the ones `X-Pulsus-Explain: 1` gives before the first statement's rows
arrive. When that statement is stage 1 (`stage1_stream_resolution`) or the series activity scan (`series_activity_filter`),
`undetermined` holds `statements after these depend on their rows`.

### 2.1 `GET|POST /api/logs/v1/query_range`

| Param | Type | Notes |
|-------|------|-------|
| `query` | LogQL | required |
| `start`, `end` | unix s (<= 10 chars) / ns / fractional s / RFC3339 (§2 preamble) | default: `end = now`, `start = min(end, now) - since`; `since` defaults to `1h`. `end < start` is `400` |
| `step` | duration \| int (seconds) | metric queries only; when omitted, derived as **whole seconds**: `max(floor((end-start) in seconds / 250), 1)` — the reference's `defaultQueryRangeStep` (`pkg/loghttp/params.go:140-142 @ grafana/loki v3.7.4 b318f282`). A 1 h window derives `14s`, a 900 s window `3s`, a 499 s window `1s`. The point count therefore varies with the window instead of being fixed, and is **at most 500** — the maximum, at a 499 s window. There is no lower bound worth quoting: any window under 250 s derives `1s`, so a 10 s window is 11 points and a zero-length one is a single point |
| `limit` | int | max **total** entries returned across the response, ordered by `direction` (newest-first for `backward`); global, not per-stream. Absent or empty → 100, or the setting if it is lower. At most `reader.logql_max_entries_limit` (default 5000): a log query above it is `400` `max entries limit per query exceeded, limit > max_entries_limit_per_query (5001 > 5000)`. A metric query returns no log lines, so its `limit` must be a number and is not checked against the setting. This is the **entry** axis; §2.6.3's same-named `limit` counts field *names* and carries no ceiling |
| `direction` | `forward`\|`backward` | default `backward` |
| `since` | duration | the default `start`'s lookback (default `1h`); ignored when `start` is present |

`POST` accepts the same param names as an `application/x-www-form-urlencoded` body (large queries/long ranges can exceed URL length limits; mainstream Loki-datasource clients POST this endpoint).

`limit` bounds the total number of log entries in the response (global), consistent with the reference log-API semantic; it is not applied per stream.

Response: `{"status":"success","data":{"resultType":"streams"|"matrix","result":[...],"stats":{...}}}` — log selector queries return `streams`, metric queries return `matrix`. Streams are sorted by label set for a deterministic response.

- **streams**: `result: [{"stream":{k:v,...},"values":[["<ts_ns>", "<line>"],...]}, ...]`. `ts_ns` is a **string** (nanosecond precision overflows JS's safe-integer range). `stats: {"streams":N,"entries":N,"bytes":N}` (`bytes` = decoded line bytes). A pipeline with an in-engine dropping stage (a label filter, or a line filter after `line_format`) is served by fetch-until-limit keyset paging that fills exactly to `limit` — **except an equality or inequality over a structured-metadata name, which compiles into the statement and takes the request `LIMIT` with it, so the read is one statement and no paging happens (issue #544); the filter does not lower, and the paging route answers it with the same body, on two fallbacks: rendered fragments past `MAX_METADATA_FRAGMENT_BYTES`, and a selected stream carrying both the filter's name and that name without its `_extracted` suffix as labels**; when the byte scan budget (`reader.logql_scan_budget_bytes`) is exhausted before the limit fills, the response returns the survivors gathered so far and adds `stats.pulsus_partial: true` — a PulsusDB-contract signal (Loki has no byte-budget-truncation equivalent; the traces-search route's own signal is `metrics.completedJobs < metrics.totalJobs` in §4.2, because `tempopb.SearchMetrics` has no partiality field to mirror, and since issue #602 part 2b no search raises it) distinguishing a budget-truncated result from a complete one. The field is **omitted** on complete results (the fast path, the non-dropping path, and genuine window exhaustion), so ordinary responses are byte-identical to before; clients that don't know the key ignore it. **Result-byte bound (issue #312):** a streams query whose peak retention — staged rows plus the assembled result — would exceed `MAX_STREAMS_RESULT_BYTES` (1 GiB) is refused `422 query_too_broad`, never truncated and never returned as a partial; `stats.bytes` on any served response is therefore `<=` that cap. The cap is denominated in retained bytes, so the reachable wire ceiling is about half of it (~512 MiB of line bytes), and results whose label sets are wide are charged up to 3x their true footprint — see `docs/benchmarks/logs-differential-ledger.md` entry `streams-result-budget` for the derivation and for what the reference does at its own (much smaller) ceiling. **Template render budget (issues #230, #294):** everything one row's `line_format`/`label_format` renders is charged against `MAX_TEMPLATE_RENDER_BYTES` (64 MiB per row) before it is allocated, and that includes the text of a per-line template ERROR **whose size a caller can grow** — one that embeds an argument, or part of one, into the retained `__error_details__`. `duration`/`duration_seconds`/`unixToTime` charge the exact rendered length; `bytes` charges a bound, because which of its three failure texts fires is decided by the parse. A breach is the same `422 query_too_broad`, never a truncation. **Error texts of bounded constant size are deliberately not charged** — `{{ repeat -1 "ab" }}` allocates 30 bytes for `strings: negative Repeat count` against nothing, and no caller input makes it larger; the budget bounds what a query can grow, not every allocation. Measured, the reference stops serving these long before we refuse them (`500 String too long to encode as label.` from a 16,777,216-byte label value); the ledger entry `template-output-budget` carries the boundary table and the two remaining U+FFFD divergences in template error text.
- **`categorize-labels` (issue #463):** when the request carries `X-Loki-Response-Encoding-Flags: categorize-labels`, the `streams` result changes shape: `data.encodingFlags` is emitted **before** `data.result` carrying the flags the request sent, and every `values` entry gains a **third** element — `[["<ts_ns>", "<line>", {"structuredMetadata":{...},"parsed":{...}}], ...]`. `structuredMetadata` holds the entry's per-entry metadata, `parsed` holds what the pipeline extracted (including `__error__`/`__error_details__`, which are always parsed however they arrived); each key is omitted when its object is empty, and an entry with neither renders `{}`. The `stream` object then carries the **indexed stream labels only**, so entries that differ only in metadata collapse back into one stream object — `stats.streams`/`entries`/`bytes` follow that grouping. The switch is **all-or-nothing**: a body advertising the flag has three elements on every entry, and a body that does not has two on every entry, because the client's decoder dispatches on the advertisement. If any stream cannot serve a third element the whole response downgrades to the two-element shape and the flag is dropped from the echo — a feature loss, never a body a client cannot parse. Unknown flags are echoed verbatim in first-occurrence request order and change nothing; the reference echoes the same tokens in an unstable order, recorded as `encoding-flags-echo-order`. Only a `streams` result carries the key: a `matrix` or `vector` response never does, whatever the request headed. The tail frame (§2.4) carries the same third element with the advertisement **last**, which is where the reference puts it there.
- **matrix**: `result: [{"metric":{k:v,...},"values":[[<unix_seconds>, "<value>"],...]}, ...]`. Timestamps are Prometheus-style unix-seconds numbers at **millisecond** resolution — the reference store's own matrix resolution, so a step point carrying sub-millisecond nanoseconds (a range query's grid is anchored on the request `start`, issue #227) is floored to the millisecond on both stores; `value` is a quoted string (`"NaN"`/`"+Inf"`/`"-Inf"` as applicable, matching §3.1's convention). `stats: {"series":N}`.
- **Range-query window semantics (issue #227):** a metric range query re-evaluates the `[range]` selector at every point of the **start-anchored** grid `{start + k·step ≤ end}`, over the **half-open** window `(t − range, t]` — the reference store's sliding evaluation, not fixed step-aligned buckets. Windows **overlap** when `range > step` (one entry contributes to several points), an **empty window emits no point** (a gap, never a zero), and `rate`/`bytes_rate` divide by the **`[range]`** seconds, so `rate({…}[1m])` and `rate({…}[10m])` differ. Instant queries are unaffected (one window `(time − range, time]`). The grid stays anchored on the request `start` — an **accepted divergence** from the reference, recorded below.
- With `X-Pulsus-Explain: 1`, `data.explain = {"result_type","routing":{"chosen":"rollup"|"raw","reason":"..."}|null,"stages":[{"name","sql","note"|null},...]}` is added alongside `data.stats`. Since issue #492 the object may carry one **additive** fourth key, `plan` — the compiled plan's shape. It is **omitted entirely when absent**. The TraceQL search route carried it from issue #492 to issue #602 part 2b and carries **no** `plan` key since: every search is answered by the search statement, which compiles no plan (§4.2); the logs route still omits it, so an explain response from there is byte-identical to one from before the key existed. Since issue #548 the **metrics route carries an additive `plans`** — an ARRAY of the same plan object, one entry per selector-list position that reads — and it too is **omitted entirely when empty**, which it is on every other route and on a metrics query that sends no statement (`time()`, or a selector whose name matchers exclude its concrete metric name). The keys above have not moved on any route, and a response WITHOUT the header is unchanged on all three.

**The `plan` key's complete shape** (issue #492): an ordered list of `parts` — each part either one SQL statement or work in our own process, with the value set crossing between parts named, typed and bounded — plus one `links` entry per chain link, so every link in the user's pipeline can be traced to the part that runs it. `issue` is `once`, `per_seed:chunks` or `per_seed:keyset`; `yields` is `candidates`, `exact` or `reduced`; `cut` says why a part is its own statement and is `null` only on a part that opens the plan. `seed.from` is a **list** of part indices, because a seed can be a merge: a plan that opens with one statement per table and merges their values gives that part `from` `[0, 1]`. It holds one index whenever one statement produced the values. The example below carries **every key the renderer can emit** — a rendered response carries only the keys its own plan has:

```json
{
  "parts": [
    {"kind": "sql", "name": "log_streams_idx", "issue": "once", "cut": null,
     "seed": null, "yields": "exact"},
    {"kind": "sql", "name": "log_samples", "issue": "per_seed:keyset",
     "cut": {"why": "source_handoff", "source": "log_samples", "key": "fingerprint"},
     "seed": {"from": [0],
              "bound": {"kind": "constant", "name": "DEFAULT_NARROW_ABOVE_STREAMS", "value": 100000}},
     "yields": "candidates"},
    {"kind": "sql", "name": "metric_samples", "issue": "per_seed:chunks",
     "cut": {"why": "handoff_exceeds_bound",
             "cost": {"text_bytes": 1409081, "ast_elements": 65540}},
     "seed": {"from": [0], "bound": {"kind": "request_limit", "value": 20}},
     "yields": "candidates"},
    {"kind": "sql", "name": "metric_hist_samples", "issue": "once",
     "cut": {"why": "disjoint_sources", "sources": ["metric_samples", "metric_hist_samples"]},
     "seed": null, "yields": "reduced"},
    {"kind": "engine", "links": [2, 3]}
  ],
  "links": [
    {"i": 0, "part": 0, "stage": "Source", "how": "lowered", "fidelity": "equivalent"},
    {"i": 1, "part": 0, "stage": "LineFilter", "how": "lowered", "fidelity": "wider"},
    {"i": 2, "part": 4, "stage": "Parser(Json)", "how": "residual", "why": "not_yet_lowered"},
    {"i": 3, "part": 4, "stage": "Emit", "how": "residual", "why": "response_build"}
  ]
}
```

A part whose `cut` is `{"why": "inexact_limit"}` carries neither `source`/`key`, `sources` nor `cost`: the request's `LIMIT` could not enter the statement, so the same statement is issued once per page.

**The `plans` key's shape** (issue #548): `plans` is an array of exactly the object above, one entry per selector-list position that reads, in the planner's own selector order. It is an array and not a second `plan` because `parts` is an ORDERED list while a PromQL request's selector reads are separate (issued concurrently, or, for a request whose reads are all listed, one statement that the entries' SQL parts share: the stage `combined_read`, issue #904 part 4): merging N chains into one part list would assert an order the executor does not have. Each entry's first link names its selector — `{"i": 0, "part": 0, "stage": "Select(0)", ...}` — which is how an entry is traced back to the selector it came from when `plans` is shorter than the query's selector list. A PromQL selector's read is normally **one statement of two parts** (issue #835), the float read and its native-histogram read, so each entry opens with two `sql` parts, the second cut `{"why": "disjoint_sources", "sources": ["metric_samples", "metric_hist_samples"]}`, and ends with one `engine` part carrying every link above the source. Every link above the source is then `residual` with `"why": "not_yet_lowered"` and the source link is `"lowered"` with `"fidelity": "wider"` — the fetch window subtracts one lookback the evaluator re-applies. `quantile by (status) (2, http_requests_total{status="500"})`, whose parameter is out of range, renders:

```json
"plans": [{
  "parts": [
    {"kind": "sql", "name": "metric_samples", "issue": "once", "cut": null,
     "seed": null, "yields": "candidates"},
    {"kind": "sql", "name": "metric_hist_samples", "issue": "once",
     "cut": {"why": "disjoint_sources",
             "sources": ["metric_samples", "metric_hist_samples"]},
     "seed": null, "yields": "candidates"},
    {"kind": "engine", "links": [1]}
  ],
  "links": [
    {"i": 0, "part": 0, "stage": "Select(0)", "how": "lowered", "fidelity": "wider"},
    {"i": 1, "part": 2, "stage": "Aggregate(quantile)", "how": "residual", "why": "not_yet_lowered"}
  ]
}]
```

**One shape is different, and it is the one a dashboard sends most** (issue #549; `sum`, `avg`, `stddev`, `stdvar` and `quantile`, issue #989). `sum`, `avg`, `min`, `max`, `count`, `group`, `stddev`, `stdvar` and `quantile` with a constant parameter from 0 to 1 over a **plain** instant selector — no range, no subquery context, with or without `offset` and `@`, one concrete metric name with no other `__name__` matcher or none at all (issue #579) — with or without numbers applied to it inside the aggregate (`sum(m / 1024 / 1024)`, `count(m > 0.01)`, `sum(-m)`: `+ - * /` and the comparisons, `bool` or not), compile into one statement that reads both sample tables and returns the answer already reduced; so do `topk`, `bottomk` and `limitk` with a constant number of members, whose answer is the points of the series kept. It is the statement of an aggregate over `rate`, below; only what a series' value is at a step differs. The series are sent beside it as a table; where the label cache does not list them, or the selector says nothing of the metric's name, they are looked up first in a statement of their own; a regex on the name is answered from the label cache where that can. Where none is found nothing more is sent, except over several steps at a rollup level, where the level is still read once for the time it is built to. A `sum`, `avg`, `stddev`, `stdvar`, `quantile` or `limitk`, or any of the twelve with a number inside, whose rows show a native histogram discards them and reads its selector's samples in one more statement (without a number, `count` and `group` count the histogram, and `max`, `min`, `topk` and `bottomk` leave it out with a note); the one `sql` part stands for both, and `stages` lists both. Such an entry has **one** `sql` part, which names `metric_samples` and additively names the other table it reads inside the same statement; there is no `disjoint_sources` cut, because its predicate has one source leaf where the paired read's has two, and **no `engine` part** when no other link remains, because the pushed link lowers (an outer aggregate over it, as in `count(max by (i) (m))`, stays residual in an engine part). `max by (status) (http_requests_total{status="500"})` renders:

```json
"plans": [{
  "parts": [
    {"kind": "sql", "name": "metric_samples",
     "also_reads": ["metric_hist_samples"], "issue": "once", "cut": null,
     "seed": null, "yields": "candidates"}
  ],
  "links": [
    {"i": 0, "part": 0, "stage": "Select(0)", "how": "lowered", "fidelity": "wider"},
    {"i": 1, "part": 0, "stage": "Aggregate(max)", "how": "lowered", "fidelity": "wider"}
  ]
}]
```

**`also_reads` is additive and is omitted when empty**, and it names the other sample table only, not the series or label tables a statement's own lookup reads, so every plan whose statements each read one table renders byte-identically to one from before the key existed. It exists because a part's `name` is the one source the statement is named for, and the grouped read's single statement touches two — a plan naming only the first would describe a read the database did not perform. Which `sql` part an entry has follows the statement and not the query text, and which links lower follows the node the statement was sent for: a query that is eligible but declines (for example because its statement would pass the query text cap) renders the ordinary shape above: the two `sql` parts and an `engine` part for the aggregate.

A stage name carries the link kind and its operator, never a user literal — `Aggregate(max)`, `RangeFn(rate)`, `Binary(mul)` — except the selector index, which is not a literal. The grouping is deliberately absent from it: `docs/query-lowering.md` §13.2 records that, and what would have to change for a payload to appear.
- **`warnings` (issue #277):** an array of strings added as the **last top-level key**, a sibling of `data` and after it — `{"status":"success","data":{...},"warnings":["..."]}`. Note the asymmetry with `explain`, which lives *inside* `data`. The key is **omitted entirely when there are no warnings**, so every response that carries none is byte-identical to one from before the field existed, and a client that ignores the key sees a normal success with fewer series rather than an error. Messages are deduplicated and rendered in byte-lexicographic order, so `…variant (10)` precedes `…variant (2)`. PulsusDB emits two messages: `maximum of series (<cap>) reached for variant (<index>)`, when a `variants(...)` query's variant breaches the result-series cap — see §2.2's note; and `maximum number of series (500) reached for a single query; returning partial results`, when a request tagged as the logs drilldown app's is cut to the series cap (issue #605; the status table below). The reference's third warning family is deliberately not emitted and is recorded, with what was measured, in `docs/benchmarks/logs-differential-ledger.md` entry `(d)`.

**Accepted divergence — the range grid is anchored on `start`, not on the
step (issue #425 Part A, owner ruling 2026-08-12, closed with no code
change; supersedes nothing — it upholds the earlier #301 ruling).**
PulsusDB emits points at `{start + k·step ≤ end}`, so **every point lies
inside the window the caller asked for**. The reference rewrites the
request first: `metricQuerySplitter.split` calls
`alignStartEnd(step, start, end)` on every range metric request before
its engine sees it, flooring `start` and ceiling `end` to absolute
multiples of `step` (`pkg/querier/queryrange/splitters.go:236 @
grafana/loki v3.7.4 b318f282`). The measurement — the window, the two
point counts and the two last-point offsets — is recorded once, in
`docs/benchmarks/logs-differential-ledger.md`'s
`range-step-grid-start-anchored`, and deliberately not restated here.
It is **accepted rather than fixed because the alignment is an artefact
of query splitting, not a documented contract**: the reference splits a
range query into hour chunks to run them in parallel, the chunks must
line up on a grid, and rather than resampling back onto the caller's
timestamps it hands the chunk boundaries out. It is switched off entirely
by one tenant limit (`split_queries_by_interval: 0`) — the same binary
gives two different answers to the same request — and it contradicts the
reference's own engine (`pkg/logql`, start-anchored, which is the
semantics issue #227 ported). Returning data outside the requested
`[start, end]` is the reference being wrong, and the standing rule is to
match it except where it is wrong. The migration argument (a dashboard
moved between the two stores shifts) is about existing deployments and
does not apply to new ones. Ledger:
`range-step-grid-start-anchored` and `frontend-step-alignment` in
docs/benchmarks/logs-differential-ledger.md. Pinned by
`crates/pulsus-read/tests/logqltest/corpus/b9_range_sliding.test:48`,
which fails if an aligned grid is ever reintroduced. Reopen only if the
owner reverses the ruling.

**Metric binary operations & vector matching (issue #91).** LogQL metric expressions support binary operations between range vectors — arithmetic, comparison (with `bool`), and the `and`/`or`/`unless` set operators — with the full `on(...)`/`ignoring(...)` and `group_left(...)`/`group_right(...)` vector-matching modifiers (semantics oracle-verified against `grafana/loki:3.4.2`). One-to-one matches output the reduced (`on`/`ignoring`) signature; `group_left`/`group_right` pass the many side's labels through whole and copy the include labels from the one side. A cardinality violation is a `400` carrying the reference store's exact message (`multiple matches for labels: many-to-one matching must be explicit …` / `… many-to-many matching not allowed: matching labels must be unique on one side`); a bare `group_left`/`group_right` with no preceding `on`/`ignoring` is a parse-time `400`. Matrix (range) binops apply the vector match independently per step. Note: the reference store returns HTTP `500` for these runtime matching errors while PulsusDB returns `400` (the semantically correct bad-request code); the error bodies agree. Streams-path error series carry both `__error__` and its human-readable `__error_details__` companion (issue #99), byte-exact against the reference where feasible; the metric pipeline-error path is unchanged.

**`and on (…)`, `unless on (…)` and `or on (…)`, worked.** These combine two metric queries by the labels named in `on (…)`. They keep or drop whole series; they never add values together. Two services write JSON lines, all within the last five minutes:

```
{app="checkout"}  {"region":"eu","path":"/pay","status":500}
{app="checkout"}  {"region":"eu","path":"/cart","status":500}
{app="checkout"}  {"region":"us","path":"/pay","status":500}
{app="checkout"}  {"region":"us","path":"/pay","status":200}

{app="payments"}  {"region":"eu","msg":"bank timeout"}
{app="payments"}  {"region":"eu","msg":"bank timeout"}
{app="payments"}  {"region":"ap","msg":"bank timeout"}
{app="payments"}  {"region":"us","msg":"paid"}
```

*Example 1: which checkout errors come from a region where the bank is timing out, and which do not?*

```logql
sum by (region, path) (count_over_time({app="checkout"} | json | status=500 [5m]))
and on (region)
sum by (region) (count_over_time({app="payments"} |= "timeout" | json [5m]))
```

| region | path | value |
|---|---|---|
| eu | /cart | 1 |
| eu | /pay | 1 |

The labels and the value are those of the left side. `eu` has two timeouts on the right, and the answer is still 1. Write `unless on (region)` in place of `and on (region)` for the other errors, the ones with no timeout in their region:

| region | path | value |
|---|---|---|
| us | /pay | 1 |

*Example 2: every region with trouble on either side.*

```logql
sum by (region, path) (count_over_time({app="checkout"} | json | status=500 [5m]))
or on (region)
sum by (region) (count_over_time({app="payments"} |= "timeout" | json [5m]))
```

| region | path | value |
|---|---|---|
| eu | /cart | 1 |
| eu | /pay | 1 |
| us | /pay | 1 |
| ap | | 1 |

Every series of the left side is kept. A series of the right side is added only when its region is not on the left: `ap` is added with its own labels, so it has no `path`, and the right side's `eu` is not.

**Signed numbers (issue #1116).** A number in a label filter or a metric expression may carry a sign (`temperature < -5`, `sum(…) * -1`). A duration filter takes a minus written directly before the duration (`delay < -5s`, not `- 5s` or `+5s`). A size takes no sign. `-0` is read as zero, where the reference reads it as a duration (`label-filter-negative-zero` in docs/benchmarks/logs-differential-ledger.md).

### 2.2 `GET|POST /api/logs/v1/query`

Instant evaluation at `time` (unix s / ns / fractional s / RFC3339 per §2's preamble, default now). `since` is **not** read here and `end < start` cannot apply — an instant query has no range, and both are the reference's own exemptions. Returns `vector` (`result: [{"metric":{...},"value":[<unix_seconds>, "<value>"]}, ...]`) or `streams`, plus `stats`/`explain`/`warnings` per §2.1's shapes. `POST` accepts the same param names as an `application/x-www-form-urlencoded` body (same rationale as `query_range`).

**`variants(...)` and the result-series cap (issue #277).** The 500-series result cap is applied **per variant** for a query whose *root* is `variants(...)`, never to the concatenation — so a three-variant query returning 400 series each is served with 1 200 result series. A variant that breaches the cap is **skipped**: it is removed from the result entirely (never truncated), the remaining variants are served, the status is **`200`**, and the response carries `"warnings":["maximum of series (500) reached for variant (<index>)"]`, one message per skipped variant. `<index>` is the variant's `__variant__` label value, a plain decimal.

The cap is per-variant only at the root. Any other root — including `variants(...) + 1` — takes the ordinary whole-result cap and is rejected with `maximum number of series (500) reached for a single query; …` (note the different wording; the reference has two distinct messages here and so do we), unless the request is tagged as the logs drilldown app's, when it is served cut to 500 series with the partial-results warning (issue #605; the status table below). PulsusDB applies `> 500` uniformly at instant and at range, which serves one case the reference drops; the divergence and its cause are recorded as entry `(d)` in `docs/benchmarks/logs-differential-ledger.md`.

**`sort`/`sort_desc` ordering.** A `sort`/`sort_desc` sets the wire order of the `vector` result — ascending/descending by value, with equal values ordered by label set ascending — **whenever its order reaches the root through order-preserving wrappers**: `label_replace`, a scalar binary operand (`sort(…) * 1`, `1 * sort(…)`), the many side of a vector binary operand (the left side normally, the right side under `group_right`), `and`/`unless`, and `or` when both sides are sorted (issue #406). Everywhere else the response is sorted by label set — including under a vector aggregation such as `sum by (…) (sort(…))` or `topk(k, sort(…))`, and on the non-many side of a vector binop, where the reference's own answer is an unordered map walk that varies between runs. That deliberate difference is registered as `nested-sort-order` in docs/benchmarks/logs-differential-ledger.md.

The tie rule is a PulsusDB determinism pin, not a mirror of the reference, which orders on the value alone through an unstable sort and so specifies no order among equal-valued samples. Registered as `sort-tie-order` in the same ledger. A client must key on the value and the label set, never on a sample's position within a run of equal values.

**An ungrouped instant sum of a count (issue #839).** An instant `sum(count_over_time(…))` or `sum(bytes_over_time(…))` with no grouping, and no stage but line filters the database runs (not `ip(…)`), is at most one statement (none when the time range is empty). Stream resolution runs inside it, so no fingerprint list is held; the scan budget applies.

**`compare(<range>, <selection>)`: what sets some lines apart (issue #873).** It splits the lines of the range into those the selection picks and the rest, counts every label value on both sides, and answers with the values that differ most. This is a function of PulsusDB: the reference answers such a query `400`.

```text
GET /api/logs/v1/query?query=compare({service="checkout"}[10m], level="error")&time=1767191400
```

```json
{"status":"success","data":{"resultType":"vector","result":[
  {"metric":{"__meta_type":"selection","region":"eu-west-1"},"value":[1767191400,"0.84"]},
  {"metric":{"__meta_type":"baseline","region":"eu-west-1"},"value":[1767191400,"0.24"]}]}}
```

84 % of the error lines come from `eu-west-1`, and 24 % of the other lines (the answer is shortened to that one value).

| | |
|---|---|
| The selection | a label filter (`level="error"`, `took > 1s and region="eu"`, `addr=ip("10.0.0.0/8")`) or one line filter (`\|= "bank timeout"`, `\|~ "(?i)refused"`, `!= word("ok")`) |
| What is compared | every stream label, every structured metadata pair and, behind a parser, every field of a line, as the stages before the range leave them. A pair a line is stored with under the name `__error__` is compared like any other, but in a string matcher or in `drop` that name means the mark a filter has set (see below), not the stored pair |
| The share | of the lines on one side, the part that has the value, from 0 to 1. Both series are always there, with `0` where a side has none |
| What is kept | values whose two shares are at least 0.01 apart; at most 10 of one label and 100 in all, those furthest apart. A range query chooses them once, over all its steps |
| The order | an instant answer has the greatest difference first when `compare` is the outermost function. Further out the order is kept where that of `sort` is |
| No answer | when one side has no line. A step of a range query with an empty side has no point |
| Stages in the range | line filters, label filters, `drop`, `keep` and one parser, `json`, `logfmt`, `regexp` or `pattern`. They work in the order written, but line filters run first, wherever they stand. `line_format`, `label_format`, `unpack`, `decolorize`, `unwrap` and a second parser are refused with `400` `compare() reads a line as it is stored: "line_format" cannot be used in it` |
| A number, duration or size in a filter | in the selection a label whose text is none is not picked, and its line is among the rest. In the range the line stays and is marked in `__error__`, as in every query. The texts `inf` and `nan`, a number too large for a 64-bit float, such as `1e400`, and a size with a comma, such as `1,000 KB`, count here as no number, though other queries read them |
| The steps | a range query whose steps cannot be laid out in 64-bit nanoseconds, which takes times at the very ends of the axis or a step of centuries, is refused with `400` `compare() cannot lay its steps over these times` |
| Statements | one for each `compare(…)` in the query, whatever stands around it; none, and an empty answer, where its `offset` moves the window beyond 64-bit nanosecond time. The byte budget and the memory limit apply to it |

**The fields inside a line.** At 14:30 the checkout service is failing, and it writes JSON lines such as `{"status":502,"route":"/pay"}`. What do the requests with a server error have in common?

```logql
compare({service="checkout"} | json [10m], status >= 500)
```

Of 100 lines with a server error and 900 others:

| Label and value | Lines with a server error | Other lines |
|---|---|---|
| `level="error"` | 1 | 0 |
| `level="info"` | 0 | 1 |
| `status="200"` | 0 | 1 |
| `route="/cart"` | 0 | 0.9 |
| `route="/pay"` | 1 | 0.1 |
| `version="2.4.0"` | 0 | 0.9 |
| `version="2.4.1"` | 1 | 0.1 |
| `status="502"` | 0.84 | 0 |
| `region="eu-west-1"` | 0.84 | 0.24 |
| `region="us-east-1"` | 0.16 | 0.76 |
| `status="500"` | 0.16 | 0 |

They are all payments. What a parser takes out of a line is compared like a stored label:

| Written | Fields |
|---|---|
| `\| json` | every field of the line, those inside an object as `user_id`. Lists and `null` are left out |
| `\| json reply="http.status", first="items[0].sku"` | these two |
| `\| logfmt`, `\| logfmt --keep-empty`, `\| logfmt --strict` | every field; those without a value too; none after the first malformed one |
| `\| logfmt code, reply="status"` | these two |
| `\| regexp "(?P<verb>[A-Z]+) (?P<path>[^ ]+)"`, `\| pattern "<verb> <path> <_>"` | the named parts |

Asking for the fields by name costs less than a bare `| json` or `| logfmt`, which count every field of every line.

Two things about a `json` with names are refused with `400`:

- One name for two fields, as in `| json a="x", a="y"`: `compare() needs one field for each name: "a" is asked for twice`.
- A field that is a list or an object: `compare() compares single values, and a field asked for by name holds a list or an object. Ask for a value inside it, or write "| json" without names`. This is seen only while the lines are read, and only on those that reach the parser. `| level="info" | json tags` is answered when no line of that level has a list in `tags`; `|= "x" | json tags` and `| json tags |= "x"` both are when no line with that text has one.

In a few rare lines the labels are not the ones other queries give:

| Line | Other queries | `compare` |
|---|---|---|
| A JSON number with an exponent, `-0`, a fraction of more than 15 digits, a whole number beyond 64 bits | `1e3` is `1000.0` | `1000`. Compare it with a number: `duration_ms > 500` and `duration_ms = 1000` choose the same lines in both, `duration_ms="1000.0"` does not |
| A JSON object given twice under one name, only the second with the field asked for by name | found | an empty label |
| JSON deeper than 127 levels | no field, and `__error__="JSONParserErr"` | the fields |
| A JSON line whose field names, each with its whole path, come to more than 32 MiB | the query fails with `422` | counted, within the memory limit |
| A JSON name with a blank other than a space at either end | the blank is cut off | `_` in its place |
| A JSON name with a blank at either end inside an object, where a label has the name both make: a label `a_b` and `{"a":{"b ":1}}` | `a_b__extracted` | `a_b_extracted` |
| A JSON field without a name inside an object that is named like a label, `{"x":{"":1}}` beside a label `x` | `x__extracted` | `x_extracted` |
| Half a surrogate pair, U+FFFD, or a control character beside an escape, in a `logfmt` value | | another value |
| A field itself named `x_extracted` beside one named `x` that is renamed to it | | the other of the two |

For a table over a whole panel ask an instant query at the end of the panel's time with the panel's length in the brackets, `compare({service="checkout"}[6h], level="error")`; for a chart ask a range query with its step in the brackets, `[1m]` with `step=1m`.

### 2.3 Labels & series

```
GET|POST /api/logs/v1/labels                 ?query=<selector>&start=&end=&since=
GET|POST /api/logs/v1/label/{name}/values    ?query=<selector>&start=&end=&since=
GET|POST /api/logs/v1/series                 ?match[]=<selector>&start=&end=&since=
```

`start`/`end`/`since` default the same way as §2.1, and `end < start` is a `400` on all three. POST accepts the same params as an `application/x-www-form-urlencoded` body (`match[]` repeated for `/series`), and — per §2's preamble — also reads the URL query alongside it. `match[]` selectors are bare LogQL stream selectors (e.g. `{service_name="checkout"}`).

**`match[]` is optional, and so is `match`.** The reference reads both keys, unions them, sorts and dedupes (`ParseSeriesQuery`, `pkg/loghttp/series.go:23-38` @ grafana/loki v3.7.4 `b318f2829f0ae2094ab3a1e90780450e9e4b03be`), and an empty group set is legal: `MatchForSeriesRequest(nil)` returns no error (`pkg/logql/matchers.go:13-26`). So, matching it (issue #406):

- **No `match[]` at all is a `200`** listing every series active in the window — the discovery call, and the first thing a new integration tries. It is bounded by the window, with no result-count or stream-count cap, and it costs two statements rather than the matched path's three (the rollup activity scan, then stream hydration — `log_samples` is never touched).
- **A lone `?match[]={}`** — or `{ }`, after stripping ASCII spaces — means the same thing. The collapse applies only when the deduped set has **exactly one** element: `?match[]={}&match[]={app="a"}` is a `400` on both stores.
- **`?match={app="a"}`** (Prometheus's unbracketed spelling) is read as well, and unions with `match[]`.

**An empty `match[]` is the exception to §2's present-but-empty rule.** These are the only *repeated* parameters here, and the reference reads repeated parameters through `r.Form[...]` rather than `r.Form.Get` (`pkg/loghttp/series.go:23-25`), which keeps `""` as a value instead of collapsing it. So `?match[]=` is an empty **selector** and a `400` parse error — not an absent `match[]` — on both stores, measured 2026-08-09.

Responses: `{"status":"success","data":[...]}` — `labels`/`label/{name}/values` return an array of strings, `series` returns an array of label maps (sorted for a deterministic response). With `X-Pulsus-Explain: 1`, `explain` (the §2.1 shape, `routing` always `null`) is added as a **top-level sibling of `data`** (not nested under it — these responses' `data` is an array, not an object). **The answer is bounded at 100,000 entries** on `/labels`, `/label/{name}/values` and `/detected_labels`: past it, the first 100,000 in ascending byte order are returned and the body gains `"warnings":["results truncated due to limit"]` after the array. The reference returns every value.

`/label/{name}/values` accepts `GET|POST` from issue #406 Part B2 (the reference registers it `Methods("GET","POST")`, `pkg/loki/modules.go:687` @ v3.7.4 `b318f282`).

**`query=` narrows `/labels` and `/label/{name}/values` (issue #482).** It is **optional and matchers only**, with exactly the acceptance and the error text §2.6.2's `/detected_labels` has — the three share one parse seam, so they cannot drift apart:

| `query` | Behaviour |
|---------|-----------|
| absent, or present but empty | the unscoped form — every label/value of every stream active in the window, byte-identical to what these two endpoints answered before |
| a stream selector | the same index scan restricted to the streams the selector matches, in the same statement. `/labels` returns the union of those streams' label names; `/label/{name}/values` returns `name`'s distinct values on those streams — a key present in the store but absent from every matched stream yields `[]` |
| a selector matching no stream | `{"status":"success","data":[]}` |
| a pipeline stage, or a metric expression, or unparseable text | `400`, the bare `text/plain` parse error of §2.3's error table |

**Every request to these two routes and to `/detected_labels` is one statement**, scoped or not: the selector's stage-1 resolution is nested inside the activity read, so the rollup is read by primary-key point ranges for the matched streams. No stream count caps these three routes — the answer is label names or values, not streams; `reader.logql_scan_budget_bytes` bounds the one statement, its subqueries included.

The accept surface moved with it: `?query=<garbage>` on these two routes was a silent `200` with the full label set and is now a `400`.

**All three answer the requested window, not the month containing it (issue #399).** `log_streams_idx` carries no time column, so `[start, end]` is applied as a semi-join against the log rollup (`log_metrics_<res>`) — `fingerprint GLOBAL IN (SELECT fingerprint FROM log_metrics_5s WHERE bucket_ns >= … AND bucket_ns <= … GROUP BY fingerprint)` — alongside the month predicate, which stays where it is as the partition-pruning bound. `GLOBAL` computes the set once over every shard: a stream's index rows and its rollup rows can be on different shards. A stream with no log line in the window is absent from all three answers. `/series` applies it as its own statement to the union of its selectors' streams, and does not send it when every selector's streams were already narrowed to the window (issue #1025, under Errors below).

The lower bound is the rollup **bucket containing** `start`, not `start` itself (the rollup stores `bucket_ns = intDiv(timestamp_ns, res) * res`), so the filter can over-include by at most one rollup resolution — 5s by default — at each edge, and can never drop a stream with a line in the window. The reference is looser here, not tighter: its `/labels` and `/label/{name}/values` ignore `from`/`through` entirely and are bounded only by which index files overlap the window, while its `/series` is chunk-granular. Registered as `detected-labels-window-scoped-to-rollup-bucket` in `docs/benchmarks/logs-differential-ledger.md`.

Because the rollup read is window-proportional, a very broad **unscoped** window on `/labels` or `/label/{name}/values` can exhaust `reader.logql_scan_budget_bytes` and answer `422 query_too_broad` where it previously answered `200`. The work is window-proportional, which is the correct direction — and a `query=` selector is now the way to narrow it (above).

**A stream is listed when its registration is stored and it passes the activity rule above** ("All three answer the requested window": a log line in a rollup bucket the window reaches, whose lower bound is rounded down to a bucket edge). A log push carries a registration for each of its streams that its writer does not hold, and the writer holds one from the commit of the insert that carried it. It drops every one it holds when one of its log inserts ends without a commit, once an hour, and at a restart; a stream needs a registration of its own in each UTC month; and the writer holds at most 1,000,000, dropping the least recently used. So a stream whose registration was not stored — its push was answered `500`, or `503` on §1.1's routes, after part of it was stored (§1.0), or the stream tables lost rows while the writer ran — is registered again by the first push its writer admits after one of those, unless an insert that committed in between already stored that stream's registration.

#### Errors (§2.1-2.3)

Every error a §2 **handler** writes — every row of the table below — is a
**bare `text/plain` body**: the message and nothing else, no JSON, no
keys, no trailing newline, under `Content-Type: text/plain; charset=utf-8`
and `X-Content-Type-Options: nosniff`. That **container** matches the
reference (the message prose does not always — see the cosmetic
divergence below), which writes all of these through one function
(`pkg/util/server/error.go:46-52` @ grafana/loki v3.7.4: two header sets,
`WriteHeader(status)`, then `fmt.Fprint(w, err.Error())`). Issue #264
replaced PulsusDB's earlier `{"status","errorType","error","position"?}`
envelope with it; a parse error's byte offset now travels inside the
message, as the reference's line/column does.

**Scope of that claim: handler-written errors only.** Rejections made
*above* the handlers — the router's own `404`/`405`, and the server-wide
request-deadline layer's `408` — are not written by this container. They diverge
from the reference, they are pre-existing, and #264 neither changed nor
covers them.

The status code is the whole machine-readable classification — there is no
`errorType` field on this surface (the reference has none either).

The other two query surfaces were checked against their own references
rather than made symmetric with this one, and they landed differently:

- **§3 (metrics) keeps a JSON envelope, and matches its reference.**
  Upstream Prometheus writes every API error as `application/json`
  carrying exactly `{status, errorType, error}` — `respondError`,
  `web/api/v1/api.go:2200-2230`, read at
  `vendor/github.com/prometheus/prometheus/` @ grafana/loki v3.7.4. Making
  §3 plain text to match §2 would have *created* a divergence.
- **§4 (traces) writes plain text too, since issue #384 — but not this
  container.** Tempo's user-facing `/api/*` query routes are served by its
  query frontend (`cmd/tempo/app/modules.go:500-512` @ tempo v3.0.2),
  whose 4xx rejections are `*http.Response` values with a nil `Header`
  map, copied out verbatim by `modules/frontend/handler.go:113-116`. So
  §4 sets **no** `X-Content-Type-Options`, where this section's writer
  does. The trailing byte, which is what separates §2's writer from
  `/loki/api/v1/push`'s, is the same on both (neither writes one) — so
  the two surfaces agree on the terminator and disagree on the header,
  and neither expectation may be reused for the other. See §4's own
  errors note.

The three surfaces have never shared an error writer in PulsusDB, so
changing §2 changed only §2.

**"Plain text" is not one contract.** `POST /loki/api/v1/push` (§8.2)
also answers plain text, but **LF-terminated** — its reference binds a
different writer (`http.Error` -> `fmt.Fprintln`, issue #374) from the
one above (`fmt.Fprint`). The query surface terminates nothing; the push
surface always terminates. Do not carry a trailing-byte expectation from
one to the other.

| Cause | HTTP |
|-------|------|
| Malformed params, malformed LogQL, empty/contradictory matchers, invalid `step` | `400` |
| LogQL query text of **131,072 bytes or more** (`pulsus_logql::MAX_QUERY_BYTES`, an exclusive maximum — the longest accepted query is **131,071 bytes**; the reference's `maxInputSize` at grafana/loki v3.7.4 `pkg/logql/syntax/parser.go:42`, enforced `>=` at `:86`; applies at every LogQL parse, incl. per `match[]` value and `/tail`) | `400` |
| LogQL nesting past **64 levels** (`MAX_DEPTH`, `crates/pulsus-logql/src/error.rs:24`) or label-filter parenthesis nesting past **91** (`LABEL_FILTER_MAX_DEPTH`, `:43`), body `query nesting exceeds the N level limit`. The reference has no such bound — accepted divergence, below | `400` |
| Pipeline/plan rejection (bad regex — **including an uncompilable pushed-down line-filter or stream-matcher regex, since #240** — bad parser expression, unwrap-arity, …) | `400` |
| Query rejected as too broad (scan budget exceeded) | `422` |
| Metric result over **500 series** (`max_query_series`, the reference's own threshold and `> cap` test, applied to the FINAL result — never to scanned or inner-aggregation groups). The body is the reference's, verbatim, with no prefix. A request whose `X-Query-Tags` carries `Source=grafana-lokiexplore-app` (the reference's parse: split on `,`, then `=`, key and value compared ignoring case) is served instead: `200`, 500 series, and the warning `maximum number of series (500) reached for a single query; returning partial results` (issue #605). The 500 are the reference's where it defines them: for an instant query ending in `sort`/`sort_desc`, the first 500 in that order; for a range query whose root is an ungrouped `sort`/`sort_desc`, the first 500 by the step each series first appears at, then by its value there. Otherwise the reference's choice follows its evaluation order, and PulsusDB keeps the first 500 by label set, a range query's admitted step by step. A range answer stops at the step where the cap is reached, as the reference's walk does; the reference also splits a range query by hour, and that merge is not reproduced. A header value holding non-ASCII bytes is not recognised (the reference replaces those bytes and can still match a later piece). Two more documented limits, for queries the drilldown app does not send: a range query whose root wraps the sort in an operator, such as `sort_desc(…) * 1`, keeps the first 500 by step and label set where the reference keeps each step's sorted order; and a range query whose `label_replace` maps more than 500 of one step's series onto one label set answers that one series whole with no warning, where the reference cuts the step's 600 samples to 500 before they merge and answers 500 points with the warning. | `400` |
| Metric evaluation over **12,000,000 result point-slots** or over the post-aggregation byte bound **`MAX_POST_AGG_BYTES` (8 GiB)** — both charged BEFORE the allocation they guard, so an over-wide query is a clean refusal rather than an OOM. The byte bound is a registered divergence with no reference equivalent (it evaluates step-ordered and never materialises the inner matrix); its `by(...)` and `group_left/right(include)` amplifier thresholds are in `docs/benchmarks/logs-differential-ledger.md` §"Issue #236" (d)/(e) | `422` |
| ClickHouse read timed out | `504` |
| Unclassified ClickHouse/internal failure | `500` |

**No LogQL query is refused for the number of streams it matches (issue #1025).** When a selector matches more than 100,000 streams of the month (`DEFAULT_NARROW_ABOVE_STREAMS`), the route reads only the streams with a log line in the window its reads cover: the log, metric and `variants` queries, `/index/stats`, `/index/volume`, `/patterns`, `/detected_fields`, `/detected_field/{name}/values`, each `/series` selector and each tail poll. That costs one more statement, the stream index read again inside the rollup's activity read, named `stage1_active_streams` in the `X-Pulsus-Explain` trace. At or under 100,000 the statements are unchanged. A metric query's window starts at `start` minus its range and offset; a tail poll's is the poll's own.

The `422` rows are a **status** divergence and are unchanged by #264's
container change: the reference's classifier
(`pkg/util/server/error.go:54-131` @ grafana/loki v3.7.4) maps every LogQL
error class it names — parse, pipeline, limit, interval-limit, blocked,
matchers-only, unsupported-instant-syntax — to `400`, and returns `422`
for none of them.

LogQL rejection **bodies** carry the bare reason with no PulsusDB prefix
(issue #240); where a body has a reference counterpart it is byte-identical
and corpus-gated. PulsusDB does **not** reproduce the reference's
`parse error : …` / `stage '…' :` envelope wording (accepted cosmetic
divergence, owner-ruled: status, container and accept/reject decision must
match; message prose need not). The WebSocket close frame truncates reasons
at 123 bytes. The LogQL corpus runner did not execute the line filters
the planner pushes into SQL, so no corpus row could gate them; issue #278
closed that, and the corpus now carries rows on that path.

**Transport bound on the query-text cap (#279).** The 131,072-byte row
above is reachable only where the query arrives in a **POST form body**,
on one of the eight routes that **both take a query parameter and accept
a POST form body**: `/query`, `/query_range`, `/series` (per `match[]`),
`/detected_labels`, `/detected_fields`, and — since issue #406 Part B2
added `POST` to them — `/stats`, `/volume` and `/patterns`, each on both
the native and `/loki/api/v1` prefixes
(`crates/pulsus-server/src/logs_api/mod.rs:57-95,129-175`; all three of
the late additions reach the cap through the same `parse_logql` seam).
That set is narrower than "the `GET|POST` form routes", of which there
are ten: `/labels` and `/label/{name}/values` are `GET|POST`
form-encoded too but accept no `query` parameter (only `start`/`end`, per
the route table above), so no query of any length reaches the cap through
them. Our HTTP stack caps the whole request-target at
**65,534 bytes** (`http::Uri`), so
on any GET a request-target past that is answered `414 URI Too Long` with
an empty body by hyper, before routing — never the `400`
envelope above.
That ceiling is below the cap, so it also blocks legitimate sub-cap
queries above roughly 65.5 KB, and it applies to every route alike —
it is charged on the request-target, not on any one parameter, so a
`GET` to `/tail`, `/stats`, `/volume`, `/patterns`,
`/label/{name}/values` or `/index/*` meets it exactly as `/query` does.
The reference serves such GETs; measured divergence and re-derivation in
docs/benchmarks/logs-differential-ledger.md
(`get-request-target-uri-bound`).

**Accepted divergence — the GET request-target bound (issue #296, closed
2026-08-11 with no code change).** The 65,534-byte ceiling is neither a
PulsusDB choice nor configurable: the `http` crate packs a `Uri`'s
component offsets into 16-bit fields, so its hard maximum is
`u16::MAX - 1` (`http-1.4.2/src/uri/mod.rs:145`, refused at parse at
`:296`), and that type sits under the whole HTTP stack — raising it means
not using it. The reference sets no equivalent bound (no `MaxHeaderBytes`
anywhere in grafana/loki @ v3.7.4 `b318f282`), so it inherits Go's 1 MB
`DefaultMaxHeaderBytes`. It is **accepted rather than fixed because no
deployed path reaches it**: every layer in front of the database cuts
first — nginx at a 4 KB request line, Apache httpd at 8 KB, Chrome at
32 KiB, all below ours, against the reference's 1 MB (the ceilings
recorded in issue #296's closing comment). A browser-originated query is
capped before it leaves the client and a proxied one an order of
magnitude below our limit, so what remains is a non-browser client
talking straight to the database — and that client has a carrier: since
issue #406 Part B2 **every query-carrying log route accepts a POST form
body** (`crates/pulsus-server/src/logs_api/mod.rs:57-95,129-175`), where
the 131,071-byte text cap is the only bound. The sole exception is
`/tail`, which is `GET`-only here and effectively `GET`-only there too (a
POST cannot carry a WebSocket handshake; the reference's `POST`
registration is nominal and it answers `400` to one — measured
2026-08-10, `crates/pulsus-server/src/logs_api/mod.rs:149-154`). Reopen if a client turns up that can only
`GET` and needs more than ~65.5 KB of request-target.

**Accepted divergence — LogQL nesting depth (issue #256, closed
2026-08-11 with no code change).** The nesting row above refuses at 64
and 91 levels; the reference serves far deeper, probed to
20,000. Exactly three shapes consume that depth — nested aggregations
(`sum(sum(… sum(count_over_time({app="x"}[5m])) …))`), nested parentheses
(`((((… ))))`), and label-filter parentheses
(`{app="x"} | ((((… (status="500") …))))`, the 91 limit). **A long binary
chain does not**: `parse_binary_expr`
(`crates/pulsus-logql/src/parser.rs:425-445`) loops over same-precedence
operands and recurses only on a right operand at *higher* precedence, so
`a + b + c + …` over fifty series stays shallow. That is why this is
accepted — the machine sources that emit LogQL at scale (dashboard
templating, query builders, recording-rule expansion) generate long
chains, not 65-deep aggregations, and **the 20,000 is a probe result
rather than any client's requirement**. Raising the limit would also be a
regression today: after issue #272 converted the LogQL AST/plan walks to
iterative form the parser's own recursive descent is still what this
guard bounds (`crates/pulsus-logql/src/error.rs:16-23`), and the
equivalent walks on the other query languages are issue #262, open and
not scheduled — so a higher ceiling trades a clean `400` for a stack
abort until that work lands. This is the same pragmatism as the five-year
LogQL time-range cap: where the reference attempts something no real
client sends, we answer `400`. Reopen if a query generator emitting
nested aggregations or bracket chains at this depth turns up.

### 2.4 `GET /api/logs/v1/tail` (WebSocket)

| Param | Notes |
|-------|-------|
| `query` | LogQL log stream query (selector + pipeline, evaluated by the same engine as §2.1); metric queries are rejected `400` |
| `limit` | cap on entries per frame (default 100; values above `PULSUS_TAIL_MAX_FETCH_LIMIT` are silently clamped) |
| `start` | starting timestamp (ns), default now − 1h |
| `delay_for` | seconds to delay to tolerate late arrivals (default 0; values above `PULSUS_TAIL_MAX_DELAY` — 5s — are clamped) |

`/tail` also **accepts a `regexp` parameter and ignores it.** That is not a gap: the reference reads it (`pkg/loghttp/tail.go:84` @ grafana/loki v3.7.4 `b318f282`) only after having already built `Plan.AST` from the pre-rewrite query (`:73-81`), and its tailer dispatches on `Plan` (`pkg/querier/tail/querier.go:71-94`) — measured 2026-08-10, byte-identical 10,571-byte first frames with and without it. There is no behaviour to match, so there is no divergence to register; use an inline `|~ "..."` line filter in `query`, which both stores honour.

**Object granularity: one stream object per entry.** A frame carries one `{"stream":{...},"values":[["<ns>","<line>"]]}` object per *entry*, not per label set — two entries of the same stream come back as two objects with the identical `stream` map, and a third stream's entry between them in time sits between them on the wire. Objects are ordered by `(timestamp_ns, labels_json, fingerprint, entry_index)`. That order is within a frame. Across frames each stream's entries arrive in timestamp order; entries of different streams can arrive out of time order when a stream becomes readable late (see Delivery below). This differs from §2.1's query response, which packs a stream's entries into one object, and the difference is deliberate: the reference behaves the same way on each of the two routes (`pkg/querier/tail/tail.go:114-125` @ grafana/loki v3.7.4 `b318f282` appends one `logproto.Stream` per entry with no grouping), and a tail consumer that walks objects first and values second renders packed frames' lines out of chronological order. **Equal timestamps within one stream are not reference-parity**: the reference keeps the order the entries were appended in, we order by the storage key, and we store no ordinal — the standing `timestamp-tie-order` divergence, so our order is deterministic but not theirs. **Cost:** splitting repeats the label map once per entry, `(entries − streams) × (len(labels_json) + 14)` bytes on a surface that buffers the whole frame; `PULSUS_TAIL_MAX_FETCH_LIMIT` bounds the entries in one frame and is the operator's knob for it.

Frames: `{"streams":[...],"dropped_entries":[{"labels":{...},"timestamp":"<ns>"}],"dropped_total":<n>}`. Slow consumers get the **oldest** undelivered frames evicted and reported, never unbounded buffering: `dropped_entries` is a bounded representative sample (at most `PULSUS_TAIL_MAX_ENTRIES_PER_FRAME` rows), and `dropped_total` — a PulsusDB **additive** field next to the reference frame shape; clients that don't know it ignore the extra key — carries the *exact* cumulative count dropped since the previous frame (`0` on a normal frame). Exceeding `PULSUS_TAIL_MAX_CONNECTIONS` concurrent tail connections rejects the next one `429` before the upgrade.

**How a connection ends.** Frames already queued are handled by the first case that applies:
- if the client has closed the connection, or a send failed or took longer than `PULSUS_TAIL_SEND_TIMEOUT`, no more data frames are sent;
- otherwise, if the server is shutting down, queued data frames are sent until a deadline 250 ms after the shutdown reached the connection; the deadline is checked before every socket operation, so no new step starts after it, and a step already running when it passes finishes or fails on its own;
- otherwise, if the tail ends with an error, every data frame still queued for the connection when the error is reached is sent; the entries in frames evicted earlier because the client read slowly are counted in `dropped_total`, and some of them may appear in the bounded `dropped_entries` sample, as above, before the close frame.

The server then tries to send a close frame, until a deadline 250 ms later, and sends nothing after it; that deadline is checked before every socket operation, so no new step starts after it, and a step already running when it passes finishes or fails on its own. The close frame may not arrive, if that send fails or does not finish in time. After an error the close frame carries the error. If the connection has to stop after a data frame was handed to the socket and before it is known to be fully written (none, some or all of its bytes may have gone out), the server closes the connection without a close frame, since sending one would first write the rest of that data frame.

Delivery: tail polls ClickHouse (there is no push channel) with a deterministic composite keyset cursor — `(timestamp_ns, fingerprint, cityHash64(body))` plus an occurrence count — catching up over a backlog one `PULSUS_TAIL_CATCHUP_SLICE` window per query: every query that reads lines reads at most one such window. One query reads only timestamps and spans more: when a stream becomes readable late, it finds where that stream's lines begin between `start` and the tail's position. Every row from `start` forward is delivered **exactly once**, including timestamp tie groups split across fetch pages and byte-identical duplicate lines inside a scanned window. **Order is per stream:** each stream's entries arrive in timestamp order. **A stream's lines are sent once its labels are readable.** The labels are stored by the same push in tables of their own, which can become readable after the lines do — a moment later on one server, and later on a replica that has not yet copied them. When a stream's labels become readable, the tail reads that stream's lines from `start` up to its current position and sends them, exactly once and in order, before that stream's newer entries; they arrive after newer entries of other streams, which wait while they are read. If none of the stream's lines below the tail's position is readable yet, the tail checks again, at most once per `PULSUS_TAIL_POLL_INTERVAL`, for up to 60 seconds from when its labels were read. No query for its earlier lines starts after those 60 seconds; a query already running then finishes, within the configured query timeout, and its lines are sent. After that the stream is read from the tail's position on, and its earlier lines that no query started within those 60 seconds read are not delivered. A stream whose index entry becomes readable only after the tail has moved more than one hour of cursor time (the line timestamps the tail has moved through) past that entry's month is found by a full recheck the tail runs once per hour of cursor time, so it can be sent up to one hour of cursor time later, plus the time the tail spends in queries and catch-ups, during which its cursor does not move. A stream whose labels never become readable is not sent, and §2.1 does not return its lines either; the tail does not wait for it. Documented limitation: an entry arriving later than `delay_for` at an already-scanned position — at or below the cursor/watermark, e.g. a late byte-identical duplicate of an already-delivered same-nanosecond line — is genuinely late and is not delivered.

### 2.5 `GET|POST /api/logs/v1/stats`

`?query={selector}&start=&end=&since=` → `{"streams":N,"chunks":N,"entries":N,"bytes":N}`. `GET|POST` since issue #406 Part B2 (the reference registers `/loki/api/v1/index/stats` `Methods("GET","POST")`, `pkg/loki/modules.go:690` @ v3.7.4 `b318f282`); `end < start` is `400`. `query` accepts a stream selector plus optional line filters; anything else (parsers, formats, label filters, metric queries) is rejected `400`. `chunks` is a **partition-count proxy**: the selector-scoped distinct count of partition dates touched, not a physical MergeTree part count (per-part fidelity, if ever demanded, routes to the scale-validation milestone). Without a line filter the counters are served from the rollup with zero body reads (entries/bytes are 5s-bucket-granular at window edges, the same rollup-routing caveat as `count_over_time`); a line filter forces an exact `log_samples` scan. With `X-Pulsus-Explain: 1`, `explain` (the §2.1 shape) is added as a sibling key of the four counters.

### 2.6 Drilldown (M7)

```
GET|POST /api/logs/v1/volume             ?query=&start=&end=&since=&limit=&targetLabels=&aggregateBy=
GET|POST /api/logs/v1/detected_labels    ?query=&start=&end=&since=
GET|POST /api/logs/v1/detected_fields    ?query=&start=&end=&since=&line_limit=&limit=
GET|POST /api/logs/v1/detected_field/{name}/values
                                         ?query=&start=&end=&since=&line_limit=&limit=
GET|POST /api/logs/v1/patterns           ?query=&start=&end=&since=&step=
```

#### 2.6.1 `GET|POST /api/logs/v1/volume`

Per-label-set log byte volumes over `[start, end]` — the drilldown UI's "which streams are loud" aggregation. `GET|POST` since issue #406 Part B2 (the reference registers it `Methods("GET","POST")`, `pkg/loki/modules.go:691` @ v3.7.4 `b318f282`). Served **entirely from the 5s rollup with zero body reads** — the endpoint accepts a matchers-only selector, so unlike §2.5 there is no raw fallback at all.

| Param | Notes |
|-------|-------|
| `query` | LogQL **stream selector, matchers only** — required. ANY pipeline stage is rejected `400` (line filters included, unlike §2.5: the rollup is body-content-blind and volume has no raw scan to fall back on), as are metric queries. The match-all `{}` is rejected `400` (a selector needs a matcher that does not match the empty string, §2; the reference accepts `{}` here — documented deviation; `targetLabels` remains fully usable with any non-empty selector, e.g. `{env=~".+"}`) |
| `start`, `end`, `since` | §2's timestamp rules; default `end = now`, `start = min(end, now) - since`, `since = 1h`. `end < start` is `400` |
| `limit` | top-N entries kept **after** the bytes-desc sort. Absent **or `0`** → 100 (the reference resets an explicit 0 to its default); above 5000 → `400`, never clamped. This 5000 is the volume route's own maximum: it counts groups, not log lines |
| `aggregateBy` | `series` (default): group by the matched label **pairs**. `labels`: group by bare label **names** — each entry's metric is `{"<name>":""}` (the reference's empty-value shape) |
| `targetLabels` | comma-separated label names re-keying the aggregation. When supplied, entries key on these names alone (both modes); each target with no matcher of its name in the selector is injected as `name=~".+"` before planning, so negative-only or unrelated selectors still resolve target-keyed streams. **Bounded** (documented deviation — the reference has no caps; same defensive 400-not-clamp posture as `limit`): at most **32** names post-dedupe, each at most **256** bytes (post-percent-decode) — oversized requests are rejected `400` in pure param parsing, before any planning or SQL |

Without `targetLabels`, the aggregation keys on the selector's **own matcher names** — every operator, including `!=`/`!~` (so `{env!="dev"}` keys results by each stream's `env` value); a stream lacking a keyed label omits that pair from its key, and a stream matching none of the names groups under `{}`.

Response `200`: the §2.2 vector envelope evaluated at `end` — `{"status":"success","data":{"resultType":"vector","result":[{"metric":{...},"value":[<end_unix_seconds>,"<bytes>"]},...],"stats":{"series":N}}}`. **Result order is bytes-desc (tie-break: label set asc), truncated to `limit` — NOT label-sorted** (the top-N presentation is the contract; deliberately different from §2.2's label-sorted vectors). `stats` is a PulsusDB-additive key (same clients-ignore-extras precedent as §2.4's `dropped_total`). `bytes` is the sum of line-body bytes (the same basis as §2.5's `bytes`), 5s-bucket-granular at window edges (the same rollup caveat as §2.5/`count_over_time`). With `X-Pulsus-Explain: 1`, `data.explain` (the §2.1 shape) is added — its `volume_read` stage always targets `log_metrics_5s`.

Errors: `400` (missing/malformed `query`, metric query, any pipeline stage, invalid `aggregateBy`/`limit`, oversized `targetLabels`, `end < start`), `422`, and `503`/`504`/`500` per §2.3's table.

#### 2.6.2 `GET|POST /api/logs/v1/detected_labels`

Indexed stream labels with exact per-key value cardinalities — the drilldown UI's label picker. **Reads the stream index (`log_streams_idx`) and the log rollup (`log_metrics_<res>`), never `log_samples`**, in one server-side aggregation: the index scan stays month-partition-pruned with one row per distinct key crossing the network (never one per value), and the request's own `[start, end]` arrives as the §2.3 activity semi-join over the rollup, which the server reads in time order through its `by_time` projection, or by its primary key where that reads less. Before issue #399 the only time bound was the month, so a one-hour request was answered from the whole calendar month; the lower bound now floors to the rollup bucket containing `start` (≤ one rollup resolution, 5s by default, of over-inclusion per edge — see §2.3). Structured metadata is deliberately absent (it never enters the stream index — matching the reference, whose detected-labels reads only the label index). `GET|POST` form-encoded (the §2.3 `/labels` precedent; a documented deviation from this section's earlier GET-only sketch, ratified on issue #170).

| Param | Notes |
|-------|-------|
| `query` | **optional, matchers only** — absent or empty is the unscoped form (every stream in the window, matching the reference's empty-string handling); when present, stage-1 resolution scopes the same aggregation, nested in the activity read as on `/labels` (§2.3). A pipeline stage or metric expression is a `400` parse error carrying `position` (the selector-only grammar rejects it) |
| `start`, `end` | ns / RFC3339; default `end = now`, `start = end - 1h` (§2.1) |

Relevance filter (reference-pinned): labels named `cluster`/`namespace`/`instance`/`pod` are always kept; any other label is dropped iff **every** one of its values parses as a float or a UUID (all four `uuid.Parse` forms — hyphenated, `urn:uuid:`-prefixed, `{hyphenated}`, bare 32-hex — case-insensitive). The float test is ClickHouse `toFloat64OrNull` (single SQL implementation, no Rust twin to drift); margins vs Go `ParseFloat` (hex floats like `0x1p-2`, underscore literals) are accepted, documented divergences.

Response `200`: `{"detectedLabels":[{"label":"…","cardinality":N},…]}`, sorted by label. Documented divergences from the reference, all deliberate: `cardinality` is **exact** (`uniqExact`) rather than a hyperloglog estimate — the registered `detected-cardinality-exact-not-estimated` ledger entry, which states the agreement threshold as what it is, a property of the **value strings** rather than a number of distinct values, and carries the audit this endpoint's cardinality was given (issue #261: staying exact is measurably *cheaper* than reproducing the reference's estimate, which has no ClickHouse-side equivalent and would mean shipping every distinct value out to the coordinator to hash); the top-level key is always present (never omitted when empty); deterministic label-sorted order vs Go map order. Bounded and marked as §2.3's discovery answers are, counted in keys before the relevance filter. With `X-Pulsus-Explain: 1`, `explain` (the §2.1 shape) is added as a sibling key — its `detected_labels` stage always targets `log_streams_idx`, with the configured `log_metrics_<res>` rollup named inside the activity semi-join.

**Parity, not a divergence — no `sketch` key.** This was listed above as a deliberate divergence until issue #261; it never was one. The reference does not emit `sketch` on its HTTP surface at all: `/loki/api/v1/detected_labels` is routed to the query-frontend handler in every deployment shape (`pkg/loki/modules.go:1368` @ `grafana/loki` v3.7.4 = `b318f2829f0ae2094ab3a1e90780450e9e4b03be`), and that tripperware's last stage, `NewDetectedLabelsCardinalityFilter`, rebuilds every entry as `&logproto.DetectedLabel{Label: …, Cardinality: …}` — dropping the sketch unconditionally (`pkg/querier/queryrange/roundtrip.go:347-370`, the rebuild at `:365`); the field is `json:"sketch,omitempty"` in any case (`pkg/logproto/logproto.pb.go:3054`). Measured 2026-08-08 against `grafana/loki:3.7.4`, whose body carries only `label` and `cardinality` per entry. Recording it as a divergence overstated what we differ on; it is recorded here as parity so the next reader does not defend a difference that does not exist.

An over-broad `/detected_labels` that exhausts ClickHouse's memory currently answers `500` rather than the `422` the too-broad family uses. That is a whole-LogQL-read-path gap, not this endpoint's — it is issue #398, with the measurement in the ledger's memory bullet.

Errors: `400` (malformed/piped `query`), `422`, and `503`/`504`/`500` per §2.3's table.

#### 2.6.3 `GET|POST /api/logs/v1/detected_fields`

Per-entry **fields** detected from a bounded sample of matching log entries: structured-metadata keys (no parser attribution), the query pipeline's own extracted labels, and automatic json-first/logfmt-fallback parsing of each (post-pipeline) line — a parser counts as successful only when it sets no `__error__`. `GET|POST` form-encoded.

| Param | Notes |
|-------|-------|
| `query` | **required** — a full LogQL log-selector expression including pipeline stages; metric queries are rejected `400` |
| `start`, `end` | ns / RFC3339; §2.1 defaults |
| `line_limit` | entries sampled — the **entry** axis. Absent **or empty** → 100, or the setting if it is lower. Non-positive or outside the accepted integer set → `400`. That set is an optional `+`/`-` then ASCII digits only — no surrounding whitespace, underscores, radix prefixes or exponents — with the value fitting an `i64`, which is exactly Go `strconv.Atoi`'s set on a 64-bit platform; greater than `reader.logql_max_entries_limit` (default 5000) → `400` in the same words as §2.1's `limit` — refused outright, never clamped and never saturated, at any magnitude. The default is the reference's own (`validation.max-entries-limit`), enforced there by `validateMaxEntriesLimits` (`pkg/querier/queryrange/limits.go`) from the detected-fields handler. Above 2^32 the reference's unchecked `uint32()` cast wraps back into its legal range and it accepts where we go on refusing — recorded in `detected-fields-limit-saturates-not-wraps` |
| `limit` (legacy alias `field_limit`) | max distinct field **names** — a different axis from §2.1's `limit`, with **no ceiling**: any positive value is accepted, as on the reference. First-seen wins; later names are skipped entirely. `limit` is read first, then the alias, and a **present-but-empty** value on either counts as absent (default 1000). Non-positive or outside the accepted integer set → `400`. That set is an optional `+`/`-` then ASCII digits only — no surrounding whitespace, underscores, radix prefixes or exponents — with the value fitting an `i64`, which is exactly Go `strconv.Atoi`'s set on a 64-bit platform. Above `u32::MAX` PulsusDB **saturates** at `u32::MAX` where the reference's unchecked `uint32()` cast wraps and returns *fewer* fields for a larger limit — a deliberate divergence, `detected-fields-limit-saturates-not-wraps` in docs/benchmarks/logs-differential-ledger.md. What actually bounds the response is the retention model below, not this parameter |
| `step`, `since` | accepted and **ignored** (documented deviation: the reference validates `step` only as a shared-codec artifact and neither param affects detection) |

Sampling contract (issue #170 plan v2): the sample is up to `line_limit` **post-pipeline matching** entries, newest first. With no in-engine dropping stage (a bare selector, line filters, non-dropping transforms — the dominant drilldown shape) one index-served `LIMIT line_limit` scan is provably that sample (line-filter pushdown carries the exact predicate). A dropping stage (a label filter, or a line filter after `line_format`) engages the §2.1 fetch-until-limit keyset paging — **with the same exception (issue #544): an equality or inequality over a structured-metadata name is in the statement, so the single `LIMIT line_limit` scan is provably the sample for it too, and the paging route serves it again on the two fallbacks — rendered fragments over `MAX_METADATA_FRAGMENT_BYTES`, and a selected stream carrying both the filter's name and that name without its `_extracted` suffix as labels** under the **same byte scan budget an equivalent `/query_range` would pay** (`reader.logql_scan_budget_bytes`), so matches occurring long after the first `line_limit` raw rows are still found. Pages stream row by row (issue #244): if the budget is spent mid-paging — including **mid-page**; the accumulated prefix is a prefix of the newest-first sampled row sequence and is **not** required to align with a page boundary — the response returns the fields found so far and adds the additive `"pulsus_partial": true` key, **omitted** on complete responses (the §2.1 `stats.pulsus_partial` convention), so complete responses stay byte-identical to the reference shape. A `ScanBudgetBytes` overflow while draining the **first** page is `422` regardless of how many rows were already delivered — the prefix is discarded with the request (the pre-#244 contract, preserved).

Retention model (issue #244): everything the accumulator **retains** — distinct value strings and admitted field names — is charged against a server-side per-request byte ceiling (`MAX_DETECTED_FIELD_BYTES`, 64 MiB, the house per-query retained-state magnitude) **before** each retaining allocation. A refused charge **freezes that field's value set and keeps serving** — the type still re-detects and parsers still attribute; the request is never rejected — and the response carries the same additive `"pulsus_partial": true` key (its meaning is therefore "budget-truncated sampling **or** a retention-capped cardinality"). The reference has no analogous bound because it retains no value bytes at all — its per-field state is a p14 HyperLogLog sketch.

Type detection: `type` ∈ `string`\|`int`\|`float`\|`boolean`\|`duration`\|`bytes`, detected in the reference's pinned order int → float → boolean → duration → bytes → string, re-detected per observation (the last sampled entry wins). Duration/bytes reuse the §2.1 label-filter unit parsers; margins vs the reference (Go hex/underscore float literals; `d`/`w` duration suffixes accepted here but not by Go's `time.ParseDuration`; spaced byte quantities like `"42 MB"` accepted there but not here) are accepted, documented divergences.

Response `200`: `{"fields":[{"label":"…","type":"…","cardinality":N,"parsers":["json"|"logfmt",…],"jsonPath":["…",…]},…],"limit":N}`. The zero-field body is byte-exact against the reference, and so is every per-field object *against the reference's single-response path* — with two deliberate exceptions, both ledgered: the **array order** (first bullet) and **`jsonPath` on a sharded reference** (second bullet).

- `fields` is **sorted by label, ascending**. The reference emits it in Go map iteration order at both the single-response and the sharded-merge build sites, with no sort before marshaling. The Go spec leaves map iteration order unspecified and does not guarantee it is the same from one iteration to the next, so no reproducible order is guaranteed to exist to mirror; PulsusDB pins a deterministic one, the same treatment every irreproducible reference tie in this repo gets. Registered as `detected-fields-array-order-pinned` in docs/benchmarks/logs-differential-ledger.md, which carries the source citations. The SET of fields is reference-exact; a client must key on `label`, never on position.
- `parsers` is **`null`**, not `[]`, for a field observed only from structured metadata or the query's own pipeline: the reference's jsontag carries no `omitempty` (the key is always present) and its handler maps the empty slice to nil before marshaling.
- `jsonPath` is the **raw** JSON key path the field was flattened from — `["user","id"]` for the nested field `user_id`, and the unsanitized key for a top-level one (`["a-b"]` for label `a_b`). It is **omitted entirely** for a field never seen through the json auto-parse (structured metadata, logfmt, pipeline extractions), matching the reference's `omitempty`, and reflects the LAST json-attributed observation. PulsusDB emits it on **every** response; the reference emits it from a single querier but **drops it in its sharded merge**, so the same query returns paths on one reference deployment and not another. We decline to reproduce that — a registered exception, `detected-fields-jsonpath-survives-merge` in docs/benchmarks/logs-differential-ledger.md. Edge: a component that trims to whitespace contributes nothing to the label name but still occupies a path slot (`{"x":{"  ":{"b":1}}}` → label `x_b`, path `["x","  ","b"]`) — the reference's behaviour.
- `cardinality` is **exact** over the sampled-and-retained values (see the retention model above), where the reference reports a p14 HyperLogLog **estimate**. **The only distinct-value count at which they are guaranteed to agree is the degenerate one — a single value, which has nothing to collide with; from two values upward there is no useful bound**, because what makes the estimate exact depends on the value strings themselves — whether two of them have collided in the sketch's sparse key space, and whether the sketch has abandoned that sparse representation — rather than on how many values there are. Past those points the two often still agree; they simply stop being guaranteed to. An earlier revision of this bullet gave 5327 as a universal such bound; that number is one measured value family's threshold (`v0`…`v{n-1}`, still captured in `crates/pulsus-read/tests/golden/detected_cardinality/reference_divergence.tsv`), and another family diverges at 4533. Per-family measurements, the mechanism, and the source citations are in the registered `detected-cardinality-exact-not-estimated` ledger entry (docs/benchmarks/logs-differential-ledger.md); no endpoint-reachability bound is claimed there either.
- The **empty result is the bare `{}`**: the reference omits `fields` when it is empty and only assigns `limit` when at least one field exists, so `limit` appears exactly alongside a populated `fields`. The additive `pulsus_partial`/`explain` keys, when present, are that body's only members.
- `__error__`/`__error_details__` never surface as fields.

With `X-Pulsus-Explain: 1`, `explain` is added as a sibling key — its `detected_fields_read` stage carries the single stage-3 scan (note `single-scan: no unpushed dropping stage`) or the first keyset page (note `paged: unpushed dropping stage`).

Errors: `400` (missing/malformed `query`, metric query, invalid `line_limit`/`limit`), `422`, and `503`/`504`/`500` per §2.3's table.

#### 2.6.5 `GET|POST /api/logs/v1/detected_field/{name}/values`

The distinct **values** of one detected field, over the same bounded sample §2.6.3 describes — the drilldown UI's per-field value picker, and the one resource call whose errors that UI surfaces rather than swallows. Identical read path to §2.6.3: stage-1 resolution, stage-2 hydration, one bounded stage-3 sample scan with line filters pushed down. No new SQL shape, no new index, no extra round trip.

| Param | Notes |
|-------|-------|
| `query` | **required** — the same full LogQL log-selector grammar §2.6.3 accepts, including pipeline stages; metric queries are rejected `400` |
| `start`, `end`, `since` | §2.1 defaults |
| `line_limit` | entries sampled — §2.6.3's parameter, same parser, same bounds |
| `limit` (legacy alias `field_limit`) | max distinct **values** of `{name}` retained. Absent or empty → 1000. §2.6.3's parser and error text; on this route it caps the value axis rather than the field-name axis. The cap is checked **between sampled entries**: everything one entry contributes is added before it is consulted again, so a response may carry more than `limit` values when a single entry contributed several |

Response `200`: `{"limit":N,"values":["…",…]}` — `limit` first, then `values`, **sorted ascending by byte order**. The empty result (an unknown `{name}`, or a selector matching no stream) is the bare `{}`: `limit` is emitted only alongside a populated `values`, exactly as §2.6.3's zero-field body works. The empty string is a real value and appears when observed.

The reference emits `values` in Go map iteration order, so there is no reproducible order to mirror; the ascending pin is a clause of the `detected-fields-array-order-pinned` entry in docs/benchmarks/logs-differential-ledger.md. The additive `pulsus_partial` and `explain` keys behave exactly as in §2.6.3 and survive into the empty body; the `explain` `result_type` is `detected_field_values`.

Errors: `400` (missing/malformed `query`, metric query, invalid `line_limit`/`limit`, `end < start`), `422`, and `503`/`504`/`500` per §2.3's table.

#### 2.6.4 `GET|POST /api/logs/v1/patterns`

Detected **log patterns** — the drilldown UI's "group these lines by shape" view. Each pattern is a **deterministic, stateless** token-class template of the line body (extracted at ingest, aggregated per `(fingerprint, 10s-bucket, template, level)` into `log_patterns`; docs/schemas.md §3.1): digit/length classification (a fragment with an ASCII digit, or longer than 64 bytes, becomes `<_>`), `key=value`/`key:value` awareness (only the value is classified), wrapper-punctuation preservation, and 1 KiB-prefix / 64-token / 512-byte caps. Templates are **normalized (whitespace-collapsed), not round-trip matchable**; grouping is deliberately coarser than an online clusterer (a digit-free variable word stays literal) in exchange for identity that survives merges across batches, shards, replicas, and retries. Served by ONE pushed-down aggregate over `log_patterns` with `fingerprint` primary-key prefix pruning and a server-side top-1000 — **no hydration, no body read** (the response carries no labels). `GET|POST` since issue #406 Part B2.

| Param | Notes |
|-------|-------|
| `query` | LogQL **stream selector, matchers only** — required. ANY pipeline stage is rejected `400` (line filters included, like §2.6.1: templates are precomputed and the bodies are gone), as are metric queries |
| `start`, `end`, `since` | §2's timestamp rules; default `end = now`, `start = min(end, now) - since`, `since = 1h`. Half-open `[start, end)` over the pattern buckets. `end < start` is **not** checked here — the reference's own exemption (§2 preamble) |
| `step` | optional bucket size; a duration string or bare seconds. Absent → derived as **whole seconds**, the same `max(floor((end-start) in seconds / 250), 1)` rule §2.1 gives, and for the same reason: the reference derives this endpoint's step through the *same* shared helper — `ParsePatternsQuery` calls `step(r, start, end)` (`pkg/loghttp/patterns.go:20`), which falls back to `defaultQueryRangeStep` (`params.go:122-126,140-142`, @ grafana/loki v3.7.4 `b318f282`). The 10s floor is applied **after** that derivation: the derived (or supplied) step is **floored to the 10s ingest bucket**, never smaller — a finer step would invent sub-bucket granularity the stored data lacks. The floor is not a no-op over the derivation: it changes the answer whenever the derived whole second is not a multiple of ten. The `(end-start)/step` grid is capped at **11,000** (else `400`), the same bound as the metrics endpoints |

Response `200`: the Loki-interop envelope `{"status":"success","data":[{"pattern":"<_> ...","level":"<level>","samples":[[<unix_seconds>,<count>],...]},...]}`, **one series per `(pattern, level)`** (issue #605). `level` is the line's stored `detected_level`, lowercased, when that is one of `trace`, `debug`, `info`, `warn`, `error`, `critical`, `fatal` or `unknown`, and `unknown` otherwise, including a line stored with none — the reference's rule (`pkg/pattern/stream.go:108-121` @ v3.7.4). A template seen at two levels is two series; the logs drilldown app joins them into one row listing both levels and filters patterns by them. `samples` are ascending by second, both elements bare integers (`unix_seconds` is the floor of the bucket ns). At the 10s `step` only steps with lines appear. At any other `step`, a step with no lines between two steps of one stream's lines for the series is answered `0`, unless the two are an hour or more apart: the reference's chunk does the same (`pkg/pattern/drain/chunk.go:47-99`, `pkg/pattern/drain/chunk.go:35-41` @ v3.7.4), and the drilldown app draws the zero. Streams are summed per step. **Limit:** a gap under an hour that spans the start of one of the reference's hour-long chunks is filled here and not there. Lines at 00:00, 00:50 and 01:10 at `step=60` answer `0` for 00:51 to 01:09 here; the reference, whose chunk began at 00:00, starts another at 01:10 and answers nothing between 00:50 and 01:10. Where its chunks start depends on when its pattern ingester first saw the pattern, which no stored row records. **`data` is ordered total-count desc, then pattern asc, then level asc, truncated to the top 1000 series — NOT re-sorted client-side** (the top-N presentation is the contract; a PulsusDB determinism pin — upstream order is unspecified). **Count semantics** are exact on the clean ingest path and **best-effort approximate under ingest-failure re-sends**, at parity with §2.2's `log_metrics` (the writer never auto-replays a block that could have committed; a per-request burst of >10 000 distinct (stream, 10s bucket, template, level) aggregates is an under-count event, folded into the same approximate semantics — see docs/schemas.md §3.1). With `X-Pulsus-Explain: 1`, `data.explain` (the §2.1 shape) is added — its `patterns_read` stage always targets `log_patterns`.

Errors: `400` (missing/malformed `query`, metric query, any pipeline stage, non-positive `step`, over-11k grid), `422`, and `503`/`504`/`500` per §2.3's table.

---

## 3. Metrics query API (Prometheus HTTP API)

The standard Prometheus API is PulsusDB's native metrics API — its paths are product-neutral and it is what every metrics client speaks. The query language target is **full PromQL compliance** against a pinned upstream Prometheus release (v3.13): all registry functions (experimental ones behind the same feature gate as upstream), subqueries, `@`, duration expressions — verified by replaying the upstream PromQL test corpus in CI ([architecture.md §5.1](architecture.md)).

### 3.1 `GET|POST /api/v1/query`

| Param | Notes |
|-------|-------|
| `query` | PromQL, required |
| `time` | evaluation time (RFC3339 or unix); absent or empty means now |
| `timeout` | an additional, strictly shorter deadline for this request; empty means absent. A bare (possibly fractional) seconds literal (`60`, `0.001`) or a duration string (`1ms`, `1m30s`); `ns` is not an accepted unit. Installed only when it is **strictly shorter** than `PULSUS_QUERY_TIMEOUT` — an equal or longer value leaves the server deadline governing, so the two are never installed at once. A breach is `503` `timeout` with `query exceeded the requested timeout of <duration> (timeout parameter)`. Unparseable, zero or negative is `400 bad_data`. Read on `/api/v1/query` and `/api/v1/query_range` only |
| `lookback_delta` | the staleness lookback for this request, default 5m (issue #499): a bare (possibly fractional) seconds literal or a duration string. Empty, `0`, a negative value or `NaN` means the default; a value past int64 nanoseconds is `400 bad_data` — `error parsing lookback delta duration: cannot parse "<raw>" to a valid duration`, with `. It overflows int64` appended for a numeric value |
| `limit` | keep at most this many series, with `"warnings":["results truncated due to limit"]` when it cuts any (issue #499): an instant vector in evaluation order, before the label sort; a matrix after it. Same accept set and messages as the discovery `limit` (§3.3); absent, empty or `0` is no limit; a scalar or string result is not cut |
| `stats` | not supported: a non-empty value adds `"warnings":["parameter \"stats\" is not supported; no query statistics are returned"]`, last, after any other warnings; no `data.stats` (issue #499) |

Response: `{"status":"success","data":{"resultType":"vector"|"scalar"|"matrix","result":[...]}}`. Each value is a quoted string. A finite value parses back to exactly the float64 the query produced, with negative zero written as `-0`. Every NaN is written as `NaN`, whatever its payload and sign, and the infinities as `+Inf` and `-Inf`. A finite value is the shortest decimal that parses back to it. In vectors, matrices and native histograms that decimal is in fixed notation when its leading digit's decimal exponent is from −5 to 15 (`0.00001` to `9999999999999998`), and otherwise in exponent notation with a signed exponent (`1e-7`, `1e+16`, `1.5e+21`). A scalar result is always in fixed notation (`1e21` is `1000000000000000000000`). The text is not always the reference's: the reference switches to exponent notation at different magnitudes, and where a value needs 16 or 17 significant digits the last digit can differ. Both parse to the same float.

**Answered from memory.** A server keeps recent samples in memory only on the `all` role, with `PULSUS_PEERS` set ([configuration.md §4](configuration.md)) and `PULSUS_RECENT_METRICS_BYTES` above 0. On such a server an instant query, and a range query's evaluation (the whole range, or the newest points of a range answered from the read cache, §3.2), is answered from the samples that every member committed in the last 15 minutes, each read from that member's memory, with no ClickHouse statement, when all of these hold: every selector names one metric and the label cache lists its series; every series of that metric that any listed server holds is either one of the selector's series or one the label cache lists and the selector does not match, so a series the cache has not yet seen sends the query to ClickHouse until a refresh lists it (servers find a metric's series by the top 32 bits of their id, a hash of the metric name, so a series of another metric whose name shares those bits also sends the query to ClickHouse; a selector whose name matchers exclude its own metric reads no series, is not checked, and answers `[]` as ClickHouse does); no rollup level serves the query (for a range query: the whole request's span selects no configured level, §3.6); the request has no non-empty `stats` parameter and no `X-Pulsus-Explain: 1` header; it waits for one of the `PULSUS_RECENT_MAX_CONCURRENT` memory slots; with membership on, this server is accepted (§7), and every other member answered this server's membership call within the last 5 s with the same build, and answers within 200 ms of the first call (a single server with membership off answers from its own store); waiting for one of its `PULSUS_PEER_MAX_CONCURRENT` slots within that time; when a refresh commits between resolving the selectors and the last check, the request resolves and reads again once, within the same 200 ms; on every member, the start of every selector's window is no earlier than the latest of: the largest `gone_ms` among the members still marked `left` (§7), which no row such a member held reaches; that server's start plus 60 s, for every new or restarted process; now less 15 minutes; one millisecond past any sample of the tenant stamped more than 60 s after that server received it, which is not kept; one millisecond past the newest sample of any of the tenant's inserts that ended with an unknown outcome, whatever window it falls in; and the end of any minute dropped for `PULSUS_RECENT_METRICS_BYTES`. Past `PULSUS_RECENT_REQUEST_WARN_BYTES` it is still answered from memory, and logged; past `PULSUS_RECENT_REQUEST_LIMIT_BYTES` it is answered `422` `execution`, unless its answer was already produced, which is served. For a range query a selector's window runs from its range (a range selector) or `lookback_delta` (any other selector) before the first evaluated step to the last evaluated step, after `offset` and `@`; an `anchored` or `smoothed` range selector reaches `lookback_delta` further back, and every `smoothed` selector reaches `lookback_delta` past the last step. For example, over steps from `T − 30 s` to `T` with the 5-minute default lookback, `m[1m]` reads `(T − 90 s, T]`, `m[1m] anchored` reads `(T − 390 s, T]`, `m[1m] smoothed` reads `(T − 390 s, T + 300 s]` and `m smoothed` reads `(T − 330 s, T + 300 s]`. When the effective lookback is at least one millisecond, a range query is answered by ClickHouse when a range selector that is neither anchored nor smoothed meets a native-histogram sample and has `histogram_count`, `histogram_sum` or `histogram_avg` above it, with no subquery, `histogram_quantile`, `histogram_quantiles`, `histogram_fraction`, `</` or `>/` anywhere on its path to the top of the query; this includes `histogram_count(rate(...))` and `histogram_avg(rate(...))`, whose answer from memory would be the same. Otherwise ClickHouse answers, as before. Both routes give the same answer. While an insert is being committed, ClickHouse can show its samples a moment before the server that received them records them; a query answered from memory in that moment returns what ClickHouse returned just before the insert landed, and the next query includes them. Each member's samples are read at their own moment: this server reads its own as it sends its calls to the others, and each other server reads its own when the call reaches it. A sample committed on one server after it was read, while another is still answering, is not in the answer; the next query includes it. A query answered from memory is never refused for `PULSUS_PROMQL_MAX_SAMPLES` or a ClickHouse limit: such a query can succeed while its samples are in memory and be refused (`422` or `503`) once they are not. A query that fails to plan or evaluate returns the error ClickHouse would, with no statement.

### 3.2 `GET|POST /api/v1/query_range`

`query`, `start`, `end`, `step` (required), plus §3.1's `timeout`, `lookback_delta`, `limit` and `stats`. **Hard resolution cap: `(end - start) / step` must not exceed 11,000 step intervals.** 11,000 intervals — 11,001 grid points — is served; 11,001 intervals is `400 bad_data` with `exceeded maximum resolution of 11,000 points per timeseries. Try decreasing the query resolution (?step=XX)`. The rule counts **intervals** even though its message says *points*: that is the reference's own predicate, and implementing its sentence instead rejected one step early (issue #471).

**Read cache (issue #778).** Each process keeps the points of range answers and uses them for up to an hour after first keeping them. A later request from the same tenant with the same `query` text, `step`, `lookback_delta` and grid (`start` modulo `step`), reading the same rollup level, can be answered from them and then reads only its newest points: a refreshed panel, a panel whose end moves forward, or a shorter panel inside a longer one. Those newest points, and a whole range whose windows lie in the last 15 minutes, are answered from memory with no ClickHouse statement when §3.1's conditions hold. A request the kept points cannot answer, such as one that starts before them, is read in full. A point is kept once it is at least 4 minutes older than the request (or than the label cache's last refresh, when that is older), its rollup buckets are built, and the oldest data the query reads is at least one day inside retention; on a cluster, only while every replica of the metrics tables has lagged under 5 s, read every 5 s, since 10 s before the data was read. **Late data:** a kept point is what a read without the cache returned when the point was kept; the other points are what a read without the cache returns now, from whichever replica it reads. A sample whose push reached PulsusDB within 60 s of the sample's own timestamp and was answered as stored is in every kept point it affects, except where an answer from memory could miss it (§7, *Add or restart a server while servers cannot reach each other*). A sample that arrives later can be missing from the points kept before it arrived and, when the label cache of the process that kept them does not yet list its series, from those kept before that cache's next refresh (`PULSUS_CACHE_TTL`) lists it; those are read again when the kept answer is evicted or replaced, or at the latest one hour after the answer was first kept, and then show what a read without the cache shows at that moment. A request answered from kept points is limited by `PULSUS_PROMQL_MAX_SAMPLES` on the samples read for its newest points only, and is refused with the usual error when those pass it; newest points answered from memory (§3.1) are not limited by it. So it can be answered where a read of the whole range would be refused. An answer whose evaluation raised any warning or info is not kept, nor is one read raw for native histograms, nor one with a selector read at a rollup level and another not. A request answered from kept points shows the warnings and infos of its newest points, and one whose newest points have a native-histogram sample reads them raw. The notices that `limit` and `stats` add are added to each response from its own request, whether it was answered from kept points or not. After the database is recreated, answers cached before it can still be served briefly. Only queries built from these use the cache: selectors (with `offset`, without `@`), `rate`, `irate`, `increase`, `delta` and the `*_over_time` functions over a selector with constant parameters, `sum`, `avg`, `min`, `max`, `count`, `topk`, `bottomk`, arithmetic and comparison operators, `and`, `unless`, `histogram_quantile` with a constant quantile, and numbers; any other query, including one with a duration expression or a subquery, and any request with `X-Pulsus-Explain`, is evaluated in full and nothing is kept. Otherwise the answer is the one the query gets without the cache. `PULSUS_READ_CACHE_BYTES` sets the memory. **Shared across servers (issue #917).** This applies to servers in the `all` role with the read cache on and membership on (§7). When such a server has a request that uses the cache (an allowed query, no `X-Pulsus-Explain`, its oldest data at least a day inside retention), keeps no points that can answer it (its own kept interval answers a request starting up to one `step` after the interval's end), and read its database within the last 10 s, it asks at once every other member that answered within the last 5 s with the same build. One request takes one membership view: its copy and its tail ask the same members. A server answers with the points it keeps under the same tenant, `query` text, `step`, `lookback_delta`, grid and rollup level when it read the same database within the last 10 s (a recreated database counts as another), their kept interval contains the request's `start`, they were first kept under an hour ago. The first answer within 200 ms that still meets those time conditions on the asking server is copied into its cache, keeping the time the points were first kept, and only the points after them are evaluated, as above; a server with nothing to send or unreachable does not end the search, and a server with every `PULSUS_PEER_MAX_CONCURRENT` slot taken waits for one up to those 200 ms. After a late sample two servers can keep different points for one request; the copy is whichever answer arrives first, under the late-data rule above. The bytes the asking server holds for these answers (each as it arrives, while it is unzipped and decoded, and the copy) are counted against `PULSUS_RECENT_REQUEST_WARN_BYTES` and `PULSUS_RECENT_REQUEST_LIMIT_BYTES` (§3.1): past the first the request is still answered and logged once; past the second, or when an answering server refuses its answer for its size, the request is answered `422` with that limit's error, and it is not evaluated. With no answer to copy, the request is evaluated as it is without this step.

### 3.3 Metadata & discovery

```
GET|POST /api/v1/labels                    ?match[]=&start=&end=&limit=
GET      /api/v1/label/{name}/values       ?match[]=&start=&end=&limit=
GET|POST /api/v1/series                    ?match[]=&start=&end=&limit=  (match[] required)
GET      /api/v1/metadata                  ?metric=&limit=&limit_per_metric=
GET|POST /api/v1/query_exemplars           ?query=&start=&end=
```

`__name__` is always present in labels responses. Metadata is sourced from `metric_metadata` (populated from remote-write metadata and OTLP): each name lists every distinct `(type, help, unit)` pushed for it within the metric catalogue's retention of its latest resend: `PULSUS_RETENTION_DAYS`, or the longest `PULSUS_ROLLUP_RETENTION_DAYS` item when that is longer ([configuration.md §7](configuration.md)), in type, help, unit order (issue #500). `limit` counts names, after `metric` has selected them; `limit_per_metric` above 0 keeps each name's first that many entries, and 0, a negative value or none is no limit; a `limit_per_metric` that is not an integer is `400 bad_data`, `limit_per_metric must be a number`.

**`limit` on the three discovery endpoints** (`/labels`, `/label/{name}/values`, `/series`): absent, empty and `0` all mean *no limit*; a negative value is `400 bad_data` with `invalid parameter "limit": limit must be non-negative`; a non-integer or out-of-range value is `400 bad_data` with `invalid parameter "limit": cannot parse "<raw>" to an integer` (our own wording — the reference emits its runtime's integer-parse text there, which we deliberately do not reproduce; the status and `errorType` are identical). When the limit actually cuts the result the response carries `"warnings":["results truncated due to limit"]` as a **top-level sibling of `data`**, and when it does not there is no `warnings` key at all. Truncation is applied last, to the already-sorted, already-deduplicated result — it is a **response-size** cap, never a scan bound (`PULSUS_PROMQL_MAX_METRIC_FANOUT` and `PULSUS_PROMQL_MAX_CACHE_SCAN` remain the scan bounds).

**No `start`/`end` means all time** on `/labels`, `/label/{name}/values` and `/series`, as on the reference (issue #499): an absent or empty bound is the reference's own minimum or maximum time, bounded in practice by retention. A regex or negated `__name__` selector with no range is outside the label cache's window, so it takes the two-statement probe route.

**`/query_exemplars`** validates as the reference does (issue #499): `start` and `end` as on discovery, `end` before `start` is `400 bad_data` `end timestamp must not be before start timestamp`, and `query` must parse (an empty one is `no expression found in input`). It answers from the exemplars `metric_exemplars` holds (§1.1, §1.2): every exemplar with `start ≤ time ≤ end` on a series any selector of `query` matches, as `/series` matches `match[]`, series sorted by their labels and exemplars by time; a stored repeat once. A `query` with no selector answers `{"status":"success"}` with no `data`, as the reference does. **The answer is bounded at 100,000 exemplars**: past it, the window is cut into equal epoch-aligned slices and each slice keeps its highest-valued exemplar over every matching series, the earliest of equal values. The slice width is set from the window by the client's own rounding: it is the greatest common divisor of the client's rounded intervals (1, 10, 20, 50, 100, 200 and 500 ms, 1, 2, 5, 10, 15, 20 and 30 s, 1, 2, 5, 10, 15, 20 and 30 min, 1, 2, 3, 6, 12 and 24 h, 1 week, 30 days, 1 year) from the one the client gives the window divided by 22,000 upwards, taking the next interval up while the window would hold more than 99,998 slices. That gives, for a window of at most 99.998 s, 1 ms; at most 770 s, 10 ms; 1,650 s (27.5 min), 50 ms; 7,700 s (2 h 8 min 20 s), 100 ms; 16,500 s (4 h 35 min), 500 ms; 77,000 s (21 h 23 min 20 s), 1 s; 385,000 s (4 days 10 h 56 min 40 s), 5 s; 550,000 s (6 days 8 h 46 min 40 s), 10 s; 990,000 s (11 days 11 h), 30 s; 4,620,000 s (53 days 11 h 20 min), 1 min; 23,100,000 s (267 days 8 h 40 min), 5 min; 33,000,000 s (381 days 22 h 40 min), 10 min; 59,400,000 s (687 days 12 h), 30 min; 198,000,000 s (2,291 days 16 h), 1 h; 356,400,000 s (4,125 days), 3 h; 712,800,000 s (8,250 days), 6 h; 1,900,800,000 s (22,000 days), 12 h; and 8,639,913,599.999 s (1 ms under 99,999 days), 1 day. Longer windows follow the same rule. With no `start` or no `end`, the window is that of the matching stored exemplars. A panel step that is a multiple of the width keeps each step's highest marker; another can lose it to a neighbouring step. The client's own steps are multiples: its rounded intervals, times any resolution factor. A minimum step set on the panel or data source is a multiple when the width divides it — every one of 1, 5, 10, 15, 30, 60, 120, 300 and 600 s is, on every window it is used for that was checked. With the minimum step set to `$__rate_interval`, the step is the larger of a rounded interval plus the scrape interval and four scrape intervals, a multiple on windows up to 21.4 h at a 1 s scrape interval, 4.46 days at 5 s or 15 s, 6.37 days at 10 s, 11.5 days at 30 s and 53.5 days at 60 s. A step's lower markers can differ from those the full set gives, because the client measures their spread over what it receives. At its default capacity the reference keeps only the 100,000 exemplars it ingested most recently, across all series (issue #501). **The answer is also bounded in bytes**, as the trace search's is (§4.2): a ceiling on each statement's result and a 256 MiB retention budget in the engine; past either it is `422 execution`, `exemplar answer exceeds the 268435456-byte budget — narrow the selector or the time range`.

**`limit` on `/metadata` is a different rule and is unchanged:** there `limit=0` means *return nothing* (`{"status":"success","data":{}}`), on this server and on the reference alike. The two meanings are not unified.

**A `U__`-escaped label name is unescaped before any storage lookup** (`/api/v1/label/{name}/values`). Clients escape a label name into the URL path when it is not legacy-legal: a `U__` prefix, `_` → `__`, valid legacy runes kept, anything else `_<hex>_` (at most five hex digits). The unescape happens at the HTTP boundary, so `/api/v1/label/U__job/values` answers exactly what `/api/v1/label/job/values` answers. Any malformed escape — a non-hex byte, a missing closing `_`, a six-digit hex escape, a surrogate — returns the path segment **unchanged** rather than erroring, and reaches the engine as written. `U__` alone unescapes to the empty string and is `400 bad_data` with `invalid label name: ""`; a name that is merely not legacy-legal (`a-b`, no prefix) is not rejected at all.

`match[]` selectors accept the full discovery selector surface: a concrete metric name (`up`), a matcher-only selector (`{job="api"}`), and a regex/negated `__name__` matcher (`{__name__=~"up.*"}`, `{__name__!="up",job="api"}`) — the last at parity with the query path. A regex/negated-`__name__` selector resolves its candidate metric names through the resident label cache under `PULSUS_PROMQL_MAX_METRIC_FANOUT`, then reads those names' and IDs' lookup rows, `metric_name IN (…) AND fingerprint IN (…)`, keeping the series the activity table finds in the request window (docs/schemas.md §2.1, statement 2). When the resident cache is **degraded/cold** (cold / stale / out-of-window / regex-cache-full) the discovery path falls back to a bounded two-stage read: a `SELECT DISTINCT metric_name` probe (the name matchers run on the lookup, `LIMIT PULSUS_PROMQL_MAX_METRIC_FANOUT + 1`) followed by the same read scoped to `metric_name IN (…)` with the label matchers applied in SQL — so a degraded regex/negated-`__name__` selector now **resolves** rather than returning a named `422`. A resolved (warm) or probed (degraded) candidate-name set past the cap is `422 execution` (`QueryTooBroad`), never an unbounded scan. The degraded probe caps on **names matching the name predicate** — a superset of the warm cap, which counts names with ≥1 label-matching series — so at the cap boundary the degraded path may `422` where warm would serve; below the cap the two results are byte-identical. A non-vector-selector `match[]` value (e.g. `sum(up)`) or brace-level `or` remains a parse-time rejection (`422 execution` / `400 bad_data` respectively). A broad regex/negated-`__name__` discovery selector can also independently exceed `PULSUS_PROMQL_MAX_CACHE_SCAN` (a selector whose matchers match few or no metric names can still *examine* the entire resident label cache) — this is `422 execution` too, on a **warm** cache, and never falls back to the degraded-cache probe; narrow the `__name__` matcher or use a metric-scoped/matcher-only selector instead. On `/series`, `/labels` and `/label/{name}/values` other than `__name__`, the `match[]` values that give a metric name, no other `__name__` matcher and the same label matchers are read by one statement. ClickHouse's limits on one statement, a result-row limit set in a database profile included, then apply to all their series together.

`/api/v1/label/__name__/values` reads a **narrow name projection**, not the series' label sets: for a concrete-name or matcher-only `match[]` (and for no `match[]` at all) it issues `SELECT DISTINCT metric_name` over the activity rows the ordinary discovery query would have read (docs/schemas.md §2.1, statement 3), whose window is the day mask. The answer is unchanged. With no `match[]` the `labels` column is not referenced at all; with a **label** matcher it is still read to evaluate the filter, and the gain there is transport and parse count (one row per metric name instead of one per series) rather than bytes read. The regex/negated-`__name__` routes above are unchanged and keep their own projections.

For a historical window (outside the resident label cache's `PULSUS_CACHE_WINDOW`), `/series`, `/labels`, and `/label/{name}/values` resolve **all three** discovery selector shapes — concrete-name, matcher-only, and regex/negated-`__name__` — from `metric_series`, whose window is exact to the hour (docs/schemas.md §2.1): their result is the **hour-granularity active set**, a documented, bounded superset of the reference's exact-sample-window set (never a subset — over-inclusion is bounded by the hour, and it is never a false empty). The regex/negated-`__name__` route reaches this set through the degraded-cache probe fallback described above (with the superset-cap caveat at the fan-out boundary); the only remaining discovery `422` is the fan-out-cap breach. The never-false-empty guarantee therefore covers every discovery selector shape. (The **query** path — `/query`, `/query_range` — answers a regex/negated-`__name__` selector there too, up to `PULSUS_CACHE_MAX_SERIES` matching series: they are looked up in ClickHouse first, then their samples are read (issue #988). A query selector with no metric name and no `__name__` matcher, such as `{job="api", status=~"5.."}`, does not use the label cache at all: it resolves in SQL through the label index over the query's own window (issue #635), whatever the cache's state. More than `PULSUS_CACHE_MAX_SERIES` matching series is `422`; `PULSUS_PROMQL_MAX_CACHE_SCAN` and `PULSUS_PROMQL_MAX_METRIC_FANOUT` apply to selectors with a `__name__` matcher only.)

### 3.4 Status

```
GET /api/v1/status/buildinfo     → version, revision, build metadata
GET /api/v1/status/config        → effective config (redacted), Prometheus envelope
GET /api/v1/status/flags         → static-equivalent flag map
GET /api/v1/status/runtimeinfo   → process start time, storage retention (`<N>d`, the retention the database states; `503` until read), and `rollupLevels`, the rollup levels the database holds, smallest first, as durations (`["1m","12m","2h","1d"]` by default; `[]` when none or not yet read)
GET /api/v1/status/tsdb          ?limit=   → numSeries, top metrics by cardinality
```

`status/tsdb` is served entirely from the resident reader label cache (zero ClickHouse), and a series whose registration becomes readable within 30 s of receipt appears at the next successful pass after it becomes readable (with passes at 60 s and 120 s, one received at 50 s and readable at 61 s appears at the 120 s pass); one readable later can wait for the feed's settled slice, whose deadline is more than the overlap after receipt and depends on the pass schedule (docs/architecture.md); it reports `numSeries` and `seriesCountByMetricName` (top cardinality; `limit` 1-10000, default 10 — `0` or less, or not an integer, is `400 bad_data` `limit must be a positive number`, over 10000 is `limit must not exceed 10000`; issue #499). `numSamples` is **omitted** — it is not a Prometheus `headStats` field and cannot be served without a live sample scan, which the zero-ClickHouse contract forbids.

#### Errors (§3.1-3.4)

`{"status":"error","errorType":"...","error":"..."}` — exactly these three fields, **no `position` field**: a PromQL parse error's position is embedded verbatim inside the `error` message string, Prometheus-style, never split out. This is the **only** query surface that keeps a JSON envelope: the log API (§2.3) and the trace API (§4) both write a bare `text/plain` body. Upstream Prometheus writes its errors as `application/json`, Loki writes LogQL's as bare `text/plain`, and Tempo writes its query frontend's as bare `text/plain` too — three surfaces, two shapes, each matched against its own reference independently and never made symmetric with the others.

| Cause | HTTP | `errorType` |
|-------|------|-------------|
| Malformed params, malformed PromQL (parser position **in the message**), 11,000-interval resolution cap exceeded, invalid `limit`/`timeout`/`lookback_delta`, an invalid `status/tsdb` `limit`, an invalid `query_exemplars` `query`/`start`/`end`, an escaped label name that unescapes to the empty string | `400` | `bad_data` |
| A label-matcher regex **RE2 rejects** (issues #280, #309, #316) — see the note below | `400` | `bad_data` |
| Out-of-subset construct / binary-op matching failure / histogram-bucket error / a `query_exemplars` answer past its 256 MiB budget | `422` | `execution` |
| A deadline expired: the server request deadline (`PULSUS_QUERY_TIMEOUT`), the `timeout` request parameter, the ClickHouse stream deadline, the ClickHouse pool-permit wait, or ClickHouse's own server-side `max_execution_time` | `503` | `timeout` |
| Pool or label cache not yet ready, ClickHouse unreachable | `503` | `unavailable` |
| Unclassified internal failure | `500` | `internal` |

**Label-matcher regexes are RE2's, not the Rust `regex` crate's (issue #280).** Upstream Prometheus compiles every `=~`/`!~` matcher with Go's `regexp` — RE2 — so RE2's syntax is the accepted set, and a pattern RE2 rejects is a `400 bad_data`. PulsusDB matches that boundary rather than its host language's: patterns the Rust `regex` crate cannot compile but RE2 can (e.g. `a{bbb}c`) are pushed to ClickHouse's RE2 and **answered**, and patterns RE2 rejects (e.g. `\p{Alphabetic}`, which the Rust crate accepts) are a `400 bad_data` carrying RE2's own reason — never a `500`. The verdict is ClickHouse's, so the rejection is reported at execution rather than at parse; the status, `errorType` and accepted set are Prometheus's, the message prose is not. A `427` body that does not carry ClickHouse's recognised `cannot compile re2: … . Look at …` framing is reported with a generic reason instead, never echoed — an unrecognised body's tail carries the executed SQL.

**The warm label cache defers to that same authority (issue #309).** A `/query`/`/query_range` selector resolved in-process by a warm, in-window label cache never asks ClickHouse, so it used to answer `200` for a pattern RE2 rejects. It no longer evaluates such a pattern at all: before the cache is consulted, every `=~`/`!~` pattern is screened for the constructs where the Rust crate's accepted grammar is known to exceed RE2's (`\p{…}`/`\P{…}`, `\u`/`\U`/`\<`/`\>`/`\b{…}` escapes, group heads other than `(?:` and `i`/`m`/`s`/`U` flags, repetition bounds above 1000, a repetition of a repetition), and a screened pattern degrades to the storage path where ClickHouse returns the verdict. The screen is deliberately conservative and **never rejects on its own**: a pattern RE2 accepts but the screen defers is still answered, one ClickHouse round-trip slower.

**In-process matching uses RE2's reading of the pattern (issue #317).** Screening covers patterns whose *acceptance* the two engines disagree on; a second class is accepted by both and **means** something different, so the query succeeds and selects the wrong series. The Rust `regex` crate reads `\d`/`\w`/`\s` (and their negations) as Unicode classes where RE2 reads them as ASCII, reads `\b`/`\B` as Unicode word boundaries where RE2's are ASCII, reads `&&`/`~~`/`--` and a nested `[` inside a character class as set operators where RE2 reads them as ordinary characters, and rejects a brace that opens no repetition (`a{bbb}c`, `a{,5}`) where RE2 reads it as a literal. Every `=~`/`!~` pattern is therefore rewritten into RE2's reading before any in-process compile — `\d` becomes `[0-9]`, `[a&&b]` becomes a class of three characters, `a{bbb}c` becomes a literal. The pattern sent to ClickHouse is unchanged (RE2 already reads it correctly), and a rewrite the Rust crate cannot compile degrades to the storage path exactly as a screened one does. Consequences a client can see: `{job=~"\d+"}` no longer matches non-ASCII digits (upstream never did), and `a{bbb}c`-style literal-brace patterns are now answered from the warm cache instead of costing a round-trip.

**A name-less selector's uncompilable matcher is `400 bad_data` (issue #316).** `{__name__=~"…"}` on `/query`/`/query_range` is resolved in-process while the label cache can answer, so no ClickHouse statement tests its matchers. Where the cache cannot answer, the lookup of its series does, and ClickHouse returns the verdict (issue #988). Upstream Prometheus compiles every matcher in its parser and answers `400 bad_data`, and so does PulsusDB, uniformly: previously the same input gave `422 execution` when the cache was cold or the name matched, and `200` with an empty result when the name matchers matched nothing (which left the label matchers uncompiled). In-process, the verdict is reached only for a pattern that is genuinely uncompilable. A merely *screened* pattern (undecidable, possibly valid) is looked up instead, whatever the range, and ClickHouse decides: it is answered, or `400` if invalid.

An invalid regex is refused on `/query` and `/query_range` even when no stored row matches (issue #315). ClickHouse compiles a matcher regex only when it evaluates `match()`, so every statement that resolves a selector's series also tests each pattern once against a constant. A selector naming a metric with **no stored rows in the queried window** is therefore `400 bad_data` when a pattern is invalid, and `200` with an empty result when all are valid, whether the label cache can answer or not.

### 3.5 Limits and accepted divergences

**Every divergence row now lives in [`docs/benchmarks/metrics-differential-ledger.md`](benchmarks/metrics-differential-ledger.md).** This section used to carry a single row, `promql-expression-depth-cap`, with the rule that *a second metrics divergence graduates this row to its own file*. Issue #461 landed several, so the rule fired: the row moved, with its route, both statuses and its evidence, and this section keeps only what the ledger table cannot hold — the limit on operators below.

**The same cap governs `match[]`** on `/api/v1/series`, `/api/v1/labels` and `/api/v1/label/{name}/values`. An over-deep `match[]` value was previously a `422 execution` here; it is now `400 bad_data`, which moves this surface **toward** the reference — Prometheus parses `match[]` with a selector-only parser, so a non-selector value is a parse-time `400` there too.

**A PromQL query may hold at most 2,000 operators and opening brackets.** They are counted before the query is parsed, those in a duration such as `[1m+1m]` too. Matchers inside `{…}`, commas and strings are not counted. A label named like an operator, as in `by (or)`, is. More is `400 bad_data`, `the query has more than 2000 operators and brackets`, on the query routes and in `match[]`. A text with a character or string PromQL cannot read gets that error instead.


### 3.6 Rollup levels

The database holds the metric samples at full resolution and, beside them, one rollup table per level of `PULSUS_ROLLUP_LEVELS` (`60,720,7200,86400` seconds by default; [docs/configuration.md §7](configuration.md#7-retention-schemaschemash)). Each level keeps one row per series and bucket: the last value and its time, the minimum, maximum, sum and count of the values, and the counter increase within the bucket. The server reads the list of levels from the database every 60 s; `/api/v1/status/runtimeinfo` reports it as `rollupLevels`.

**When a level is used.** A range query's time range `end − start` sets the level it reads: the largest level whose switch point is at most that range; below the smallest level's switch point it reads raw. The switch points are set when the schema is built (`PULSUS_ROLLUP_RANGES`, [docs/configuration.md §7](configuration.md#7-retention-schemaschemash)). With the defaults:

| Range (end − start) | Largest level read |
|---|---|
| under 3 h | raw |
| 3 h to under 16 h | 60 s |
| 16 h to under 7 days | 720 s |
| 7 days to under 90 days | 7200 s |
| 90 days and over | 86400 s |

The answer has a point at every `start + k × step` up to `end`. When `start` and `step` are whole buckets of the level, each point is evaluated at its own time. Otherwise the query is evaluated at the level's bucket ends, and each point takes the bucket that holds it, `⌈t / width⌉ × width`. Nothing after the last point is read: a point after the last whole bucket is computed from the buckets that end at or before it. A query over native histograms is read raw (below). A range function's range is read rounded up to whole buckets of the level, at least one, and at least `PULSUS_ROLLUP_COUNTER_BUCKETS` (5 by default) for `rate` and `increase` at levels under 12 minutes; `increase` and `sum_over_time` are scaled back to the range asked. So a 2-day panel at `step=2m` draws steps 12 minutes wide, six points each, and `rate(x[2m15s])` is each 12-minute bucket's rate:

| panel | selector | read as |
|---|---|---|
| 2 h, `step=15s` | `x` | raw, at every step |
| 6 h, `step=20s` | `rate(x[1m])` | 60 s, `rate(x[5m])` at each minute |
| 12 h, `step=1m` | `rate(x[1m15s])` | 60 s, `rate(x[5m])` at every step |
| 2 days, `step=2m` | `x`, `max_over_time(x[2m])` | 720 s: the bucket's last sample, its maximum |
| 2 days, `step=2m` | `rate(x[2m15s])` | 720 s, `rate(x[12m])` per bucket |
| 7 days, `step=10m` | `rate(x[10m15s])` | 7200 s, `rate(x[2h])` per bucket |
| 30 days, `step=1h` | `rate(x[1h0m15s])` | 7200 s, `rate(x[2h])` per bucket |

A query is read this way when every selector meets the conditions below at that level or a finer one, no selector has an `@` modifier, and the query does not read the evaluation time (`time()`, a date function with no argument, `timestamp`); otherwise every selector reads at the request's own steps, the largest level up to that one whose buckets end at its window edges, or raw, with the same answer as before rollups:

- the function reading it is one of: an instant selector, `last_over_time`, `timestamp`, `present_over_time`, `absent_over_time`, `max_over_time`, `min_over_time`, `sum_over_time`, `avg_over_time`, `rate`, `increase`; every other function reads raw samples;
- range: a range function's range is a whole number of the level's buckets, at least one, and for `rate` and `increase` at a level under 12 minutes at least `PULSUS_ROLLUP_COUNTER_BUCKETS`;
- rounding: at the request's own steps (above): in a range query, a `rate` or `increase` whose range fits no level is read with its range rounded up, on the largest level whose time fits and that the rounded range covers at least `PULSUS_ROLLUP_COUNTER_BUCKETS` times (5 by default) at a level under 12 minutes, and once from 12 minutes: `⌈range / width⌉ × width`. If the rounded range is under that many buckets of every level whose time fits, it is read as that many buckets of the finest of them. So `rate(x[2m15s]) / irate(x[2m15s])` at `step=2m` on 2 days reads `rate(x[5m])` from the 60 s level. `increase` is scaled back to the range asked. A range that already fits a level, an instant query, and a selector whose time fits no level are not rounded. Explain's `rollup_route` note adds `(asked 2m15s)`.
- time: each window's end, the evaluation time (or the `@` time) minus the selector's `offset`, is a bucket end of the level, so `start − offset` and the step are whole numbers of its buckets; `x offset 90s` reads raw: its window ends fall 30 s past a minute;
- kind: the selector is not inside a subquery that is read from its samples (a long one is read as a chart, below), is not `anchored` or `smoothed`, is not the metadata selector of `info()`, is not under `histogram_count`, `histogram_sum` or `histogram_avg`, names its metric, and carries no `__name__` matcher beside that name (`=~`, `!~`, `!=`, or a second `=`).

**Aggregates worked out in ClickHouse.** An aggregation by `sum`, `avg`, `min`, `max`, `count`, `group`, `stddev`, `stdvar` or `quantile` over one of these range functions, or over an expression of up to eight of them and plain selectors, is one statement whose answer is a value a group and step, and one by `topk`, `bottomk` or `limitk` one whose answer is the points of the series kept; the samples stay in ClickHouse: `rate`, `irate`, `increase`, `max_over_time`, `min_over_time`, `sum_over_time`, `avg_over_time`, `count_over_time`, `last_over_time`, `present_over_time`, `stddev_over_time`, `stdvar_over_time`, `changes`, `resets`, `delta`, `idelta`, `deriv`, `predict_linear` and `quantile_over_time`. The last two take a constant number; for `quantile_over_time` it is from 0 to 1; `predict_linear` with `@` in a range query is not among them. An aggregation over any other range function reads the samples and is worked out in PulsusDB. So is one that groups by `__name__`, a `topk`, `bottomk` or `limitk` whose number of members is below 1, 2^63 or more or not constant, and one with a native-histogram sample in its window. A function that can read a level (the first condition above) reads the same column here. An aggregation inside a long subquery is worked out in ClickHouse too, as follows.

The expression inside may use `+ - * /`, the comparisons, `or`, `and` and `unless`, in any nesting, and on any selector or result numbers and `abs`, `ceil`, `floor`, `sqrt`, `sgn`, `deg`, `rad`, `round`, `clamp`, `clamp_min` and `clamp_max` with constant finite numbers: `sum by (job) (rate(a[5m]) or rate(b[5m]))`, `sum(a - (b - c))`, `sum(clamp_max(rate(m[5m]), 1))`. `on`, `ignoring`, `group_left`, `group_right`, and `topk`, `bottomk` and `limitk`, are worked out over two selectors under arithmetic or a comparison, not over more or over a set operator. Selectors that read the same are read once.

**A window over an expression.** In `max_over_time(sum(rate(x[5m]))[30d:5m])` the expression inside `[30d:5m]` is read as a chart of its own, with a point at each moment of the window: its aggregates are worked out in ClickHouse, and its selectors read a rollup level where one fits. `max_over_time` then works on those points in PulsusDB. A chart is made when its last moment is at least 3 hours after its first; in a range query it has the moments of every step's window, so `[1h:1m]` over 6 hours is one chart of nearly 7 hours. The same window written twice is read once. A long window inside a short one is a chart too, with the moments that the short one needs: `avg_over_time(max_over_time(sum(rate(x[5m]))[30d:5m])[15m:5m])` has one of 30 days and 5 minutes. These are read from their samples into PulsusDB, as a shorter window is:

- a window with `@ start()`, `@ end()`, `start()`, `end()`, `range()` or `step()` inside it. On the window itself they change nothing: `[1d:5m] @ end()` and `[range() * 4:5m]` are charts;
- a window that is shorter than the longest time between two of the moments at which it is asked, and one with no metric inside. Those moments are the query's steps, or inside another window the moments that the other one needs: by the hour, `[30m:5m]` inside `[45m:30m]` is asked each half hour, and is a chart;
- every window in a query that has `compare()`.

Every rule here that speaks of a query, or of a subquery around a part of one, takes such a chart as a query of its own, with one exception. A chart inside a window is read as it is written: no range is rounded up, and no moment is moved to a bucket's end, so a peak of five minutes is not averaged over hours. Each selector reads the widest level up to the chart's length that its range, its offset and the window's step fit as they stand, and otherwise the samples. So write the window's step no larger than the range of the `rate` inside, as `[30d:5m]` with `[5m]`: with a larger step the time between two ranges is not looked at, and a short peak in it is missed. Values read from a level are as far from the samples' as in a chart (the distances below), and the newest moments are missing until the level has built them (freshness, below). One limit of samples holds for a query and all its charts together.

All but `rate`, `irate` and `increase` are computed by ClickHouse's own functions. The answers are those PulsusDB works out, but for the last digits of six. The largest difference measured, as a part of the largest reading (for `deriv`, of that over the window's seconds; for `stdvar_over_time`, of its square; for `predict_linear`, of what the largest reading grows to):

| function | largest difference |
|---|---|
| `avg_over_time` | 1.9e-16 |
| `stddev_over_time` | 2.5e-15 |
| `stdvar_over_time` | 2.3e-16 |
| `delta` | 2.8e-16 |
| `deriv` | 1.4e-14 |
| `predict_linear` | 1.0e-12 |

A comparison inside the aggregate can turn that last digit into a series that is there or not: over three samples of 0.1, `max(avg_over_time(m[1m]) > 0.1)` answers 0.10000000000000002. With a function, a third operand or `or`, `and` or `unless` inside, such a comparison, `topk`, `bottomk` and `floor`, `ceil`, `round`, `sgn` and `sqrt` of these six read the samples. A comparison of the aggregate's answer meets the last digit: over the same samples `sum(abs(avg_over_time(m[1m]))) > bool 0.1` answers 1. Four rare inputs answer otherwise than in PulsusDB:

| input | inside an aggregate |
|---|---|
| `max_over_time` or `min_over_time` over both 0 and −0 | 0, not −0 |
| `sum_over_time` whose sum passes the largest float and comes back | the sum, not `+Inf` |
| `quantile_over_time` that falls on a sample next to an infinity | that sample, not `NaN` |
| two different values of one series at one millisecond | the larger alone is read |

How a selector's series were found does not matter: a selector the label cache cannot answer reads its series and their labels in the same statement as the level's rows. If a selector read at a rollup level has a native-histogram sample in its range, the whole query is read raw, with no rollup speed-up.

**What the answer is.** The engine evaluates the function unchanged over values built from one column of the level:

| function | value | at |
|---|---|---|
| instant selector, `last_over_time`, `timestamp`, `present_over_time`, `absent_over_time` | `last` | the time of that last sample |
| `max_over_time`, `min_over_time`, `sum_over_time` | `max`, `min`, `sum` | the bucket's end |
| `avg_over_time` | `sum / count` | the bucket's end |
| `rate`, `increase` | a counter that never resets: the first row's `last`, then plus each later row's increase; at levels of 12 minutes and more each row also gives a point one millisecond after its bucket's start, valued before that row's increase | the time of the last sample |

The instant selector, `timestamp`, `last_over_time`, `present_over_time`, `absent_over_time`, `max_over_time` and `min_over_time` read stale markers and NaN values exactly as raw. For `rate` and `increase`, a level does not count the steps to and from a counter value that is NaN (not a stale marker); raw reads NaN when the window's first or last value is NaN and otherwise takes no reset next to it, so the two can differ by those steps, and such windows are outside the distances above.

At the range read (above), over a window whose buckets the level has built, the first group, `max_over_time` and `min_over_time` answer exactly as raw and `sum_over_time` differs from raw only in the order of addition; a step whose window moves with the steps and reaches time the level has not built is not answered; an instant's or an `@`'s window ends where the level does (Freshness, below). For `avg_over_time`, `rate` and `increase`, measured on a 15 s scrape over 8 days (the 5 s column on a 5 s scrape over 2 hours), the 99th percentile of the relative distance from the raw answer is at most the figures below. These distances were measured with `PULSUS_ROLLUP_COUNTER_BUCKETS` at its default, 5, and hold for it. From the 12 m level, a `rate` or `increase` range of one bucket, measured the same way, is at most: counters 0.0211 at 12 m, 0.00207 at 2 h and 0.000173 at 1 d; counters that reset every second sample 0.0204, 0.00200, 0.000167; counters that stop 0.0208, 0.485, 0.325; counters missing 30 % of their scrapes 0.0495, 0.00657, 0.000544. Its median at 12 m is 1 %: the bucket's rate is its increase over the time from its start to its last sample.

| function, series | 5 s | 1 m | 12 m | 2 h | 1 d |
|---|---|---|---|---|---|
| `sum_over_time` | 1e-12 | 1e-12 | 1e-12 | 1e-12 | 1e-12 |
| `avg_over_time`, gauges | 1e-12 | 0.0057 | 0.0214 | 0.0214 | 0.0214 |
| `rate`, `increase`, counters | 1e-12 | 0.0218 | 0.00828 | 0.000826 | 0.0000684 |
| counters that reset every second sample | 1e-12 | 0.2 | 0.00826 | 0.000822 | 0.0000686 |
| counters that stop | 1e-12 | 0.0218 | 0.141 | 1.0 | 1.0 |
| counters missing 30 % of their scrapes | 1e-12 | 0.42 | 0.049 | 0.00494 | 0.000368 |

A window that holds the stop of a counter is about half off at the coarse levels; that is what the stopping counters' figures record. `avg_over_time` is further off for series whose samples sit on the edges of the buckets, where jitter moves them between buckets and the number of samples per bucket varies: with every sample on an edge, the 99th percentile measured 0.358 at 1 m, 0.595 at 12 m, 0.0557 at 2 h and 0.0246 at 1 d.

Against raw at the range and step asked, a point taken from its bucket, measured the same way (`start` on the step and off the level's buckets), the 99th percentile (the median in brackets for counters):

| request, range asked → read, level | counters | counters that reset every second sample | counters that stop | counters missing 30 % of their scrapes | the sum of the counters |
|---|---|---|---|---|---|
| 6 h, `step=20s`, `[1m]` → `5m`, 60 s | 0.0617 (0.00084) | 0.00363 | 1.21 | 1.00 | 0.00616 |
| 2 days, `step=2m`, `[2m15s]` → `12m`, 720 s | 0.124 (0.0108) | 0.0211 | 0.129 | 0.215 | 0.0142 |
| 7 days, `step=10m`, `[10m15s]` → `2h`, 7200 s | 0.0253 (0.0011) | 0.00219 | 1.00 | 0.0570 | 0.00232 |
| 7 days less 1 h, `step=1h`, `[1h0m15s]` → `1d`, 86400 s (the 1 d level read from 6 days) | 0.00308 (0.0017) | 0.000194 | 1.00 | 0.0115 | — |

Measured on host metrics scraped every 15 s, 2 days at `step=2m`: CPU idle p99 0.268 (median 0.0103), context switches 0.0968 (0.0098), memory used 0.0896 (0.0011), `node_load1` 3.71 (0.229). A gauge read by an instant selector is its last sample in each bucket: a value that moves within the bucket reads further off, by as much as it moves.

From the 12 m level and coarser, a `rate` or `increase` window holding only one sample of a counter has a value where raw has none, when a level row serves that sample and its value is a number: the row also gives a point at its bucket's start, valued before the row's increase, and the two points are extrapolated as any window is. For example, `increase(x[1h])` at a 12 m step, with the window's one sample, 1030, at its end and the sample before the window 1000, reads 45 (`rate` 0.0125); with no rise it reads 0. A single NaN has no value, as raw. A step between two samples more than 24 hours apart is not counted by any level: a counter sampled at 23:59:30 and next at 00:00:00 a day later, with nothing between, reads `increase(x[5d])` 0 from the 1 d level at that midnight, where raw reads 45.

**Freshness.** A query serves what is stored when it runs and never waits for a build, and reads nothing after its last step. A selector read at a level reads that level's rows and nothing else; a query whose selectors read at a level have a native-histogram sample in their ranges is read raw instead, as without rollups. A level builds each bucket after the bucket has ended. While its builds succeed, with the default levels its newest built bucket is at most 270 s behind now at 1 m, 16 minutes at 12 m, 2 hours 5 minutes at 2 h and 24 hours 6 minutes at 1 d. A failed build is retried by the next, which starts where the last success ended and builds at most 5 minutes of buckets at 1 m, and 10 buckets at a coarser level, per run, so a level that fell behind catches up over several runs. While a level's builds are stopped, that level and the levels built from it stay at their newest built bucket, and repeating a query shows nothing newer from them. A 1 m build never starts earlier than `PULSUS_METRICS_LANDING_RETENTION_HOURS` (6 by default) less 12 minutes before now, so after a longer stop the time between its last build and that point is never built, at 1 m or at the levels built from it. A newer bucket appears in the first answer after the level has built it. A level is read only for a range at or past its switch point (3 hours for 1 m), so while builds succeed the time not yet built is the newest few percent of the panel. A panel read at a rollup level ends at the newest bucket every shard has built: a few minutes before now at the one-minute level, and correspondingly longer at the coarser levels. A part of a query under `@` is the same at every step and does not end the panel. An instant query, and a selector with `@`, read a level's window up to that bucket, if it is earlier than the time asked: `rate(x[3h])` at 12:00 over a level built to 11:57 is the rate from 08:57 to 11:57. The answer and `time()` have the time asked. Time before a level's first build, and a bucket a level never built, have no value from that level, even where raw samples exist. An instant query reads a level only when every selector's range is at or past that level's switch point.

**Data older than the raw retention.** Raw samples are kept `PULSUS_RETENTION_DAYS` (`R`) days; a level can be kept longer (`PULSUS_ROLLUP_RETENTION_DAYS`, [docs/configuration.md §7](configuration.md#7-retention-schemaschemash)). For a range query whose window reaches before `now − R`:

| case | answer before `now − R` |
|---|---|
| a selector read at a level that keeps that day | the level's rows, within the distances above |
| a selector read at a level that does not keep that day | nothing |
| a selector read raw: a function not listed above, a selector whose conditions hold only at levels that did not keep that day, native-histogram samples | nothing |
| `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/<name>/values` | the series of the days kept: the series catalogue keeps the largest of `R` and every level's retention |
| `/api/v1/metadata` | metrics written within that same largest retention |
| `storageRetention` in `/api/v1/status/runtimeinfo` | `R` |

Each level but the last answers ranges shorter than the next level's switch point, and `schema/schema.sh` refuses a retention shorter than ⌈that switch point ÷ 86400⌉ + 1 days, so a range that ends now and selects a level finds every day it touches. The last level answers every range from its switch point up; kept `L` days, it holds the UTC days that ended after `now − L` days, so a longer range returns those days only, reaching back between `L` and `L + 1` days (one day more until a TTL merge removes an expired day). A range that ends in the past reaches further back than its length and reads what the selected level kept.

**Explain.** With `X-Pulsus-Explain: 1`, a range query read at the level's bucket ends has a first stage `rollup_lattice` naming the width and the first and last bucket end, in milliseconds; the stages of its read follow. Each window read as a chart (above) has a stage `inner_chart` with its expression and its first and last moment and step, and then the stages of its read; those of the rest of the query come last. A routed selector has a stage `rollup_route` naming the level's table, the function's use, the step and the range, and one stage `rollup_piece` with its statement, which reads the level's rows (or, for a query over native histograms, the raw samples) and, when the label cache could not answer, the series' labels, and a note naming the table, the column and the window read (`metric_samples_720s.max served (lo, hi]`). A node the database answers over a rollup level has a stage `pushed_aggregate` in place of its selectors' `rollup_piece` stages. `exactness` is `"rollup"` when a query's steps take the value of the bucket that holds them, when a selector is read at a level, or when a selector's range was rounded (rounding, above); otherwise `"raw-exact"`.

**The stages of a PromQL request**, at a level or raw, are the statements ClickHouse was sent for the evaluation that gave the answer, each once, with lines that are not SQL and say what was decided. The stage `pushed_aggregate` of an aggregate ClickHouse worked out begins with what it computes, the last step first, then what it reads: `sum by (i); numbers applied: 1; rate[5m]` for one selector, `sum by (i); numbers applied: 1; / on (job); the last reading within 5m; rate[5m]` for two under an operator, where the numbers on the result stand before the operator and those on a side before its reading. Functions are told the same way, the last applied first: `sum; functions applied: clamp_max 1; rate[5m]`. Three selectors or more, or two under `or`, `and` or `unless`, are told as an expression of their places in the query, then what each reads: `sum by (job); (1 or 2) or 3; rate[5m]; rate[5m]; rate[5m]`. `topk by (i) (5, rate(m[5m]))` is told `topk 5 by (i); rate[5m]`. A read whose series are split over several statements is one stage: the first one's text, and a note counting the others, which differ only in the series they name (`(+3 more chunks like this one, 2000 fingerprints total)`). A read that sends its float samples and its native histograms as two statements has a stage for each. Listed reads sent as one statement are the one stage `combined_read`. A `series_resolution` stage is the lookup sent for a selector's series, or says where they came from: `label cache: 2 matching series`, or `label lookup: made inside a statement below`. The stages are ordered for reading, not by when each statement was sent: statements that do not wait for one another are sent together. The line that says a node was declined stands before the reads made in its place. In the steps that are evaluated, and not taken from the read cache, an aggregate that ClickHouse does not work out has a line `declined: <reason>`: `Aggregation`, `RangeFunction`, `Function`, `Operator`, `Parameter`: no statement computes that part of the query yet, as `%`, `exp` or a ninth operand under one aggregate, or, for `RangeFunction`, not with the number given (`quantile_over_time(2, …)`), or a last digit would decide the answer (above). `Selector`: a subquery read from its samples, `info()`, `anchored`, `smoothed`, one under `histogram_count`, `histogram_sum` or `histogram_avg`, one of a pair without a metric name, or a metric name with another matcher on the name. `NameGrouping`: `by (__name__)` over a range function or over a pair, as `sum by (__name__) (a / b)`. `Matching`: `fill`, or `on`, `ignoring`, `group_left` or `group_right` with more than two operands or a set operator. `GridOverflow`: times at the end of what 64 bits hold. `StatementTooLarge`: the statement would be longer than ClickHouse is sent, or what a function, a third operand or a set operator adds is applied to the values in more than 8 KiB of text. `TypeOrUnit`: a series has `__type__` or `__unit__`, which the aggregate keeps or an operator inside takes away, under more than two operands or a set operator. `TypeOrUnit`, `NoSeriesListed`, `HistogramSamples`, `MatchCardinality`, and `StatementTooLarge` for the whole statement: known only once the series are found or a statement is answered. A matching error is answered as the error, without an explain. An aggregate ClickHouse would work out can have neither a line nor a statement: its selector has no series and nothing is sent for it, or a request that is only explained stops at the lookup before it.

---

### 3.7 Explain only

With `X-Pulsus-Explain: only`, these routes compile the request and send nothing to ClickHouse:
`/api/v1/query`, `/api/v1/query_range`, `/api/v1/labels`, `/api/v1/label/{name}/values`, `/api/v1/series`,
`/api/v1/metadata`, `/api/v1/query_exemplars`, and the routes another section lists under **Explain only**. The answer is `200` with `{"status":"success","data":{"resultType":"explain","explain":{...}}}`
and no `result`. `explain` holds `result_type`, `routing` (`{"chosen":"raw"|"rollup","reason"}` from the selectors' planned reads, `null` when
nothing is evaluated), `stages` and `plans`, and:

- `statements`: each statement the request would send first, as `{"sql","settings"}`: the exact text and
  every parameter of its HTTP request as `[key, value]` pairs in order; `log_comment` is this response's `X-Pulsus-Query-Id`.
- `stages`: on a route with no `X-Pulsus-Explain: 1` explain, one stage per statement, named for the route
  (`labels`, `label_values`, `series`, `metadata`, `exemplars` above), and `routing` is `null`.
- `undetermined`: what the list cannot settle — `memory: these statements are sent only if the memory route
  declines`, `statements after these depend on their rows`, `selector <i>: what it sends after this
  statement depends on its rows`, `node <p>: its selectors are read again if this statement's rows decline
  it`. Empty when the list is complete.
- `memory`: On `/api/v1/query` and `/api/v1/query_range`: `off` with no memory route (§3.1); `none` when
  nothing is evaluated; `declined:<outcome>` when this server's checks send the query to ClickHouse
  (`request` when `stats` is set); `candidate` when they pass, and free slots, the other servers' answers
  and the size limit decide when it runs. `off` on every other route.
- `read_cache` (`query_range`, cache on): the read cache's decision for this request now: `covered` (no
  statement), `hit` (the statements of the steps after the kept points), `miss`, or `bypass:<reason>`.
  `stats` does not change it.

The request is not served: nothing is counted, kept or evicted, and a tenant unknown to this server stays
unknown. Errors are those of the same request without the header.

### 3.8 `compare()`

A PulsusDB addition to PromQL. `compare(<input>, <selection>)` says what the series in the selection have in common that the other series of the input have not. Requests fail. Where do they come from?

```promql
compare(rate(http_requests_total[5m]), rate(http_requests_total{status=~"5.."}[5m]))
```

| Label and value | `__meta_type="selection"` | `__meta_type="baseline"` |
|---|---|---|
| `status="200"` | 0 | 1 |
| `status="500"` | 1 | 0 |
| `pod="c"` | 0.9 | 0.3 |
| `zone="z1"` | 0.1 | 0.7 |
| `zone="z2"` | 0.9 | 0.3 |
| `pod="a"` | 0.05 | 0.4 |
| `pod="b"` | 0.05 | 0.3 |

Pod `c` in zone `z2` gives 90% of the failing requests and 30% of the others. Each row is two series of the answer, with the one label and `__meta_type`.

**What is compared.** Each series of the input counts with its value: here, its requests a second. It is in the selection where a series with the same labels is in the second argument at that step; the metric's name is not compared. So the second argument can be another metric: `compare(memory_working_set_bytes, rate(container_restarts_total[1h]) > 0)`. Only the input's values count, so an input with all its series, as `compare(up >= bool 0, up == 0)`, compares how many there are: each counts 1.

**What is kept.** The values whose two shares are at least 0.01 apart: at most 10 of a label and 100 in all, the widest gap first. An instant query's answer is in that order. A range query decides for each step which values are kept, and its series are in the order of their labels, as those of `topk` are. A label value that every series of the input has is left out.

**What an argument can be.** A selector, with a metric name or without, or a range function of one that the database works out, each with numbers and comparisons with numbers around it: `up == 0`, `{job="api"}`, `rate(a[5m]) * 60 > 5`. Or an aggregation that the database works out, over one metric or over several: `sum by (route, zone) (rate(a[5m])) > 100`, `topk(3, rate(a[5m]))`, `sum by (pod) (errors / requests)`. Its results are then what is compared, with the labels they have: `topk` compares the series it keeps, `sum by (route)` its routes.

The last digit of `avg_over_time`, `stddev_over_time`, `stdvar_over_time`, `delta`, `deriv` and `predict_linear` can differ in the database (§3.6). A series whose value is exactly the number it is compared with can then be on the other side than in the same expression asked alone: over three samples of 0.1, `avg_over_time(m[1m]) > 0.1` selects the series. `floor`, `ceil`, `round`, `sgn` and `sqrt` of such a value can be off by a whole step in the same way, and `sqrt` of a value near 0 can be a number in one and `NaN` in the other.

| Where | What happens |
|---|---|
| Nothing is selected, or everything is, or an argument has no series | no answer for that step |
| The input has a value below 0, an infinite one or `NaN` at a step | no answer for that step, and the notice `compare() needs finite values of 0 or more in its first argument: steps with others have no answer`. `compare(x >= 0, …)` leaves such series out |
| A native histogram in a selector by itself | it is left out, with the notice `ignored histogram in compare aggregation` |
| A native histogram under a function or with a number applied, where a step reads it | `422`, `not yet supported: compare() over rate() of native histograms` |
| A native histogram under an aggregation | as in that aggregation by itself where it leaves one out or counts it: `max` has its notice, `count` counts it. Under any other, `422`, `not yet supported: compare() over sum() of native histograms` |
| A native histogram that no step reads, as between two steps an hour apart under `rate(a[5m])` | nothing: the answer is the one without it. For an instant or `@` read at a rollup level, one from shortly before the window can cause a read of the raw samples; that answer is the exact one, and can differ from the level's |
| An aggregation over a vector match with more than one series on a side that must have one | `422`, with the first such step: `compare(): the second argument has more than one series for the same match group of "/" at 2026-01-05T14:20:00Z; ask it alone to see which` |
| An aggregation over a match that copies a label, as `group_left (node)`, where that label changes within the range and decides the group | `422`, `not yet supported: compare() over sum() with a copied label that changes within the range` |
| An aggregation over two or more operators between metrics, or over `or`, `and` or `unless`, where a series has the label `__type__` or `__unit__` and arithmetic takes it away or the aggregation keeps it | `422`, `not yet supported: compare() over sum() of this match of series with the label __type__ or __unit__`. `sum by (pod) (a / b)` is answered |
| Any other argument | `422`, which names it: `not yet supported: compare() over label_replace()`, `… over "or" between two vectors`, `… over "^" with a number`, `… over sum() of max()` |
| A `compare` inside a subquery | `422`, `not yet supported: compare() inside a subquery` |

Around it stands whatever takes an instant vector, as in `topk(3, compare(…))`. The database works a comparison out in one statement, so it is never answered from the read cache (§3.2) or from the recent samples in memory (§3.1). A second statement is sent where the first read a rollup level (§3.6) and a step's window there has a native histogram, or for an instant or `@` the time shortly before it: a level holds none, so the second reads the raw samples, and its answer is the one returned. Read at a level, a comparison ends at the newest bucket that every server has built; where one of its arguments has no level, both are read raw.

### 3.9 What something costs: `costql:`

A dashboard asks for cost in PromQL, on `query` and `query_range`. The bills are those published through the [Cost API](#11-cost-api-costql). What did each provider cost in November? The panel sends an instant query for 1 December 00:00 UTC, and `$__range` is 30 days:

```promql
sum by (provider) (sum_over_time(costql:effective[$__range]))
```

| `provider` | `currency` | Value |
|---|---|---|
| `GCP` | `GBP` | `330.01` |
| `AWS` | `JPY` | `1234` |
| `AWS` | `USD` | `30.50` |

Each answer says up to when its costs are complete. On 3 December at 12:00, a panel over the last 3 days and 12 hours asks `sum by (billing_account) (sum_over_time(costql:effective{billing_account="A"}[$__range]))`. Google has reported to 2 December 08:00:

```json
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"billing_account":"A","billing_currency":"GBP","cost_basis":"effective","cost_kind":"money","cost_origin":"provider","currency":"GBP"},"value":[1796299200,"56.00"]}]},"warnings":["data complete to 2026-12-02T08:00:00Z (gcp-main)"],"cost":{"attribution":"charge_start","complete_until":[{"source_id":"gcp-main","granularity":"hour","from":"2026-11-02T00:00:00Z","until":"2026-12-02T08:00:00Z"}],"windows":[{"t":1796299200,"from":"2026-11-30T00:00:00Z","until":"2026-12-02T08:00:00Z"}]}}
```

**The amounts.** They are added up as decimal numbers and rounded once, half to even, to the decimals of the currency: two for most, none for `JPY`, three for `KWD`. Different currencies are never added together: `sum(…)` gives one series for each.

| Name | FOCUS column |
|---|---|
| `costql:billed` | `BilledCost` |
| `costql:effective` | `EffectiveCost` |
| `costql:list` | `ListCost` |
| `costql:contracted` | `ContractedCost` |
| `costql:invoice` | `BilledCost`, of whole bills (below) |

A provider may leave out the list and the contracted cost. A point whose window has a charge without the amount asked for is not shown, and a warning says so.

**The time.** A point at time T with a range of one day has the charges that start from T less a day up to, and not including, T. So in a chart with a step of one day, `sum_over_time(costql:effective[$__interval])`, the cost of 20 November stands at 21 November 00:00. A window without charges has no point. `offset` and `@` work as for a metric.

**Up to when costs are complete.** A source that is sent by day (§11.3) is complete from its first reported day up to its **cutoff**. A figure holds only what is complete for every source that can be in it, so a total of two sources ends at the earlier cutoff, for both. Costs of any other source are shown as they came, and a warning names it.

| A window that | In a chart whose range is longer than its step | Elsewhere |
|---|---|---|
| is complete | has its point | has its point |
| is complete in part | has no point | has a point of the complete part, listed in `cost.windows` |
| is not complete | has no point | has no point |

| Member of `cost` | |
|---|---|
| `attribution` | `charge_start`: a charge counts on the day it starts |
| `complete_until` | Each source that can be in the answer: `source_id`, `granularity`, and `from` and `until`, between which it is complete; both `null` if that is not known |
| `windows` | The windows that were shortened: the point's time `t`, and what it holds, `from` and `until`. Left out when there are none |
| `unknown` | Points that are not shown: the series' `labels`, the time `t` of the first, and the `reason`. Left out when there are none |

| `reason` | |
|---|---|
| `not_yet_reported` | The window ends after the cutoff |
| `incomplete_source` | The window begins before the first complete day |
| `basis_unavailable` | A charge in the window lacks the amount asked for |

A window that is complete and has no charges has no point, and is not listed. The warnings say the same in words: `data complete to 2026-12-02T08:00:00Z (gcp-main)`, or `azure-main has not reported yet; its costs are not in this answer`. A source that has stopped holds every total that it can be in at its cutoff; a filter leaves it out, as `{billing_account!="B"}`.

**Whole bills.** `costql:billed` adds up charges by their date; `costql:invoice` adds up whole bills, and the time range says which. What is on November's bills? An instant query for 1 December 00:00 UTC, with `$__range` 30 days:

```promql
sum by (billing_account) (sum_over_time(costql:invoice[$__range]))
```

| `billing_account` | Value |
|---|---|
| `A` | GBP `342.00` |
| `C` | USD `30.50` |

`costql:billed` gives GBP `360.00` for A. The bill also has a charge of 2 on 1 December at 03:00, when Google's month still ran, and a credit of 20 for October. `sum by (billing_month) (sum_over_time(costql:invoice[$__range]))` from 1 October to now gives each month's bills side by side.

A bill is a billing account and a billing period. It counts as a whole, or as far as it has come:

- if the range holds more than half of its period, or exactly its first half; or
- if it runs now, and the range begins on the first day of its month or of an earlier one, reaches into the bill and ends at most 5 minutes before now, or later.

| Range, asked on 10 December at 12:00 | Bills |
|---|---|
| November, in any time zone | November's |
| 10 to 20 November; the last 7 days | none |
| This month | December's so far |
| This quarter | October's to December's so far |
| The last 30 days | November's, of which it holds 20.5 days |

Every published line of a counted bill counts, also after the cutoff. A request does not say its time zone, so for some hours around the turn of a month "this month" can lack the new bill, or have the old one too; the answer names the months that it counted. For bills that run from one month's middle to the next's, pick a range from the bill's first day to now.

| Member of `cost` | |
|---|---|
| `attribution` | `bill` |
| `complete_until` | As above |
| `bills` | Each counted bill: `source_id`, `billing_account`, `month`, `from`, `until` and `state`. The filters on `provider` and `billing_account` apply to it, other filters do not. `[]` if none counts |

`month`, and the label `billing_month`, are the month that holds the middle of the period: 20 November to 20 December is `2026-12`.

| `state` | |
|---|---|
| `open` | Days of the bill are still to come. For a source that is not sent by day: its period is not over |
| `closed` | Every day of it has been reported. The provider can still correct it |
| `unknown` | The source does not say whether all of it was sent |

An info names the months, as `whole bills counted: 2026-10, 2026-11, 2026-12 (open)`. For an account whose bill does not count, a warning says why: `aws-main has no bill in this range for account D`, `this range does not hold most of the bill of account D for 2026-12 (aws-main)`, or `bills that began before 2025-01-01T00:00:00Z are no longer all kept: not counted for account A (gcp-main)`.

**The labels.** A filter (`=`, `!=`, `=~`, `!~`), `sum by` and `sum without` take these. A label without a value is absent from the series, and a filter sees it as the empty text.

| In an answer | Labels |
|---|---|
| Without `sum by` | `provider`, `billing_account`, `sub_account`, `region`, `service_category`, `cloud_service`, `charge_category`, `resource_id` |
| When `sum by` names it; without `sum by`, when a filter names it | `zone`, `resource_type`, `charge_class`, `service_subcategory`, `host_provider`, `invoice_issuer`, `sku_id`, `sku_price_id`, `commitment_discount_id`, `commitment_discount_status`, `commitment_discount_type`, `sub_account_name`, `"focus:BillingAccountName"`, `"focus:ResourceName"`, `"focus:CommitmentDiscountName"`, `"focus:ChargeDescription"`, `"tag:<key>"`, `"tag_type:<key>"`, `"tag_state:<key>"` |
| When `sum by` names it, for `costql:invoice` only | `billing_month` |
| Always | `currency`, `billing_currency`, `cost_basis`, `cost_origin`, `cost_kind` |

**Tags.** What does each team spend? `"tag:<key>"` is the text of a tag. The key is written exactly as the cloud delivers it: `Team` and `team` are two tags. A label with a `:` stands in quotes:

```promql
sum by ("tag:team") (sum_over_time(costql:effective[$__range]))
```

| `tag:team` | `tag_state:team` | Value |
|---|---|---|
| `pay` | `value` | GBP `180.00` |
| `data` | `value` | GBP `120.00` |
| `data` | `value` | USD `30.50` |
| `(untagged)` | `absent` | GBP `20.00` |
| `(untagged)` | `empty` | GBP `5.00` |
| `(untagged)` | `unknown` | GBP `60.00` |

Untagged amounts stand in lines of their own, so the lines add up to the bill. `"tag:<key>"` brings `"tag_type:<key>"` and `"tag_state:<key>"` with it, and `sum without` takes all three away; either of the two can also be named alone.

| The bill has for the key `team` | `tag_state:team` | `tag_type:team` | `tag:team` in an answer |
|---|---|---|---|
| `"pay"` | `value` | `string` | `pay` |
| `true`; `4` | `value` | `bool`; `number` | `true`; `4` |
| `{"a":1}`; `["a"]` | `value` | `object`; `array` | no such label |
| `""` | `empty` | | `(untagged)` |
| `null` | `null` | | `(untagged)` |
| Other tags only | `absent` | | `(untagged)` |
| No tags column, or a null in it | `unknown` | | `(untagged)` |

- A filter on `"tag:<key>"` matches only charges whose tag has a text. So `{"tag:env"!="prod"}` leaves the untagged out, and `{"tag:env"=""}` matches nothing.
- `{"tag_state:team"!="value"}` asks for the untagged alone.
- An answer without an `(untagged)` line in a currency has no untagged amount for the filters, the cost name and the time asked. PulsusDB makes no such line up. An amount that cannot be given is in `cost.unknown`. The warnings name the gaps that PulsusDB knows of; without one, a charge can still be missing.
- A tag and a name are shown as the bill has them. Keep people's names and addresses out of tags, and decide who may open the dashboards.

**What is answered.** `sum_over_time` of a cost name over a range, by itself or in one `sum`, `sum by` or `sum without`. Everything else is refused, never answered in part:

| Asked | HTTP | `errorType` | `error` |
|---|---|---|---|
| `sum_over_time(costql:efective[1d])` | `400` | `bad_data` | `UNKNOWN_COST_NAME: costql:efective is not a cost name; this server has costql:billed, costql:effective, costql:list, costql:contracted, costql:invoice` |
| `sum by (service) (…)`, or a filter on it | `400` | `bad_data` | `UNKNOWN_DIMENSION: service is not a label of a cost name; these are: …` |
| `costql:effective` without a range | `400` | `bad_data` | `INVALID_CONTEXT: costql:effective is read over a range: sum_over_time(costql:effective[$__range])` |
| A filter on a date, as `billing_month="2026-11"` | `400` | `bad_data` | `INVALID_CONTEXT: the time range picks the charges; billing_month cannot stand in a filter`; of `costql:invoice`, `… picks the bills; …` |
| `costql:invoice` on `query_range` | `400` | `bad_data` | `FUNCTION_NOT_AVAILABLE: costql:invoice is not available over time on this server yet; ask for one figure, or sum by (billing_month)` |
| `costql:invoice` with `offset` or `@` | `400` | `bad_data` | `FUNCTION_NOT_AVAILABLE: offset is not available for costql:invoice on this server yet; the time range picks the bills` |
| A request parameter that begins with `cost_` | `400` | `bad_data` | `INVALID_CONTEXT: cost_fill_policy is not a parameter of this server` |
| Another function, operator or aggregation: `topk(1, …)`, `… * 2` | `400` | `bad_data` | `FUNCTION_NOT_AVAILABLE: topk is not available for cost names on this server yet; …` |
| `sum without (currency) (…)` | `422` | `execution` | `CURRENCY_MISMATCH: sum without (currency) would add different currencies` |
| `sum without (cost_basis) (…)` | `422` | `execution` | `UNIT_MISMATCH: sum without (cost_basis) would add amounts of different kinds` |
| More series than `PULSUS_COST_MAX_SERIES` | `422` | `execution` | `QUERY_LIMIT_EXCEEDED: the answer has more than 10000 series (PULSUS_COST_MAX_SERIES); group by fewer labels` |
| More rows to read than `PULSUS_COST_MAX_ROWS_READ` | `422` | `execution` | `QUERY_LIMIT_EXCEEDED: the query reads more than 1000000000 rows (PULSUS_COST_MAX_ROWS_READ); choose a shorter range or add a filter` |
| The database was built without CostQL's settings | `503` | `unavailable` | `SOURCE_UNAVAILABLE: this database was built without CostQL` |
| No server of a shard answers, or all of them lag | `503` | `unavailable` | `SOURCE_UNAVAILABLE: not every bill line can be read now; send it again` |
| The connection to ClickHouse breaks, also while rows arrive | `503` | `unavailable` | `SOURCE_UNAVAILABLE: …; send it again` |

A cost of which not everything could be read is never answered in part.

The points of an answer count against `PULSUS_PROMQL_MAX_SAMPLES`; one that is not shown does not. They are counted before `limit` leaves series out. With `limit`, `windows` and `unknown` say nothing of the series that it leaves out. Each query is at most two statements to ClickHouse: how far each source has reported, then the costs. One of `costql:invoice` is at most three, with the bills that meet the range between them. With `X-Pulsus-Explain` they are the stages `cost_sources`, `cost_bills` and `cost`. A range query with a cost name is not kept in the read cache (§3.2). Cost names are not listed by the series, label and metadata routes (§3.3). A pushed metric whose name begins with `costql:` is stored, and cannot be read by that name here.

### 3.10 What the clouds emitted: `carbonql:`

A dashboard asks for emissions in PromQL too. The figures are those published through the [Carbon API](#12-carbon-api-carbonql), in kilograms of CO2e. What did our clouds emit in November? The panel sends an instant query for 1 December 00:00 UTC, and `$__range` is 30 days:

```promql
sum(sum_over_time(carbonql:emissions[$__range]))
```

| Cloud and account | Location-based | Market-based |
|---|---|---|
| `gcp`, `GB-1` | 240 | 92 |
| `aws`, `P-1` | 180 | 35 |
| `azure`, `Z-1` | never published | 20, which only the cloud's portal calls market-based |
| Together | **420** | **147** |

```json
{"status":"success","data":{"resultType":"vector","result":[
  {"metric":{"basis":"location","kind":"reported_gross","months":"2026-11"},"value":[1796083200,"420"]},
  {"metric":{"basis":"market","kind":"reported_gross","months":"2026-11"},"value":[1796083200,"147"]}]},
 "warnings":["location: without 1 account: never published on this basis (azure Z-1)","market: 20 of 147 kg rests on a portal label (azure)"],
 "carbon":{"unit":"kgCO2e","months":{"location":["2026-11"],"market":["2026-11"]},
  "methods":[{"provider":"aws","versions":["v3.0.1"]},{"provider":"azure","versions":[]},{"provider":"gcp","versions":["17"]}],
  "notes":[{"code":"left_out","basis":["location"],"left_out":[{"state":"never_published","months":[],"accounts":[["azure","Z-1"]]}]},
   {"code":"by_label","basis":["market"],"kg":"20","of":"147","providers":["azure"]}]}}
```

The two bases are two ways to count the same emissions, so they are never added.

**The months.** Clouds report whole months, and those of February 1970 and later can be asked for. A month counts, whole, when the range holds more than half of it in UTC, or exactly its first half. Asked on 28 December, when no cloud has published December:

| Range | Months that count | First warning |
|---|---|---|
| 1 November to 1 December | November | |
| 1 January to now | January to November | `2026-12: not yet published` |
| The last 30 days | November | `2026-12: not yet published; showing 2026-11, the last published` |
| 10 to 20 November | none, so no value | `the range holds most of no month: the clouds report whole months` |

A range that ends less than five minutes ago, or later, ends at the last published month of each basis. That is the newest month, of this one and the 24 before it, that an account has published while no account that publishes the basis is still expected to. An account is expected to until the day its source's manifest names in `published_by_day` is over; from then on it is named as missing and holds nothing back. If the range holds no month up to the last published one, that month is shown in their place, and the warning and the label `months` say so.

**What is missing is named.** A total never lacks an account without a word. An account can be known from a delivery, from an import that was begun, or from what its source said of a read ([§12.5](#125-a-read-that-made-no-delivery)). For each account and month on a basis, the first that fits:

| `state` | The warning says | When |
|---|---|---|
| `never_published` | `never published on this basis` | Neither the manifest nor any delivery of the account names the basis |
| `no_total` | `no total on this basis` | There is a delivery, and it has no figure on the basis |
| `unfinished` | `published, not captured: delivery unfinished` | An import was begun for the month, none is published, and no read went wrong at its `read_at` or later |
| `denied`, `read_failed`, `not_whole`, `not_listed`, `not_in_export`, `gone` | §12.5's, as `access denied` | The last read of the month came to this |
| `empty_answer`, `not_yet_published` | §12.5's, as `due, but not yet published` | The same, and the day `published_by_day` of the next month is over |
| `before_first` | `before the first month held` | The account's first delivery is of a later month |
| `not_yet` | `not yet published` | The day `published_by_day` of the next month is not over, in UTC |
| `not_known` | `not known` | Otherwise |

Only `not_yet` holds the last published month back. So an account whose last read was refused is named, and the others' new month is shown.

A figure that is older than the last read still counts, and a warning says so: `market: 1 account shows an earlier read: azure Z-1 for 2026-11, access denied since 2026-12-20`. The day is that of the first read which came to this since the last one which did not. A read that finds the month as it is held, or a new delivery, clears it.

**Which accounts are missing, and why?** `carbonql:coverage` is 1 for each account and month:

```promql
sum_over_time(carbonql:coverage{state!="whole"}[$__range])
```

| `provider` | `billing_account` | `months` | `state` | `reason` | Value |
|---|---|---|---|---|---|
| `aws` | `P-1` | `2026-11` | `read_failed` | `file 2 of 3 could not be read` | 1 |
| `azure` | `Z-2` | `2026-11` | `denied` | `access denied` | 1 |

It asks about the months that `carbonql:emissions` counts on any basis, and about those that the range picks and that are not published yet, up to the current one. A state is that of the table above, without the basis:

| `state` | `reason` |
|---|---|
| `whole` | No such label; or what is said beside an older figure, `access denied since 2026-12-20` |
| `no_row`, for a `sub_account` only | `no row for this account; 2026-12 was read whole` |
| Any other but `never_published` and `no_total` | The words of the table above; of `read_failed` the sender's own, if it gave any |

`{reason!=""}` is all there is to look at. `sum by (state) (…)` counts the accounts in each state for each month. `sub_account` asks about the projects and accounts inside a billing account: those that its deliveries name, of whatever month. One that no delivery names can be asked about with `{sub_account="333"}`; every billing account that the other filters let pass then answers for it. It is never 0 kg because a month lacks it: it may have moved. A billing account of which no delivery names a project has one series without the label. A project without an ID is `(id gone, number 802583874831)`.

| Label of `carbonql:coverage` | In an answer | `sum by` | `sum without` | In a filter |
|---|---|---|---|---|
| `provider`, `billing_account`, `state`, `reason` | without `sum` | yes | yes | yes |
| `sub_account` | when `sum by` or a filter names it | yes | yes | yes |
| `usage_month` | when `sum by` names it | yes | yes | no |
| `months`, the one month | always | yes | refused | no |

`carbon` has the members `months`, those asked about, and `notes`. Of the notes below an answer has `no_value` and `no_delivery` alone: its rows say the rest. Without a row it says nothing.

**The labels of `carbonql:emissions`.** A label without a value is absent from the series, and a filter sees it as the empty text.

| Label | In an answer | `sum by` | `sum without` | In a filter |
|---|---|---|---|---|
| `provider`, `billing_account` | without `sum` | yes | yes | yes |
| `usage_month`, such as `2026-11` | when `sum by` names it | yes | yes | no |
| `basis`: `location`, `market`, or another that a source names | always | yes | refused | yes |
| `kind`: `reported_gross`, as credits are not subtracted | always | yes | refused | yes |
| `months`: those from which the series has a figure, such as `2026-07 to 2026-11` | always | yes | refused | no |

**What an answer says beside its series** stands in `warnings`, and with all its values in `carbon.notes`, one note each:

| `code` | Example of the warning |
|---|---|
| `no_value` | `no carbon figures have been delivered` |
| `period_read` | `2026-12: not yet published` |
| `left_out` | `location: without 1 account: never published on this basis (azure Z-1)` |
| `last_read` | `market: 1 account shows an earlier read: azure Z-1 for 2026-11, access denied since 2026-12-20` |
| `in_part` | `location: without part of 1 account: no total on this basis for 2026-11 (oci O)` |
| `no_delivery` | `nothing delivered yet: gcp-main` |
| `not_counted` | `without 5 kg whose basis is not stated`, or `location: without 9 kg with a 20-year horizon` |
| `by_label` | `market: 20 of 147 kg rests on a portal label (azure)` |
| `differs` | `market: the clouds' own totals differ from their scopes by 2 kg; the scopes are counted` |
| `mixed` | `holds more than one method version: gcp 16 and 17` |
| `contents` | `location: as each cloud reports it: p scopes 1 and 2; q scopes 1, 2 and 3` |
| `negative` | `market: holds negative figures (aws)` |
| `gas` | `market: 2 kg are labelled CO2 (oci)` |

A warning names three accounts and then how many more there are, and none where the same holds for every account that publishes the basis; the note has them all. What holds for several bases is said once. The other members of `carbon` are `unit`, `months`, those from which each basis has a figure, and `methods`, the method versions of each provider. An answer cannot know that a cloud has published a month early and nobody has sent it yet: that is `not yet published` too.

**What is answered.** `sum_over_time` of `carbonql:emissions` or `carbonql:coverage` over a range, by itself or in one `sum`, `sum by` or `sum without`, as an instant query. Everything else is refused, never answered in part:

| Asked | HTTP | `errorType` | `error` |
|---|---|---|---|
| `carbonql:emision` | `400` | `bad_data` | `UNKNOWN_CARBON_NAME: carbonql:emision is not a carbon name; this server has carbonql:emissions, carbonql:coverage` |
| `carbonql:restatement`, `method_info`, `spend`, `list_spend`, `consumed_quantity` | `400` | `bad_data` | `FUNCTION_NOT_AVAILABLE: carbonql:restatement is not available on this server yet` |
| The name without a range | `400` | `bad_data` | `INVALID_CONTEXT: carbonql:emissions is read over a range: sum_over_time(carbonql:emissions[$__range])` |
| On `query_range` | `400` | `bad_data` | `FUNCTION_NOT_AVAILABLE: carbonql:emissions is not available over time on this server yet; ask for it with an instant query` |
| `offset`, `@` | `400` | `bad_data` | `FUNCTION_NOT_AVAILABLE: offset is not available for carbonql:emissions on this server yet; the time range picks the months` |
| Another function, operator or aggregation | `400` | `bad_data` | `FUNCTION_NOT_AVAILABLE: rate is not available for carbon names on this server yet; …` |
| A filter on `usage_month` or `months` | `400` | `bad_data` | `INVALID_CONTEXT: the time range picks the months; usage_month cannot stand in a filter` |
| `cloud_service`, `region`, `sub_account`, `scope`, `team`, of `carbonql:emissions` | `400` | `bad_data` | `FUNCTION_NOT_AVAILABLE: region is not available for carbon names on this server yet` |
| Any other label | `400` | `bad_data` | `UNKNOWN_DIMENSION: pod is not a label of a carbon name; these are: provider, billing_account, usage_month, basis, kind, months` |
| A label that is none of `carbonql:coverage` | `400` | `bad_data` | `UNKNOWN_DIMENSION: basis is not a label of carbonql:coverage; these are: provider, billing_account, sub_account, usage_month, state, reason, months` |
| A request parameter that begins with `carbon_` | `400` | `bad_data` | `INVALID_CONTEXT: carbon_x is not a parameter of this server` |
| `sum without (basis) (…)` | `422` | `execution` | `UNIT_MISMATCH: sum without (basis) would add figures on different bases` |
| `sum without (kind) (…)`, or `(months)` | `422` | `execution` | `UNIT_MISMATCH: sum without (kind) would add figures of different kinds` |
| `sum without (months)` of `carbonql:coverage` | `422` | `execution` | `UNIT_MISMATCH: sum without (months) would count an account once for each month` |
| More series than `PULSUS_CARBON_MAX_SERIES` | `422` | `execution` | `QUERY_LIMIT_EXCEEDED: the answer has more than 10000 series (PULSUS_CARBON_MAX_SERIES); group by fewer labels` |
| Not every row of a delivery that counts could be read | `503` | `unavailable` | `SOURCE_UNAVAILABLE: not every row of the figures can be read now; send it again` |
| The connection to ClickHouse breaks, also while rows arrive | `503` | `unavailable` | `SOURCE_UNAVAILABLE: …; send it again` |
| The database was built without CarbonQL's settings | `503` | `unavailable` | `SOURCE_UNAVAILABLE: this database was built without CarbonQL`. If the tables are built while PulsusDB runs, a range for which nothing has to be read, such as 10 to 20 November, keeps this answer until PulsusDB is restarted |

Each query is at most two statements to ClickHouse: who has delivered what, then the figures. `carbonql:coverage` sends the first alone. That is the number for one try: after a broken connection the whole request can run once more. With `X-Pulsus-Explain` they are the stages `carbon_deliveries` and `carbon`. Each series counts as one against `PULSUS_PROMQL_MAX_SAMPLES`, before `limit` leaves series out. Carbon names are not listed by the series, label and metadata routes (§3.3). A pushed metric whose name begins with `carbonql:` is stored, and cannot be read by that name here.

## 4. Traces query API

**Retention.** A read that selects spans by a window — a search, a metrics query, a store-backed tag-values read, the service graph, the error origins — reads no span that started `N` days or more before the request, `N` being the retention the database states ([configuration.md §7](configuration.md)), whether or not storage has deleted it yet; a tag-catalog read lists only the names and values such a span carries; a metrics grid keeps its buckets and those before the cutoff hold no spans. A trace fetched by its id is not windowed and is served while storage holds it. No route refuses a window for its length, as the reference does past 168 h for a search or tag read and 24 h for a metrics read at its defaults: the read budgets bound every window.

#### Errors (§4.1-§4.6)

Every error a §4 **handler** writes — every row of every table below — is
a **bare `text/plain` body**: the message and nothing else, no JSON, no
keys, no trailing newline, under `Content-Type: text/plain; charset=utf-8`
and **no** `X-Content-Type-Options`. Issue #384 replaced PulsusDB's
earlier `{"status","errorType","error","position"?}` envelope with it; a
parse error's byte offset now travels inside the message, as the
reference's `line, col` does. An invalid `X-Scope-OrgID` is `400 invalid
X-Scope-OrgID` on every §4 route, before any parameter is read (issue
#738).

That container is the reference's, and *which* reference writer matters.
Tempo has two and they disagree:

- **The query frontend** serves every user-facing `/api/*` query route
  (`cmd/tempo/app/modules.go:500-512` @ grafana/tempo v3.0.2, each
  `base.Wrap(queryFrontend.…Handler)`). Its 4xx rejections are
  `*http.Response` values built with a **nil `Header` map**
  (`httpInvalidRequest`,
  `modules/frontend/metrics_query_range_handler.go:266-272`;
  `extractTenant`, `modules/frontend/util.go:15-25`; the same literal
  recurs across the search, tag, trace-by-ID and metrics handler files),
  which `handler.ServeHTTP` copies out verbatim
  (`modules/frontend/handler.go:113-116`: `copyHeader`,
  `WriteHeader`, `io.Copy`). Nothing sets a header, so Go sniffs the
  content type and no `nosniff` is emitted; nothing appends a terminator.
- **The querier's own handlers** call `http.Error`, which *does* set both
  headers and *does* append a newline — but they are registered only
  under `path.Join(api.PathPrefixQuerier, …)`
  (`cmd/tempo/app/modules.go:438-459`, `PathPrefixQuerier = "/querier"`
  at `pkg/api/http.go:67`), an internal path no client meets.

**This is not §2's container**, and the difference is exactly one header:
§2's writer (Loki's `WriteError`, `pkg/util/server/error.go:46-52` @
grafana/loki v3.7.4) sets `X-Content-Type-Options: nosniff` and this one
does not. The two agree on the content type and on the absent terminator.
The status code is the whole machine-readable classification on this
surface — there is no `errorType` field (the reference has none either).

**Scope of that claim: handler-written errors only.** Rejections made
*above* the handlers — the router's own `404`/`405`, and the server-wide
request-deadline layer's `408` — are not written by this container. They diverge
from the reference, they are pre-existing, and #384 neither changed nor
covers them (the same boundary #264 drew for §2).

**Explain only.** `X-Pulsus-Explain: only` (§3.7) is accepted on every route of this section but `/api/echo`, and
on their §8.1 aliases. A search lists the stages `X-Pulsus-Explain: 1` gives before its first statement's rows
arrive; when that statement is a `search_slice`, `undetermined` holds `statements after these depend on their rows`. So does a trace fetch's
first statement, a tag-values read answered from a bucket catalogue, and the clustered service graph's first
read in a process. Each other route's stages are named `trace`, `tags`, `tag_values`, `metrics`,
`service_graph` or `error_origins`.

### 4.1 Trace fetch

```
GET /api/traces/v1/trace/{traceId}         → OTLP-shaped trace (protobuf or JSON by Accept)
GET /api/traces/v1/trace/{traceId}/json    → force JSON
```

`traceId` is 1 to 32 hex characters, left-padded with zeros to 32. `404` with the plain-text body `trace not found` when absent.

**Content negotiation.** The default representation is OTLP-canonical JSON (protojson: hex trace/span ids, camelCase fields, 64-bit integers as strings) with `Content-Type: application/json`; no `Accept` header means JSON. `Accept: application/protobuf` (or its request-side alias `application/x-protobuf`) selects the protobuf `TracesData` encoding, returned as `Content-Type: application/protobuf` — deliberately asymmetric with OTLP *ingest*, which uses `application/x-protobuf` per the OTLP/HTTP spec; the query response follows the Tempo/Grafana client convention instead, and never emits `x-protobuf`. Quality values are honored per RFC 9110 (`;q=` weights, exact `type/subtype` > `type/*` > `*/*` specificity, `q=0` excludes; an equal-quality tie resolves to JSON). An `Accept` header under which neither served representation is acceptable (e.g. `text/plain`, or every matching range at `q=0`) is rejected with `406`. The `/json` suffix forces JSON unconditionally — it never consults `Accept` and never returns `406`. Every response from the negotiating route (success or error, a `401`, the request deadline's `408` and the refusal for memory included) carries `Vary: accept` per RFC 9110 §12.5.5; the `/json` route serves one representation and never adds `accept` to `Vary` (the global compression layer independently appends `accept-encoding` where applicable).

**Response shape.** One `TracesData` assembling every stored span of the trace; a span stored more than once is returned once per span id and kind (§1.0). Spans are returned in a canonical order — ascending `(startTimeUnixNano, spanId)` — so responses are byte-deterministic regardless of storage read order, except, before a merge, in which copy of a span stored with differing contents is returned (§1.0). Spans are grouped: one `ResourceSpans` per resource, holding one `ScopeSpans` per instrumentation scope, each listing its spans in that order; the groups are ordered by their first span. Two equal resources or scopes whose nested key/value lists or entity references were stored in a different order are returned as separate groups. **Within a span, a resource, an instrumentation scope, an event or a link, attribute order is not significant and is not preserved**: attributes are a map, the order a sender wrote them in is not stored, and the response emits them ascending by key — which is what keeps the body byte-deterministic; a duplicate key inside one scope keeps its first value, the §4.2 rule. **On a clustered deployment with the §2 consistency options off (the default), a fetch may read a replica that has not yet received a trace's spans and answer `404`, or answer with only the spans that replica holds, or render a resource without the attributes the sender sent**; `CLICKHOUSE_SELECT_SEQUENTIAL_CONSISTENCY` with its required quorum settings is what removes that, at the cost that section states.

**The JSON representation emits proto3 defaults; the protobuf one carries the same values as the reference's, in two recorded respects not the same bytes.** Our protojson spells out every field at its default — `"traceState":""`, `"flags":0`, `"attributes":[]`, `"droppedAttributesCount":0`, `"schemaUrl":""`, and a materialised `"status":{"message":"","code":0}` — where the reference omits them and answers `"status":{}`. Ids are hex rather than base64, `kind` and `status.code` are numbers rather than enum names, and the reference's own v1 route names its top-level key `batches` where ours (and its v2 route) say `resourceSpans`. **No consumer branches on any of this** — an omitted proto3 field and a field present at its default are the same value — and the protobuf representation, which is what the trace datasource requests on trace-by-ID, carries the same fields at the same values as the reference's, with two recorded differences in the bytes: attributes are ordered ascending by key in every scope rather than in the reference's reconstruction order, and a resource's entity references are returned rather than dropped. Both are ledgered — `traces-fetch-attribute-order-not-preserved` and `traces-fetch-returns-resource-entity-references`. Recorded with both sides measured as `traces-fetch-json-emits-proto3-defaults` in `docs/benchmarks/traces-differential-ledger.md`; note that this is the opposite of the omission rule §4.2 and §4.4 follow for a span's zero `durationNanos`, a trace's zero `durationMs` and a zero sample `value`, which is why it is written down rather than left to be inferred.

**Absent nullable submessages are materialised on read (issue #474).** OTLP makes `ResourceSpans.resource`, `ScopeSpans.scope` and `Span.status` optional, and ingest stores exactly what the sender wrote, so a sender that omitted any of the three has that absence stored permanently. On every trace fetch each `None` becomes a present, default-valued message, which protobuf encodes as the field key plus a zero length rather than as an omitted field — the same shape the reference emits, because its columnar schema has no "absent" state to store and it re-materialises all three on read. The fix is on the read path, not the write path, so it also repairs rows already stored. Only an absent submessage is filled: a `status` the sender actually sent keeps its code and message, and a present-but-empty `resource` stays exactly as sent. **A resource that is present with zero attributes is not "repaired" into anything** — the reference emits the same present-but-empty resource, and a Grafana Tempo datasource drops the spans under it either way; that is reference behaviour, not a PulsusDB defect, and no `service.name` is synthesised.

**Errors** are always the §4 plain-text body, regardless of `Accept` — an error never re-encodes as protobuf:

| Cause | HTTP |
|-------|------|
| Invalid `X-Scope-OrgID`, before any parameter | `400` |
| Malformed `traceId` (empty, longer than 32, or not hex) | `400` |
| Trace absent | `404` |
| No acceptable representation under `Accept` | `406` |
| ClickHouse read timed out | `504` |
| Unclassified ClickHouse/internal failure (incl. a stored attribute column the reader cannot decode) | `500` |

**Response headers (issue #587).** Every response from the fetch routes — the two native ones, their three compat aliases and the `/api/v2/traces/{traceId}` alias — carries `X-Pulsus-Query-Id`, and the statements it names are numbered in issue order (see "Response headers" above).

**Request parameters (issue #587).** `start` and `end` are accepted on the fetch routes, in the §1 trace-surface timestamp grammar, and are read **only** by the fallback statement — the one that answers a trace the per-trace table has not indexed. The indexed statement never reads them, so the property that made ignoring them safe is preserved: a window can only ADD an answer and can never narrow one. Both bounds or neither; a bound present but unparseable is `400`, and an empty or inverted window is treated as none. Every other query parameter is still accepted and ignored.

**Named residual — the absent-trace `404` body.** Tempo answers an absent trace with an **empty** `404` carrying no `Content-Type` at all; PulsusDB answers `trace not found` as `text/plain`. This is deliberate and is the one §4 error where our body differs from the reference's: `api_conformance`'s fetch-surface mounting oracle distinguishes *mounted-but-absent* from *unmounted* precisely by the body being non-empty (axum's unrouted `404` is empty), and `route_inventory` cannot stand in for it — that guard is a hermetic scan of the router **source**, with no server and no request, so it proves the route is registered in the tree, never that a running spawn in a given mode serves it. Ledgered as `traces-absent-trace-404-body` in `docs/benchmarks/traces-differential-ledger.md`. The `406` row is likewise PulsusDB-native (Tempo ignores an unacceptable `Accept` rather than rejecting) — an RFC 9110 behaviour #384 did not change, only re-containered.

### 4.2 `GET /api/traces/v1/search`

| Param | Notes |
|-------|-------|
| `q` | TraceQL query (preferred) |
| `tags`, `minDuration`, `maxDuration` | legacy search params, compiled to TraceQL internally (below) |
| `start`, `end` | unix s / ns / RFC3339 (§1's trace-API forms); **both required**, `end > start`. The window is `start <= ts < end` — a span at exactly `start` matches, one at exactly `end` does not (requirement R9). The retention rule of §4 applies. |
| `limit`, `spss` | result cap (default 20, at most 262,144) and spans-per-spanset cap (default 3, at most 100); `spss=0` is the default 3; any other value outside those ranges, or not an integer, is `400` |

**`q` vs legacy params:** mutually exclusive — supplying `q` together with any of `tags`/`minDuration`/`maxDuration` is a `400`, never silent precedence. Supplying neither is a valid time-range-only search (`{}`).

**Legacy compilation:** `tags` is logfmt — space-separated `key=value` pairs; a value may be double-quoted to contain spaces/`=`, and inside quotes `\"` and `\\` are the only escapes. Each pair compiles to an **unscoped** `.key="value"` conjunct; `minDuration`/`maxDuration` are Go durations (`300ms`, `1.5s`, `1m30s`, `0`) and compile to `duration >= <n>ns` / `duration <= <n>ns`, exact to the nanosecond where the reference cuts to whole milliseconds; a negative one, or a `minDuration` above the `maxDuration`, is `400`, and so is a `tags` key given twice; all conjuncts join with `&&` in one `{ … }` and the result goes through the ordinary TraceQL parser (one validation path). The grammar is enforced strictly: a bare key with no `=`, an empty key, an unterminated quote, an `=` or `"` inside an **unquoted** value (quote the value instead), a quoted value not followed by whitespace/end-of-input, or any escape other than `\"`/`\\` is a `400` whose message names the byte offset into the decoded `tags` value.

**Duration literals** (in `q`, e.g. `duration > 2s`): an **unsigned** decimal number (integer or fraction — `2`, `1.5`, `.5`) **immediately** followed by exactly **one** unit from `{ns, us, µs, ms, s, m, h}`. No sign; no compound literals (`1h30m` is rejected). A fractional literal is valid only if it resolves to an exact whole number of nanoseconds (`0.5s` = 500000000ns is valid; `0.1ns` is a positioned parse error) — no rounding, no truncation.

**Static keywords** (in `q`, issue #335): thirteen bare words are VALUES wherever an operand or a hint value may appear, never attribute names — `true`, `false`, the three `status` keywords (`ok`/`error`/`unset`) and the **six** `kind` keywords (`unspecified`/`internal`/`server`/`client`/`producer`/`consumer`), plus `minInt` and `maxInt`, which resolve to the 64-bit integer bounds (-9223372036854775808 / 9223372036854775807 — the pinned Tempo v3.0.2 image is `linux/amd64`, so its platform int is 64-bit). The identifier spelling does not survive: `{ .a = minInt }` is the integer, and renders as one. `unspecified` is the kind PulsusDB itself emits for a span with no OTLP kind — it appears in `by(kind)` group values, `select(kind)` projections and `rate() by(kind)` series labels — so a filter written back from one of those responses (`{ kind = unspecified }`) is accepted, matching Tempo v3.0.2. Every other bare identifier in a value position is a positioned parse error (`400`), so a typo never silently becomes an attribute reference.

**Hint clauses** (in `q`): a query may carry **more than one** trailing `with(...)`, and the **last one wins** — `{ .a = 1 } with(a=1) with(b=2)` means `with(b=2)`, matching Tempo v3.0.2, whose root hint rule is recursive and whose action ASSIGNS the clause rather than appending it. Accumulation happens inside a single clause's comma list (`with(a=1, b=2)`), not across clauses. A hint value is any static keyword or literal above.

**Attribute paths** (in `q`) are a single unbroken token: no whitespace on either side of any `.` separator, for every scope — `{ . hi }`, `{ span . hi }`, `{ span. hi }`, `{ span .hi }` and `{ .a .b }` are all positioned parse errors (`400`), matching Tempo v3.0.2. Whitespace *before* a leading `.` is unaffected (`{ .hi = 1 }`, `{ .a = .b }` stay valid).

**Colon-scoped intrinsics** (`span:id`, `trace:duration`, `event:name`, `link:spanID`, `instrumentation:version`) bind the scope keyword to the `:` **on the left only**, for every colon scope and every operand position: `{ span :id = "x" }` is a positioned parse error (`400`), while `{ span: id = "x" }` is valid. This asymmetry with `.` above is deliberate Tempo v3.0.2 parity, not an inconsistency — the reference likewise rejects only the pre-colon gap and accepts a space, tab or newline after the colon.

**Trace-level intrinsics.** `trace:duration`, `trace:rootName` and `trace:rootService` (and `traceDuration`, `rootName`, `rootServiceName`) are the whole trace's: its extent, and the earliest parentless span's name and service, both empty when no span is parentless, as the response reports them. `span:childCount` counts a span's children across the whole trace. Both read the trace's rows dated from the day before the request window to the day after it; spans outside those days do not count. As an operand of arithmetic or of a field-against-field comparison, and as a `by()` key, each is the same value; a trace with no row in those days has none, so no comparison holds for its spans and its key is `nil`. `span:childCount` is an operand and a `by()` key the same way, `0` for a span with no child. `select()` of any of these projects nothing, as the reference's response does.

**Nested-set intrinsics.** `nestedSetLeft`, `nestedSetRight` and `nestedSetParent` are the trace's Euler-tour numbering from each span with no parent id, as the reference stores it: an orphan, a cycle member and every span below them number `0`, which a comparison and the matched-span projection see. Siblings are toured by start time, then span id; the reference tours them in the order of its stored block, so a trace whose services' spans interleave can number differently (`traceql-nestedset-sibling-order` in docs/benchmarks/traces-differential-ledger.md). The numbering reads the same days as the trace-level intrinsics. A comparison that needs the numbering (anything but a `nestedSetParent` test true for -1 alone), as a comparison or an operand, is answered by the search statement, which numbers the traces its read reads: the newest slices in a search of one `{ … }`, otherwise the window's — a request whose numbering passes the read memory budget answers `422`. `select()` and a `by()` key read the numbering of the returned traces.

**`!= nil` and `= nil` on an intrinsic** (issue #764). Every intrinsic but the four event and link ones is held by every span — an empty name, an unset status, an empty status message, a root's all-zero parent id, an empty instrumentation name or version, a trace with no root span and a leaf's child count of `0` included — so `{ status != nil }` matches every span. `event:name != nil` and `event:timeSinceStart != nil` match a span holding at least one event, an event with an empty name included; `link:spanID != nil` and `link:traceID != nil` a span holding at least one link. The rule is the same on every route that takes a filter and in every position a condition takes. `= nil` on an intrinsic is a `400` on the search and metrics routes, `invalid TraceQL query: <field> = nil is not valid: intrinsics cannot be nil`; as a tag-values `q` it narrows nothing (§4.3). The reference answers `span:childCount != nil` with no span (`docs/reference-defects-we-do-not-copy.md`, entry 34). `!` over a condition answers the expression's value on every route — `{ !(status = error) }` matches every span that is not an error — where the reference answers no span on the search route and the operand's own count on the metrics routes (entry 40).

**Operator precedence** (in `q`, issue #335 — verified against grafana/tempo:3.0.2, tightest first): `^`, then `* / %`, then unary `-`, then `+ -`, then the comparison operators, then `&&`/`||`. Two placements are deliberately unusual and match the reference rather than the common convention: **`^` is right-associative while every other arithmetic level is left-associative**, and **unary `-` sits between `* / %` and `+ -`** (`-2 ^ 2` is -4, not 4; `-.a * 2` is `-(.a * 2)`). `^` also carries a **deliberate value divergence**: the reference's integer `^` swaps its operands (`3 ^ 4` answers 64, `3.0 ^ 4` answers 81.0 — the same operands, decided by literal spelling), which is a defect we do not copy. PulsusDB computes `lhs ^ rhs` throughout, so `{ .a = 2 ^ 3 ^ 2 }` is `2 ^ (3 ^ 2)` = 512 here and 64 there. See `traceql-pow-integer-operand-swap` in docs/benchmarks/traces-differential-ledger.md. **`&&` and `||` share one precedence level and are left-associative** at both the field and the spanset level — `{ .a=1 || .b=2 && .c=3 }` is `((.a=1 || .b=2) && .c=3)`, and `{A} || {B} && {C}` is `({A} || {B}) && {C}`. Spanset structural operators bind tighter than `&&`/`||` and are left-associative (§ below). At most 64 comparisons and 256 binary arithmetic operators may follow one another in one expression; more does not parse.

**Regex operators** (`=~`/`!~`) are full-value anchored (`^(?:…)$`), matching the label-matcher convention across PulsusDB's query languages.

**A comparison against a literal holds where the span holds a value of the literal's own type that satisfies it** (issue #493), at every scope and on every route: a number or a duration against an integer or a double, a string against a string, a boolean against a boolean, and against an array of that type when any element satisfies it. `!=` and `!~` follow the same rule, so they are not the complement of `=` and `=~`: a span lacking the key, holding a value of another type, an empty array or an array mixing element types matches neither. So `span.tags = ["x","y"]` matches `{ span.tags = "y" }`, `{ span.tags != "y" }` and `{ span.tags != "z" }`; `span.n = [1, 2]` matches `{ span.n > 1 }` and `{ span.n != 1 }` and not `{ span.n != "a" }`; a span with no `n` matches no comparison of it. An event or link field against a literal — `event.k`, `link.k`, `event:name`, `event:timeSinceStart`, `link:spanID`, `link:traceID` — is decided the same way over the span's elements: `{ event:name != "error" }` matches a span with any event not named `error`, and no span without events. A matching `=` projects the stored array, not the literal. A bare `{ span.k }` matches the boolean `true` only, never a boolean array, and `min`/`max`/`sum`/`avg()` skip an array. A `status` or `kind` keyword compared with an attribute — `{ span.k = error }`, `{ .k != server }` — matches no span under `=` or `!=`, whatever the span holds or lacks. The measurement against the reference is `docs/benchmarks/traces-differential-ledger.md`, `traceql-array-element-rule`.

**Structural operators** (issue #172, completed by #183): `{A} > {B}` (child — spans matching B whose **direct parent** matches A), `{A} >> {B}` (descendant — spans matching B with **any transitive ancestor** matching A, i.e. strictly below an A-matching span in the parent chain; under malformed cyclic parent links the walk stops at the first span it revisits, so a span that matches both sides and sits on a cycle is its own descendant, and a cycle is answered, not refused — issue #593), `{A} < {B}` (parent — spans matching B that are the **direct parent** of an A-matching span), `{A} << {B}` (ancestor — spans matching B that are a **transitive ancestor** of an A-matching span; cycle-safe in the same way, so a span that matches both sides and sits on a cycle is its own ancestor), `{A} ~ {B}` (sibling — spans matching B sharing a `parent_id` with a **distinct** span matching A; spans with an all-zero `parent_id` — roots/no recorded parent — have no parent to share and **never** match `~`). Each of the five base relations also has a **negated** form (`!>`, `!>>`, `!<`, `!<<`, `!~`) and a **union** form (`&>`, `&>>`, `&<`, `&<<`, `&~`). The trace matches iff the relation's result set is non-empty. For the **plain** relation the result set is the **right-hand side's matching spans only** (`matched`, `spanSets`, aggregate filters, `select()`, and the ordering sort key all reflect the RHS spans — deliberately different from `&&`'s union of both operands' matches). The **negated** form returns the RHS spans that do **not** satisfy the relation; the edge case that matters: with an **empty LHS** (no A-matching span in the trace) every RHS span is a negated match, so the whole RHS set is returned. The **union** form returns **both** participating sides — the RHS spans satisfying the relation plus the LHS spans that participate (e.g. `{A} &> {B}` returns the child-side B spans **and** the parent-side A spans). Structural operators bind **tighter** than `&&`/`||` and are left-associative: `{a} && {b} > {c}` ≡ `{a} && ({b} > {c})`, `{a} > {b} > {c}` ≡ `({a} > {b}) > {c}`; parentheses override. Relations are evaluated over the trace's spans in the window, so an out-of-window intermediate hop breaks a `>>`/`<<` chain; a span id stored more than once with **different** parents has one parent for `>>` and `<<`, the larger parent id, so on such spans a match can be lost, or gained, against following each copy's own parent (issue #1094); a search is split at a `||` that is not inside another operator, and in a part that holds `>>` or `<<`, or many operators, the operators see a span id once: they follow the larger parent id, the client and server halves of one call that share a span id are one span and not siblings, and a condition that cannot be evaluated is a `400` even where another side of a `||` keeps the span, unless that `||` joins only filters; in a short part without `>>` or `<<`, each stored span counts for itself; a search with a structural operator joins its spansets with at most 16 operators, a `||` of filters not counted, and more is a `400`; and orphan spans (non-zero `parent_id` with no parent in the window) never match `>`/`>>` on the child side. `>=`/`<=` between spansets are not operators the reference accepts, and stay 400 with the named construct.

**Which value a span *has*, when it carries a key more than once or at more than one scope (issue #537).** A span has exactly **one** value per attribute: the first stored element within the highest-precedence scope present, taking scopes span → resource → event → link → instrumentation; an event or link field is the exception at the end of this paragraph. **Shipped for the condition, for the value a matching condition projects (issue #557), for every independent value read (issue #558) and — since issue #559 — on the metrics routes as well, so a search and a `rate()` over one filter select the same spans**: a span storing `span.k = "y"` then `span.k = "x"` does **not** match `{ span.k = "x" }` and **does** match `{ span.k != "x" }`; a span storing `resource.k = "x"` alongside `span.k = "y"` does not match `{ .k = "x" }`; and, outside the event and link scopes, `select()`, `min`/`max`/`sum`/`avg()` and a `by()` key all read the same one element the condition would have tested. A span storing `span.dup = 7` then `span.dup = 5` renders `7` under `select(span.dup)`, is returned by `{ } | avg(span.dup) > 6`, and produces the single group `7` under `by(span.dup)` — before issue #558 all four answered `5`, because the value read took `any(val)` over a `GROUP BY`, which is arbitrary and not stable across merges. **The value and its declared kind come from the same element**, so a span storing `span.n = "abc"` then `span.n = 5` renders `{"stringValue":"abc"}` under `select(span.n)` and is **not** returned by `{ } | avg(span.n) > 0` — the element the rule resolves to has no numeric value at all. **Two scopes are carved out, because they are not single-valued**: a span carries one `event.<key>` per EVENT and one `link.<key>` per LINK. **A condition** on `event`/`link` matches when **any** element satisfies it — against a literal `!=` and `!~` included (issue #493), against another field `!=` and `!~` only when every element does. For a condition the reference's own two paths disagree (its value reader, which its field-against-field comparisons use, takes the first match; its pushed-down condition accepts any), so the any-element condition is a divergence we take deliberately rather than a defect to fix; the evidence, the affected shapes and what it means for the differential corpus are in `docs/benchmarks/traces-differential-ledger.md`, entry `traceql-attribute-resolves-to-one-element`. **The value such a field projects** (issue #600) is the reference's: the **last** element, in stored order, that satisfies its condition — under `select()`, a presence test or a comparison of the field with itself, the last element holding it — so a span whose events hold `exception.type` `Timeout` then `IOError` projects `IOError` under `{ event.exception.type =~ ".*" }` and under `select(event.exception.type)`, and `Timeout` under `{ event.exception.type =~ "Time.*" }`. A search's `min`/`max`/`sum`/`avg()`, a `by()` key and the metrics routes read the first element holding the key, as the reference's value reader does. **Two answers on the metrics routes moved with issue #559 and are worth naming**: over eight spans of which three carry `span.k`, `{ span.k = "x" } | count_over_time()` counts **2** where it counted 3, and `{ span.n = 400 } | count_over_time()` counts **1** where it counted 2 — the second because a span whose `n` resolves to a non-numeric element has no numeric value to equal 400. **One refusal also went away**: a metrics attribute condition matching more than 524,288 spans used to be answered `422 query too broad: trace metrics attribute-set budget of 1000000 rows exceeded` once the set it built exceeded its byte ceiling, and now returns `200` with the answer. The scan budget (`reader.traceql_scan_budget_rows`, 50,000,000 rows by default) is what bounds it instead, and past that the reply is the ordinary `422`.

**What an UNSCOPED condition or value read reaches.** `{ .k = "x" }` resolves through the five attribute scopes — span, resource, event, link, instrumentation — and takes the first one present. It never reaches a writer-reserved intrinsic scope, so a span whose one event is named `evQ` does not match `{ .name = "evQ" }` and does match `{ event:name = "evQ" }`. **Issue #558 extends the same chain to the VALUE reads**: `{ } | select(.name)` on that span returns the trace with **no** `name` entry, where before it rendered `evQ` — the old read rendered no scope clause at all, so the aggregate reached every scope the key appeared at. The reference's filter reaches span and resource only; we are wider on purpose, for the two reasons recorded in `docs/benchmarks/traces-differential-ledger.md`, entry `traceql-unscoped-attribute-scope-reach` — what an unscoped attribute means, and the fact that the §4.3 tag route already advertises five scopes.

**Field-vs-field comparison** (issue #183, `comparison.rhs_attribute`): a comparison whose right-hand side is another attribute or intrinsic, e.g. `{ .a = .b }`, `{ duration = span.slo }`, `{ .a > .b }`, `{ .a = span:duration }` — either side an attribute, a bare intrinsic, or a colon-scoped intrinsic (issue #335 class D2 widened the right-hand side to all eighteen colon forms, which the reference has always accepted), with operators `= != < <= > >=` (a regex operator against a field RHS is rejected 400). Values are read and compared in the database by the search statement (`crates/pulsus-read/src/traces/spans/predicate.rs`, issue #602 part 2b) under a **type gate** (verified against grafana/tempo:3.0.2): the two operands must be the same type — a **cross-type** pair (one numeric, one string) is **no match for every operator**, even on coincident text (`.a = "5"` string vs `.b = 5` int is not a match, and neither is `!=`). Same-type operands compare normally for all six operators: both numeric ⇒ numeric compare; both string ⇒ lexicographic string compare (`apple < banana`). An absent attribute key on either side is no match. (Arithmetic operands — e.g. `{ .a = .b + 1 }`, `{ .duration_ms * 1000 > 5000 }` — are supported: the search statement compiles every form into its predicate, cross-attribute and non-total (`/ % ^`) ones included.) **Bare boolean statics** `{ true }` / `{ false }` and **unary field negation** `{ !(.a = 1) }` / `{ !(.a = 1 && .b = 2) }` (`logic.not`) are also accepted; a spanset-level `!{…}` is rejected 400.

Response: `{"traces":[...],"metrics":{"completedJobs":<n>,"totalJobs":<n>}}`. **`metrics` is `tempopb.SearchMetrics` and nothing else** (issue #464): PulsusDB reports a search as one job however many statements it runs, so `totalJobs` is `1`; since issue #602 part 2b no search is truncated (the partial-results paragraph below), so `completedJobs` is always `1`. The block previously carried `partial`, `limit` and `returned`; none of the three is a field of `tempopb.SearchMetrics` (`pkg/tempopb/tempo.proto:164-172` @ v3.0.2), and a strict Tempo client rejects the whole response over one unknown field, so they are **removed** — a breaking change to this route and to its `/api/search` alias. `limit` is the caller's own request parameter and `returned` is the length of `traces`; the truncation signal moved onto `completedJobs < totalJobs`, the pair the reference's own search route uses for incompleteness (see `docs/benchmarks/traces-differential-ledger.md`, `traceql-search-metrics-completed-jobs`). Each trace carries `traceID`, `rootServiceName`, `rootTraceName`, `startTimeUnixNano` and `durationMs` — **both TRACE-level, and both the trace's own envelope rather than the root span's window** (issue #464): `startTimeUnixNano` (string nanoseconds) is the earliest span start of the whole trace and `durationMs` is `max(span end) - min(span start)` over the whole trace, in integer milliseconds, **omitted when it is zero milliseconds** — see below. Both are computed over the trace-wide root read, so they are exact even when a span sits outside the requested window, and they differ from the root span's own window whenever a child starts before the root (clock skew), ends after it, or extends the trace past it. `rootServiceName` and `rootTraceName` remain the ROOT SPAN's, and root metadata comes from the **whole** trace, so a root that predates `start` is still reported correctly. An **empty** `rootServiceName` is replaced by the literal `<root span not yet received>`, the substitution the reference applies to every trace of a search response; `rootTraceName` is never substituted, on either system. `traceID` is the full 32-character lowercase hex id, as is every `trace:id` and `link:traceID` value on the search and metrics routes, an exemplar's `trace:id` label included; the reference trims the leading zeros of each, and its `left_pad_trace_ids` override restores them in `traceID` only. A trace carries neither `serviceStats` nor the deprecated singular `spanSet`, both of which the reference adds; the trace datasource reads `spanSets` and never reads `serviceStats`. The 8192-byte truncation described below cannot turn a non-empty string into an empty one, so the two rules do not interact. Each trace also carries `spanSets`: for a plain query a **single** entry of `{"matched":<total matched spans>,"spans":[...]}` where each span summary carries `spanID`, `startTimeUnixNano`, `durationNanos` (**string** nanoseconds), plus `name` and an `attributes` list (`{"key","value":{<typed value>}}`) under the projection rule below. **A projected attribute's value carries the type the SENDER STORED** (issue #510), in the same `stringValue`/`intValue`/`doubleValue`/`boolValue` arms a `by()` group value uses and through the same renderer: an int attribute is `{"intValue":"3"}`, a double `{"doubleValue":1.5}`, a bool `{"boolValue":true}`, a string `{"stringValue":"…"}` — including a string that happens to parse as a number, which stays `{"stringValue":"8080"}`. An `int` renders from the exact stored text, so a value beyond 2^53 keeps its digits. A non-finite double renders as protojson's literal string inside the `doubleValue` arm (`{"doubleValue":"NaN"}`, `"Infinity"`, `"-Infinity"`). An array projects in the `arrayValue` arm, each element in its own: `{"arrayValue":{"values":[{"stringValue":"x"},{"stringValue":"y"}]}}`, and an empty one as `{"arrayValue":{}}`. The reference reads a one-element array as its element and an empty one as no value, so for `["z"]` it projects `{"stringValue":"z"}` and for `[]` nothing; here both stay arrays. When a condition is eligible for projection, it projects the stored value in its stored type, whatever the literal's type: `{.a = 1}` on a span storing the double `1.0` projects `{"doubleValue":1.0}`, where the reference writes the same number as `1`. A query-time nested-set NUMBER projects as `{"intValue":"<n>"}`, the same arm `by(nestedSetLeft)` already returned it in — before issue #510 one stored number reached the wire two ways from one engine. `event:timeSinceStart` projects as a duration, in Go's duration text in the `stringValue` arm — `{"stringValue":"20ms"}` — the form `by(duration)`, a duration aggregate and a metrics duration label take. **The matched-span projection** (issue #479): `attributes` carries the fields the query filtered on with a **single-field condition that matched THAT span**, plus every `select()`ed field, keyed by the **bare** attribute name — `http.method`, never `span.http.method`; the scope is not part of the wire key, though it IS part of the dedupe identity, so `{span.foo="S" && resource.foo="R"}` emits **two** entries both keyed `foo`. **A condition is single-field when exactly ONE DISTINCT field appears across BOTH its operands** — it is not the operand SHAPE `(field, literal)`: `{.a = 1}`, `{.duration_ms * 1000 > 5000}` (which projects the RAW stored `duration_ms`, not the computed product) and the degenerate same-field comparisons `{.a = .a}`, `{name = name}`, `{nestedSetLeft = nestedSetLeft}` and `{resource.service.name = resource.service.name}` all project that one field, matching the reference; a comparison naming two DIFFERENT fields does not. The `name` key is present **only** when the query referenced `name` (as a condition that matched, or through `select(name)`) **and** the collected name is non-empty; an empty name emits no key at all, while an empty attribute VALUE is emitted as `{"stringValue":""}`. **Seven fields the response envelope already carries are never projected as attributes** — the span name (it fills the `name` field instead), the span duration, the trace duration, the root service name, the root name, the trace id and the span id — so `{duration>1s}` and `{} | select(duration)` both add nothing, and `{} | select(span:id)` is byte-identical to `{}`. **`span:childCount` is never projected** in either position. **What a negation projects** (issue #591): an attribute compared with `!=` or `!~` projects nothing, while a field stored as a span-row column — `name`, `status`, `kind`, `statusMessage`, the parent id, the instrumentation name and version, and `resource.service.name` — projects its own value under any comparison, `!=` and `!~` included; a comparison under an odd number of `!` projects nothing, and so does any field — an attribute at any scope or a span-row column — under `!` or inside a comparison used as an operand (`{ !span.f = true }`, `{ (statusMessage = "boom") = true }`); absence (`.k = nil`, `!(.k != nil)`) projects nothing; and presence, however it is spelled (`.k != nil`, `!(.k = nil)`), projects the STORED value on each span that holds the key; presence on an intrinsic projects the intrinsic's own value on every span it matches — a span-row column's, a nested-set number, an event or link intrinsic's value at the span's last event or link — the envelope fields and `span:childCount` excepted, as above. A **multi-field** condition — one naming two or more DISTINCT fields (field-vs-field between two DIFFERENT fields, cross-attribute arithmetic, boolean-vs-boolean, event/link set comparisons, trace-context leaves, folded constants) — and a `by()` key project nothing; each is recorded in `docs/benchmarks/traces-differential-ledger.md`. **The two duration fields differ by level and by unit** (issue #458): the trace carries `durationMs` (`TraceSearchMetadata.durationMs`, `pkg/tempopb/tempo.proto:139` @ v3.0.2 — integer milliseconds) and a span carries `durationNanos` (`Span.durationNanos`, `pkg/tempopb/tempo.proto:160`, filled from `span.DurationNanos()` at `pkg/traceql/engine.go:311` @ v3.0.2 — nanoseconds, rendered as a JSON **string** because protojson renders a `uint64` as one). A span carries no `durationMs`; it never did in the reference. **A zero-width span carries no `durationNanos` key at all** — protojson omits a default-valued scalar, and this is captured behaviour rather than a reading: against the pinned reference a `0` ns span returns `{"spanID":…,"name":…,"startTimeUnixNano":…}` with the field absent, while a `1` ns span returns `"durationNanos":"1"`. A client must therefore treat an absent field as zero, not as missing data. **The same omission applies to the trace's `durationMs`, and there the threshold is a MILLISECOND**: `0`, `1` and `545000` ns traces all come back from the pinned reference with no `durationMs` key, because all three round to `0` ms, while a `42000000` ns trace returns `"durationMs":42`. One deliberate divergence remains at that field: the reference truncates it to a 32-bit unsigned integer (`pkg/traceql/engine.go:295` @ v3.0.2), so a trace longer than ~49.7 days **wraps**. PulsusDB **saturates** at `4294967295` ms instead. Measured against the pinned reference, an `i64::MAX`-nanosecond trace returns `durationMs: 2077252342` there and `4294967295` here, and a 2^53 + 1-nanosecond trace returns `417264662` there and `4294967295` here — the same number for two different inputs, which is what saturation means and wrapping does not. Neither value is the true duration; a saturated one is at least a true lower bound, and a wrapped one is a plausible-looking lie. The same rule covers the other three integers this response carries: `startTimeUnixNano` at both levels and a span's `durationNanos` are 64-bit **unsigned** on the wire, so a value below zero — reachable only from a write that bypassed ingest — is emitted as `0` and never as a negative number a strict client would refuse. See `docs/benchmarks/traces-differential-ledger.md`, `traceql-search-duration-ms-saturates-not-wraps`.

**`by()`/`coalesce()` grouped spanSets (issue #193).** A `| by(<key>)` stage takes **exactly one** grouping key and reshapes a trace's response into **one `spanSets` entry per distinct group key** (in first-appearance order), each carrying a group `attributes` list — the group-key attribute is named with Tempo's **`by(<key-expr>)`** form (`by(name)`, `by(resource.service.name)`, …) and carries the value **rendered by its TraceQL type** (verified live against Tempo v3.0.2): a string intrinsic → `{"stringValue"}`; a numeric intrinsic (`nestedSetParent`/`Left`/`Right`, `span:childCount`) → `{"intValue":"<n>"}`; `status`/`kind` → their lowercase **keyword** `{"stringValue"}` (`"ok"`/`"error"`/`"unset"`, `"server"`/`"client"`/…); a `duration`/`traceDuration` → Go's `time.Duration.String()` form as `{"stringValue"}` (`"1.5s"`, `"500µs"`). **An ATTRIBUTE by-key renders in the arm the SENDER STORED it as** (issue #510) — `int` → `{"intValue":"3"}`, `float` → `{"doubleValue":1.5}`, `bool` → `{"boolValue":true}`, `string` → `{"stringValue":"apple"}`, and a string that parses as a number stays `{"stringValue":"8080"}`; an `int` renders from the exact stored text, so `9007199254740993` keeps its last digit where the `Float64` comparison column has already rounded it; a non-finite `float` renders protojson's literal string inside the `doubleValue` arm (`{"doubleValue":"NaN"}`, `"Infinity"`, `"-Infinity"`). **A span lacking the key groups under `{"stringValue":"nil"}`**, the reference's own marker, not under a JSON null — alongside that group's own `matched` total and its `spss`-capped `spans`. A value the reference does not type in TraceQL — a key-value list, bytes, an array mixing element types, an empty object — is missing here as it is to a condition (issue #602): it groups under `nil`, `select()` projects nothing for it, an aggregate skips it, `!= nil` is false and `!` raises no error for it, and an unscoped key falls through to the next scope. `service.name`, scoped or unscoped, sent as a string is read from the span row; sent as an int, double, bool or array it is read from the resource row in its own type, as the reference reads it (issue #493): `{ resource.service.name = 5 }` returns a span whose service.name is the integer 5, and `by(resource.service.name)` groups it under `{"intValue":"5"}`. An array groups by its elements, and its group value renders as an array projects, in the `arrayValue` arm; an empty array is a group of its own and `["z"]` is not the group of `"z"`, where the reference reads no value and the element. `spss` is applied **per group** (on the full pre-`spss` matched set), so a group never under-reports its membership. A `| coalesce()` stage **merges whatever survives at its written position back into the single flat spanSet** (no per-spanSet `attributes`). **The pipeline is one ordered fold, and every stage's written position decides what it sees** (issue #492): each stage maps the current spanSet list to a new one — `by()` sub-divides **each** current spanSet and **appends** its attribute to that spanSet's existing ones; `coalesce()` merges the list into one attribute-free spanSet; a **`{ ... }` spanset filter written as a later pipeline element** (issue #492 item 9) keeps, in each current spanSet, the spans satisfying it and drops the spanSets it empties, carrying each survivor's `attributes` and grouping key forward untouched; and an aggregate filter (`count() > 2`, `max(duration) > 1s`, …) keeps the spanSets whose aggregate passes and drops the rest, so `by(name) | count() > 2` filters the GROUPS while `count() > 2 | by(name)` filters the whole matched set and then groups it. An empty list ends the trace: `{…} | by(name) | count() > 3` returns **no trace at all** when no group holds more than three spans, while `{…} | count() > 3 | by(name)` returns every group of a trace whose matched set does. A trace's flat `matched`/`spans` view is the **union of the spanSets that survive**, which is why `by(name) | count() > 2 | coalesce()` reports the three spans that passed and `by(name) | coalesce() | count() > 2` reports all four. The `{ ... }` stage's own written position is observable the same way, and this is the discriminating pair — on a trace of four spans named `a b a b`, `| { name = "b" } | count() > 1` returns one spanSet keyed `count() = 2` over spans `02 04`, while `| count() > 1 | { name = "b" }` returns `count() = 4` over the same two spans, because the aggregate ran on all four before the filter removed two. Sharpened at the threshold: `| { name = "b" } | count() > 3` returns **no trace at all** while `| count() > 3 | { name = "b" }` returns `count() = 4` over spans `02 04`. Both spellings of the two-stage form agree — `| { name = "b" } | by(name)` and `| by(name) | { name = "b" }` each return one spanSet keyed `by(name) = "b"` over `02 04`. A mid-pipeline spanset OPERATION (`| { name = "b" } && { name = "a" }`) parses and is a clean **`400`**, and a `{ ... }` stage on the metrics routes is a **`400`** naming it; both are recorded in docs/benchmarks/traces-differential-ledger.md. A trace's position in `traces[]` never moves for any of this: the ordering key stays the max timestamp of the trace's exactly-**matched** spans (the ordering contract below), matching the reference, whose inter-trace order is likewise insensitive to the pipeline. **A `by()` stage EXTENDS the active grouping key list; a `coalesce()` clears it** (issue #510) — so `by(name) | by(kind)` gives one spanSet per distinct `(name, kind)` pair carrying both attributes in written order, not one per `kind`, and `| by(name) | count() > 0 | by(status)` returns one spanSet per distinct `(name, status)` pair rather than one per `status`. Because the sub-division happens where the stage is written, an aggregate BETWEEN two grouping stages filters the first stage's groups before the second one divides them. Float group keys separate `-0.0` from `+0.0` — they are different groups, which is what the reference returns — while every NaN payload folds into one group; that fold is unobservable end to end, because the wire format carries one NaN spelling. **Every by-key that resolves to a per-span scalar is grouped** — the physical columns (`name`/`resource.service.name`/`duration`/`status`/`kind`), the nested-set intrinsics (`nestedSetParent`/`Left`/`Right`), the trace-level intrinsics (`traceDuration`/`rootName`/`rootServiceName`/`span:childCount`/`span:id`/`span:parentID`/`trace:id`/`statusMessage`/`instrumentation:name`/`instrumentation:version`), and attributes — never a silent flat fallback. **One key, and that key is a field expression** (issue #335): the reference's grouping stage carries a single operand and that operand is a full field expression, so `by(.a + 1)`, `by(-.a)`, `by(!.a)`, `by((.a))` and `by(.a = 1)` all parse — and a comma list (`by(.a, .b)`) is a **positioned parse error** (`400`), matching Tempo v3.0.2, which has no comma in that production. PulsusDB used to accept and serve the comma list; that accept was withdrawn because it was the one shape a user could build on here and could not run there (`traceql-spanset-by-multi-key-withdrawn` in docs/benchmarks/traces-differential-ledger.md). The METRICS `by(...)` clause (`… | rate() by(.a, .b)`) is a different production and keeps its comma list. **A key may be any field expression** (issue #649). Its attribute is named as the reference names the stage: a literal-only arithmetic part is folded (`by(span.a + 2 * 3)` is `by(span.a + 6)`), an operand that is neither a field nor a literal is parenthesised (`by(span.b || (span.a > 0))`), and a string literal is written in backticks (``by(span.s =~ `x`)``). Arithmetic groups by its result: `{"intValue"}` when every operand is an integer, except that an integer `^` with a negative exponent is `{"doubleValue"}` (`by(2 ^ span.k)` with `k` = -1 is `0.5`); `{"doubleValue"}` when any operand is a double or a binary operator has a duration operand (`by(duration / 1000)`); and Go's duration form as `{"stringValue"}` for `-` over a duration (`by(-duration)` → `"-1.5s"`). Integer `^` is exact and in the written order (`traceql-arithmetic-exact`). A comparison, `&&`, `||`, `!`, `!= nil` or `= nil` groups by `{"boolValue"}`: `true` where the same expression as a filter matches the span. Unlike a bare field, whose missing value is `nil`, an arithmetic key with no value — an operand missing or not a number, an integer divided by zero, an array operand, an integer result outside 64 bits — groups under `{"boolValue":false}`, the reference's value for an operand of the wrong type; where the reference instead fails the whole query or wraps the integer, we do not (`traceql-by-expression-key`). A key with no field (`by(1 + 2)`) is a `400`, as at the reference. The only excluded by-keys are the **span-event / span-link intrinsics** (`event:name`/`event:timeSinceStart`/`link:spanID`/`link:traceID`): a span carries a *collection* of events/links, so there is no single scalar group value, and grouping by one is a clean **`400`** (never a flat 200). **Every aggregate stage contributes one `attributes` entry too** (issue #510), keyed by the aggregate rendered from the PARSED stage — `count()`, `min(duration)`, `max(traceDuration)`, `sum(.n)` — so `max(span:duration)` comes back keyed `max(duration)`. The entry is per STAGE, not per aggregate: `| count() > 1 | count() > 2` returns **two** `count()` entries. The list is the ordered record of every contributing stage in the order the query wrote them (`| count() > 1 | by(name)` gives `[count(), by(name)]`, `| by(name) | count() > 0 | by(status)` gives `[by(name), count(), by(status)]`), and a `coalesce()` CLEARS it. **The value is the spanSet's OWN**, computed over the spans that spanSet holds at that point in the pipeline: `| by(name) | count() > 0` reports each group's size, not the trace's matched total, and a group whose aggregate fails the comparison is dropped entirely. The value's arm is the aggregate's own type: `count()` → `{"intValue"}`; `min`/`max`/`sum`/`avg(duration)` → Go's `time.Duration.String()` form as `{"stringValue"}`, with `avg` a truncating integer nanosecond division (`6.5s / 3` is `"2.166666666s"`); `min`/`max(.attr)` → the winning contributor's stored type; `sum(.attr)` → `{"intValue"}` iff every contributor is stored `int`; `avg(.attr)` → always `{"doubleValue"}`. **An attribute aggregate reads each value in the type the sender stored** (issue #493 part 2): an `int` or a `double` is a number, an `int` exact to 64 bits in the value and against the threshold; a `string` is not a number whatever its text, nor is a `bool`. `min` is the least number. `max` is the greatest number, but over a span set that also holds a string or a bool it is not a number and meets no threshold, as the reference ranks both above every number. `sum` and `avg` total the numbers: a `sum` of `int`s alone is exact within the 64-bit range and wraps past it as the reference's does (`9223372036854775807` and `1` sum to `{"intValue":"-9223372036854775808"}`), and `avg` divides the total before any wrap (`{"doubleValue":4611686018427388000}` there). Two doubles compare as numbers. A `NaN` ranks above every number: `max` over a span set holding one is `NaN`, and `min` skips it unless every number is `NaN`; `sum` and `avg` add as IEEE 754 does, so `+Inf` and `-Inf` total `NaN`. A tie between an `int` and a `double` of equal value reports the `int`. So over spans holding `"500"` and `7`, `| max(.n) > 0` returns nothing and `| min(.n) > 0` returns `{"intValue":"7"}`; over `9007199254740993` and `1`, `max` is `{"intValue":"9007199254740993"}`, `sum` `{"intValue":"9007199254740994"}` and `avg` `{"doubleValue":4503599627370497}`. Where the reference answers otherwise is `traceql-spanset-aggregate-typed-values` in docs/benchmarks/traces-differential-ledger.md. A span carrying no number for the aggregated key is skipped by the aggregate and stays in the span set, so the divisor of `avg` is the count of numbers; a group where no span carries a number for it is dropped whole. The reference's own `sum`/`avg` over an attribute stored at two different types is order-dependent and we do not copy it (entry 24 of `docs/reference-defects-we-do-not-copy.md`). A plain (non-`by()`, non-aggregate, or `by()`-then-`coalesce()`) response is byte-identical to the single-spanSet shape above: the `attributes` key is **omitted** when the list is empty, never emitted as `[]`.

**Response string truncation (issue #57 re-audit, owner-approved).** `rootServiceName`, `name` (span/root), and any `select()`-projected attribute `stringValue` are truncated at a hard **8192-byte** ceiling: strings at or under the cap are returned byte-identical; a longer string is cut to its first **2048 UTF-8 code points** instead (2048–8192 bytes, depending on code-point width — a UTF-8 code point is at most 4 bytes, so the 2048-code-point fallback itself never exceeds the 8192-byte ceiling). This bounds the search path's transient result-block memory at the source (docs/schemas.md §7) and is invisible for realistic telemetry (span/service names and projected attribute values are almost always well under 8 KiB); it is a documented, visible change only on pathological rows. A projected array's string elements are each cut by the same rule; a `by()` group value is not cut. The reference cuts at ingest instead: every attribute key and string attribute value longer than 2048 bytes, at every attribute scope, so its fetch and its conditions see the cut value; PulsusDB stores and fetches the whole value and cuts only this response.

**Ordering contract:** `traces[]` is ordered by the max timestamp of each trace's exactly-matched spans, **descending**, with `trace_id` ascending as the tiebreak — deterministic under timestamp ties.

**`X-Pulsus-Explain: 1` (issue #492):** this route answers the header, with the same contract as the logs and metrics routes — one execution, never a second run. The response gains one **sibling key** `explain`, carrying §2.1's shape: `{"result_type":"traces","routing":null,"stages":[{"name","sql","note"|null},...]}`, and **no `plan` key** (issue #602 part 2b): every search is answered by the search statement, whose stages are `search_slice`, one per slice read, newest first, and `search_statement` when the whole window is read. `routing` is always `null` here — a search never routes between tables. Without the header nothing changes, and `traces`/`metrics` are byte-identical either way.

**Partial results:** the response returns at most `limit` traces (the top-K under the ordering contract above). **Every search is answered by the search statement and is never incomplete** (issue #591 part 3, issue #602 part 2b): the statement has no candidate phase, and `completedJobs` is always `1` — a search answers `{"completedJobs":1,"totalJobs":1}`. The statement compares event and link values in the database. A search the statement cannot answer within its budgets is refused (`422`, below), never answered incomplete. The one exception is `PULSUS_SKIP_UNAVAILABLE_SHARDS` (`docs/configuration.md` §4): when it is on, a search that cannot reach a shard, or reaches one that does not have the table, is answered from the other shards, `completedJobs` is still `1`, and nothing in the response says a shard was left out. The request's `limit` and the returned trace count are not echoed back — the caller holds the first and `traces.length` is the second.

A search, or a metrics query other than `compare()`, whose spanset is a single filter with no structural operator, whose filter has a top-level `status = error`, and which reads no field but `status`, `statusMessage`, `kind`, `name`, `duration`, `span:id`, `trace:id`, `resource.service.name`, `traceDuration`, `rootName` and `rootServiceName` — in the filter, `by()`, `select()` or an aggregate — reads a table holding error spans alone, on this route and on §4.4's; the answer is the one the span table gives, except for a span stored more than once with differing contents (§1.0).

**Errors** use the §4 plain-text body; a TraceQL parse error names its byte offset into the rejected expression (`q`, or the `query` parameter validated below) **inside the message**, and so does a `tags` logfmt error (byte offset into the decoded `tags` value) — there is no separate `position` field to read:

| Cause | HTTP |
|-------|------|
| Malformed `q` / params / `tags` logfmt / `q`+legacy conflict / unsupported operator-type combination. **Three fields are excluded from the last of these** (issue #476): `resource.service.name`, `instrumentation:name` and `instrumentation:version` carry no implied type in the reference, so a cross-type `=`/`!=` there — `{resource.service.name=12345}`, `{instrumentation:name=5}`, and the bare-truthiness forms `{ resource.service.name }` / `{ instrumentation:name }` — is a **`200`**, not a `400`; a service.name stored as a string matches neither `=` nor `!=` there, and one stored as anything else is compared as any attribute (issue #493): `= 12345` returns a span whose service.name is the integer `12345`, `!= 12345` one whose service.name is another integer or double, and the bare form one whose service.name is the boolean `true`. A service literally NAMED `12345` is still not returned: the operand is a number, not the string it renders as. A cross-type `=~`/`!~` at those fields, and an ordered comparison at `instrumentation:name` and `instrumentation:version`, stay `400`; an ordered comparison at `resource.service.name` is served (issue #493). On search (issue #602 part 2b), also: a `!` over a field holding a value that is not a boolean in a span the search reads, with the text `expression (!span.f) expected a boolean` naming the field; `{ !-.a }` and `{ -!.a }`, `type mismatch: an arithmetic expression is not a predicate`; and a comparison holding one event, link or unscoped field twice beside arithmetic, such as `{ .k + 1 > .k }` (`docs/benchmarks/traces-differential-ledger.md`, `traceql-search-statement-refusals`); and a search with a structural operator that joins its spansets with more than 16 operators, with the text `the search joins its spansets with 17 operators, more than the 16 allowed` naming the number (issue #1094) | `400` |
| TraceQL expression text of **more than 131,072 bytes** (`traces_api::querytext::MAX_QUERY_EXPRESSION_BYTES`, an **inclusive** maximum — exactly 131,072 bytes is accepted, 131,073 is the shortest rejected; grafana/tempo v3.0.2's `max_query_expression_size_bytes`, defaulted `128 * 1024` at `modules/frontend/config.go:141` and enforced `>` at `modules/frontend/pipeline/async_query_validator_middleware.go:45`). Scoped exactly as the reference scopes it — the `q`/`query` **parameter** on search and TraceQL metrics only (the reference's validator is wired at `modules/frontend/frontend.go:159` search, `:215` query_range, `:229` query_instant, and reads `q` then `query` on all three); NOT the legacy `tags`/`minDuration`/`maxDuration` params (whose compiled expression the reference never measures), not tag discovery, not trace-by-ID. On **search**, `query` carries the cap but is NOT an alias for `q`: the reference's search request parser reads `q` alone (`pkg/api/http.go:180`), folding a lone `query` into its legacy tag map, so `query` never becomes the searched expression here either. One deliberate divergence: the reference's selection is last-write-wins, so an over-cap `q` accompanied by an under-cap `query` escapes its cap and is then executed unbounded — PulsusDB caps both parameters and rejects that shape. Note the boundary is the opposite of LogQL's, whose reference compares `>=` on the same number. Not reachable over the wire today: these routes are `GET`-only and `http::Uri` caps a request target at 65,534 bytes (the #296 transport band) | `400` |
| A `query` parameter on **search** that does not parse as TraceQL, e.g. `?query=%7B&start=…&end=…`. The reference's query-frontend validator parses the parameter it selected (`traceql.ParseNoOptimizations` at `modules/frontend/pipeline/async_query_validator_middleware.go:49`, wrapped as `invalid TraceQL query: …` at `:54`) **after** the size check at `:45` and regardless of pipeline, so on search it rejects text its own request parser never reads as an expression. PulsusDB reproduces that: the rejection is `400` with the reference's `invalid TraceQL query: ` prefix and a byte offset inside the message, and `query` still does not become the searched expression. Unlike the size cap this IS reachable over the wire — a malformed expression is short. The validator's second half is reproduced too (#328): `traceql.Validate` (`:51`) is ported as the route-independent `pulsus_traceql::validate`, so an expression that parses but fails the semantic checks (operand types, per-type operator sets, regex literals via the shared RE2 verdict, intrinsic `= nil`, quantile bounds, `by(...)` arity, `topk`/`bottomk` limits, `compare()` exclusivity) is a `400` with the same `invalid TraceQL query: ` wrapping and NO byte offset (the reference's Validate errors name none either), on `q`, on the shadow `query`, and on the metrics parameter alike. The narrowed residual is #336's: the regex verdict's `Unknown` classes — enumerated from `pulsus-re2`'s own return sites and measured per class: lookarounds (`(?=` and friends, the commonest member), out-of-table `\p{…}` properties, `\u`/`\U` escapes, a trailing backslash, non-portable `(?…` heads, repetition beyond 1000 or applied to a repetition, over-budget compilations — are accepted on the validation-only shadow parameter where the reference rejects (storage-bound paths still reject at execution) — ledgered with the full class table as `traceql-validate-re2-unknown-residual`, alongside `traceql-validate-nil-spelling-conflation` for the `!(x != nil)` spelling | `400` |
| Scan or memory budget exceeded (`PULSUS_TRACEQL_SCAN_BUDGET_ROWS` rows read, read/result byte ceilings, or the engine's 256 MiB retention budget), or a `>>`/`<<` that meets a chain of parent spans deeper than `PULSUS_TRACEQL_MAX_DEPTH` links in a trace holding a span of every side it needs (issues #593 and #1094): `({a} >> {b}) >> {c}` refuses a deep chain only in a trace with a `{c}`. **A `>>`, `<<` or `~` search with fewer than `limit` matching traces reads its whole window** (issue #602 part 2b): its newest slices do not fill. The rows a `>>` or `<<` reads do not grow with the depth of its traces: the statement reads the window's spans at most 6 times for each part that holds a `>>` or `<<`, the parts being what a `||` at the top joins, and once more for the newest slice's candidates; a filter that reads spans itself, as a child count does, adds its reads (issue #1094). Every one of these is too broad to bound, never silently slow or quietly incomplete | `422` |
| ClickHouse read timed out | `504` |
| Unclassified failure | `500` |

### 4.3 Tags

```
GET /api/traces/v1/tags                   ?scope=&start=&end=      (scoped response shape)
GET /api/traces/v1/tag/{tag}/values       ?q=&start=&end=          (typed values)
```

Attribute tag **names** are served exclusively from `tag_names` (deduplicated, kept for retention) — never by scanning span payloads or the attribute index; the `intrinsic` scope's names come from the static vocabulary described below, read from no table. Tag **values** are served from one of three places, and which one is decided by the `{tag}` and by whether `q` narrows (issue #478):

| lookup | read |
|---|---|
| an attribute key, no narrowing `q` | `tag_values`, one row per distinct `(scope, key, value, type)` — no span table is read |
| an attribute key, narrowing `q` | `spans` (and `resources` for a resource key): the values on the spans the query matches in the window; with a `traceDuration`, `rootName` or `rootServiceName` condition, also `traces`, for the traces it selects |
| `name` / `span:name` | `spans` — the span-name column; with a `traceDuration`, `rootName` or `rootServiceName` condition in `q`, also `traces`, for the traces it selects |
| any other intrinsic (`status`, `kind`, `duration`, `span:id`, …) | nothing: the static vocabulary |

The **intrinsic** vocabulary (the `intrinsic` scope, and the closed `status`/`kind` value sets) is a static list derived from the TraceQL grammar and is served **without reading the store at all**: those values exist by definition rather than by observation, so a catalog lookup for them answers with whatever attribute happens to carry the same key. `name` is the one intrinsic whose values exist by observation instead, which is why it reads the store — and it reads `spans` rather than the catalogs, because they hold attribute keys and values only and no span-`name` row.

| Param | Notes |
|-------|-------|
| `scope` | one of `event`, `instrumentation`, `link`, `resource`, `span` (the attribute scopes); `intrinsic` (the static vocabulary, no catalog read); `trace` (accepted, answers an empty list — it names no stored scope); `none`, the empty string, or omitted = every attribute scope, plus the `intrinsic` scope on the two scoped shapes. Case-sensitive and closed: anything else is a `400`, never silently widened |
| `{tag}` | `<scope>.<key>` for any attribute scope (`resource.`, `span.`, `event.`, `link.`, `instrumentation.`) scopes the lookup; a leading-`.` or a bare key that is not an intrinsic spelling is unscoped (values from the five attribute scopes, never the writer-reserved intrinsic ones). A bare or colon-scoped **intrinsic spelling** (`status`, `kind`, `span:kind`, `link:spanID`, …) is answered from the static vocabulary with no catalog read — so `span.name` is the attribute keyed `name` while `span:name` is the intrinsic. A `?` in the key is data, not syntax. What this route does with such a key is defined case by case by the `question_mark_keys` section of `crates/pulsus-server/tests/fixtures/reference-tag-values.json`, replayed against us by `crates/pulsus-server/tests/traces_tag_values_narrow_live.rs` and against the reference by `crates/pulsus-server/tests/trace_tag_values_differential.rs`. Those cases are the specification; this row does not restate them |
| `start`, `end` | **On the names routes**: accepted for client compatibility and ignored. A name or value is listed while a span carrying it started less than `N` days before the request or later, the retention floor of §4: each catalog row carries the latest start of a span that carries it (`last_start_ns`). **On the values route**: they bound the reads that touch the span tables — the span-`name` values and any `q`-narrowed values — as `[start, end)` at nanosecond precision, so a span starting exactly at `end` is outside; an absent range means the last `PULSUS_TRACEQL_TAG_LOOKBACK` (20 minutes), near what the reference covers then: its live store's blocks, which it keeps for 20 minutes after they end. An unnarrowed attribute-value read is still the catalog read, bounded by retention alone, and ignores them. On **every** §4.3 route a range FAULT is a `400`: an unparseable bound, exactly one bound supplied, or `end` earlier than `start`. A bound of `0` counts as **not supplied**, so `start=0&end=0` is an absent range while `start=0&end=<t>` is a half-supplied one; `end == start` is accepted and answers an empty list |
| `q` | **narrows the value list** (issue #478). Each conjunct on the root filter's `&&` spine is compiled as the search route compiles it and tested on the spans read, `\|\|`, `!` and negated conditions included; a `!` over a field that holds a value that is not a boolean is a `400`, as on the search route. A condition on `traceDuration`, `rootName` or `rootServiceName` narrows to the spans of the traces it selects. A conjunct reading `span:childCount` or the nested-set numbering, a pipeline stage, or a conjunct past the eighth is **dropped, never rejected**, and the read keeps the window. A `q` that does not parse, fails validation (`{ name = nil }`), has a structural root, or is the empty filter is answered as an absent `q` is. Every drop widens the answer, so the result is always a superset of the exact one, and an unparseable `q` is answered as if it were absent. **A `q` that is well-formed input and does not parse as TraceQL is never an error**: the query editor sends the whole half-typed expression on every distinct prefix a user types through, and rejecting it would break autocomplete for input the client cannot avoid sending. Two classes are rejected below the interpretation layer, by the HTTP transport, and both are faults a client can avoid: **raw invalid UTF-8 in the request target** is `400` before any handler runs (the same bytes percent-encoded are served `200`, so what is refused is a malformed request line rather than a `q` value), and an **enormous `q`** is refused by the transport past the 64 KiB request-target bound — measured by bisection at 65,493 bytes `200` and 65,494 refused, with the status `414` or `431` depending on how the request arrives (both were observed for the same 524,194-byte request on two machines). On this route that transport bound is tighter than the §4.2 expression cap, so it is what a client meets first. The v1 flat values route (§8.1) ignores `q` entirely |
| `limit` | at most this many names per scope (the `intrinsic` scope included; one list on the v1 flat route), or values — the first in the order below, counted after the response's own deduplication; `0`, absent or not an integer is no limit; the caps below still apply. On the two native routes a cut answer sets `truncated`; the four aliases carry no `truncated` field |
| `maxStaleValues` | accepted and ignored: the reference stops collecting after that many already-seen values, which can drop values never seen. On the names routes `q` is accepted and ignored too |

Response shapes (native; the §8.1 Tempo aliases are projections of these):

```json
{"scopes":[{"name":"intrinsic","tags":["duration","event:name","…"]},{"name":"resource","tags":["env","service.name"]},{"name":"span","tags":["http.status_code"]}],"truncated":false}
{"tagValues":[{"type":"string","value":"checkout"},{"type":"int","value":"500"}],"truncated":false}
{"tagValues":[{"type":"keyword","value":"ok"},{"type":"keyword","value":"error"},{"type":"keyword","value":"unset"}],"truncated":false}
```

The third body is a static answer (`{tag}` = `status`). Static values carry the type `keyword`, not `string`: a client quotes a value only when its type is `string`, and `{status=error}` is what parses, where `{status="error"}` does not. A static answer is never cut by a value cap; the request's `limit` can cut it, and then it sets `truncated`, as any cut does. An **empty** value omits the `value` key entirely (`{"type":"string"}`), the canonical protobuf JSON mapping for a default-valued scalar; the §8.1 v1 flat projection is unchanged and still emits the empty string as an element.

The `intrinsic` scope, when present, leads the `scopes` array; the catalog scopes follow, ordered `(scope, key)` ascending, and values are ordered ascending. Intrinsic names and static values are served in a fixed order (names ascending; `status`/`kind` in grammar order). Responses are capped at **10 000** catalog tag names, with the `intrinsic` scope's static names served beside them, and **1 000** values per request (documented constants `TAG_NAMES_MAX`/`TAG_VALUES_MAX`), and at the request's `limit` where it is lower; a capped response sets the top-level `"truncated": true` — never an indistinguishable silent subset. A store-backed list stopped by its read cap is the exception, unflagged as the reference's own is (§4.3, scan bound).

**The `type` is the STORED type, not a reading of the value's text** (issue #476). `tag_values.val_type` — and, on a `q`-narrowed read, the type the value is stored as on the span or resource — carries the OTLP kind the sender sent, written at ingest, and the wire `type` is that column: `string`, `int`, `float` or `bool` (plus `keyword` for a static answer). A string attribute whose text reads as a number, a duration or a boolean therefore reports `string`, which is what a client needs in order to quote it. This **replaces** the earlier best-effort inference over `val`'s characters, and `duration` is no longer in the domain a catalog answer can carry — the reference never emits it for an attribute either.

The type is **per value, not per key**: one key holding a string `"8080"` from one service and an integer `8080` from another returns **two entries** with identical `value` and different `type`. A consequence for the cap: `TAG_VALUES_MAX` and `truncated` count `(value, type)` pairs, so a value stored at two types spends two of them. The §8.1 v1 flat projection, which drops the type, deduplicates such a pair back to one element. **An array whose elements are all strings lists each element as its own `string` value**: `tags = ["x","y"]` lists `x` and `y`. Any other array is listed as the writer stores it. The elements of an all-integer, all-double or all-boolean array are listed typed `int`, `float` or `bool`, a double in its shortest form (`[1.0]` lists `1`), and profiling string references are skipped first. A mixed array, an empty one, and one holding a bytes value, a nested array or a key/value list is a name with no values, as are a key/value list and a bytes value. A key/value list's nested keys are not listed.

**Scan bound, store-backed reads** (issue #598). A span-`name` read and a `q`-narrowed read — span names or attribute values — read the spans starting in the window, newest 5-minute bucket first, and test the query on each; a resource key then reads the `resources` rows those spans reference. Each tests the spans of the newest whole 5-minute buckets holding the window's newest `R` spans, across every shard, where `R` is max(1, min(10,000,000, `PULSUS_TRACEQL_SCAN_BUDGET_ROWS` / (2 × the number of `spans` and `traces` reads the statement makes))): two for a span-name or scoped read, three for an unscoped key, and, when `q` has a `traceDuration`, `rootName` or `rootServiceName` condition, one more `spans` read and one `traces` read. At the default budget that is 10,000,000 for a span-name or scoped read without such a condition. Each read stops at 10,000 distinct values and answers with what it found. **A stopped answer is not flagged**: `truncated` stays `false` unless the 1,000-value cap was reached, which is what the reference does too — it stops at 1,000,000 bytes of values and returns them unflagged. A narrowed read writes a double as ClickHouse does, so `1e21`, `1e-7`, `nan` and `inf` there are `1000000000000000000000`, `0.0000001`, `NaN` and `+Inf` in the unnarrowed list. There is no maximum-window-width rule. **Except one case.** A values read for a span-scoped or resource-scoped key (`span.<key>`, `resource.<key>` other than `resource.service.name`) whose `q` is a single filter of exactly one condition, `resource.service.name = "…"`, answers from a per-5-minute-bucket catalogue for the window's whole buckets and from spans for its partial first and last bucket, so it covers the whole window, not the newest `R` spans. A resource-scoped read lists the values of the resources whose spans are in the window. When a whole bucket of the window holds more than 100 values of the span-scoped key, the request is answered by the span read above instead, in a second statement.

**Scan bound, catalog reads.** A `scope`-confined `/tags` read prunes to the `(scope)` prefix of `tag_names`, and a scoped `/tag/{tag}/values` read to the `(scope, key)` prefix of `tag_values`. An unscoped `/tags` read or a bare-key `/tag/{tag}/values` read carries `WHERE scope IN (…)` over the five attribute scopes, the leading primary-key column of both catalogs: a bare-key values read prunes to the five `(scope, key)` prefixes, and an unscoped `/tags` read reads all of `tag_names`, which holds one row per distinct `(scope, key)`. A request answered from the static vocabulary reads nothing at all. That scan carries the same Layer-1 read-row budget the §4.2 search path uses (`PULSUS_TRACEQL_SCAN_BUDGET_ROWS`, `read_overflow_mode='throw'`): on a catalog large enough that the scan would exceed it, the request is rejected with `422` rather than served as a slow unbounded scan. The `TAG_NAMES_MAX`/`TAG_VALUES_MAX` response caps above bound only a *successful* request's returned rows, not the rows a scan reads.

| Cause | HTTP |
|-------|------|
| `scope` outside the accepted set (case-sensitive) | `400` |
| Empty `{tag}` key | `400` |
| A range fault: an unparseable `start`/`end`, exactly one of the two supplied, or `end` earlier than `start` | `400` |
| Discovery scan exceeded the reader row budget (unscoped `/tags`, or a bare-key `/values` on a high-cardinality key) | `422` |
| ClickHouse read timed out | `504` |
| Unclassified failure | `500` |

### 4.4 TraceQL metrics

```
GET /api/traces/v1/metrics/query_range
GET /api/traces/v1/metrics/query
```

| Param | Notes |
|-------|-------|
| `q` / `query` | TraceQL metrics expression (e.g. `{span.http.status_code=200} \| rate()`) — `q` wins when both are sent |
| `start`, `end` | unix s / ns / RFC3339 (§1's trace-API forms); `end` defaults to now, `start` to `since` before `end`, or before now when `end` is later |
| `since` | the default `start`'s lookback, `1h` when absent: a Prometheus duration (`90s`, `1h30m`, `1d`, `2w`, `1y`), read only when `start` is absent |
| `step` | resolution, any positive **whole number of milliseconds**: a bare number is seconds (`60`), and `60s`, `500ms`, `1.5s`, `1m30s`, `1s500ms`, `1h30m`, `.5s` and `+30s` all parse. A step that is not a whole number of milliseconds (`1.5ms`, `3.5ms`, `100.25ms`) is a `400` — see the ledger entry `traceql-metrics-fractional-ms-step-rejected`. On `query_range`, derived when omitted as §4.4's step derivation states; the instant route reads no `step` |

**Function set (issue #182 — Tempo v3.0.2 parity).** First-stage: `rate()`, `count_over_time()`, and `sum`/`min`/`max`/`avg`/`quantile`/`histogram` `_over_time` over the `duration` target, a numeric attribute of any scope, or `span:childCount` (issue #596 part 2). An attribute's target value is its stored `Int64` or `Float64` value, **unscaled**, and a span with neither is not counted; `quantile_over_time` and `histogram_over_time` read the integer values only — `quantile_over_time` every one, `-4` and `1` included, where the reference drops an integer below 2 (entry 39 of `docs/reference-defects-we-do-not-copy.md`), and `histogram_over_time` those of at least 2, as the reference buckets them — their levels and `__bucket` unscaled; `span:childCount` is the span's direct children, `0` for a leaf. Any other intrinsic target — `trace:duration`, `nestedSetLeft` and the rest — is a `400`: the reference gives them no single unit (it sums `trace:duration` in nanoseconds and takes its quantile in seconds). `quantile_over_time(duration, q, …)` returns one series per quantile (`p=<q>` label); `histogram_over_time(duration)` returns one **plain-count** series per power-of-two nanosecond bucket that actually occurred (`__bucket=<bucket seconds>` label) — the reference's `Log2Bucketize` model, matched exactly in label values, tallies, membership and non-cumulativity; series ORDER is ascending by bucket, a ledgered divergence (issue #252, §4.4.1 below). Grouping (issue #596 part 2): `by()` takes **any key**, up to five (four with a quantile or histogram) — span, resource, unscoped, instrumentation, event and link attributes and every intrinsic — and returns one series per distinct key tuple, the key labels first, then `p` or `__bucket`. A series with no `by()` key carries one label, `__name__`, naming its function (`rate`, `count_over_time`, `sum_over_time` and so on), unless it is a quantile's or a histogram's, whose `p` or `__bucket` label is then its only one. Series are ordered by their key values as text, byte by byte, a missing value and a value with no TraceQL type as the empty text and an array as its elements in brackets, strings single-quoted (`['x','y']`); values with the same text by type — a missing value of one of the twelve keys above, then an array, a boolean, a double, an integer, a missing value of any other key, a string, a duration — and then in the query's quantile order or by bucket; a series' exemplars are in time order. Each key label carries the value in the arm of its **stored type** — `intValue`, `doubleValue`, `boolValue` or `stringValue`, a duration as Go's `time.Duration` text — under the reference's label key: `<scope>.<key>`, `.<key>`, `traceDuration`, `rootName`, `rootServiceName`, `statusMessage`, else the intrinsic's keyword. **A missing value is the reference's rule**: dropped from the label set, except for the twelve keys the reference stores in their own columns (`service.name`, `cluster`, `namespace`, `pod`, `container`, `k8s.cluster.name`, `k8s.namespace.name`, `k8s.pod.name`, `k8s.container.name` on the resource, `http.status_code`, `http.method`, `http.url` on the span, and each unscoped), whose missing value, like an array value, is the label `nil`; a count or aggregate with every key missing labels its first key `nil`. A value with no TraceQL type (bytes, a key-value list, an array mixing element types) is missing, and shares one series with the spans that lack the key. Each array is a series of its own by its rendered text, under the label `nil`, apart from those spans; arrays that render the same text on one key — an integer `[1]` and a double `[1.0]` — share one. The reference keeps one array apart from the spans that lack it (measured); that it keeps arrays of different text apart and merges arrays of one text is inferred, not measured. A stored string `"nil"` renders the same label and is a series of its own too; that the reference does the same is inferred from its series key, which carries the value and its type, not measured. An unscoped key or target reads the first of five scopes holding it — span, resource, event, link, instrumentation — where the reference reads two (ledger `traceql-unscoped-attribute-scope-reach`); an event's or a link's value is its first element holding the key. Second stage: `topk(n)`/`bottomk(n)` reduce the series set per timestamp. **Filters** (issue #596 part 1): a metrics filter takes what a search filter takes on a span's own row — a field against a field and arithmetic included (`{ span.http.route = span.url.path } | rate()`) — and is answered by one statement on the span table per request; a filter reading one of the seven trace-level and nested-set fields (`trace:rootService`, `trace:rootName`, `trace:duration`, `span:childCount`, `nestedSetLeft`, `nestedSetRight`, `nestedSetParent`) takes the same statement and reads the values a search reads (issue #594 part 5). **`topk`/`bottomk` and the trailing comparison run in the database**, per timestamp, comparison first; a count, rate, quantile or histogram series takes part with its empty buckets as `0`, an `*_over_time` aggregation with its occupied buckets only, and ties go to the labels ascending. Hints: `with(sample=…)` is accepted and returns the exact (superset) result; `with(exemplars=…)` requests representative `trace:id` exemplars.

**Exemplars are attached by default**, to a plain `{…} | rate()` with no hint and no parameter, and there are two inputs that control how many. **Both the `with(exemplars=…)` hint and the `exemplars` request parameter are a TOTAL budget for the whole response** — not a per-bucket sample size — and the precedence is one rule: the **hint wins** when present, otherwise the **parameter**, otherwise a default of 100. The ceiling on both is 100. `with(exemplars=false)` (or `0`) is the way to turn them off; the `exemplars` parameter accepts `0`, a negative value and a non-numeric value and behaves as if it were absent for each, never a `400`. **The hint's unit changed**: it used to mean N *per bucket*, so a deployment relying on that gets fewer exemplars now — at a 182-point grid `with(exemplars=2)` went from up to 364 exemplars to at most 2. Recorded as ledger entry `traceql-metrics-exemplars-total-budget`. **An exemplar is its bucket's longest span** in its series (the larger span id on a tie), and it is sent only beside a sample the answer carries: a sample the comparison or `topk`/`bottomk` removed takes its exemplar with it. **Its `value`** (issue #600): for `sum`/`min`/`max`/`avg_over_time`, that span's own target value — its duration in seconds, its attribute's number unscaled, its child count — not the series' sample, as the reference's; for `rate()`, `count_over_time()`, `histogram_over_time` and `compare()`, its series' sample at its bucket; for `quantile_over_time`, as below. Over the budget, the candidates are kept by an even stride in bucket order, then series order (issue #596 part 1). `compare()`'s candidates are, per side, key and bucket, the longest span carrying the key (issue #597), taken `baseline` first, then key by key in key order, then bucket by bucket; whenever 8,192 have accumulated every other one is dropped, and over the budget an even stride over those left keeps the budget. **An exemplar is attached to the series that produced it**, on every shape: a grouped `rate`/`count_over_time`/`*_over_time` puts its span on its own group's series, `quantile_over_time` on the `p=` series nearest the span's own target value (and the exemplar's `value` is that value — a duration in seconds, an attribute's integer unscaled — not the series' sample), `histogram_over_time` on the `__bucket=` series the span's value bucketizes to, and `compare()` on its side's total (`baseline_total` or `selection_total`) of the key it was chosen for. A sample whose series the answer does not contain is dropped rather than attached elsewhere. The quantile placement compares against the quantile values of the exemplar's **own bucket** — the numbers the `p=` series draws at that timestamp — rather than of the whole window pooled: a deliberate divergence, ledger entry `traceql-metrics-quantile-exemplar-placement-domain`. The reference pools every interval into one distribution and places against that while drawing per-interval values, so it picks an exemplar's series using numbers no series carries; ours follows from `2026-08-05-traceql-quantile-over-time-tdigest` (§4.4.1), which already makes our `p=` values our own. With a single span in a bucket every quantile of that bucket is that span's duration, so every candidate ties and the lowest `p` wins — a property of degenerate input, not a rule of its own. `compare({selection}[, topN[, start, end]])` partitions the outer spanset into a `selection` (the inner filter's matching spans) and a `baseline` (the complement) and emits per-attribute meta-series labelled `__meta_type` ∈ {`baseline`,`selection`,`baseline_total`,`selection_total`} plus one scoped attribute label (`key=value`, or `key=nil` for the complement/totals). **All three of the reference's arities are served (issue #460), with its defaults** (`expr.y:324-326` @ v3.0.2): `compare(f)` means `compare(f, 10, 0, 0)`, and there is no three-argument form — `compare(f, 10, <ns>)` is a positioned parse error on both systems, as is a non-integer or negative argument. `topN` (default **10**) keeps, **per attribute and per side independently**, that side's `topN` values ranked by the sum of their counts over the whole window; the rest are **dropped, not folded** — For a key of the 25-key set below, `<side>_total` is every span of the side and `key=nil` the spans without the key; for any other key, `<side>_total` is the side's spans carrying the key and there is no `key=nil`, as the reference counts them (issue #597). Both come from the untrimmed counts, so trimming a value never moves a total. Because the default is 10 rather than unbounded, it bites on the one-argument form too. `start`/`end` are unix **nanoseconds** and narrow which spans may be *selection* on the half-open interval `(start, end]` — lower bound exclusive, upper bound inclusive. That window **repartitions, it does not filter**: a span the outer filter and the request window admit but the selection window excludes still counts, in `baseline`, so for a key of the 25-key set `baseline_total + selection_total` is the whole population whatever window is asked for. `(0, 0)` means “no window” and is legal both as the default and written out. The argument rules are 400s with the reference's own messages, checked in its order: `topN <= 0` first (`compare() top number of values must be integer greater than 0`), then a non-positive timestamp where the pair is not `(0, 0)` (`compare() timestamps must be positive integer unix nanoseconds`), then `end <= start` (`compare() end timestamp must be greater than start timestamp`). The reference's `__meta_error="__too_many_values__"` series is **unreachable on the wire** — it carries no samples and `SeriesSet.ToProto` drops zero-sample series — so we emit none either (measured absent from the container's body at `topN` 1 and 3). Tie order among values with EQUAL counts is not a specification: the reference sorts with `sort.Slice`, which is not stable, so its survivors are arbitrary; ours are deterministic (descending count, then ascending value, then its stored type), a deliberate refinement recorded in the differential ledger as `traceql-compare-topn-tie-order`. A comparison's series are listed key by key, keys in byte order: under each key its `baseline` values, then its `selection` values, each by value text and then stored type (boolean, double, integer, string); then, for a key of the 25-key set, `key=nil` for each side; then `baseline_total` and `selection_total`. A series every sample of which is 0 is left out. A trailing metrics-result comparison (`… > 5`) keeps the samples that pass it, in the database. Aggregation is executed entirely in ClickHouse (time-bucketed `GROUP BY`, a span stored more than once read as §1.0 states, `quantilesTDigest` for quantiles, a `GROUP BY toUInt64(roundToExp2(val - 1)) * 2` log2 tally for the histogram, and for `compare()` one statement on the span table that counts every key's values per side and keeps each side's `topN` in it, issue #597). *The **ns→seconds conversion** of duration values, `__bucket` labels and duration thresholds is settled Tier-1 (issue #237): it is the single-rounding `float64(ns)/1e9`, pinned against 17-significant-digit raw-wire captures from the pinned Tempo v3.0.2 container — **not** the two-rounding form issue #232 established for the LogQL rate divisor (a different reference; "fixing" it like #232 would introduce a divergence). The pins are bit-exact unit tests plus wire-byte tests guarded so a bare-substring rewrite has no *accidental* landing site; deliberate circumvention routes are named, bounded residuals (R5/R6 in the `metrics_response.rs` scanner doc), not closed. `histogram_over_time`'s bucket rule, membership and non-cumulativity are **matched and Tier-1-gated** (issue #252: a hermetic replay of a committed reference capture, plus live membership/tally-sum identities); the **quantile algorithm and the histogram's series ORDER are deliberate, ledgered divergences** (`quantilesTDigest` over the raw durations, ledger `2026-08-05-traceql-quantile-over-time-tdigest`; ascending-by-bucket ordering, ledger `2026-08-05-traceql-histogram-series-order` — §4.4.1 for both), each with its own Tier-1 gates; per-value counts and the new tally query's throughput at 1 TB stay Tier-2 (issues #25/#251); attribute value targets, every grouping key, multi-key grouping and grouped quantile/histogram are served (issue #596 part 2), up to five keys; an intrinsic target other than `duration` and `span:childCount` is still a `400`. **`compare()`'s keys** (issue #597) are every attribute of the span, its resource and its instrumentation scope, labelled `span.`, `resource.` and `instrumentation.`, and eight intrinsics: `name`, `kind`, `status`, `statusMessage`, `instrumentation:name`, `instrumentation:version`, `rootName` and `rootServiceName` — the reference's set. Like the reference it has no `span:id`, and in a comparison whose filter names no event or link field it has no event or link key either; when the filter names one, the reference also counts the attributes of the events or links it read, and PulsusDB does not. A value is labelled in the arm of its stored type — `intValue`, `doubleValue`, `boolValue`, `stringValue`, and `kind` and `status` as keywords — and an integer `1` and a double `1.0` are two values. A span counts once per key. An array value is not counted. Besides these, the answer carries the **fixed 25-key well-known-attribute set** Tempo v3.0.2 always emits (including well-known-but-absent keys as `key=nil`) — that set is derived clean-room from black-box container observation + the published OTLP semantic-convention docs, and matches Tempo's live key universe byte-for-byte (25/25). `statusMessage`, `rootName`, and `rootServiceName` emit their real values (issue #189, via #184 trace-schema storage) — an empty `statusMessage` is a distinct `""` value, matching Tempo v3.0.2 (not folded into the `key=nil` complement). `instrumentation:name` and `instrumentation:version` likewise emit their real per-span values (issue #192, via the `scope_name`/`scope_version` trace-schema columns) — an empty scope is a distinct `""` value, the same `statusMessage` treatment. The label conventions match Tempo byte-for-byte; exact per-value counts are Tier-2 (#25).*

**Response body (Tempo-native, breaking change from earlier versions).** These endpoints are consumed only by the Tempo datasource and now emit the **Tempo-native metrics body**, replacing the earlier Prometheus matrix/vector envelope:

```json
{"series":[{"labels":[{"key":"__name__","value":{"stringValue":"rate"}}],
            "samples":[{"timestampMs":"1700000000000","value":0.88},{"timestampMs":"1700000060000"}],
            "exemplars":[{"labels":[{"key":"trace:id","value":{"stringValue":"abcd…"}}],
                         "value":0.88,"timestampMs":"1700000012345"}]}],
 "metrics":{"completedJobs":1,"totalJobs":1}}
```

Labels are OTLP protojson `AnyValue` (camelCase `stringValue`, `doubleValue`, `intValue` — a JSON string, as protojson writes `int64` — or `boolValue`: the stored type of the key's value, issue #596 part 2); a non-finite double, a label's or a value's, is the string `"NaN"`, `"Infinity"` or `"-Infinity"`, as the search route writes it; `timestampMs` is a JSON **string** int64; a sample `value` is **omitted when zero** (protojson default omission); `exemplars` is omitted from a series that carries none — every series under `with(exemplars=false)` — and carries the trace reference as a `trace:id` label (not a top-level `traceId`). **That body is the `query_range` route's alone** — the instant `query` route returns a different message, below.

**Instant response body (`query`, a different `tempopb` message — issue #464).** `query_range` returns `tempopb.QueryRangeResponse`; `query` returns `tempopb.QueryInstantResponse`, whose `InstantSeries` carries `labels` and a scalar `double value` — **no `samples` array, no `timestampMs`, no `exemplars`** (`pkg/tempopb/tempo.proto:339-355` @ v3.0.2):

```json
{"series":[{"labels":[{"key":"resource.service.name","value":{"stringValue":"w2a"}}],"value":10},
           {"labels":[{"key":"resource.service.name","value":{"stringValue":"w2b"}}],"value":4}],
 "metrics":{"completedJobs":1,"totalJobs":1}}
```

The scalar is the **first** sample's value, and a series with **no** samples is dropped from the response entirely (`modules/frontend/metrics_query_handler.go:187-204` @ v3.0.2). A **zero** `value` is omitted, the same protojson default-omission the range route's sample `value` follows — so a `count_over_time()` that matches nothing comes back as `{"series":[{"labels":[…]}],"metrics":{…}}`, with no `value` key at all, and a client reading an absent `value` must read it as `0` rather than as an error (the full empty-window table for both forms is under **Bucketing** below). `QueryInstantResponse` also declares `status` and `message`; PulsusDB emits neither, exactly as it emits neither on the range route — a pushed-down query is wholly answered or is an error, so there is no partial state to report. With `PULSUS_SKIP_UNAVAILABLE_SHARDS` on (`docs/configuration.md` §4), a query that cannot reach a shard, or reaches one that does not have the table, is answered from the other shards, and neither route reports it.

**Why the shape decides whether the client works at all.** Grafana's Tempo datasource decodes the instant body with a **bare** `jsonpb.Unmarshal` (`pkg/tempo/traceql_query.go:102,104` @ `v13.2.0`), which **rejects an unknown field** and returns the error instead of results. The range decode immediately beside it sets `AllowUnknownFields: true` (`pkg/tempo/traceql_query.go:113-116` @ `v13.2.0`, marked temporary in its own comment), so the range route's tolerance does not extend here. An extra key on this route does not degrade a panel; it blanks it.

**And the instant route is reached without anyone choosing it.** `metricsQueryType` defaults to `Range` (`src/traceql/TempoQueryBuilderOptions.tsx:42-47` @ `v13.2.0`), but a query opened under Unified Alerting is rewritten to `Instant` (`src/traceql/TempoQueryBuilderOptions.tsx:39,49-51` @ `v13.2.0`) — so every Tempo-datasource **alert rule** over a TraceQL metrics expression takes this route by construction, whatever the panel does.

**`by()` series cap (shared by metrics and search).** A grouped metrics query counts its series inside its own statement, over the route's own window and before the comparison (issue #596 part 1); a grouped search the search statement answers counts, with no probe and in process, over the rows its one statement returns, the distinct `by()` value tuples of the spansets its response carries, so `by() | coalesce()` and groups a later stage drops do not count (issue #602 part 2a); more than `reader.traceql_max_series` (default 1000) distinct series is a static **`422`**, never a silent subset. A `compare()` is counted inside its statement after `topN`: the values it keeps on both sides plus four per key, the same `422` past the cap (issue #597). **One shared cap, one shared error:** the same `reader.traceql_max_series` cap bounds BOTH the metric `by(...)` clause (`… | rate() by(resource.service.name)`) and the search-side spanset `| by(...)` stage (`{…} | by(resource.service.name)`). Search-side `by()` regroups the response into per-group spanSet arrays and `coalesce()` collapses them (issue #193; response shape above); the search statement groups inside that one statement, reading the newest slice first (issue #602 part 2a), `by(trace:id)` included (part 2b). **The cap counts the ACCUMULATED key tuple** (issue #492): with two `by()` stages the cap is charged on the composite `(first key, second key)` value tuple the response actually retains, not on the last stage's keys alone — so a query with two `by()` stages over a high product cardinality can answer `422 query_too_broad` where a single `by()` over either key would not. That is the direction that bounds what is held rather than what is scanned; the shape and its numbers are recorded as `traceql-nested-by-composite-series-cap` in docs/benchmarks/traces-differential-ledger.md.

**Bucketing (normative):** on the **range** route the window is snapped outward first — `S = ⌊start/step⌋·step`, `E = ⌈end/step⌉·step`, epoch-aligned — so an unaligned request over-includes by at most one step on each edge and every bucket divides by the full step.

On the **range** route a bucket is labelled by its **right edge** and is **right-closed**: label `L` covers the instants `(L − step, L]`, so a span landing exactly on a grid point belongs to **that** point rather than to the next one. The emitted grid is `S, S + step, …, E` — **`intervals + 1` samples**, one more than the number of intervals, because the first label `S` is the right edge of an extra **leading** bucket `(S − step, S]` whose data sits before the requested window. The range query therefore reads the instants `(S − step, E]`, inclusive of `E` itself.

**Every bucket in that grid is emitted**, whether or not any span fell in it: `count_over_time()`, `rate()`, `quantile_over_time`, `histogram_over_time`, the grouped `by(…)` count forms and every series of a `compare()` come back dense, with a zero value in each empty bucket — and a zero `value` is omitted from the JSON, so an empty bucket arrives as a bare `timestampMs` that a client reads back as `0`. The `*_over_time` value aggregations, of `duration`, an attribute or `span:childCount`, stay **sparse** and emit only the buckets that have data; that is deliberate and matches the reference, which is also sparse for those functions (ledger entry `traceql-metrics-density-by-function`). The sample count of a dense range series is therefore a property of the window and the step alone — `(E − S) / step + 1` — and never of the rows. **The metrics `by(…)` key set is any key** (issue #596 part 2): up to five keys (four with a quantile or histogram), each a typed label as the grouping paragraph above says; on a two-service corpus `by(resource.service.name)`'s density matches the reference sample for sample in both halves of the split above. The ledger row that recorded the one-key restriction, `traceql-metrics-by-key-restricted-to-service-name` (docs/benchmarks/traces-differential-ledger.md), is closed.

The instant `query` form evaluates one bucket over exactly the requested window `[start, end)` — `rate` dividing by `end − start` seconds — and reports it as a single scalar per series, carrying no timestamp at all (the instant body above). **On an empty window the answer depends on the form**, and the two cases mean different things. The **ungrouped** `count_over_time()` and `rate()` return exactly one labelled series whose zero `value` is omitted (`{"series":[{"labels":[…]}],"metrics":{…}}`). Every `*_over_time(duration)` aggregation, `quantile_over_time(duration, …)`, the **grouped** `by(…)` forms and `histogram_over_time(duration)` return an empty `series` list; for the aggregations and the quantile that is the reference's answer, measured (issue #596 part 1). So on this route an absent `value` is a numeric zero, never no-data, and an empty `series` list is the only no-data signal. Where the reference differs — it omits the `series` key rather than emitting an empty list — is measured and recorded as ledger entry `traceql-metrics-instant-empty-window-series`. On the range route an ungrouped `count_over_time()` or `rate()` that no span reaches is likewise one series, `0` at every label, when the query has no `topk`/`bottomk` and no trailing comparison that `0` fails; a comparison `0` fails leaves no series.

**Step derivation and the point cap (committed contract):** when `step` is omitted on `query_range` the step is the window over 240, rounded down to a multiple of the largest of 1 h, 5 min, 1 min, 15 s, 5 s and 1 s that the quotient exceeds, and at least 1 s; under a one-minute window it is rounded down to a multiple of 50 ms, at least 50 ms. One hour gives 15 s. The step is carried internally in **milliseconds** end to end. **The range route's step limit is the reference's** (issue #596 part 1): a `query_range` request with `(end − start) / step` over 10,000 is a `400` before anything runs, in the reference's words, its durations in the reference's spelling — `step of 1s is too small, minimum step for given range is 1.08s` for three hours at `step=1s`. The **instant** route reads no `step`: it is one bucket over exactly `[start, end)`. The statement builds the sets of the seven fields under the read memory ceiling, not a set limit (docs/schemas.md §4.2).


#### 4.4.1 `histogram_over_time` matches Tempo; its percentile and series order deliberately do not

Read this if a Tempo dashboard and a PulsusDB dashboard disagree and you
need to know which number to believe. Every figure below is captured from
the pinned reference (`grafana/tempo:3.0.2@sha256:cda87c21…`, committed at
`crates/pulsus-read/tests/fixtures/log2_reference_capture.json`)
and is pinned by a test.

**1. The histogram matches exactly.** `histogram_over_time(duration)`
rounds each span's duration **up to the next power of two** and labels the
bucket in float seconds (`Log2Bucketize`,
`pkg/traceql/engine_metrics.go:2038 @ v3.0.2`; a duration below 2 ns is
dropped from the series while `count_over_time` still counts the span).
Only buckets that actually occurred emit a series — there is no ladder,
and an empty bucket is **absent**, not zero — and each value is a plain
per-step tally, never cumulative. Nobody should come away thinking this
half differs. Ingesting twenty 300 ms spans and asking both stores:

```traceql
{ resource.service.name = "checkout" } | histogram_over_time(duration)
```

both return exactly one series, `__bucket = 0.536870912` (that is
`2^29 ns`), with the value `20`.

**2. The percentile deliberately differs.** For

```traceql
{ resource.service.name = "checkout" } | quantile_over_time(duration, 0.5, 0.9, 0.99, 1.0)
```

the reference rounds each duration up to its power-of-two bucket and walks the occupied buckets in ascending order until it has `ceil(p × total)` samples, at least one;
when the count fills a bucket exactly it reports that **bucket label**, and when it lands mid-bucket it interpolates exponentially, by the share of that bucket's samples it needed,
from the previous occupied bucket's label — or, in the first occupied bucket, from half its label — up to this bucket's label
(`Log2QuantileWithBucket`, `engine_metrics.go:2058-2122`). PulsusDB estimates
from the durations themselves, via `quantilesTDigest` over the
replay-deduped `duration_ns`.

**3. The measurement, which is the argument.** Three corpora of twenty
spans each — every span 280 ms, 300 ms and 520 ms respectively. All three
fall inside the single bucket `2^29 ns = 0.536870912 s`, and the
reference returns **byte-identical output for all three**:

| p | reference (280 ms, 300 ms and 520 ms corpora — the same bytes) | PulsusDB (300 ms) | PulsusDB (520 ms) |
|---|---|---|---|
| 0.5 | `0.3796250624970063` | `0.3` | `0.52` |
| 0.9 | `0.5009182730924541` | `0.3` | `0.52` |
| 0.99 | `0.536870912` | `0.3` | `0.52` |
| 1.0 | `0.536870912` | `0.3` | `0.52` |

Over identical values every quantile is exactly that value, which is why
the PulsusDB columns are constant down the rows; the point of the table
is the reference column, which is constant **across corpora**. Its
estimator is a function of the occupied bucket, not of the durations in
it. Two consequences you will actually meet:

- a service whose true p99 is 300 ms is reported at 536.87 ms — 79% high
  — and trips a 500 ms alert the real data never crosses;
- a rise from 280 ms to 520 ms (86%) produces an unchanged graph.

**4. This is not an inconsistency between our own two functions.** The
reference's percentile is an upper bound consistent with the histogram;
ours is a sharper value inside the same bucket. Both agree with the
buckets we emit, and because the histogram is byte-matched you can still
reconstruct the reference's bound from our buckets — what you gain is a
percentile that moves when the data moves.

**5. Why the reference's design is right for the reference.** Tempo
computes in memory over spans fetched from object storage, so it needs a
per-span step that is cheap, mergeable across workers and bounded to ~64
values; a log2 tally is a good answer to that problem. PulsusDB
aggregates inside ClickHouse next to the data, where the exact estimator
costs no more, so the constraint that motivates the approximation does
not apply. The divergence is a consequence of architecture, not a claim
of superior arithmetic.

**6. Series order also differs, and for the same reason.** The reference
returns histogram series in lexicographic order of a *rendering* of the
bucket label — `sortResponse` compares `AnyValue.String()`, which is Go's
`%g`, not the JSON text of the response and not the value. Measured, for
spans at 1 µs, 16 µs, 1 ms and 1 s:

| position | reference |
|---|---|
| 1 | `0.001048576` (1 ms) |
| 2 | `0.000001024` (1 µs) |
| 3 | `1.073741824` (1 s) |
| 4 | `0.000016384` (16 µs) |

Each column is that store's own JSON text: the two agree on every bucket
except `2^10 .. 2^13 ns`, where we write `1.024e-6` and the reference
writes `0.000001024` — the same `f64`, parsing to the same value, spelled
differently (`serde_json` and protojson pick exponent form at different
thresholds). That difference is recorded, not filed, and it is **not**
what produces the different order.

The reference's order is not ascending, not descending, and not the order
of its own body; it is a determinism device so that two runs agree, and
it needs nothing exotic to look strange — a 16 µs span beside a 1 ms span
is enough. **PulsusDB emits ascending by bucket**, which is how a
histogram is drawn everywhere a user has seen one. What this changes is
ORDER only: **label values, tallies, counts and membership are
identical**, so a client that reads the `__bucket` label — rather than
indexing the array by position, which the reference's order does not
support anyway — sees no difference.

**7. The full record**: ledger ids
`2026-08-05-traceql-quantile-over-time-tdigest` and
`2026-08-05-traceql-histogram-series-order` in
`docs/benchmarks/traces-differential-ledger.md`.

**Which filter constructs the metrics routes serve.** A metrics filter is a search filter (§4.2) applied to each span, answered by one statement: every comparison, a field against a field, arithmetic, absence checks, and the seven trace-level and nested-set fields (issue #594 part 5), with the values a search reads — the whole trace's duration and root, a span's direct children (those outside the window counted), the reference's nested-set numbering (an orphan, a cycle member and anything below either is `0`). Field negation (`{ !span.f }`) is served too (issue #602 part 2a); when a `span.f` in the window is not a boolean the answer is `400` with the body `expression (!span.f) expected a boolean`.


### 4.5 Service graph

```
GET /api/traces/v1/service_graph
```

Derives the service-graph edges (directed `client → server` call counts, error counts, and latency quantiles per connection type) over a time window. A scheduled job inside ClickHouse pairs the spans of each finished 5-minute interval and stores per-minute edge totals; the route sums the minutes the job has covered and pairs the rest of the window from the spans directly (issue #599). On a cluster it does this on each shard of the cluster, and in the database, that the reader's `spans` routing table (`spans` plus `PULSUS_DIST_SUFFIX`) points at, the target the other trace routes read. PulsusDB-native — there is **no** Tempo-compat alias (the interop reference has no service-graph HTTP endpoint; its panels read edge metrics as Prometheus series); `step` is a PulsusDB addition too. On a cluster with several replicas of a shard, the replica that answers for the shard is normally the one that reported its coverage; when it is not, which needs a replica to be down or unreachable, that shard's whole window is paired from the spans for that request, so the request can count calls its totals left out, and its edges, `calls`, `failed` and quantiles can differ from a request answered by the reporting replica; it also reads every span of that shard in the window, so a long window can reach the scan budget and return `422`.

| Param | Notes |
|-------|-------|
| `start`, `end` | the §4.4 window rules: §1's trace-API forms, `end` defaulting to now |
| `since` | as §4.4 |
| `step` | optional: each edge per step instead of one total for the window. A positive whole number of minutes, in §4.4's spelling (`60`, `60s`, `5m`, `1h30m`, `24h`); absent or empty, one total |

There is no `q` expression. Without `step` the read is a fixed `(client, server, connectionType)` aggregation over `[start, end)`.

**Response** (a bare object, not the `{status,data}` query envelope):

```json
{"edges":[{"client":"checkout","server":"payments","connectionType":"rpc",
           "calls":123,"failed":4,"p50Ns":1200000.0,"p95Ns":8400000.0,"p99Ns":21000000.0}],
 "truncated":false}
```

- `connectionType` is `"rpc"` (CLIENT→SERVER) or `"messaging"` (PRODUCER→CONSUMER) — the pairing is within-type, so cross-kind combinations never form an edge. A server span pairs with its parent; a Zipkin shared server span — one carrying the attribute `zipkin.shared` with the string value `"true"`; when one span lists the key twice, its first value counts — pairs with the client span of the same id instead, never with its parent.
- `calls`/`failed` are counts, not estimates; which calls are counted, and which can be missed, is set out under the window boundary below; `p50Ns`/`p95Ns`/`p99Ns` are TDigest latency quantiles in nanoseconds (`f64` — the SQL pins `CAST(... AS Array(Float64))`, no f32 on the wire), computed over the SERVER-side span durations.
- `edges` are ordered `calls` descending, then `client`, `server` and `connectionType` ascending, and capped at `SERVICE_GRAPH_MAX_EDGES` = 1000 distinct edges; `truncated` is `true` iff more edges existed (never a silent subset).

**With `step`** (issue #870) each edge carries its measures per step instead of one total. For `start=1767276900` (14:15:00 UTC), `end=1767277920` (14:32:00) and `step=5m`:

```json
{"edges":[
  {"client":"checkout","connectionType":"rpc","server":"payments","steps":[
    {"calls":1,"failed":0,"p50Ns":100000000.0,"p95Ns":100000000.0,"p99Ns":100000000.0,"startMs":1767276900000},
    {"calls":1,"failed":1,"p50Ns":200000000.0,"p95Ns":200000000.0,"p99Ns":200000000.0,"startMs":1767277200000},
    {"calls":1,"failed":0,"p50Ns":150000000.0,"p95Ns":150000000.0,"p99Ns":150000000.0,"startMs":1767277500000},
    {"calls":1,"failed":0,"p50Ns":300000000.0,"p95Ns":300000000.0,"p99Ns":300000000.0,"startMs":1767277800000}]},
  {"client":"web","connectionType":"rpc","server":"checkout","steps":[
    {"calls":1,"failed":0,"p50Ns":400000000.0,"p95Ns":400000000.0,"p99Ns":400000000.0,"startMs":1767276900000}]}],
 "truncated":false}
```

- `startMs` is the step's start in Unix milliseconds. Steps start at whole multiples of `step` counted from the Unix epoch, whatever `start` is, so `5m` steps start at :00, :05 and :10. The window stays `[start, end)`: a step it cuts holds only the calls inside the window and keeps its own start.
- A call is in the step its server span starts in.
- A step without calls is left out; draw it as zero.
- `edges` are in the order above, by their `calls` over the whole window; `steps` are in time order.
- An edge's `calls` and `failed` add up over its steps to the answer without `step`. The quantiles of a step are merged from the same per-minute digests, and do not add up.
- An answer holds at most 100,000 steps (`SERVICE_GRAPH_MAX_POINTS`). It keeps at most 1,000 edges, and at most `100,000 / steps` rounded down when the window touches more than 100 steps: 347 edges at 288 steps, 69 at 1,440. The busiest edges are kept, each with all its steps, and `truncated` is `true` when more existed. `steps` counts every step the window touches, with or without calls, so an answer whose edges have calls in few steps can be truncated although it holds fewer than 100,000 steps. A larger `step` brings omitted edges back, up to the 1,000-edge cap.

**Window boundary (normative):** a call can be counted only when **both** its halves' own start times fall in `[start, end)`, and is then counted subject to the limits in the rest of this paragraph; a call whose client and server spans straddle the window edge is never counted. A 5-minute interval of server start times becomes eligible 3 minutes after it ends. Runs are scheduled every minute and can start later when the server is busy or restarting. A job that has no finalized interval starts at the first interval of the oldest stored day of spans when any spans are stored, and otherwise at the latest interval already eligible; a newly created schema stores no spans, so its job starts at the latter, and a job stopped for longer than `PULSUS_RETENTION_DAYS` has none left and starts again at the former. Intervals before the job's first are never finalized. After it, a run that finds an eligible interval not yet finalized finalizes the oldest such interval, and only that one, unless the run fails; a run that finds none writes nothing. On a cluster, a run on a replica writes nothing while, for the span table or the totals table, the replica's position in its shard's replication log, read after the number of the log's newest entry, is not past that entry — for the span table, unless the log holds at most 10,000 entries both when the run counts them and when it reads them, after those two reads, and every entry it reads from that position on is a merge or a fetch an insert recorded in the log at least 10 seconds after the interval being finalized became eligible, by the log's own clock — or the replica is being rebuilt or repaired from another replica, has more than 1,000 queued operations when the run counts or lists them, or has any queued operation but a merge, except the operation an insert or an attach queues for rows the replica already holds, in the same part or in one that has since merged it, and, for the span table, the fetch an insert queues at least 10 seconds after the interval became eligible, by the clock of the server that took the insert; the interval is finalized by the next run, on any replica, for which none of these holds, and while it waits requests pair that interval from the spans. The one exception is the first insert into a fresh cluster's span table: until a replica has copied it, that replica cannot tell it from no insert, so spans of that first push that start in an interval already eligible can be left out of its totals. A run fails when pairing its interval would read more than 60,000,000 rows, use more than 4 GiB or take more than 50 s, and later runs retry it, failing while it stays over a ceiling; meanwhile the totals do not advance and requests pair the uncovered part of each window from the spans. So a job that is behind finalizes older intervals first and skips none. A half stored after its interval becomes eligible can be left out of the totals, and one stored after the interval is finalized is never added; it still counts when its call crosses an end of the finalized range, which requests pair from the spans. Spans attached with `ALTER TABLE … ATTACH` are stored when the attach commits, so spans attached while a run is finalizing their interval can be left out of its totals. A run pairs one interval, searching clients from 60 s before it to 60 s after it, so halves in one interval pair however far apart, and a call whose halves are more than 60 s apart can be missed when they fall in different intervals. The edges, `calls` and `failed` are unchanged by a background merge or `OPTIMIZE ... FINAL` of the totals and by a byte-identical re-ingest. A call is keyed by trace, by the server span's parent span id (or its own id when `zipkin.shared` is `"true"`), and by the server span's span id, service, status, duration, kind and start time. Two stored copies of one server span that agree on all of those count once; copies that differ in any of them, including the parent or the `zipkin.shared` attribute, can count twice when both are in the span table as their interval is paired. Copies of a client span count once. The quantiles are approximate and can move by about 1 % with the part layout.

**Errors:** an invalid or inverted window is `400`. So is a `step` that is not a positive whole number of minutes, `invalid 'step' "90s": expected a positive whole number of minutes (e.g. 60, 1m, 5m, 1h30m)`, and a window longer than 1,500 × `step`, `step of 1m0s is too small, minimum step for given range is 2m0s`; the step it names is accepted. The window's fault is reported before the step's. A window too broad to bound within the reader scan budget is `422` (the same bounded-response family as §4.2/§4.4). A `step` reads the same rows, so the scan budget refuses the same windows; the memory ceiling (`PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES`, also `422`) can be reached sooner, because ClickHouse holds a digest per edge and step. Errors are the §4 plain-text body, never carrying a byte offset.

### 4.6 Error origins

```
GET /api/traces/v1/error_origins
```

Tells where errors start from where they are only passed on. A span with `status = error` is an **origin** when none of its child spans is an error, and **propagated** when at least one is. In `frontend → checkout → payments`, all three in error, the error started in `payments`; `checkout` and `frontend` passed it on. PulsusDB's own: the reference has no such route.

| Param | Notes |
|-------|-------|
| `start`, `end`, `since` | as §4.5 |
| `step` | as §4.5: absent or empty, one total for the window |
| `by` | what the counts are kept apart by: `service`, `operation` (the span's name) and `kind` (`server`, `client`, `internal`, `producer`, `consumer`, `unspecified`), one or several separated by commas, each once. Absent or empty, `service` |

```json
{"groups":[{"service":"payments","origin":412,"propagated":0},
           {"service":"checkout","origin":0,"propagated":398}],
 "truncated":false}
```

With `step`, each group carries `steps` in place of its two counts, on §4.5's grid and in time order, a step without an error span left out:

```json
{"groups":[{"service":"payments","steps":[{"origin":1,"propagated":0,"startMs":1767276900000}]}],"truncated":false}
```

- The counts are of **spans** that start in `[start, end)`, each in the step it starts in. A span stored twice counts once.
- Groups are ordered by `origin` over the window descending, then `propagated` descending, then their values in `by` order. At most 1,000 groups, and at most 100,000 steps in an answer, as §4.5; `truncated` is `true` when more existed.
- A child is a span of the same trace whose parent is this span. Only the direct children count: a span that is not an error, between two that are, makes both origins. A span link does not make a child. A parent that is not stored changes nothing for its child.
- A child in error is looked for up to 5 minutes after `end`, so a span has the same answer in any window that holds it, unless its child starts later than that, or before `start`.
- A client span and a server span stored under one span id are one call: the client half is propagated when the server half is an error.
- **A failed call is often two spans in the calling service,** the server span it answers with and the client span it calls with. Both are propagated. `by=service,kind` tells them apart; an origin is never doubled this way. `server` counts the server spans that failed, not the requests: a service that caught the error has none. When only the client span is an error, as after a timeout, the caller is the origin.
- **An origin is the last error that was recorded,** not a proven cause. A failing database that sends no spans shows as an origin in the service that called it, and so does a service whose spans were dropped or have not arrived yet. Each failed attempt of a retried call is an origin of its own, also when the caller recovered.
- To see spans behind the counts, search `{ status = error } !< { status = error }` for the origins and `{ status = error } < { status = error }` for the propagated ones. A search compares only the spans of its own window, so end it 5 minutes later to compare the same children; it then also lists the errors of those 5 minutes. It does not join two halves stored under one span id, and it lists 20 traces with 3 spans each unless `limit` and `spss` ask for more.

**Errors:** an invalid or inverted window, a `step` §4.5 refuses, or a `by` that names anything else or a name twice, `invalid 'by' "resource": expected service, operation or kind, or several separated by commas, each once`, is `400`. The window's fault is reported first, then the step's, then `by`'s. A read past the reader's scan budget (`PULSUS_TRACEQL_SCAN_BUDGET_ROWS`) or memory ceiling (`PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES`) is `422`. The statement reads the error spans of the window twice, and those of the 5 minutes after `end` once, and the scan budget counts every row read.

---

## 5. Profiles query API

Eighteen methods are served: `ProfileTypes`, `LabelNames`, `LabelValues` and `Series` (issue #821), `SelectMergeStacktraces`, the merged flame graph (issue #823), `SelectSeries`, the time series of profile totals (issue #824), `Diff`, the diff of two selections' flame graphs (issue #827), `SelectHeatmap`, the heatmap of profile and span totals (issue #825), `SelectMergeProfile`, the merged profile as pprof (issue #828), and the exploration app's settings `Get`, `Set` and `Delete`, `GetProfileStats` and `AnalyzeQuery` (issue #830), and the ad hoc uploads' `Upload`, `Get`, `List` and `Diff` (issue #831). Each is one handler bound at three paths, except `Diff`, `SelectHeatmap`, the three settings methods, `AnalyzeQuery` and the four ad hoc methods, which have no `GET` route and so are bound at two (the three render routes of issue #829, `render`, `render-diff` and `label-values`, are under **Render routes** below):

| Method | Native Connect path (`POST`) | Compat Connect path (`POST`, `PULSUS_COMPAT_ENDPOINTS=true`) | Native `GET` route and parameters |
|---|---|---|---|
| `ProfileTypes` | `/api/profiles/v1/querier.v1.QuerierService/ProfileTypes` | `/querier.v1.QuerierService/ProfileTypes` | `GET /api/profiles/v1/types` — `from`, `until` |
| `LabelNames` | `/api/profiles/v1/querier.v1.QuerierService/LabelNames` | `/querier.v1.QuerierService/LabelNames` | `GET\|POST /api/profiles/v1/labels` — `query` (repeated), `from`, `until` |
| `LabelValues` | `/api/profiles/v1/querier.v1.QuerierService/LabelValues` | `/querier.v1.QuerierService/LabelValues` | `GET /api/profiles/v1/label/{name}/values` — `query` (repeated), `from`, `until` |
| `Series` | `/api/profiles/v1/querier.v1.QuerierService/Series` | `/querier.v1.QuerierService/Series` | `GET\|POST /api/profiles/v1/series` — `match[]`, `label_names[]`, `from`, `until` |
| `SelectMergeStacktraces` | `/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces` | `/querier.v1.QuerierService/SelectMergeStacktraces` | `GET /api/profiles/v1/merge` — `query` (`<type>{selector}`), `from`, `until`, `maxNodes`, `spanSelector[]`, `traceIdSelector[]` |
| `SelectSeries` | `/api/profiles/v1/querier.v1.QuerierService/SelectSeries` | `/querier.v1.QuerierService/SelectSeries` | `GET /api/profiles/v1/select_series` — `query` (`<type>{selector}`), `from`, `until`, `step` (seconds), `groupBy[]`, `aggregation` (`avg`, else the sum), `limit` |
| `Diff` | `/api/profiles/v1/querier.v1.QuerierService/Diff` | `/querier.v1.QuerierService/Diff` | none |
| `SelectHeatmap` | `/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap` | `/querier.v1.QuerierService/SelectHeatmap` | none |
| `SelectMergeProfile` | `/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile` | `/querier.v1.QuerierService/SelectMergeProfile` | `GET /api/profiles/v1/export` — `query` (`<type>{selector}`), `from`, `until`, `traceIdSelector[]`, `maxNodes` |
| settings `Get` | `/api/profiles/v1/settings.v1.SettingsService/Get` | `/settings.v1.SettingsService/Get` | none |
| settings `Set` | `/api/profiles/v1/settings.v1.SettingsService/Set` | `/settings.v1.SettingsService/Set` | none |
| settings `Delete` | `/api/profiles/v1/settings.v1.SettingsService/Delete` | `/settings.v1.SettingsService/Delete` | none |
| `GetProfileStats` | `/api/profiles/v1/querier.v1.QuerierService/GetProfileStats` | `/querier.v1.QuerierService/GetProfileStats` | `GET /api/profiles/v1/stats` |
| `AnalyzeQuery` | `/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery` | `/querier.v1.QuerierService/AnalyzeQuery` | none |
| every method of `settings.v1.RecordingRulesService`, not served | `/api/profiles/v1/settings.v1.RecordingRulesService/{name}` | `/settings.v1.RecordingRulesService/{name}` | none |
| every method of `vcs.v1.VCSService`, not served | `/api/profiles/v1/vcs.v1.VCSService/{name}` | `/vcs.v1.VCSService/{name}` | none |
| ad hoc `Upload` | `/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload` | `/adhocprofiles.v1.AdHocProfileService/Upload` | none |
| ad hoc `Get` | `/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Get` | `/adhocprofiles.v1.AdHocProfileService/Get` | none |
| ad hoc `List` | `/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/List` | `/adhocprofiles.v1.AdHocProfileService/List` | none |
| ad hoc `Diff` | `/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Diff` | `/adhocprofiles.v1.AdHocProfileService/Diff` | none |

Messages, with their JSON names (proto3 JSON: a field at its default is omitted, so an empty answer is `{}`; an `int64` is written as a string and read as a number or a string; a field is read by its JSON or its proto name; an unknown field is ignored):

| Message | Fields |
|---|---|
| `querier.v1.ProfileTypesRequest` | `start`, `end` (ms) |
| `querier.v1.ProfileTypesResponse` | `profileTypes`: `{ID, name, sampleType, sampleUnit, periodType, periodUnit}` |
| `types.v1.LabelNamesRequest` | `matchers` (label selectors), `start`, `end` |
| `types.v1.LabelNamesResponse` | `names` |
| `types.v1.LabelValuesRequest` | `name`, `matchers`, `start`, `end` |
| `types.v1.LabelValuesResponse` | `names` |
| `querier.v1.SeriesRequest` | `matchers`, `labelNames`, `start`, `end` |
| `querier.v1.SeriesResponse` | `labelsSet`: `{labels: [{name, value}]}` |
| `querier.v1.SelectMergeStacktracesRequest` | `profileTypeID`, `labelSelector`, `start`, `end`, `maxNodes`, `format` (a name or a number), `stackTraceSelector`: `{callSite: [{name}], goPgo}`, `profileIdSelector`, `traceIdSelector`, `spanSelector`; `async` is read and ignored |
| `querier.v1.SelectMergeStacktracesResponse` | `flamegraph`: a `querier.v1.FlameGraph`; `tree`: the trimmed tree's bytes, base64 in JSON, absent when the tree is empty; `pprof`: `{profile}`, a `google.v1.Profile`, with `PROFILE_FORMAT_PPROF` only |
| `querier.v1.FlameGraph` | `names`, `levels`: `[{values}]`, `total`, `maxSelf`. Each level holds its nodes as `[x offset, total, self, name index]`, x offsets delta-encoded; `names[0]` is `total` |
| `querier.v1.SelectSeriesRequest` | `profileTypeID`, `labelSelector`, `start`, `end`, `groupBy`, `step` (seconds, a number or a numeric string), `aggregation` (`TIME_SERIES_AGGREGATION_TYPE_SUM` or `TIME_SERIES_AGGREGATION_TYPE_AVERAGE`, a name or a number), `stackTraceSelector`, `limit`, `exemplarType` (a name or a number) |
| `querier.v1.SelectSeriesResponse` | `series`: `{labels: [{name, value}], points: [{value, timestamp, exemplars}]}`. A `value` that is a whole number is written as an integer (`28885319484`). Each exemplar is a `types.v1.Exemplar`: `timestamp` (ms), `profileId`, `spanId`, `value`, `labels`: `[{name, value}]`, `traceId`; `timestamp` and `value` are strings, and an empty field is omitted |
| `querier.v1.DiffRequest` | `left`, `right`: each a `querier.v1.SelectMergeStacktracesRequest` |
| `querier.v1.DiffResponse` | `flamegraph`: a `querier.v1.FlameGraphDiff` |
| `querier.v1.FlameGraphDiff` | `names`, `levels`: `[{values}]`, `total`, `maxSelf`, `leftTicks`, `rightTicks`. Each level holds its nodes as `[left x offset, left total, left self, right x offset, right total, right self, name index]`, both x offsets delta-encoded; `names[0]` is `total`; `total` is `leftTicks + rightTicks` |
| `querier.v1.SelectHeatmapRequest` | `profileTypeID`, `labelSelector`, `start`, `end`, `step` (seconds, a number or a numeric string), `groupBy`, `queryType` (`HEATMAP_QUERY_TYPE_INDIVIDUAL` or `HEATMAP_QUERY_TYPE_SPAN`, a name or a number), `exemplarType` (a name or a number), `limit` |
| `querier.v1.SelectHeatmapResponse` | `series`: `{labels: [{name, value}], slots}`, each slot a `types.v1.HeatmapSlot`, its `exemplars` each a `types.v1.Exemplar` as in `SelectSeriesResponse` |
| `types.v1.HeatmapSlot` | `timestamp` (the slot's right edge, ms), `yMin` (the 20 bucket starts, each whole number written as an integer), `counts` (the 20 buckets' counts, zeros included), `exemplars` |
| `querier.v1.SelectMergeProfileRequest` | `profileTypeID`, `labelSelector`, `start`, `end`, `maxNodes`, `stackTraceSelector`: `{callSite: [{name}], goPgo: {keepLocations, aggregateCallees}}`, `profileIdSelector`, `traceIdSelector` |
| `settings.v1.Setting` | `name`, `value`, `modifiedAt` (ms) |
| `settings.v1.GetSettingsRequest` / `GetSettingsResponse` | none / `settings`: the tenant's settings in name order |
| `settings.v1.SetSettingsRequest` / `SetSettingsResponse` | `setting` / `setting`, as stored |
| `settings.v1.DeleteSettingsRequest` / `DeleteSettingsResponse` | `name` / none |
| `types.v1.GetProfileStatsRequest` / `GetProfileStatsResponse` | none / `dataIngested`, `oldestProfileTime`, `newestProfileTime` (ms) |
| `querier.v1.AnalyzeQueryRequest` / `AnalyzeQueryResponse` | `start`, `end`, `query` / `queryScopes`: `[{componentType, componentCount, blockCount, seriesCount, profileCount, sampleCount, indexBytes, profileBytes, symbolBytes}]`, `queryImpact`: `{totalBytesInTimeRange, totalQueriedSeries, deduplicationNeeded}`; every `uint64` a string |
| `adhocprofiles.v1.AdHocProfilesUploadRequest` | `name`, `profile` (the file, base64), `maxNodes` |
| `adhocprofiles.v1.AdHocProfilesGetRequest` / `AdHocProfilesGetResponse` | `id`, `profileType`, `maxNodes` / `id`, `name`, `uploadedAt` (ms), `profileType`, `profileTypes`, `flamebearerProfile` (the flame graph as flamebearer JSON text); `Upload` answers the same |
| `adhocprofiles.v1.AdHocProfilesListRequest` / `AdHocProfilesListResponse` | none / `profiles`: `[{id, name, uploadedAt}]`, newest first |
| `adhocprofiles.v1.AdHocProfilesDiffRequest` / `AdHocProfilesDiffResponse` | `leftId`, `rightId`, `profileType`, `maxNodes` / `profileTypes` (the types both hold), `flamebearerProfile` |
| `google.v1.Profile` | the pprof message: `sampleType`, `sample` (`locationId`, `value`, `label`), `mapping` (`id`, `memoryStart`, `memoryLimit`, `fileOffset`, `filename`, `buildId`, `hasFunctions`, `hasFilenames`, `hasLineNumbers`, `hasInlineFrames`), `location` (`id`, `mappingId`, `address`, `line`: `[{functionId, line}]`, `isFolded`), `function` (`id`, `name`, `systemName`, `filename`, `startLine`), `stringTable`, `timeNanos`, `durationNanos`, `periodType`, `period`, `defaultSampleType`, `dropFrames`, `keepFrames`, `comment`; every 64-bit number a string |

- **Window.** `start` and `end` are milliseconds. Both 0 on `ProfileTypes` is the last hour. A start older than 7 days (`PULSUS_PROFILES_MAX_QUERY_LOOKBACK`) is raised to it, and a window ending before it answers `{}` with no statement sent; a window longer than 24 hours (`PULSUS_PROFILES_MAX_QUERY_LENGTH`) after that is `invalid_argument`. A series is selected by the hours it holds a profile in, so a series whose last profile fell in the window's first or last hour, outside the window, may be listed.
- **`GET` routes.** `from` and `until` are read as the reference reads them: digits are seconds, or milliseconds at 13 digits, microseconds at 16 and nanoseconds at 19, or a `YYYYMMDD` date; otherwise `now` plus an offset such as `now-1h`, every number and unit of it added, so `now-1h30m` is 90 minutes ago (the reference reads it as one hour). An absent one is 0. On `POST` the form body's pairs follow the query string's.
- **Label names.** Without `allow-utf8-labelnames=true` as a parameter of an `Accept` value, `LabelNames` and `Series` answer only names matching `^[a-zA-Z_][a-zA-Z0-9_]*$`.
- **`Series` with no matcher and `labelNames` `__name__`, `__profile_type__`, `__type__`, `service_name` and the reference's app label** answers, per type and service, the four pairs `__name__`, `__profile_type__`, `__type__` and `service_name`.
- **Each request sends one statement**, scoped to the tenant (`X-Scope-OrgID`, read first), or none for an empty window: the four catalogue methods over `profile_series`; `SelectMergeStacktraces` over `profile_samples`, `profile_stacks` and `profile_series`, the merged tree computed in the database; `SelectSeries` over `profile_entries` and `profile_series`, or with a call site over `profile_samples`, `profile_stacks` and `profile_series`, each step's value computed in the database; `Diff` over `profile_samples`, `profile_stacks` and `profile_series`, both sides' merged trees computed in the database; `SelectHeatmap` over `profile_entries` and `profile_series`, or with `HEATMAP_QUERY_TYPE_SPAN` over `profile_samples` and `profile_series`, the buckets counted in the database; `SelectMergeProfile` over `profile_samples`, `profile_stacks`, `profile_locations` and `profile_series`, the stacks merged and `goPgo` applied in the database; `SelectMergeStacktraces` with `PROFILE_FORMAT_DOT`, and `render` with `format=dot`, as `SelectMergeProfile`; `render` over `profile_samples`, `profile_stacks`, `profile_entries` and `profile_series`, the merged tree and the time series in one statement; `render-diff` as `Diff`; `label-values` as `ProfileTypes` or `LabelValues`; the three settings methods over `profile_settings`; `GetProfileStats` and `GET /api/profiles/v1/stats` over `profile_series`; `AnalyzeQuery` and the two services not served send none; ad hoc `Upload` one, the insert of its rows, and ad hoc `Get` and `Diff` one read of `profile_adhoc` each, `List` one.
- **`SelectMergeStacktraces`.** The merged tree is trimmed to `maxNodes` as the reference trims it: absent or 0 is `PULSUS_PROFILES_MAX_NODES_DEFAULT`, 8192 by default; above `PULSUS_PROFILES_MAX_NODES_MAX`, 1048576 by default, is `invalid_argument` `max flamegraph nodes limit <n> is greater than allowed <max>`, and negative is `invalid_argument` `max flamegraph nodes limit must be set (max allowed <max>)`. One difference, recorded in [reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) §41: a function named `other` that survives the cut keeps its cut siblings' values. `spanSelector` and `traceIdSelector` together are `invalid_argument` `span_selector and trace_id_selector cannot be combined`. A span id is 16 hex digits (`invalid span id length: "<s>"`), a trace id 32 (`invalid trace id length: "<s>"`), a profile id a UUID (`invalid UUID length: <n>`, `invalid UUID format`). `stackTraceSelector.callSite` keeps the stacks that begin with those frames, root first; `goPgo` is read only with `PROFILE_FORMAT_PPROF`. `format` `PROFILE_FORMAT_TREE` answers `tree` alone, with no `flamegraph`, and an empty window answers `{}`; `PROFILE_FORMAT_DOT` answers `dot` alone, the text `render?format=dot` writes for the same selection, its selectors included and `maxNodes` read as there, and an empty selection answers `{}` (the reference answers the flame graph and the tree, as recorded in [reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) §53); unspecified and `PROFILE_FORMAT_FLAMEGRAPH` answer the flame graph; `PROFILE_FORMAT_PPROF` answers `SelectMergeProfile`'s profile of the same selection, its `spanSelector` included, in `pprof.profile`, and no flame graph. An empty window answers the empty flame graph, `{"flamegraph":{"names":["total"],"levels":[{"values":["0","0","0","0"]}]}}`. `GET /api/profiles/v1/merge` answers the `FlameGraph` object itself; its `query` is the type up to the first `{` and the selector from it (`{}` when there is none), and a `maxNodes` that is not an integer is `invalid_argument` `invalid maxNodes "<v>"`.
- **`SelectSeries`.** The points are at `start`, `start + step`, … up to `end`; a point holds the profiles after the one before it, up to and including its own time, and the first point the profiles from one step before `start`. `step` below 1 ms is `invalid_argument` `step must be >= 1ms`; it is truncated to whole milliseconds. `aggregation` `TIME_SERIES_AGGREGATION_TYPE_AVERAGE` answers the mean of the profiles' totals in each step, and anything else their sum. `stackTraceSelector.callSite` counts only the samples on stacks that begin with those frames, root first; `goPgo` is ignored. Both differ from the reference, which answers the sum and ignores the call site; recorded in [reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) §42. Each series is labelled by the `groupBy` labels it holds, in request order, a missing one omitted; the series are ordered by the sum of their values, largest first, then by their labels, and a `limit` above 0 keeps that many. `exemplarType` `EXEMPLAR_TYPE_INDIVIDUAL` gives each point one exemplar, in the same statement: the profile with the largest total in the point (either one of two equal totals), with its `timestamp`, `profileId`, `value` (its total, or with a call site its total on those stacks, under either aggregation) and `labels`, its series' labels without the `groupBy` names, `__profile_type__` first, then `__service_name__`, then the others by name. A profile whose samples carry differing labels is one candidate per series, each with its own total and labels; the reference sums the parts and keeps their shared labels, as recorded in [reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) under "What is deliberately not in this list". `EXEMPLAR_TYPE_SPAN` is `unimplemented` `exemplar type span is not implemented`, and an unknown number is `invalid_argument` `unknown exemplar type: <n>`. A point carries no annotations. `GET /api/profiles/v1/select_series` answers the `SelectSeriesResponse` JSON; its `query` is split as `/merge`'s, an absent `step` is 0, and a `step` or `limit` that is not a number is `invalid_argument` `invalid step "<v>"` or `invalid limit "<v>"`.
- **`Diff`.** Each side is checked as a `SelectMergeStacktraces` request is. Each side is trimmed with its own `maxNodes` as its flame graph is; the combined graph is not cut. An absent side is a request with every field unset, and is refused as one. A side whose window ends before the lookback floor is answered empty, with ticks 0; both answer `{"flamegraph":{"names":["total"],"levels":[{"values":["0","0","0","0","0","0","0"]}]}}` with no statement sent. Each side's `format` is ignored.
- **`SelectHeatmap`.** A value is one profile's total, or with `HEATMAP_QUERY_TYPE_SPAN` the sum of one profile's samples in one span of one trace; samples outside a span are not counted. Two profiles carrying one span count as two values even at the same millisecond, where the reference sums them into one. The slots are at `start`, `start + step`, …; a slot holds the values after the one before it, up to and including its own time, the first slot the values from one step before `start`, and a value after the last grid point before `end` is in the slot after it. The values of every series together set one range, from the smallest to the largest or 0, whichever is larger, split into 20 buckets: bucket `i` starts at the smallest value plus `i × range / 20` truncated to an integer, each slot's `yMin` carries the 20 starts, and a value is counted in the last bucket whose start is at or below it. `step` below 1 ms is `invalid_argument` `step must be >= 1ms, got <step>`, a negative `limit` is `invalid_argument` `limit must be non-negative, got <n>`, `start` not before `end` is `invalid_argument` `start time must be before end time, got start=<s> end=<e>`, and an absent or unknown `queryType` is `invalid_argument` `valid heatmap query type must be specified`, in that order and before the window. Each series is labelled by the `groupBy` labels it holds, in request order, a missing one omitted. With more series than a `limit` above 0, the series holding the most values are kept, ties by their labels, in that order; otherwise the series are ordered by their labels. The query type's refusal, the order by labels and the span value per profile differ from the reference, as recorded in [reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) under "What is deliberately not in this list". `exemplarType` `EXEMPLAR_TYPE_INDIVIDUAL` with `HEATMAP_QUERY_TYPE_INDIVIDUAL`, or `EXEMPLAR_TYPE_SPAN` with `HEATMAP_QUERY_TYPE_SPAN`, gives each slot one exemplar per bucket holding a value, in the same statement: the value with the largest total in that bucket, equal totals by the earliest time, then the profile id, or the span id and the trace id; lowest bucket first. An `EXEMPLAR_TYPE_INDIVIDUAL` exemplar carries `timestamp`, `profileId`, `value` and `labels`; an `EXEMPLAR_TYPE_SPAN` one carries `timestamp`, `spanId` (16 hex digits), `traceId` (32 lower-case hex digits, omitted when zero), `value` and `labels`, and no `profileId`. `labels`, and a profile whose samples carry differing labels, are as in `SelectSeries`. `EXEMPLAR_TYPE_INDIVIDUAL` with `HEATMAP_QUERY_TYPE_SPAN` is `invalid_argument` `individual exemplars only available for individual query type`, `EXEMPLAR_TYPE_SPAN` with `HEATMAP_QUERY_TYPE_INDIVIDUAL` is `invalid_argument` `span exemplars only available for span query type`, and an unknown number is `invalid_argument` `unknown exemplar type: <n>`; checked after the query type and on every window, where the reference answers `500` with those texts only when the window holds data, as recorded in the same section.
- **`SelectMergeProfile`.** The merged profile of the selection as a pprof `google.v1.Profile`. `maxNodes` is not checked: absent, 0 or negative keeps every stack, and any positive value cuts the function tree to that many nodes, nodes tied at the cut kept. With `goPgo`, the stacks keep their first `keepLocations` locations, leaf first, and are summed where they become equal, and with `aggregateCallees` each stack's leaf location is read at line 0 and the stacks summed again; no cut and no call site. Otherwise, with a `maxNodes` above 0 or a call site, a stack is cut at its first function, from the leaf, that is kept: the locations holding only cut functions go, a location holding cut and kept lines keeps its kept lines, and a location `other` takes the leaf's place; a stack whose functions are all cut is summed into one `[other]` sample, and a stack with no function is kept as it is. Without either, every stack is one sample with its locations as stored. A location keeps its mapping's `hasFunctions`, `hasFilenames`, `hasLineNumbers` and `hasInlineFrames` as pushed. `period` is the largest period the selected samples were pushed with, absent when none was; `timeNanos` is the window's end. A window ending before the lookback floor answers the empty message, no bytes, with no statement sent; a selection holding no samples answers the six bytes `0a 00 32 00 5a 00`, one empty sample type, the string table `[""]` and an empty period type. `GET /api/profiles/v1/export` answers the gzip of the message's bytes, `Content-Type: application/octet-stream`, the file pprof readers and the Go compiler's `-pgo` take as it is; its `query` is split as `/merge`'s, and a `maxNodes` that is not an integer is `invalid_argument` `invalid maxNodes "<v>"`. Two differences from the reference, recorded in [reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) §51 and §52: `period` is the pushed one, where the reference writes 1,000,000,000 for `process_cpu`, 524,288 for `memory` and 1 for any other type; and the cut keeps exactly `maxNodes` nodes and every address-only stack, where the reference keeps one cut frame below the last kept one, keeps a partly cut location whole, and folds every stack with no function into `other`.
- **Settings, stats and query analysis** (issue #830). A setting is per tenant. `Set` without `setting` is `invalid_argument` `no setting values provided`; a `modifiedAt` absent or at most 0 is the time of the call; a `Set` older than the stored write of its name is `already_exists` `failed to update <name>: newer update already written`, and an accepted one answers the setting as stored. `Delete` without `name` is `invalid_argument` `no setting name provided`; it writes a tombstone at the time of the call, answered `{}`, and keeps that time, so a later `Set` stamped before it is refused (the reference forgets a deleted name's time); a refused `Delete` is `already_exists` `failed to delete <name>: newer update already written`. The newest `modifiedAt` wins; two writes of one name at one `modifiedAt` both succeed, and every server then answers the one whose `cityHash64(value, deleted)` is larger. On a cluster a write is visible on another server once replicated. `GetProfileStats` answers `dataIngested` when the tenant holds a series, `oldestProfileTime` the start of the UTC hour of its oldest profile and `newestProfileTime` the last millisecond of the UTC hour of its newest, read from the series table's hours, and `{}` for a tenant with none; a series row is kept up to a day after its last profile expires, so for up to a day the answer can report profiles that are already gone. `GET /api/profiles/v1/stats` answers the same message in JSON. `AnalyzeQuery` reads its request and answers `{}`. `settings.v1.RecordingRulesService` answers `unimplemented` `recording rules are not served`, and `vcs.v1.VCSService` `unimplemented` `GitHub integration is not configured`, every method, without reading the request. The differences from the reference are rows of the profiles differential's ledger ([profileql-differential-ledger.md](benchmarks/profileql-differential-ledger.md)).
- **Ad hoc uploads** (issue #831). `Upload` takes a pprof (gzipped or not), a collapsed file, a perf script or a flamebearer JSON file, told apart as the reference tells them: by the name's extension (`json`, `pprof`, `collapsed`, `perf_script`; `txt` is a perf script when its first line is an event line, else collapsed), else by the content (`{` is JSON, a gzip header or a byte that is neither printable nor space in the first 100 is pprof, an event first line is a perf script, anything else collapsed). The name is kept with every character outside `[A-Za-z0-9._-]` as `_`. A pprof holds one type per sample type, every other format one. `Get` draws the type named `profileType`, the last of that name when two share it, else the first; `Diff` draws each side so and answers the diff of the two flame graphs, refused when the two hold no type in common or draw types of different names. `maxNodes` is resolved as `SelectMergeStacktraces`' is and cuts each flame graph as the reference cuts that format's. The id is a UUID; an id outside `[A-Za-z0-9._-]` is `invalid_argument`, and an id no upload of the tenant has is `not_found`. A `profile` over 4,194,304 bytes, or a pprof over that once decompressed, is `invalid_argument`; a file that does not parse is `unknown`, as the reference answers it. Uploads expire `PULSUS_RETENTION_DAYS` after they are uploaded. Two differences from the reference, recorded in [reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) §54 and §55: a pprof's locations and functions are found by id, and a perf script's last event is kept when the file does not end in a blank line.
- **Connect.** Request `Content-Type` `application/proto` or `application/json` (with or without parameters); any other is `415` with `Accept-Post: application/json, application/proto`. `Content-Encoding: gzip` is read; another encoding is `unimplemented`. The answer is in the request's codec. The `GET` routes answer the JSON body.
- **Errors** are `Content-Type: application/json`, body `{"code":"<code>","message":"<text>"}`, on every path:

| Code | Status | When |
|---|---|---|
| `invalid_argument` | `400` | an invalid `X-Scope-OrgID`, a bad body, selector or window, an empty `name`, a regex the database cannot compile |
| `resource_exhausted` | `429` | the server is short of memory ([above](#a-query-stopped-because-memory-is-short)), or a ceiling was reached: the message is `query_too_broad: <setting>` (`PULSUS_PROFILES_SCAN_BUDGET_ROWS`, `PULSUS_PROFILES_MAX_TREE_NODES`, `PULSUS_PROFILES_MAX_RESULT_BYTES`, `PULSUS_PROFILES_QUERY_MEMORY_BYTES`) |
| `already_exists` | `409` | a settings write older than the stored one |
| `not_found` | `404` | an ad hoc upload the tenant does not have |
| `unknown` | `500` | an ad hoc upload that does not parse, or a `maxNodes` `Upload` or `Get` refuses |
| `unimplemented` | `501` | an unknown `Content-Encoding`; a `SelectSeries` exemplar type `EXEMPLAR_TYPE_SPAN`; every method of `settings.v1.RecordingRulesService` and `vcs.v1.VCSService` |
| `internal` | `500` | anything else |
| `unavailable` | `503` | the database cannot be reached |
| `deadline_exceeded` | `504` | `PULSUS_QUERY_TIMEOUT` passed: the message is `request timed out, decrease the duration of the request or add more label matchers (prefer exact match over regex match) to reduce the amount of data processed`. On the seventeen `GET` paths (the eight `GET` routes, the three render routes, their compat paths and those paths under `/api/profiles/v1`) the body ends with a newline and carries `X-Content-Type-Options: nosniff`, as the reference's HTTP handlers write it |

**Render routes** (issue #829), `GET` only, each one handler at its native path and under `/api/profiles/v1/pyroscope/` and, with `PULSUS_COMPAT_ENDPOINTS=true`, its compat path. Each answers `Content-Type: application/json`, except `render` with `format=dot` (below), the body ending with a newline, every string escaped as the reference escapes it (`<`, `>` and `&` as `\u003c`, `\u003e` and `\u0026`):

| Native route | Compat path | Parameters |
|---|---|---|
| `GET /api/profiles/v1/render`, `GET /api/profiles/v1/pyroscope/render` | `/pyroscope/render` | `query` (`<type>{selector}`, required), `from`, `until`, `max-nodes` or `maxNodes`, `groupBy` (repeated), `aggregation` (`avg`, else the sum), `format` |
| `GET /api/profiles/v1/render-diff`, `GET /api/profiles/v1/pyroscope/render-diff` | `/pyroscope/render-diff` | `leftQuery`, `leftFrom`, `leftUntil`, `rightQuery`, `rightFrom`, `rightUntil`, `max-nodes` or `maxNodes` |
| `GET /api/profiles/v1/label-values`, `GET /api/profiles/v1/pyroscope/label-values` | `/pyroscope/label-values` | `label` (required) |

- **Parameters.** A query is the type up to its first `{` and the selector from it, `{}` when there is none; a missing one is `invalid_argument`, and the type is checked as `SelectMergeStacktraces` checks it. `from` and `until` are read as the `GET` routes read them, an absent or empty one being now. `max-nodes`, then `maxNodes`, is the flame graph's `maxNodes`, the later winning; a value that is not an integer, or 0, is ignored.
- **`render`** answers `{"version":1,"flamebearer":{"names","levels","numTicks","maxSelf"},"metadata":{"format":"single","spyName":"","sampleRate","units","name"},"timeline","groups","heatmap":null}`. `flamebearer` is `SelectMergeStacktraces`'s flame graph, `levels` written as integers. `metadata.name` is the type's sample type; `units` and `sampleRate` are `samples` and `1000000000` for `cpu`, `objects` and `100` for `inuse_objects`, `alloc_objects`, `goroutine` and `samples`, else the sample unit and `100`. `timeline` is `{"startTime","samples","durationDelta","watermarks":null}`: `durationDelta` is the window over 1500 points in seconds, at least 15 and rounded as the reference rounds it; `startTime` is `from` aligned down to it, in seconds, and `samples` holds one value per step up to `until` aligned down, 0 where there is none, from the selection's series when there is exactly one, else all 0. The steps start at `from` whatever data the window holds; the reference starts them at the tenant's first profile when the window begins before it, as recorded in [reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) §50. With `groupBy`, `groups` maps each series' value of the first `groupBy` label, `*` when it has none, to its own timeline, keys in byte order; otherwise `null`. `format=dot` answers the merged profile as a DOT graph, `Content-Type: text/plain; charset=utf-8`: the profile is cut to `max(512, n)` function nodes as the pprof export cuts it ([reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) §52), nodes tied at the cut kept, so it can keep more, and drawn with at most `n` nodes, `n` the `max-nodes` value when above 0, else 100. A selection with no samples answers `200`, `Content-Type: text/plain` and no body. `groupBy` and `aggregation` are not read.
- **`render-diff`** answers the `Diff` of the two selections, both trimmed with the one `max-nodes`, as `render`'s object with `"format":"double"`, `timeline` and `groups` `null`, and `leftTicks` and `rightTicks`, each omitted at 0. Two different types are `invalid_argument` `profile types must match`.
- **`label-values`** answers a JSON array of strings, or `null` when there is none: for `__name__` the profile types' ids over the last hour, for any other label its values over the last hour with no matchers. The reference answers `400` for every label but `__name__`, as recorded in [reference-defects-we-do-not-copy.md](reference-defects-we-do-not-copy.md) §49.

**Explain only.** `X-Pulsus-Explain: only` (§3.7) is accepted on every method and route of this section but
`SettingsService/Set`, `SettingsService/Delete`, `AdHocProfileService/Upload`, `RecordingRulesService` and
`VCSService`, on both Connect prefixes. Each request lists its one statement, or none when its window ends before
the lookback limit or the method reads nothing (`AnalyzeQuery`), and the answer is JSON whatever the request's codec. Its stage is
named `catalogue`, `merge`, `select_series`, `diff`, `heatmap`, `pprof`, `render`, `stats`, `settings`, `adhoc`
or `uploads`.

### 5.1 Pointing the profiles datasource and the exploration app at PulsusDB

Neither needs `PULSUS_COMPAT_ENDPOINTS`. The exploration app sends every call through the datasource.

| Setting | Value |
|---------|-------|
| Datasource URL | the PulsusDB base URL followed by `/api/profiles/v1`, on a process whose `PULSUS_MODE` is `all` or `reader`. With `PULSUS_COMPAT_ENDPOINTS=true` the base URL alone also works. |
| Tenant | a custom HTTP header `X-Scope-OrgID` with the tenant as its value. Without it the datasource reads the empty tenant. |
| Datasource basic authentication | on, with the `PULSUS_AUTH_USER` and `PULSUS_AUTH_PASSWORD` pair, when PulsusDB has both set. |
| Heatmap and exemplars | the front end's `profilesHeatmap` and `profilesExemplars` feature toggles. PulsusDB needs no setting. |
| Trace to profiles | in the trace datasource (§8.3), set this datasource as the profiles source, its profile type, and the tag `service.name` mapped to `service_name`. The trace view offers a span's profile only when the span carries the attribute `pyroscope.profile.id`, and asks for the samples whose span id is that attribute's value: OTLP samples linked to the span (§1.1), or pprof samples labelled `span_id` (§1.3). An instrumentation that profiles spans sets the attribute to the span's own id. |

The app's pages and the calls they send:

| Page | Calls |
|------|-------|
| every page | `GetProfileStats`, settings `Get` |
| services, profile types, labels | `Series`, `LabelNames`, `LabelValues`, flame graph and time series queries |
| flame graph, with or without the span heatmap | `LabelNames`, `Series`, `SelectHeatmap`, flame graph queries, and `settings.v1.RecordingRulesService/ListRecordingRules`, answered `501` `unimplemented`; the page does not show this error, which appears only in the create-recording-rule dialog, reachable with the recording-rules feature on |
| diff | `GET <datasource URL>/pyroscope/render-diff` |
| export menu | `GET <datasource URL>/pyroscope/render`, `SelectMergeProfile` |
| settings | settings `Get`, `Set` |
| ad hoc | `adhocprofiles.v1.AdHocProfileService/Upload`, `Get`, `Diff` |

Not served, answered `501` `unimplemented`: recording rules (`settings.v1.RecordingRulesService/*`) and source code links (`vcs.v1.VCSService/*`).

---

## 6. Rules API (ruler, M7)

YAML request/response bodies (standard rule-group format). `kind` is `logs` (LogQL rules) or `metrics` (PromQL rules):

```
GET    /api/rules/v1/{kind}                          → all namespaces
GET    /api/rules/v1/{kind}/{namespace}
GET    /api/rules/v1/{kind}/{namespace}/{group}
POST   /api/rules/v1/{kind}/{namespace}              (upsert group)
DELETE /api/rules/v1/{kind}/{namespace}/{group}
DELETE /api/rules/v1/{kind}/{namespace}

GET    /api/v1/rules                                 → Prometheus-JSON view of metric rule groups
```

Recording rules are evaluated on the poll interval; alerting rules are accepted and stored (validation errors → `400`) with evaluation arriving post-1.0. When the ruler is disabled all rule endpoints return `404`.

---

## 7. Operational endpoints

```
GET /ready        → 200 when ClickHouse reachable (+ label cache warm in reader mode, from M2, + accepted, with membership on); 503 otherwise
GET /metrics      → Prometheus exposition of PulsusDB internals
GET /config       → effective configuration, secrets redacted (rendered as YAML text, served as `text/plain; charset=utf-8` — not a YAML media type)
GET /buildinfo    → {"version","revision","builtAt","rustc"}
GET /admin/                → status page (HTML)
GET /admin/database        → database page (HTML)
GET /admin/config          → configuration page (HTML), secrets redacted
GET /admin/admin.css       → the pages' stylesheet
GET /admin/api/v1/status    → {"version","revision","builtAt","rustc","mode","uptimeSeconds","ready","notReadyReason"}
GET /admin/api/v1/database  → {"database","cluster","retentionDays","levels":[{"table","resMs","fromMs"}],"levelsNote","shards","counterBuckets","discoveryFailures","replicas":[{"host","table","absoluteDelaySeconds"}],"replicasNote"}
GET /admin/api/v1/config    → the effective configuration as JSON, secrets "***"
GET  /admin/api/v1/cluster        → {"self","state","accepted","ready_reason","version","store_from_ms","members"}; 404 with membership off
POST /admin/api/v1/cluster/leave  → {"name"?}: this server leaves, or the named member leaves or is removed; 404 with membership off
GET  /admin/setup                  → the setup form (HTML)
POST /admin/setup                  → the form with each refusal beside its field, or what the schema keeps and the generated files
POST /admin/setup/file             → one generated file as an attachment: the form's fields plus file=<path>
POST /admin/api/v1/setup/validate  → {"totals":{"raw","levels"},"warnings":[{"field","message"}]}
POST /admin/api/v1/setup/bundle    → {"totals":{"raw","levels"},"warnings":[{"field","message"}],"files":[{"path","destination","content"}]}
```

`/ready`'s `SELECT 1` has a connection of its own beside `PULSUS_CH_POOL_SIZE`, so it never waits for one a push or query holds. A pool fully in use, for example while one replica of a cluster is down, does not make `/ready` answer `503`; this process's ClickHouse not answering within 2 s does (issue #888), and so do a cold label cache and, with membership on, each membership row below. Probes run one at a time.

**`/ready`'s order (issue #948).** The first failing row is the `503` body: 1. `clickhouse pool not yet established`; 2. the ping failed or took over 2 s; 3. `label cache warming`; then, with membership on: 4. `cluster: left`, for a server that asked to leave; 5. `cluster: leaving`; 6. `cluster: joining, <k> of <C> configured names are members`, fewer than a majority of this server's `PULSUS_PEERS` names, only for a server not accepted since its start; 7. `cluster: waiting for <names> to list this server`; 8. `cluster: joining`, not accepted for another reason, before its first membership round included; 9. `cluster: cut off, no answer from <names>`, for an accepted server: the members that have not answered it for 10 s, with the servers that their last answers listed and that have been removed since, outnumber itself and the members that have. A member it hears counts only if it would have a vote on each silent one (below); a silent one that never answered is left out of that test, and the calls this server receives do not count. Accepted is `200`, and stays so until it leaves, is removed or is cut off. A server cut off is ready again by itself once enough members answer. Two servers that cannot reach each other both stay ready, and the last of three answers `503` when the other two stop answering at about the same time. When a body names a server that is stopped, follow *Remove a dead server* below. The load balancer must stop sending to a server within 20 s of its `503`; ingest never waits, and a server on rows 4–9 accepts every push.

**Membership calls (issue #948).** Every body is gzip JSON of at most 64 KiB, on `PULSUS_PEER_LISTEN`, unauthenticated. `POST /peer/v1/members` with `{"from", "members"}` merges the sender's member map, sends the changed map to every other member, and answers `200` `{"name", "build", "incarnation", "version", "accepted", "store_from_ms", "unheard", "members"}`; each server calls every member and every `PULSUS_PEERS` entry this way every 2 s. `unheard` names the members the answering server has had neither an answer nor a call from for 40 s. A server removes such a member, with no operator, when more than half say the same, counted among all members, the silent one too, and the servers that its last answer listed and that have been removed since. Another member's word counts when its answer is at most 5 s old. A server has a vote, the remover too, only when the silent member's last answer listed it as a member with an `epoch` at most one below its present one: a restart, or the start of a leave, raises a server's `epoch` by one, a removal and the return after it by two. The removed member is marked `left`, as by an operator. A member has 40 s from the moment its entry arrives to answer; a process that has never answered any member is not removed this way. So three servers are the fewest that remove a dead one. A server that reads that it was removed, and did not ask to leave, puts itself back as `active`; it is ready once every member lists it, and its samples are asked for again. `POST /peer/v1/members/leave` begins this server's leave, `202` `{"state":"leaving"}`, `409` once left. On the admin API (the admin pair): `GET /admin/api/v1/cluster` answers `{"self", "state", "accepted", "ready_reason", "version", "store_from_ms", "members"}`, each member with `reachable` and `last_ok_ms`, `404` with membership off; `POST /admin/api/v1/cluster/leave` with `{"name"?: string}` (any other field is `400`, and nothing changes), `404` with membership off: this server, by default, leaves (`202`): it answers `/ready` `503`, is still asked, and becomes `left` once 20 s have passed, its writer holds no admitted block, and its newest sample is out of the 15-minute window. Another member that answered within the last 10 s is asked to leave (`202`), or the call fails `409` saying when to retry; one silent for 10 s is marked `left` (`202`, "removed; it must already be stopped"), and, while it is marked `left`, windows starting before 60 s after the removal go to ClickHouse. A name that is not a member, or another member already `left`, is `404`; this server, once it has left, is `409`.

**Playbooks.** *Add a server*: the running servers have membership on (the `all` role and the store on); write the new `PULSUS_PEERS` on every host, the new server's own list naming the servers that run; start the new server; wait for its `/ready` `200` before you add the next one. *Add or restart a server while servers cannot reach each other*: do not; first mend the connection and wait until every server is ready. Otherwise an answer from memory can miss samples, with no sign of it: for example, four servers are cut two and two, and both on one side restart, each with only those two in its `PULSUS_PEERS`; they are ready, do not know of the other two, and leave out what those take. The same can happen with no restart when the connections between servers keep changing for minutes. A graph can keep a point that is too low for up to an hour after that, as long as the read cache keeps it. The samples are in ClickHouse. What to do: mend the connections, and look at `GET …/cluster` on every server that runs. It is done when each of these pages shows all the servers that run as `active` and `reachable`. Servers call the names in their own `PULSUS_PEERS` and the members they know; one that is `left` only when it is in `PULSUS_PEERS`. So if after a few minutes a page still shows a server that runs as `left`, or does not show it, add that server to the `PULSUS_PEERS` of the server whose page it is, restart that one, and look at every page again. *Remove a running server*: `leave` on it; poll its `GET …/cluster` until `state` is `left`; stop it; remove it from `PULSUS_PEERS` everywhere. *Remove a dead server*: in a cluster of three or more whose servers have known each other for some time, the others usually remove one that dies about 40 s after its last answer. It is removed when `GET …/cluster` shows it as `left`, or no longer shows it. If the page of a running server still shows it as `active` or `leaving` after a few minutes, or while that server's `/ready` is `503`, remove it yourself. Make sure that it is stopped. On the running server, call `leave` naming it; on `409`, call again at the time the answer gives. Then look at `GET …/cluster` there again, and do the same for the next stopped server that is still `active` or `leaving`, until there is none. Do the same on any other running server whose page still shows a stopped one as `active` or `leaving`. Do not remove a server that is not stopped: mend its connection. Then take the stopped ones out of `PULSUS_PEERS` everywhere. If a running server's `/ready` then says `cluster: joining, <k> of <C> configured names are members` instead, whatever the two numbers are, start it again with a `PULSUS_PEERS` of the servers that run. *A two-server survivor restarted while the other is dead*: make sure the dead server is stopped; set the survivor's `PULSUS_PEERS` to its own entry; restart it.

`replicas` is each PulsusDB table's lag on each replica, `system.replicas`' `absolute_delay` in seconds, read by a reader every 60 s; a replica the read cannot reach is left out. `replicasNote` says why `replicas` holds nothing: `"not clustered"` (one node; `replicas` is `null`), `"not read in writer mode"` (`null`), `"not yet read"` (`[]`, before a reader's first read). On `/metrics` the same pairs are `pulsus_clickhouse_replica_delay_seconds{host, table}` and `pulsus_clickhouse_replica_seen{host, table}`, `seen` `0` for a pair the latest read did not return, whose delay is then its last value.

`/metrics` exposes twelve families. **Memory** (`pulsus_memory_*`), in every role, from the first scrape, absent where no memory limit is found: `pulsus_memory_limit_bytes` and `pulsus_memory_used_bytes` (gauges), `pulsus_memory_stopped_requests_total`, which appears with the first request stopped because memory is short, and `pulsus_memory_miscounted_requests_total` and `pulsus_memory_most_miscounted_bytes`, a check of the counting itself: the requests whose count ended more than 1 MiB away from zero, and the furthest any has been. **Query eval gate** (`pulsus_query_eval_*`), in every role, from the first scrape: the permit gauges show the configured limit and the permits free, the counters what has happened. **HTTP requests** (`pulsus_http_requests_total{route, status}`, `pulsus_http_request_duration_seconds{route}`), in every role; each series appears with its first request. `route` is the route template that answered, as this file writes it (`/api/v1/label/{name}/values`, never `/api/v1/label/job/values`), or `unmatched` for a path no route serves. `status` is the response status code; `499` for a request cancelled before PulsusDB had a response for it, such as one whose client closed the connection; and `other` for a route's statuses after its first 24 distinct ones. The duration runs from when the request is routed until PulsusDB drops its response body: normally once the last of it has been produced, so a streamed answer is timed through its encoding and compression, and earlier when the connection ends first. A client slow to accept earlier bytes lengthens it. A live tail (§2.4) is timed to its `101`, not for the session. The histogram's bucket bounds are 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30 and 120 seconds. Each value is read on its own, so while requests are in flight a scrape's counter total and histogram count need not agree. `/ready`, `/metrics` and the admin routes are counted like every other route, and there is no tenant label. **Ingest** (`pulsus_ingest_*`), on the `writer` and `all` roles, from the first scrape after the writer has started; absent on a reader. **Label cache** (`pulsus_label_cache_*`), on the `reader` and `all` roles, from the first scrape after the label cache is built at start; `pulsus_label_cache_age_ms` once it has swept. **Read cache** (`pulsus_read_cache_*`), on the `reader` and `all` roles, from the first scrape after it is built; absent when `PULSUS_READ_CACHE_BYTES` is `0`, and when the allocator did not take the settings the cache needs, in which case the cache is off and the log says so at warn. **Recent store** (`pulsus_recent_*`), on the `all` role with `PULSUS_PEERS` set and `PULSUS_RECENT_METRICS_BYTES` above 0; with membership on, also `pulsus_cluster_*` and `pulsus_peer_*`, such as `pulsus_cluster_accepted` and `pulsus_cluster_members{state}`; [architecture.md §8](architecture.md) lists them. **Replica lag** (`pulsus_clickhouse_replica_delay_seconds{host, table}`, `pulsus_clickhouse_replica_seen{host, table}`), on a cluster's readers, one series per pair after the first lag read; `seen` is `0` for a pair the latest read did not return. **Trace fetch** (`pulsus_trace_fetch_missing_resources_total`, `pulsus_trace_fetch_truncated_set_total`), **TraceQL search** (`pulsus_traceql_search_wire_domain_saturations_total{field, bound}`), **TLS** (`pulsus_tls_handshakes_rejected_total`, `pulsus_tls_handshake_failures_total`) and **Slow queries** (`pulsus_slow_queries_total{cause}`, configuration.md `PULSUS_SLOW_QUERY_THRESHOLD`): each counter appears with its first event. Ingest errors are attributed per signal + error-class, not per ingest protocol; on-disk spool size/file-count gauges, per-planner-stage query latencies and tail-session counters are not yet exposed.

When basic auth is enabled, `/ready` and `/metrics` remain **unauthenticated** (liveness probes and metric scrapers must work without credentials); `/config`, `/buildinfo`, and every data-plane route require auth.

**Admin routes** (`/admin/…`) are always mounted and require the pair `PULSUS_ADMIN_USER` / `PULSUS_ADMIN_PASSWORD`, `admin` / `admin` unless set ([configuration.md](configuration.md) §1); the data-plane pair does not open them, and they open nothing else. They carry no CORS headers, and every response carries `Content-Security-Policy: default-src 'self'` and `Cache-Control: no-store`. A `null` field has no value yet; `levels` is `null` with `levelsNote` `not yet discovered` until the first level discovery, and with `not read in writer mode` in writer mode. A request without the admin pair gets `401`: on `/admin/api/v1/…` the body `{"errors":[{"field":null,"message":"unauthorized"}]}` as `application/json`, on the HTML routes the plain `unauthorized`.

**Setup** (`/admin/setup`, `/admin/api/v1/setup/…`) generates a cluster's configuration, schema and setup steps from the form's fields; it reads no file and sends nothing to ClickHouse, and no secret enters it (every password and key is named as an environment variable in the generated files). The two API routes take a JSON object of the form's field names to string values; an absent field is blank. `totals` gives each total kept, in days: `raw` for raw data, `levels` one per rollup level. Refused inputs are `422` with `{"errors":[{"field","message"}]}`, every refusal the form shows, in the same order; `field` is the form field, or `raw`, `levels`, `tls` or `remote_url` for a rule over several. A body that is not a JSON object of strings is `400` with `{"errors":[{"field":null,"message"}]}`. Accepted inputs can still carry `warnings`, `[]` when there are none, each shown under its field on the form; the files are generated all the same. The one warning is on `keepers`: the form accepts 1 Keeper host, or from 3 to 9 (2 survive no failure, the same as 1, and are refused), and 1 is warned `One Keeper host: no fault tolerance. If it is down, writes to replicated tables and schema changes stop until it is back.` `files` lists the same files, in the same order, as the form's downloads; each `destination` is where the file goes, as the form's file cards head it and as `setup.md`'s "Where each file goes" table lists it: `<host>:<path>` for a file placed on a ClickHouse or Keeper host, `<pulsusdb host>:<path>` for `pulsusdb.env`, and `on the machine you run step 4 from: pulsus-bundle/<path>` for the rest.

---

## 8. Compatibility endpoints (optional, `PULSUS_COMPAT_ENDPOINTS=true`)

Disabled by default. When enabled, PulsusDB additionally mounts third-party API surfaces so existing datasources, agents, and dashboards work unmodified. These are aliases onto the native handlers (or foreign-format parsers feeding the same pipeline); they carry no additional semantics and are not part of the versioned PulsusDB API.

### 8.1 Query aliases

The M1 log-query aliases (`/loki/api/v1/{query_range,query,labels,label/*/values,series}`) are pure route bindings onto the native `/api/logs/v1` handlers — responses are byte-identical to native, including `X-Pulsus-Explain` passthrough. They mount iff `PULSUS_COMPAT_ENDPOINTS=true` **and** the Reader subsystem is mounted (docs/architecture.md §1's mode table); they 404 exactly where native does (e.g. writer-only mode never mounts either surface). Gating is decided once at router-build time, not per request.

When `PULSUS_AUTH_*` is set, the perimeter returns 401 to every unauthenticated request regardless of path existence; authenticated requests to an unmounted alias (flag off, or non-Reader mode) return 404, indistinguishable from any nonexistent route.

| Compatibility path | Native equivalent | Ships with |
|--------------------|-------------------|------------|
| `/loki/api/v1/query_range`, `/query`, `/labels`, `/label/{name}/values`, `/series` (all `GET|POST`) | `/api/logs/v1/{query_range,query,labels,label/*/values,series}` | M1 |
| `/loki/api/v1/tail` (`GET`), `/loki/api/v1/index/stats` (`GET|POST`) | `/api/logs/v1/{tail,stats}` | M6 |
| `/loki/api/v1/index/volume` (`GET|POST`) | `/api/logs/v1/volume` | M7 |
| `/loki/api/v1/detected_labels`, `/loki/api/v1/detected_fields`, `/loki/api/v1/detected_field/{name}/values` | `/api/logs/v1/detected_labels`, `/api/logs/v1/detected_fields`, `/api/logs/v1/detected_field/{name}/values` (pure prefix swaps, `GET|POST` like native) | M7 |
| `/loki/api/v1/patterns` (`GET|POST`) | `/api/logs/v1/patterns` | M7 |
| `/api/traces/{traceId}`, `/api/traces/{traceId}/json`, `/tempo/api/traces/{traceId}` | `/api/traces/v1/trace/{traceId}`, `/api/traces/v1/trace/{traceId}/json` | M4 |
| `/api/v2/traces/{traceId}` | `/api/traces/v1/trace/{traceId}`, re-wrapped in the v2 fetch envelope (absent ⇒ `200` with an empty trace, not `404`) | M4 |
| `/api/search` | `/api/traces/v1/search` | M4 |
| `/api/search/tags`, `/api/search/tag/{tag}/values` | `/api/traces/v1/tags`, `/api/traces/v1/tag/{tag}/values` (Tempo v1 flat projection) | M4 |
| `/api/v2/search/tags`, `/api/v2/search/tag/{tag}/values` | `/api/traces/v1/tags`, `/api/traces/v1/tag/{tag}/values` (native shape minus `truncated`) | M4 |
| `/api/echo` | — (constant `echo` body) | M4 |
| `/api/metrics/query_range`, `/api/metrics/query`, `/tempo/api/metrics/query_range`, `/tempo/api/metrics/query` | `/api/traces/v1/metrics/query_range`, `/api/traces/v1/metrics/query` | M4 |
| `POST /querier.v1.QuerierService/ProfileTypes`, `POST /querier.v1.QuerierService/LabelNames`, `POST /querier.v1.QuerierService/LabelValues`, `POST /querier.v1.QuerierService/Series`, `POST /querier.v1.QuerierService/SelectMergeStacktraces`, `POST /querier.v1.QuerierService/SelectSeries`, `POST /querier.v1.QuerierService/Diff`, `POST /querier.v1.QuerierService/SelectHeatmap`, `POST /querier.v1.QuerierService/SelectMergeProfile` (Connect protocol, served, §5) | `/api/profiles/v1/querier.v1.QuerierService/ProfileTypes`, `/api/profiles/v1/querier.v1.QuerierService/LabelNames`, `/api/profiles/v1/querier.v1.QuerierService/LabelValues`, `/api/profiles/v1/querier.v1.QuerierService/Series`, `/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces`, `/api/profiles/v1/querier.v1.QuerierService/SelectSeries`, `/api/profiles/v1/querier.v1.QuerierService/Diff`, `/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap`, `/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile` | M5 |
| `POST /querier.v1.QuerierService/{GetProfileStats,AnalyzeQuery}`, `POST /settings.v1.SettingsService/{Get,Set,Delete}`, `POST /settings.v1.RecordingRulesService/{name}`, `POST /vcs.v1.VCSService/{name}` (Connect protocol, served, §5) | `/api/profiles/v1/querier.v1.QuerierService/{GetProfileStats,AnalyzeQuery}`, `/api/profiles/v1/settings.v1.SettingsService/{Get,Set,Delete}`, `/api/profiles/v1/settings.v1.RecordingRulesService/{name}`, `/api/profiles/v1/vcs.v1.VCSService/{name}` | M5 |
| `POST /adhocprofiles.v1.AdHocProfileService/{Upload,Get,List,Diff}` (Connect protocol, served, §5) | `/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/{Upload,Get,List,Diff}` | M5 |
| `/pyroscope/render`, `/pyroscope/render-diff`, `/pyroscope/label-values` (served, §5) | `/api/profiles/v1/render`, `/api/profiles/v1/render-diff`, `/api/profiles/v1/label-values` | M5 |
| `/loki/api/v1/rules[...]`, `/api/prom/rules[...]`, `/prometheus/api/v1/rules` | `/api/rules/v1/*` | M7 |

Routing note: the alias `GET /api/traces/{traceId}` coexists with native `/api/traces/v1/...`; the literal `v1` segment is matched first. `GET /api/v2/traces/{traceId}` does not participate in that resolution at all — its second segment is the literal `v2`, so it shares no prefix with either, and the `v1`-wins rule above is unchanged by its arrival.

**M4 Tempo query aliases (all `GET`).** The v1 trace-by-ID, search, and TraceQL-metrics aliases are pure route bindings onto the native handlers — responses are byte-identical to native, including §4.1's `Accept` negotiation on trace-by-ID (the `/json` alias binds the forcing handler and never negotiates). Deltas and reshapings:

- **Metrics envelope:** the `/api/metrics/*` aliases are pure route bindings like the rest of this list — they serve §4.4's native `{series, metrics}` body, byte-identical to `/api/traces/v1/metrics/*` for the same request, and there is no delta here. This bullet used to say the opposite; §4.4 of this file and `crates/pulsus-server/tests/api_conformance.rs` have both said otherwise since #182. Corrected on issue #502.
- **v1 flat tags:** `/api/search/tags` and `/api/search/tag/{tag}/values` serve Tempo's legacy v1 flat shapes — `{"tagNames":[...]}` (distinct keys, catalog order, deduplicated across scopes) and `{"tagValues":["a","b"]}` (bare strings). A server-side projection of the native scoped/typed §4.3 result: scope, value types, and `truncated` are dropped. Because the type is dropped, a value stored at two types (§4.3) is deduplicated back to **one** element here. **The v1 values route is deliberately attribute-only** (issue #478): it serves no intrinsic values — a `{tag}` of `name` there is the attribute keyed `name`, not the span-name intrinsic — and it ignores `q`. Both halves match the reference, which answers the same lookup differently on its v1 and v2 routes; a range FAULT is still a `400` there, like every other §4.3 route.
- **v2 tags:** `/api/v2/search/tags` and `/api/v2/search/tag/{tag}/values` serve the native scoped/typed shapes minus the PulsusDB-only top-level `truncated` field (Tempo's v2 wire shape has no equivalent — alias consumers lose the truncation signal; use the native routes to observe it. A store-backed list stopped by its read cap is unflagged on both, §4.3).
- **Intrinsic scope:** served, on the **native** endpoint, with the aliases staying pure projections of it (issue #475 — the disposition this bullet used to record, now carried out). `scope=intrinsic` answers `200` with the static vocabulary on all three names routes, an unscoped request on the two scoped shapes leads with the `intrinsic` scope, and a `{tag}` that is an intrinsic spelling is answered from the vocabulary on the native and v2 values routes. Three deltas remain, each ledgered in `docs/benchmarks/traces-differential-ledger.md`: the v1 flat **values** route serves no static values (`traceql-v1-tag-values-statics-unimplemented` — the reference answers that lookup from its store on v1 too); an intrinsic with no closed value set answers `200 {"tagValues":[]}` where the reference returns stored span names (`traceql-intrinsic-values-empty-pending-span-names`); and our scope and value ORDER is deterministic where the reference's varies between requests (`traceql-tag-discovery-ordering`).
- **v2 trace fetch:** `/api/v2/traces/{traceId}` is the one M4 alias that is not a pure route binding. It runs the same fetch as `/api/traces/v1/trace/{traceId}` and negotiates by `Accept` exactly as §4.1 describes (including the `406`, which the reference does not send — §4.1's existing row, now applying to a second route), but wraps the result in the v2 envelope: field 1 the trace, field 2 a read-accounting block. **An absent trace is `200`, not `404`** — protobuf body `0a 00 12 00` (4 bytes), JSON body `{"trace":{},"metrics":{}}` (25 bytes), byte-identical to the reference in both representations. That is the whole reason the route exists: the datasource tries v2 first and falls back to v1 on `404`, so without it every trace open cost two requests and a trace outside the queried window rendered as a raw HTTP error string instead of a sentence about the time range. Two named deltas, both ledgered in `docs/benchmarks/traces-differential-ledger.md`: our `metrics` block is always present and empty (`traces-v2-fetch-metrics-not-populated` — the reference's own counter is not stable between two fetches of the same trace, so there is nothing to match), and `POST` to this path is `405 Allow: GET,HEAD` where the reference answers `200` (`traces-v2-fetch-get-only` — the whole alias set is `GET`-only). The **populated** JSON body is not byte-comparable to the reference's: the `trace` object is rendered by §4.1's existing protojson serializer, which emits proto3 defaults and hex ids where the reference omits defaults and uses base64 — a pre-existing property of that representation, not something this route introduces, measured on both sides and recorded as `traces-fetch-json-emits-proto3-defaults` in `docs/benchmarks/traces-differential-ledger.md`. The v1 route's absent-trace `404 trace not found` is unchanged; there is no `/api/v2/traces/{traceId}/json` suffix route and no `/tempo`-prefixed sibling.
- **`/api/echo`:** `200` with the constant body `echo` — four bytes, no trailing newline, `text/plain; charset=utf-8`, and no `X-Content-Type-Options`. **Accepted divergence (issue #405, closed 2026-08-11 with no code change):** Tempo answers `echo\n` and sets `X-Content-Type-Options: nosniff`. Neither shape was chosen — its handler is `http.Error(w, "echo", http.StatusOK)` (`cmd/tempo/app/modules.go:846-850` @ tempo v3.0.2 `0c4b926d`) and Go's `http.Error` sets `Content-Type` and `nosniff` before calling `fmt.Fprintln`, so the trailing `0x0a` and the header both fall out of the standard-library call it happens to use; ours writes the bytes directly. **This one closed for a weaker reason than §2.3's three, and that is worth stating plainly.** Their grounds are not even the same as each other: #296's input **cannot arrive** on any proxied or browser path (each cuts below our limit) and the direct path that remains has a POST carrier, while #291's and #256's inputs can arrive perfectly well and are accepted because **no known client sends them** — no generator emitting a thousand line filters or sixty-five nested `sum(` has been named. This endpoint is weaker than either: it is reachable by anyone who calls it, and a caller gets the divergent bytes on every single request without having to try. It is accepted only because **nothing branches on the difference** — a trailing newline on a plain-text body and a sniff header over a four-byte constant give a client nothing to act on; there is no content to sniff and no value to parse. The counter-argument is real and was weighed: this is the first endpoint a compatibility probe or health check touches, so it is disproportionately likely to be the thing someone diffs, and the fix is two lines. If a diff-based compatibility claim ever becomes a goal, reopen this first — it is the cheapest item on the list. `crates/pulsus-server/tests/api_conformance.rs` pins the four bytes, and that assertion pins **this divergence**, not parity.

### 8.2 Ingest receivers (M6)

| Compatibility path | Format |
|--------------------|--------|
| `POST /loki/api/v1/push` | log push, JSON or snappy protobuf |
| `POST /tempo/spans`, `POST /api/v2/spans` | Zipkin v2 JSON |
| `POST /ingest`, `POST /pyroscope/ingest` | pprof, whole-body or multipart; folded stacks, lines, trie, tree and speedscope (`/api/profiles/v1/ingest`, §1.3) |
| `POST /push.v1.PusherService/Push` | Connect unary `PushRequest`, `application/proto` or `application/json`, gzip or identity |
| `POST /influx/api/v2/write` (+ health endpoints) | line protocol, `?precision=` honored |
| `POST /api/v2/logs` | Datadog logs JSON |
| `POST /api/v2/series` | Datadog metrics JSON |
| `POST /_bulk`, `/{target}/_bulk`, `/{target}/_doc[/{id}]`, `/{target}/_create/{id}` | Elastic NDJSON / doc |
| remote-write aliases `/api/prom/push`, `/api/v1/prom/remote/write`, `/prom/remote/write`, `/api/prom/remote/write` | snappy prompb (native path `/api/v1/write` is always on) |

**Profile push receiver (`POST /push.v1.PusherService/Push`).** A Connect unary call carrying a `PushRequest`: series, each with its labels and its pprof profiles, raw or gzipped. `Content-Type: application/proto` is protobuf and `application/json` is proto3 JSON (field names in either form, `bytes` as base64); any other is `415` with an empty body and `Accept-Post: application/json, application/proto`. `Content-Encoding` is absent, `identity` or `gzip`. The body is bounded at 256 MiB as read and after gzip; each profile at 4 MiB decompressed, and a push at 256 MiB of decompressed profiles. A sample's `ID` is the profile id when it is a UUID. Client annotations are dropped. Every profile is decoded and validated before the push is admitted, so a push is stored whole or not at all, except when that insert fails (§1.0), by one insert into `profile_landing` and no read. Success is `200`, `Content-Type` the request's, an empty `PushResponse` (`{}` in JSON); under `X-Pulsus-Async: 1` it is still `200`, because a Connect client treats any other status as an error. Every error is `application/json`, `{"code":"<code>","message":"<message>"}` with no newline:

| Case | Status | Code | Message |
|---|---|---|---|
| `X-Scope-OrgID` | 400 | `invalid_argument` | `invalid X-Scope-OrgID` |
| body over its bound | 429 | `resource_exhausted` | `message size <n> is larger than configured max 268435456` |
| a gzip error | 400 | `invalid_argument` | `decompress: <error>` |
| another `Content-Encoding` | 501 | `unimplemented` | `unknown compression "<v>": supported encodings are gzip` |
| a body that does not decode | 400 | `invalid_argument` | `unmarshal message: <error>` |
| a profile over 4 MiB | 400 | `invalid_argument` | `uncompressed profile payload size exceeds limit of 4.2 MB` |
| a profile that does not decode | 500 | `unknown` | the error |
| a push over 256 MiB decompressed | 400 | `invalid_argument` | `uncompressed batched profile payload size exceeds limit of 268 MB` |
| no profiles | 400 | `invalid_argument` | `no profiles received` |
| a profile the checks refuse | 400 | `invalid_argument` | the check's message (§1.3) |
| backpressure | 429 | `resource_exhausted` | `sink is applying backpressure: buffers are full` |
| a reused `Idempotency-Key` | 400 | `invalid_argument` | §1.0 |
| a push over its size ceiling | 400 | `invalid_argument` | §1.1 |
| the insert failed | 500 | `internal` | the error |

**Zipkin v2 JSON receiver (M6, `POST /api/v2/spans`, `POST /tempo/spans`).** A foreign-format decoder + model adapter feeding the *native* trace-storage path — each Zipkin v2 JSON span is adapted into one self-contained OTLP `ResourceSpans` and handed to the same parser the native `POST /v1/traces` receiver uses, so a Zipkin-ingested span stores with `payload_type = 1` (OTLP) and is queryable via trace-by-ID (§4.1) and TraceQL search (§4.2) with no read-path difference. Both documented paths bind to the same handler. Mounts iff `PULSUS_COMPAT_ENDPOINTS=true` **and** the Writer subsystem is mounted (`Gate::CompatAndWriter`, the Loki push precedent below); it 404s wherever the writer subsystem does. **Scope is Zipkin v2 JSON only** (v1 JSON, protobuf, and thrift are deferred). The body is always decoded as a Zipkin v2 JSON span array — `Content-Type` is not a fork discriminator (v2 JSON is the sole supported encoding, so there is nothing to content-negotiate, unlike native OTLP which forks JSON vs protobuf on CT) — decompressed per `Content-Encoding` for gzip; the decompressed body is capped at 64 MiB (400). **Documented `Content-Type` divergence:** because the decode is unconditionally JSON, a well-formed JSON span array sent under `Content-Type: application/x-protobuf` is accepted (**202**) where the OpenZipkin oracle would answer 400. This is the sole divergence — no real Zipkin client emits it, and it lets the ratified conformance harness (which sends `application/x-protobuf` generically on ingest success paths) pass; a genuinely non-JSON body under any CT is a clean JSON-parse **400** (never a mis-parse or panic). Field mapping: `traceId` (16-hex 64-bit → left-padded to 16 bytes, 32-hex 128-bit verbatim — byte-identical to the same trace sent as OTLP) / `id` / `parentId` (absent → root); `name`; `kind` CLIENT/SERVER/PRODUCER/CONSUMER → OTLP `SpanKind` (missing → INTERNAL); `timestamp` + `duration` **microseconds** → nanoseconds; `localEndpoint.serviceName` → the `service` dimension (resource `service.name`), its `ipv4`/`ipv6`/`port` → resource `net.host.ip`/`net.host.port`; `remoteEndpoint` → span `net.peer.*`; `tags` → span attributes (verbatim); `annotations` (timestamp + value) → span events; `debug`/`shared` → span attributes `zipkin.debug`/`zipkin.shared`. **Shared spans:** a Zipkin shared span reports the same `(traceId, id)` from both RPC ends with different `kind` (SERVER vs CLIENT); both are stored and **both are returned by trace-by-ID** — the assembler de-duplicates on `(span_id, kind)`, so neither side is dropped (a genuine no-op for native OTLP, whose span ids are unique per trace). Success is an empty **202** Accepted (both sync and async `X-Pulsus-Async: 1` — the OpenZipkin oracle answers 202 regardless), matched against openzipkin/zipkin:3. The **error-shape oracle is Tempo**, not OpenZipkin (issue #385): our reference stack is Loki/Prometheus/Tempo, and Tempo accepts Zipkin through the OpenTelemetry Collector's Zipkin receiver (`grafana/tempo` v3.0.2 `0c4b926d`, the CI-pinned digest). Measured there, every pre-admission rejection — malformed body, bad ids, unsupported `Content-Encoding` — is Go's `http.Error` container: `text/plain; charset=utf-8`, `X-Content-Type-Options: nosniff`, and exactly one trailing newline, which is what PulsusDB now writes. Concretely: a malformed span array, or any span with a non-hex/wrong-length id or an unrepresentable timestamp, is a whole-request **400** plain-text error (Zipkin has no partial-success channel — all-or-nothing, unlike the native OTLP receiver's per-span rejection), an unsupported `Content-Encoding` is **400**. **Two answers this receiver gains with issue #586**, both raised at the sink and therefore in this endpoint's post-admission container (below): **413** for a push that does not fit one landing block or covers more than `100` distinct UTC dates (§1.1 gives both ceilings and both messages), and **400** for an `Idempotency-Key` reused with different content. The reference's Zipkin receiver has neither, and neither takes a ledger row: the precedent is this section's own Loki-push paragraph, which states that receiver's `413` in prose because Loki has no equivalent code for it.

<!-- copied-rule:zipkin-backpressure:start -->
and sink backpressure is **429** plain-text — a **deliberate divergence** from the
reference, which answers its ingestion rate-limit rejection **500** with the body
`"Internal Server Error"` (measured on the pinned `grafana/tempo` v3.0.2 image; its
Zipkin receiver has no `429` path at all). `500` would tell a sender we are broken
when we are asking it to slow down, so we keep `429`; recorded as
`zipkin-backpressure-429-not-500` in docs/benchmarks/traces-differential-ledger.md.
<!-- copied-rule:zipkin-backpressure:end -->

**This receiver shares the trace expansion bound, and not the error envelope.** Like `POST /v1/traces` (§1.1), a Zipkin request is charged against the same fixed 256 MiB ceiling on the bytes it may expand into, block by block as it is adapted, so an over-budget request aborts mid-adaptation rather than exhausting memory first. It is not configurable and it is not `PULSUS_INGEST_QUEUE_BYTES`; what it counts is [configuration.md §5](configuration.md). The refusal is a whole-request plain-text **400** in this receiver's own envelope described above (`text/plain; charset=utf-8`, `X-Content-Type-Options: nosniff`, one trailing newline), **not** the structured `google.rpc.Status` §1.1 returns for the same condition: Zipkin has no partial-success channel, and this receiver's pre-admission rejections all take the plain-text form.

**This endpoint is split by stage, not by status, and the two halves write different containers** (issue #586). Everything up to and including the decode takes the pre-admission envelope above: `text/plain; charset=utf-8`, `X-Content-Type-Options: nosniff`, one trailing newline. **Every refusal the sink raises takes the post-admission container instead** — `text/plain; charset=utf-8`, **no** `X-Content-Type-Options` and **no** terminator, which is what the reference's own bare write produces past admission and what this receiver's `429` already wrote. So the `413`s and the reused-key `400` above carry the bare container, while a decode refusal of the same status carries `nosniff` and a newline: the status alone does not say which half answered.

**Loki push receiver (M6, `POST /loki/api/v1/push`).** A foreign-format decoder feeding the *native* log-storage path — a pushed stream's labels are fingerprinted by the same `stream_fingerprint` an OTLP log's are (a pushed stream label name must already match `[a-zA-Z_][a-zA-Z0-9_]*` and is stored as sent; an OTLP attribute key is renamed as *Names are stored as the reference stores them* below states), so pushed logs are queryable via LogQL (§2) and appear in `/api/logs/v1/tail` with no read-path difference. Mounts iff `PULSUS_COMPAT_ENDPOINTS=true` **and** the Writer subsystem is mounted (the writer-side analog of the §8.1 Reader gating); it 404s wherever the writer subsystem does, and the compat flag alone never mounts it without the writer role. Both request encodings are accepted: `Content-Type: application/json` selects the JSON body (`{"streams":[{"stream":{…},"values":[["<unix_nano>","<line>"],…]}]}`, honoring `Content-Encoding` for gzip); anything else or an absent `Content-Type` selects the snappy-compressed protobuf body (`logproto.PushRequest`, pinned to grafana/loki 3.4.2), which is *always* block-snappy-decompressed regardless of `Content-Encoding` — the agent default, so uncompressed protobuf is unsupported, exactly as upstream Loki. Success is an empty **204** (both encodings; **202** for async `X-Pulsus-Async: 1`); a malformed body, label string, or timestamp is a whole-request **400** plain-text error (upstream fails the whole body on those too — its JSON decoder aborts on a bad timestamp, and a label literal it cannot parse discards the request), and sink backpressure is **429** plain-text. **A push over its size ceiling, or over `100` UTC dates, is 413** plain-text (§1.1, the same limits and the same messages, through this endpoint's own error writer with its terminating newline): a logs push is never divided among inserts (§1.0), nothing is stored, and it is permanent rather than transient — a sender that treats it as a rate limit retries a push that can never fit. Loki has no equivalent code for it; its own over-limit rejection is the 400 the 64 MiB body cap maps to, which still applies first to an oversized body. A stream that parses but breaks a *label bound* is stream-local rather than whole-request — see "Per-stream label rules" below. Response codes match grafana/loki 3.4.2 where it has an equivalent (204 success, 400 malformed/oversize, 422 for a push carrying no streams — see "Per-stream label rules" below); 202/async and 429/backpressure are PulsusDB-contract additions. The decompressed body is capped at 64 MiB (mapping to 400, like Loki's own over-limit rejection — the cap *size* differs from Loki's per-line/per-stream limits, a deliberate divergence). **Structured metadata** (per-entry labels — protobuf `EntryAdapter.structuredMetadata`, or a trailing third element in a JSON `values` entry) is **stored per-entry and surfaced in LogQL/tail** (issue #97). It is decoded into the `log_samples.structured_metadata` column (a canonical sorted-key JSON String, the same representation as `log_streams.labels`), bounded by a per-entry cardinality limit charged before the canonical JSON is built (over-limit is a whole-request 400). On the read path it fans into the response stream labels alongside the base labels — matching grafana/loki 3.4.2's default (`categorize_labels` off) — so an entry carrying distinct structured metadata forms its own result stream, and a `| key="value"` pipeline label filter selects on it. Structured metadata is per-entry: it never enters `stream_fingerprint` (a stream pushed with vs. without it fingerprints identically) nor the tail keyset cursor. Server-side structured-metadata filter pushdown is no longer deferred for **equality and inequality** (issue #544): `| trace_id="…"` and `| trace_id!="…"` compile into the sample statement and the request `LIMIT` compiles with them. The regular-expression and numeric forms remain client-side, and so do two fallbacks that take the route they take today with the same answer: a filter whose rendered fragments exceed `MAX_METADATA_FRAGMENT_BYTES`, and a filter over a stream carrying both the name and that name without its `_extracted` suffix as labels, where the renamed pair overwrites the stream label of that name (row 5 below is the resolution it rests on). **Empty-valued pairs are dropped at ingest and never stored** (issue #259) — both in structured metadata and in the stream label set, on both encodings and on the OTLP log path. "Empty" is **four different rules** here (rows 1-4 below), and they are listed together because assuming they were one rule is what produced that issue's early rounds. Rows 5 and 6 are not about emptiness at all — they are the REST of the same structured-metadata builder (issue #381), and they sit in this table because separating them is exactly the mistake rows 1-4 record: the empty-value delete, the collision resolution and the invalid-rune rewrite are `Del`, `Set` and `Set` of one `labels.Builder` run, not three rules that happen to share a seam. Each row is the reference's, applied at the seam that carries it; every discriminating case in the last column was measured on `grafana/loki:3.7.4` (`b318f282`) and is reproduced by PulsusDB.

| # | seam | rule | discriminating case |
|---|------|------|---------------------|
| 1 | stream labels | drop the empty **pair** — a same-named non-empty twin survives (`syntax.ParseLabels` returns `ls.WithoutEmpty()`, `pkg/logql/syntax/parser.go:279-296` @ v3.7.4, for hash determinism) | `{d="", d="keep"}` stores `d="keep"` |
| 2 | structured metadata | delete **by name** — every pair carrying an empty-valued pair's name goes, not only the empty one (Prometheus' `labels.Builder`, `pkg/distributor/distributor.go:698-722` @ v3.7.4) | `{a="", a="keep"}` stores nothing |
| 3 | structured metadata | …and by the **normalized** name, because the distributor renames each pair into the builder *before* the delete takes effect — and a rename also *re-adds*, so it can resurrect a name a delete had taken | `{a.b="", a_b="keep"}` stores nothing, while `{a.b="keep", a_b=""}` stores `a_b="keep"` |
| 4 | label **names** | "empty" means `len == 0` exactly, with no trimming anywhere: a whitespace-only name is not empty, it is refused by the *other* rejection condition, with different text | `""` → `label name is empty`; `" "` → `normalization for label name " " resulted in invalid name "_"` |
| 5 | structured metadata | …and all of that is ONE builder, which also decides which of several pairs sharing a stored name WINS (issue #381): a pair that was `Set` — renamed, or carrying `utf8.RuneError` — beats a pair that was not, wherever either sits in wire order; among `Set` pairs the last wins; among pairs never `Set` the last of the wire duplicates is what a JSON consumer observes. Not last-write-wins, which cannot explain both orders of the case beside | `{a.b="x", a_b="keep"}` stores `a_b="x"` in EITHER wire order, while `{a_b="2", a_b="1"}` stores `a_b="1"` |
| 6 | structured-metadata **values** | a value containing `utf8.RuneError` (U+FFFD) has every occurrence rewritten to a SPACE, and the rewrite is a `Set` — so it also promotes its pair above the un-`Set` ones (`removeInvalidUtf`, `pkg/distributor/distributor.go:75-80`, `:714-715` @ v3.7.4), rule 2's `Del` included. That interaction is the rule copied verbatim from `pulsus_model::resolve_structured_metadata`'s primitive 7, which `pulsus-model/tests/copied_rule.rs` asserts this row still contains: <!-- copied-rule:del-vs-set:start -->**`del` drops BASE entries only, so a `Set` outranks it.** An empty value deletes every pair stored under its name that the builder did not `Set`, and a rename or a U+FFFD rewrite re-adds the name in either wire order, because `add` is emitted whether or not `del` holds that name.<!-- copied-rule:del-vs-set:end --> This is a value change on its own, with no collision needed | `{a_b="p\ufffdq"}` stores `a_b="p q"`; `{a_b="p\ufffd", a.b="x"}` stores `a_b="x"`; `{a_b="", a_b="p\ufffd"}` stores `a_b="p "` in EITHER order, where the U+FFFD-free control `{a_b="", a_b="p"}` stores nothing |

Rules 2 and 3 are one seam's behaviour, separated because they are separately observable: rule 2 alone would keep `a_b="keep"` in rule 3's case, which the reference does not. Rule 3 is also order-dependent for a duplicate renameable name — `{a.b="", a.b="keep"}` stores `a_b="keep"` and the reverse order stores nothing — and PulsusDB reproduces that, on both push encodings. **Names are stored as the reference stores them** (issue #507). Every structured-metadata name, on both push encodings, and every OTLP scope and resource attribute key, is stored under the reference's label name: a run of characters outside `[A-Za-z0-9]` becomes one `_`, a name of four or more bytes that starts and ends with `__` keeps those affixes, and a leading digit gains `key_`. So `a..b` and `a__b` are stored as `a_b`, `9bad` as `key_9bad`, `--error--` as `_error_`, and rules 3 and 5 group by the reference's names: `{a..b="", a_b="keep"}`, `{a__b="", a_b="keep"}` and `{9bad="", key_9bad="keep"}` store nothing, as there. An OTLP resource attribute other than `service.name` whose stored name would be `service_name` is stored as `service_name_extracted`, which is the name the reference's read path gives it. Stream labels pushed on the push transport, and every metric label, keep their names. **Two residuals belong to rules 5 and 6 alone.** First, the reference's `base` is ordered by Go's `slices.SortFunc`, which is insertion sort up to 12 elements and pdqsort above, so when one canonical name is repeated AND a rename lands on it its own answer stops being a function of wire order once the entry carries 13 pairs: measured, `k` copies of `a_b` followed by `a.b="REN"` returns the last wire copy for k=3,5,8,11 and returns `a_b="2"` for k=12,13,15,20, while with no rename present it returns the last wire copy at k=13,20,40. PulsusDB sorts stably and returns the last wire copy at every k, so the two agree on every shape except that one, where the reference is unspecified. Second, `{a_b="1", a_b="p\ufffd"}` is a push the reference accepts (204) and then cannot serve: its merge emits two `a_b` entries, one still carrying the invalid rune, and its own read answers `500 failed to parse series labels to categorize labels: 1:6: parse error: invalid UTF-8 rune` with and without the categorize header. There is no observable reference value, so PulsusDB's is a choice — the last pair, `a_b="p\ufffd"`. Both are recorded in `docs/benchmarks/logs-differential-ledger.md`. Otherwise the rule is exact: only a value that is exactly `""` is dropped — a whitespace-only value is kept verbatim, and nothing is trimmed. An entry whose entire metadata set was empty-valued is still stored, with no structured metadata; two streams differing only by an empty-valued label are ONE stream and share a fingerprint. **A structured-metadata NAME is validated before any of that** (issue #259), on both push encodings and on the OTLP log path, because that is where the reference validates it: every free-form name reaches `otlptranslator.LabelNamer.Build` (`vendor/github.com/prometheus/otlptranslator/label_namer.go:66-90` @ v3.7.4), which rejects exactly two classes — a name that is **exactly** `""` (`label name is empty`) and one that sanitizes to nothing but underscores (`normalization for label name "…" resulted in invalid name "…"`). Both are whole-request rejections carrying the reference's error text — with each transport's own envelope, because the reference does not use one text for both. On the push transport the whole response body is byte-identical, terminating `\n` included (its receiver writes every error through `http.Error` -> `fmt.Fprintln`, `pkg/loghttp/push/push.go:606-608` @ v3.7.4; measured, the same 20 bytes `label name is empty\n`), and PulsusDB LF-terminates every error body on that endpoint for the same reason. On the OTLP transport the reference prefixes the same text with `symbolizer lookup: ` (`fmt.Errorf("symbolizer lookup: %w", …)`, `pkg/loghttp/push/otlp.go:613` @ v3.7.4) and PulsusDB reproduces that prefix; the `message` string is then byte-identical, though the enclosing `google.rpc.Status` is not — the reference deliberately leaves `code` unset (`push.go:571-582` @ v3.7.4) while every PulsusDB OTLP receiver sets `code = 3` for a 400-class failure (a receiver-wide contract from issue #8, not a choice made here). This is rule 4 of the table above, and it is none of the other three: the empty-NAME rule is `len == 0` only, so a whitespace-only name is *not* "empty" — it is rejected by the second condition instead (`" "` sanitizes to `"_"`), and nothing is trimmed anywhere. The check runs on the RAW name, ahead of every empty-value strip, so a pair with name `" "` and value `""` is rejected rather than silently stripped; it runs *after* the per-entry metadata caps, matching the reference's order. On the OTLP path the same check covers every resource, scope **and log-record** attribute key, mirroring the single reference function that carries it there (`attributeToLabels`, `pkg/loghttp/push/otlp.go:603-614` @ v3.7.4, reached for a record attribute from `:488-499`). Record-attribute *values* are still discarded (issue #109's placement), so validating their keys stores nothing new — it closes an admissibility hole where the reference answered `400 symbolizer lookup: label name is empty` and PulsusDB answered `200`. **Deliberate divergence, status only:** PulsusDB answers **400**; `grafana/loki:3.7.4` answers **500** on `/loki/api/v1/push` and **400** on its OTLP receiver for the identical condition. The 500 is an unhandled path rather than a classification — the error escapes the distributor's validation closure with no gRPC status attached (`pkg/distributor/distributor.go:703-706` @ v3.7.4) and falls into `pushHandler`'s status-less `else` branch (`pkg/distributor/http.go:170-180`), where every sibling failure in that same loop is client-classified `400` through `validationErrors`. The input is entirely client-controlled and no retry can succeed, while `5xx` is precisely the class log agents retry, so PulsusDB returns the client-error status on both transports. **Divergence, message text only — user-visible:** the normalization message echoes the offending name through each runtime's debug quoter — Go's `%q` there, Rust's `{:?}` here — which spell an escape differently for a name containing an unprintable character (`"\x01"` vs `"\u{1}"`, `"\u00a0"` vs `"\u{a0}"`), and disagree on whether a lone combining mark is printable at all. **A client CAN hit this**: a structured-metadata key of `U+0301` is exactly the sort of name the rule refuses, and the two refusal bodies then differ — the reference's carries the raw UTF-8 bytes `cc 81` inside the quotes where PulsusDB's carries the eight ASCII bytes `\u{301}` (measured on both push encodings and on OTLP). What is bounded is the CLASS of characters that differ, never the reachability: over all 1 112 064 codepoints the two renderings agree on every assigned, printable, non-combining character, the only letter/digit/punctuation/symbol exceptions being U+FF9E and U+FF9F. It is not mirrored because Go's `%q` printability is `strconv.IsPrint`'s own generated table while Rust's `{:?}` additionally escapes `Grapheme_Extend`, and neither table is reachable from the other's standard library — matching bytes would mean vendoring a Unicode category table and pinning it to the Go release that built the image. Verdict, status and sentence are unaffected — the rule itself was replayed against the reference's own compiled `Build` over an 80-name matrix and agrees 80/80 on accept/reject, `naïve` (admitted) against `µ` and `日本` (refused) included. **Accepted** names are stored under the name the same namer returns (*Names are stored as the reference stores them*, above; issue #507), so what is refused and what is stored come from one function: `a__b` and `a..b` are stored as `a_b`, and `9bad` as `key_9bad`, as there. **`service_name` is synthesized on both transports** (issue #379), as the reference synthesizes it. On `/loki/api/v1/push`, after the empty-value strip and before validation, a stream that carries no `service_name` gains one: the first of thirteen names present with a non-empty value, scanned in the reference's LIST order — `service`, `app`, `application`, `app_name`, `name`, `app_kubernetes_io_name`, `container`, `container_name`, `k8s_container_name`, `component`, `workload`, `job`, `k8s_job_name` (`pkg/validation/limits.go:329-343` @ v3.7.4) — and `unknown_service` when none is present (`pkg/loghttp/push/push.go:442-456` @ v3.7.4). An internal stream (`__aggregated_metric__`, `__pattern__`) and a stream that already carries `service_name` are left alone. The list is not configurable here, exactly as the four label bounds above are not. On `/otlp/v1/logs` the reference uses a DIFFERENT algorithm and PulsusDB reproduces that one instead: the resource attributes are scanned in WIRE order, only those the reference promotes to index labels are considered, an empty value is not skipped, and a `service.name` attribute writes the slot wherever it appears (`pkg/loghttp/push/otlp.go:174-220` @ v3.7.4). The two disagree observably — `{k8s.container.name, container.name}` resolves to whichever came first on OTLP and always to `container_name` on push — so they are two functions, not one. Consequences a client sees: a push of `{}` or of `{"onlyempty":""}` is **204** and stores one `{service_name="unknown_service"}` stream (measured identically on `grafana/loki@sha256:87f0a067…`, stock config), and the label set rendered into every label-bound `400` message carries the synthesized label, including when an over-long discovered value is copied into it verbatim. **The empty-label rejection lands with it:** a stream whose label set is empty when it is validated is **400** `error at least one label pair is required per stream` (`pkg/validation/validate.go:25` @ v3.7.4). That is unreachable from `/loki/api/v1/push`, where synthesis always refills the set, and reachable from `/otlp/v1/logs` with a resource whose only index attribute is `container.name=""` — measured as that `400` on the pinned oracle.

**Per-stream label rules (M6, both log receivers — issue #374).** A log push's streams are validated as grafana/loki 3.7.4 validates them at its distributor (`pkg/distributor/validator.go:157-199`), reached for every push transport through one seam (`pkg/distributor/http.go:28-33`). Three things happen there, in this order. First, a label with an **empty value** is dropped — before validation and before the stream is fingerprinted, so `{a="1", ignored=""}` and `{a="1"}` are one stream with one identity (`pkg/logql/syntax/parser.go:279-296`). Second, a stream carrying `__aggregated_metric__` or `__pattern__` is exempt from the bounds below (`validator.go:164-167`); PulsusDB never generates such a stream, but a client can push one on either side. Third, the four bounds, in an order a stream breaking several will report first: **at most 15 label names** (`entry for stream '{…}' has N label names; limit 15`), **label names at most 1024 bytes** (`stream '{…}' has label name too long: '…'`), **label values at most 2048 bytes** (`stream '{…}' has label value too long: '…'`), **no repeated label name** (`stream '{…}' has duplicate label name: '…'`). `service_name` does not count toward the 15, so the effective rule is "at most 15 labels other than `service_name`", and a stream carrying **no entries** is not validated at all. A duplicate label name is only reachable on the protobuf `labels` literal: a JSON `stream` object and OTLP resource attributes both collapse a repeat first, exactly as upstream. The rules apply to `POST /loki/api/v1/push` (both encodings) **and** to OTLP logs (`POST /v1/logs` here; the reference serves the same receiver at `/otlp/v1/logs`, a path PulsusDB does not mount), but on OTLP they are charged on a *subset* of the resource attributes: the 18 the reference turns into stream labels (`distributor.otlp.default_resource_attributes_as_index_labels` — `service.name`, `service.namespace`, `service.instance.id`, `deployment.environment`, `deployment.environment.name`, `cloud.region`, `cloud.availability_zone`, `container.name` and the ten `k8s.*` names). Upstream every other resource attribute becomes structured metadata and is never seen by these bounds; PulsusDB stores them all as stream labels, so bounding all of them would refuse ordinary OTLP payloads the reference accepts — measured, a resource carrying a 2049-byte `app` attribute or sixteen arbitrary attributes is accepted by both. **The subset is matched on the attribute name exactly as it arrives on the wire**, before PulsusDB renames it to its stored name, because that is where the reference decides (`pkg/loghttp/push/otlp.go:193`, an exact string comparison made before the name is canonicalized). So `service.name` is bounded and a raw attribute spelled `service_name`, `service-name` or `k8s_pod_name` is not — upstream those are structured metadata, and each is measured `204` there carrying a 2049-byte value. The empty-value drop, by contrast, applies to every resource attribute, because it is about identity rather than about the bounds. Two OTLP corners are *not* matched and are recorded in the ledger: a resource that repeats one index attribute key with two different values, and a map-valued index attribute with an over-long nested key.

**Ingest-time log level (M6, both log receivers — issue #483).** Every log entry is stored carrying a `detected_level` structured-metadata pair, on `POST /loki/api/v1/push` (both encodings) and on `POST /v1/logs`, exactly as grafana/loki 3.7.4 does by default (`shouldDiscoverLogLevels`, `pkg/distributor/field_detection.go:88` @ v3.7.4). **Every entry gets a value, `unknown` included** — there is no "nothing to add" path once the line has been read. The value is resolved in this precedence (`extractLogLevel`, `field_detection.go:96-124` @ v3.7.4): (1) an entry that already carries a `detected_level` pair has that value **normalized in place**, and nothing is added beside it — with one measured exception on OTLP, below; (2) otherwise the first of fourteen allowed field names present in the **stream labels**, normalized; (3) otherwise the same names over the entry's other structured metadata — on OTLP that is the record's own attributes, the record's `severityText` and the instrumentation scope's attributes, and PulsusDB consults them in that order; (4) otherwise the entry itself — an OTLP severity number maps by the OTLP bands (`1-4` trace, `5-8` debug, `9-12` info, `13-16` warn, `17-20` error, `21-24` fatal, anything above `unknown`), and otherwise the line is parsed as JSON (document order, string values only, two object levels) or as logfmt (allowed-list order) for those same field names, falling back to the earliest **word-bounded** occurrence of `trace`, `debug`, `fatal`, `critical`, `error`, `err`, `warning`, `warn` or `info` in the lowercased line. The allowed field names are `level`, `LEVEL`, `Level`, `log.level`, `severity`, `SEVERITY`, `Severity`, `SeverityText`, `lvl`, `LVL`, `Lvl`, `severity_text`, `Severity_Text`, `SEVERITY_TEXT` (`pkg/validation/limits.go:70-85` @ v3.7.4) — **separate list entries per spelling, not case-insensitive matching**, so a stream label `LeVeL=warning` or a JSON member `"lEvEl":"information"` contributes nothing. A field VALUE is matched case-insensitively against `trace|trc`, `debug|dbg`, `info|inf|information`, `warn|wrn|warning`, `error|err`, `critical`, `fatal`, and an **unmatched value is stored unchanged** — `{"detected_level":"banana"}` stays `banana`; `dbug` is not an accepted abbreviation. That includes an OTLP `severityText`: a sender that puts a process name or the message there stores that text as the level, exactly as the reference does, so `sum by (detected_level) (...)` has one group per distinct text and the log-volume query is refused at the 500-series limit there and here alike, except for a request tagged as the logs drilldown app's, which both serve cut to 500 series with a warning (issue #605). The word-bounded scan's left boundaries are space, tab, newline, `[`, `(`, `{`, `"`, `=` (`:` deliberately excluded, so `misc:error` is not a level) and its right boundaries add `]`, `)`, `}`, `:`, `,`, `!` (so `debug:` is one and `info` inside `information` is not). Names are matched **after** the rename to the stored name (*Names are stored as the reference stores them*, above), so a pushed `detected.level` pair is the level and a pushed `log.level` pair is not (its stored name is `log_level`, which is not the `log.level` entry in the list); empty-valued pairs are deleted first, per the table above, so `{"detected_level":""}` falls through to the line. Two consequences a client sees: the pair merges into the returned stream label set on the unflagged read path (§2.1), which is what makes a level column and a `sum by (detected_level) (...)` volume breakdown work for a stream whose level is in the line body; and a stream whose entries carry several distinct levels comes back as one result stream per level. **The caps do not charge it.** The per-entry structured-metadata **count** and **byte** budgets are charged on the client's pairs before the level is added, so an entry at exactly either limit is still accepted and comes back carrying one more pair; and the byte budget additionally **exempts a pair whose raw name is exactly `detected_level`**, matching `ExcludedStructuredMetadataLabels` (`pkg/util/entry_size.go:23-33` @ v3.7.4) — the count budget still counts it. Set `PULSUS_DISCOVER_LOG_LEVELS=false` to store no `detected_level` at all and to store a client-supplied one exactly as sent. **One OTLP case is measured and is stated as two separate things, because only the first of them is observable.** *Observed:* when one allowed field name arrives in both a record attribute and a scope attribute, the level PulsusDB stores is the one the reference answers with, which is the **record attribute's** value; and when that name is `detected_level`, the reference's answer — and ours — is the **scope attribute's** value, exactly as sent and not normalized. *Inferred, from reading the reference and not visible in its response:* that it holds one ordered per-entry metadata list with record attributes ahead of scope attributes and rewrites the first `detected_level` in it. Its response carries a single pair under that name, so no rewrite and no ordering can be read off it; the inference explains the four answers but nothing in PulsusDB depends on it being right. The name never enters `log_streams_idx`, so `/labels`, `/label/{name}/values` and `/detected_labels` do not list it (§2.6.2); `/detected_fields` does (§2.6.1), because that endpoint reads the entries. **One OTLP ordering difference is derived from the reference's source and not measured (issue #605).** PulsusDB stores every resource attribute as a stream label, so an allowed level name there is read at step (2). The reference keeps a resource attribute outside its 18 index names as metadata, appended after the record's own attributes and severity text (`pkg/loghttp/push/otlp.go:404-407` @ v3.7.4), so it is read at step (3). The two answers differ only when a resource attribute carries an allowed level name and the record or its instrumentation scope carries the same name or one earlier in the list. A resource `level=info` beside a record attribute `level=error`, or a resource `severity=info` beside a scope attribute `level=error`, stores `info` here and, by that source, `error` there. No producer is known to send a level at both places; it is a documented limit.

**What these bounds do not cover.** On OTLP they are charged on that 18-name subset while PulsusDB *stores* every resource attribute as a stream label, so a stored OTLP stream label can be wider than 2048 bytes, carry a name longer than 1024 bytes, or take a stream's stored label count past 15. It reaches a validated label too: `{k8s.pod.name="ok", k8s_pod_name=<2049 bytes>}` is accepted by the reference and by PulsusDB, and PulsusDB then stores 2049 bytes under `k8s_pod_name` — both spellings are stored under that one name, and the collision resolves in favour of the greatest original key (`_` sorts after `.`), which is the spelling no bound was charged on. `service_name` is the exception (issues #379, #507): `{service.name="ok", service_name=<2049 bytes>}` stores `service_name="ok"` and a 2049-byte `service_name_extracted`, on which no bound was charged either. None of this is a difference in what is *accepted*: upstream accepts these payloads too, routing the same attributes to structured metadata, whose own limits do not reach them either. It is a difference in what is *stored*; it follows from PulsusDB indexing every OTLP resource attribute (issue #109) rather than from these bounds, and it is recorded in the ledger.

A breach is **stream-local, not whole-request**: the streams that passed are written and the response is then **400**, which an asynchronous push gets before they are written — plain text on the Loki path, a `google.rpc.Status` with `code = 3` on the OTLP path — carrying the failing streams' messages grouped as upstream groups them (`pkg/util/errors.go:105-131`: identical messages counted, distinct ones joined with `"; "`, a lone failure rendered bare). On the Loki path that body is **LF-terminated**, like every other error body that endpoint writes — the reference hands a label-bound breach to the same `push.HTTPError` writer as a decode failure (`pkg/distributor/http.go:27-30,161-171` -> `http.Error` -> `fmt.Fprintln`), and the measured `400` for a 2049-byte label value ends in `0x0a`. The OTLP path has no terminator: its body is a `google.rpc.Status` protobuf. When no stream survives, nothing is written. Statuses and bodies were measured case-by-case against the digest-pinned `grafana/loki:3.7.4` container; the differences that remain are recorded in `docs/benchmarks/logs-differential-ledger.md` under `ingest-label-bounds`.

**A push with no streams at all is `422`**, not an empty success — `error at least one valid stream is required for ingestion`, plain text on the Loki path and the same message inside the `google.rpc.Status` on the OTLP path. It is refused before any of the rules above run: upstream `PushWithResolver` answers it for `len(req.Streams) == 0` (`pkg/distributor/distributor.go:579-581`), which on the OTLP receiver means any payload carrying no log records — its translation returns an empty push request when `ld.LogRecordCount() == 0` (`pkg/loghttp/push/otlp.go:144-146`), so `{}`, an empty `resourceLogs`, a resource with no `scopeLogs`, and a scope with an empty `logRecords` are one case. A stream that carries labels but **no entries** is a different case and stays accepted (`204`, or `202` to an asynchronous push): it is still a stream, and only the per-stream validation skips it. Both shapes were measured on both receivers. **One PulsusDB-only bound outranks it**: an OTLP body that carries no log records *and* nests an attribute `AnyValue` past the 32-level depth cap answers `400` here (the cap is charged during decode, on both the protobuf and the JSON transport) where the reference answers this `422` — the reference has no depth cap at all, so nothing upstream fixes the order between them. Measured on both transports and pre-existing (the same `400` comes out of the branch point this change was cut from); recorded as residual 6 of the `ingest-label-bounds` ledger row. **Whether a JSON push has streams at all depends on how its top-level key is matched, and that match is ASCII case-insensitive**: `Streams`, `STREAMS`, `StReAmS` (and an escaped spelling of any of them) all name the `streams` field, exactly as upstream's decoder does — `loghttp.PushRequest` is decoded by jsoniter under `ConfigDefault`, whose `CaseSensitive` is false. A repeated key is last-wins rather than an error, and a `null` value empties the request just as `[]` does, so `{"Streams":[…],"streams":[]}` is this `422`. The keys **inside** a stream object (`stream`, `values`) are matched exactly, on both sides — upstream decodes those with a hand-written unmarshaler that switches on the raw key — so `{"Stream":{…},"Values":[…]}` is a stream with no labels and no entries (accepted the same way, nothing stored); a repeat of them is last-wins there too, except that `"values":null` leaves already-parsed entries alone. **A superseded occurrence cannot decide the request through a size cap**, so PulsusDB's own decode-time size caps — streams per request, entries per stream, label pairs per stream, structured-metadata pairs per entry — are charged on what *survives* that resolution: a body whose first `streams`/`stream`/`values` occurrence breaks one of them and whose last occurrence is valid is accepted, and the last one's lines are what get stored, as upstream. Duplicate keys inside one `stream` object collapse first for the same reason, so repeating one key does not consume the per-stream label count. **A discarded value is still read**, on both sides: its types, its structure and its nesting depth are checked exactly as a retained value's are, so a body whose superseded occurrence is malformed is a `400` — crossing a cap stops the retention, never the checking. Two request-wide budgets are deliberately not deferred — a 5,000,000-entry aggregate and a 256 MiB decode-size estimate, both measuring what the whole body has already made us materialize — so a superseded occurrence past either is refused here (`400`) and accepted upstream, which applies no size bound *while decoding* beyond its 100 MiB request-body limit (what survives decoding then meets a separate 4 MiB gRPC ceiling on its way to the ingesters, a `500` rather than a `400`); recorded as residual 7 of the `ingest-label-bounds` ledger row. **JSON nesting is bounded at 10,000 levels** anywhere in a push body, including under keys PulsusDB does not read and past a cap — the reference's own ceiling (`maxDepth = 10000`), counted the way it counts: the envelope object is a level and so is a stream object and everything under it, while the `streams` array is not, so the deepest accepted nest is 9,999 under an unknown envelope key, 9,998 under an unknown key inside a stream and 9,996 as an entry's fourth element. All six boundaries were measured on both servers and agree. A well-formed push nests six deep. **A number under a key PulsusDB does not read is range-checked, with one deliberate difference.** An out-of-range exponent form (`1e999`, `1e309`, anything past `1.7976931348623157e308`) is `400` here exactly as it is upstream, because the reference's skip evaluates it too. **Which range applies is decided by the number's first character**, on both sides: one written with a leading `0` is checked against a 32-bit float and everything else against a 64-bit one, so `0.35e39` is `400` while the same magnitude written `3.5e38` or `-0.35e39` is accepted. A plain run of DIGITS is accepted here at any length. Upstream skips such a run *unevaluated* only while it fits inside its decoder's current 512-byte read buffer; a run that spans the end of that buffer is parsed instead, and is then refused only if its value overflows a 64-bit float. So upstream's answer to the same bytes changes with how the client chunked its writes and with where the run happens to sit in the body — a 400-digit run is accepted there in one write and refused in 256-byte chunks, while a 309-digit run is refused if it is all nines and accepted if it is a `1` followed by 308 zeros. PulsusDB does not reproduce that: what is accepted here is a function of the request and nothing else. Recorded as residual 10 of the `ingest-label-bounds` row in `docs/benchmarks/logs-differential-ledger.md`.

### 8.3 Pointing the trace datasource at PulsusDB

Set `PULSUS_COMPAT_ENDPOINTS=true` before adding the trace datasource. The datasource calls the §8.1 trace aliases, and with the flag off, which is the default, they are not mounted: its Save & Test request, `GET /api/echo`, answers `404` and the datasource cannot be saved.

| Setting | Value |
|---------|-------|
| `PULSUS_COMPAT_ENDPOINTS` | `true`, on a process whose `PULSUS_MODE` is `all` or `reader`. A `writer` process does not mount the aliases, and `/api/echo` answers `404` there. |
| Datasource URL | the PulsusDB base URL: scheme, host and port, with no path. |
| Datasource basic authentication | on, with the `PULSUS_AUTH_USER` and `PULSUS_AUTH_PASSWORD` pair, when PulsusDB has both set. Without it every datasource request answers `401` (§8.1). |

One datasource surface is not served at all:

| Surface | What PulsusDB does | What to do |
|---------|--------------------|------------|
| Streaming search and streaming metrics | PulsusDB serves no streaming search or streaming metrics service. Its listener speaks HTTP/2, so the datasource's gRPC call reaches it and is answered as an unknown path; Save & Test and search fail. | Leave both streaming options off. |

**The Service Graph tab, and the service graph check in the datasource settings, are served from series a collector derives.** They read the `traces_service_graph_*` and `traces_spanmetrics_*` series from the metrics datasource set as the trace datasource's service graph source, not from the trace datasource. PulsusDB does not derive these series from stored spans. A collector's `servicegraph` and `spanmetrics` connectors derive them from the spans it receives and send them to PulsusDB by remote write (§1.2) or OTLP (§1.1). With that metrics datasource pointed at PulsusDB, the tab's graph and table are served from those series. The table's duration column reads `traces_spanmetrics_latency_bucket`, so a collector that names the histogram differently needs it renamed to that. The trace datasource does not call `GET /api/traces/v1/service_graph` (§4.5).

---

## 9. Regular expressions

Every regular expression in a PulsusDB query is **RE2** ([google/re2](https://github.com/google/re2)) — the same dialect Loki, Prometheus and Tempo accept, since Go's `regexp` is an RE2 port. RE2 trades features for a linear-time matching guarantee: **there are no backreferences and no lookaround**, and PulsusDB does not support them either — with one route's exception, noted in §9.3. The full syntax is [RE2's own reference](https://github.com/google/re2/wiki/Syntax).

The rest of this section records where PulsusDB's behaviour is *not* identical to those references. Everything in it was measured, not inferred; §9.5 says how, and names the cases still unverified.

### 9.1 Where each pattern is compiled

Two engines evaluate regexes here: **ClickHouse's `match()`, which is RE2 itself**, for any predicate pushed into the scan, and the Rust [`regex`](https://docs.rs/regex) crate in process, for a pattern that must run over an already-materialised result. The two grammars **overlap without either containing the other** — each accepts constructs the other rejects (§9.3 and §9.4 give both directions), and several constructs both accept mean different things (§9.2). So which engine compiles a pattern, and whether it compiles it as the user wrote it, decides which of the following sections applies. That is a property of each construct, so it is a column rather than a rule.

**One check runs ahead of every row of the table below** (issue #400 Stage 2). Before a LogQL pattern is compiled at all, it is put to a reject-only pre-check that decides the constructs RE2 *demonstrably* refuses — a repetition of a repetition, a bound above 1000, a `(?x`/`(?u`/`(?R` group flag, a `\u`/`\U` escape, an unknown POSIX class or Unicode property name, an inverted `[X--Y]` range, or a capture name outside `[A-Za-z0-9_]`. Those are `400` here whichever engine the row names, because for them a successful compile is the *wrong answer* rather than a slow one: the Rust crate reads several of them as a different pattern. The check never claims a pattern the reference serves; §9.3 records what it closed.


| Signal | Construct | Anchoring | Compiled by |
|--------|-----------|-----------|-------------|
| Logs | stream selector `{app=~"…"}` | `^(?:…)$` | ClickHouse (RE2) |
| Logs | line filter `\|~` / `!~` — before any `line_format`, no `ip(…)` alternative | unanchored | ClickHouse (RE2) |
| Logs | line filter `\|~` / `!~` — after a `line_format`, **or** with an `ip(…)` alternative | unanchored | in process, **rewritten**, with `.` matching a newline |
| Logs | `\| regexp "…"` — no `line_format`, `unpack` or `decolorize` before it | unanchored | ClickHouse (RE2): `extractGroups` over the stored line, read by every route (issue #624) |
| Logs | `\| regexp "…"` — after a `line_format`, `unpack` or `decolorize` | unanchored | in process, **rewritten**, with `.` matching a newline |
| Logs | label filter `\| a=~"…"` over a parser-produced label | `^(?:…)$` | in process, **as written** |
| Logs | `\| drop` / `\| keep` matcher | `^(?:…)$` | in process, **as written** |
| Logs | `label_replace(…)` | `^(?:…)$` | in process, **rewritten** |
| Metrics | label matcher `=~` / `!~` | `^(?:…)$` | ClickHouse (RE2) when the selector reaches storage; in process, **rewritten**, when it is answered from the warm label cache |
| Metrics | label of a cost name `=~` / `!~` (§3.9) | `^(?:…)$` | ClickHouse (RE2) |
| Metrics | label of a carbon name `=~` / `!~` (§3.10) | `^(?:…)$` | in process, **rewritten** |
| Metrics | `label_replace`, `info()` ignore set | `^(?s:…)$` / `^(?:…)$` | in process, **rewritten** |
| Traces | attribute/intrinsic comparison `=~` / `!~` | `^(?:…)$` | ClickHouse (RE2) |
| Traces | search's `query=` parameter | — | **not compiled** — validated by a three-valued syntax check, never executed |

**Rewritten** means the pattern is first translated into the Rust syntax that carries RE2's meaning, so the in-process engine reads it as RE2 does; over the 4,315-pattern corpus of §9.5, every pattern the metrics in-process path evaluates then matches the same subjects under both engines. **As written** means no such translation happens — that is §9.2's known divergence, and it is a defect rather than a design choice.

**LogQL's line filters and `| regexp` read a pattern as the database does, on every route** (issue #624, part 3a). Where ClickHouse runs them it is RE2 itself; where they run in process the pattern is **rewritten** and prefixed with `(?s)`, because ClickHouse's `match()` and `extractGroups` compile with dot-matches-newline on. So a LogQL `.` matches a newline here and not in the reference — a decided difference (owner, 2026-10-09: the database's reading is the answer). One construct still reads differently between the two routes and is a documented limit with no test: RE2 lets a zero-width `\B` match between two bytes of one multi-byte character (`match('a\xC2\xA0b', '\B')` is `1`), which an in-process regex over text cannot, so a pattern whose only match is such a position answers differently in process; the database's answer is the intended one.

**A line filter that cannot exclude a line is not run** (issue #624, part 7). `|= ""` keeps every line, and so does `|~` of one of these patterns: the empty pattern; a flag item alone, such as `(?i)`; `.*` or `.*?` where `.` does not match a newline at that point (an earlier `(?s)` holds until its group closes); a non-capturing group around one of these three, or around such a group; or, as the whole pattern, an alternation whose every branch is empty or exactly `.*`, such as `.*|.*` and `.*||||`. Such a filter is still compiled at plan time, then removed, and the query is routed as the same query without it — except on `/stats` (§2.5), which keeps its exact scan of the lines whenever the query as written has a line filter. `!=` and `!~` of the same drop every line: before any `line_format`, `decolorize` or `unpack` they render `0` in the statement, which reads nothing; after one they run in process, as today, and drop every line there. In an `or` group such an alternative is dropped, as the reference drops it: `|= "" or "x"` keeps the lines containing `x`, and `!= "" or "x"` keeps none. A group with an `ip(…)` or `word(…)` alternative is evaluated as written. Every other pattern is evaluated as written, among them `(?s).*`, `(?s)|.*`, `.+`, `(.*)`, `(?:.)*` and an alternation with any other branch, such as `foo|`; some of these match everything in the reference and the lines they keep there can differ inside an `or` group.

Separately from evaluation, **every LogQL regex except `label_replace`'s is also compiled in process at plan time as a validity check**, including the ones ClickHouse goes on to evaluate. The check compiles a pushed line filter, a label filter and a `drop`/`keep` matcher **as written**; a line filter run in process and `| regexp` compile **rewritten**, as they are evaluated, so the brace forms of §9.4 are accepted there (issue #624, part 3a). That is why a LogQL pattern the Rust crate cannot compile is rejected even when it would have been pushed down (§9.4).

A stream selector's pattern is also tested in process against the empty string, to decide whether a stream without the label satisfies it (§2). That test reads the pattern **rewritten**, as the database does, and **as written** only where the rewrite does not compile. Over the 1,160 patterns of §9.5's corpus that a stream selector accepts, it agrees with the database on all 1,159 that the database compiles.

**Every in-process compile in the table above goes through one budgeted entry point** (issue #291). Before a pattern is compiled, the memory that compiling it would take is bounded from the pattern itself, and a pattern whose compile could exceed **96 MiB** is refused with `400 bad_data` and the message `expression too large`. The refusal is decidable from the query text alone, before any data is read, which is why it is a `400` rather than a `422`; and it costs less than serving it would, because it happens before the expansion it is refusing. This is a PulsusDB-specific boundary the references do not have — §9.4's size row says where it sits relative to theirs.

### 9.2 Constructs that mean different things in the two engines

| Construct | RE2 — and what PulsusDB should mean | Rust `regex`, unrewritten |
|-----------|------------------------------------|---------------------------|
| `\d` `\w` `\s` and their negations | ASCII: `[0-9]`, `[0-9A-Za-z_]`, `[\t\n\f\r ]` (note: `\s` excludes the vertical tab) | Unicode: `\d` matches `٥`, `\w` matches `ｗ`, `\s` matches `\v` |
| `\b` `\B` | ASCII word boundary | Unicode word boundary |
| `[a&&b]` | a class of `a`, `&`, `b` | set *intersection* — matches nothing |
| `[a~~b]` | a class of `a`, `~`, `b` | symmetric difference |
| `[a--b]` | **rejected** (`invalid character class range`) | set *difference* — matches `a`. Since issue #400 Stage 2 PulsusDB rejects it too, so this row is agreement on the VERDICT and is kept for the reading |
| `[!--b]` `[+--b]` `[ --a]` | the RANGE `!`..`-` (or `+`..`-`, ` `..`-`) plus `b`/`a` — accepted, because the start is at or below `-` | set *difference* — matches only `!`, `+` or a space |
| `[a[b]]` | a class of `a`, `[`, `b`, followed by a literal `]` | a nested class (union) — no literal `[` |
| `[[:foo:]]` — an unrecognised POSIX class name | **rejected** | a nested class — matches `:`, `f`, `o` |
| `a{bbb}c`, `a{,5}`, `a{}` | literal braces | **rejected** (`repetition quantifier expects a valid decimal`) |

(`[]a]` is *not* on this list: both engines read a leading `]` as a literal, measured on both.)

**A SECOND wrong-rows cause, measured 2026-08-10 and NOT closed by the escape fix (issue #400).** The rows of the table above marked "set *intersection*", "symmetric difference" and "a nested class" are not merely different readings — at the **as written** positions they are the same severity as the string-escape defect §9.4 records: **both stores answer `200` and return different lines, with no error on either side.** Measured at a line filter after a `| decolorize` (which clears the pushdown, so the pattern is evaluated in process) over one stream of seven lines, each carrying one of `a`, `b`, `&`, `~`, `-`, `[`, or none of them. **Since issue #624 part 3a that position compiles the pattern rewritten and now answers as the reference does;** the measurement stands for the positions still **as written** — a label filter over a parsed name and `drop`/`keep`:

| pattern | the reference returns | PulsusDB in process returns |
|---|---|---|
| `[a&&b]` | the lines containing `a`, `b` or `&` | **nothing** — the crate intersects `[a]` with `[b]` |
| `[a~~b]` | those, plus the line containing `~` | the same minus the `~` line — the crate takes a symmetric difference |
| `[a[b]]` | **nothing** (the class is `a`, `[`, `b`, then a literal `]`, and no line carries one) | five lines — the crate reads a nested class, leaving no literal `]` to match |

`[a--b]` is not in this group: the reference answers `400` there, so it is an accept-surface class rather than a wrong-rows one — and since issue #400 Stage 2 PulsusDB answers `400` too, which is why §9.3 no longer carries it.

**The `[X--Y]` family splits at `0x2D`, and only one half is an accept-surface question** (measured 2026-08-12 against the pinned container, twenty-one shapes). RE2 reads `X--` as the range `X`..`-`, so it rejects exactly when `X > 0x2D`: `[a--b]`, `[a--]`, `[^a--b]`, `[a---b]`, `[.--z]`, `[0--9]`, `[-a--b]`, `[é--b]`, `[\x41--b]` and `[a-\-b]` are all `400` there. When `X <= 0x2D` the range is valid and the reference SERVES it — `[!--b]`, `[+--b]`, `[ --a]`, `[--a]`, `[^--a]`, `[--]`, `[a-z--b]`, `[\w--a]`, `[a\--b]`, `[[:alpha:]--b]` and `[\n--b]` are all `200` — while the Rust crate reads a set difference. Those are **wrong rows**, the row added to the table above, and they are an accepted divergence — issue #400's owner ruling of 2026-08-12, recorded in §9.4; a `-` that is not in range-operator position (at class start, after `^`, after a completed range, after a class-shaped item such as `\w` or `[:alpha:]`, or escaped) is an ordinary member on both sides.

The domain is narrower than the escape defect's was — at every position the planner pushes down, ClickHouse's own RE2 evaluates the pattern and agrees with the reference, so this is confined to §9.1's **as written** rows plus `label_replace`. It is still a query that silently reads different lines. Owned by issue #400 and **not** fixed by its Stage 1, which is the string-literal lexer and cannot see a construct inside the regex — nor by its Stage 2, which refuses only what RE2 itself refuses. **The eight patterns are an accepted divergence**, owner-ruled 2026-08-12 and recorded with their measurement in §9.4.

**Where this table bites.** It applies to exactly the constructs §9.1 marks **as written** — every one of them a LogQL pipeline stage — and to nothing else. Two consequences:

- **Known divergence, open and unfixed (issue #336).** The two **as written** rows of §9.1 — a label filter over a parser-produced label, and a `drop`/`keep` matcher — do not apply the rewrite, so every row of the table above is live in them. Until issue #624 part 3a the line filter and `| regexp` were on that list too: the same filter compiled in ClickHouse before a `line_format` and in process after one, so the same pattern could mean two things depending on whether the planner pushed it down. They now read every pattern as the database does on every route, which narrows #336 to the two rows above. Measured against Loki 3.7.4, which answers the opposite in each case (double-quoted LogQL strings take Go escapes, hence `"\\d"` for the regex `\d`): `{app="x"} | logfmt | a=~"\\d"` matches the line `a=٥`; `{app="x"} | logfmt | a=~"\\w"` matches `ｗ`; ``{app="x"} | logfmt | a=~`[a&&b]` `` does not match `&`; ``{app="x"} | logfmt | a=~`a{bbb}c` `` is rejected outright. Across the 4,315-pattern differential corpus, 120 of the 1,152 patterns both engines compile read differently at these sites.

  **If a LogQL query gives results you did not expect from a `\d`/`\w`/`\s`/`\b` or a character-class pattern, this is the first thing to check.** The workaround that always works is to spell the class out — `[0-9]` for `\d`, `[0-9A-Za-z_]` for `\w`, `[\t\n\f\r ]` for `\s` — which both engines read the same way. Neither **as written** row has a ClickHouse counterpart, so only the spelled-out class helps there. **Nothing outside the two **as written** rows is affected** — every other row of §9.1 is either ClickHouse's RE2 or a **rewritten** compile. This is a defect rather than a design choice; it is not fixed as of this writing, and issue #336 carries the measurement.
- LogQL `label_format` templates use Go template functions with their own regex arguments, which are compiled by the Rust crate directly.

### 9.3 Patterns PulsusDB accepts that the reference rejects

These are patterns Loki, Prometheus and Tempo answer with `400`, and at least one PulsusDB route does not — the *where* column says which route, and for several rows it is only one. **Two different mechanisms produce that, and the "how" column says which** — they behave differently, so do not read the table as one phenomenon:

- **Rust accepts it** — the pattern reaches the Rust `regex` crate, which compiles it, and the query is answered with the Rust crate's reading. The crate simply has no equivalent of the limit RE2 imposes: no repetition cap, the full UCD rather than RE2's fixed property table, and its own extensions.
- **nothing decides it** — the Rust crate rejects the pattern *too*, so every route that compiles agrees with the reference. It survives only on trace search's `query=` parameter, which is validated and never executed: the validator's verdict is three-valued and an undecidable pattern is treated as accepted. Nothing is evaluated, so there is no wrong answer — only a `200` where the reference sends `400`.

The "where" column then names the routes, because a query only reaches the Rust crate on some of them:

- **in process** — the warm metrics label cache, PromQL `label_replace`/`info()`, and LogQL pipeline stages the planner could not push down. A route that reaches storage instead hands the pattern to ClickHouse's RE2, which rejects (`400`) every row marked *in process* or *LogQL in process only* — measured on all of them — so the *same* metrics query can be answered or rejected depending on the label cache's state.
- **LogQL in process only** — accepted only where the pattern is compiled as written (§9.2); the metrics rewrite turns it into something the Rust crate itself rejects.
- **trace validation only** — as above; that route's residual is enumerated per class in `docs/benchmarks/traces-differential-ledger.md` (`traceql-validate-re2-unknown-residual`). Every row below is accepted there, including the rows that are also accepted elsewhere.

| Pattern class | Example | How | Where |
|---------------|---------|-----|-------|
**Nine classes left this table with issue #400 Stage 2 (2026-08-12), and this is the record of what they were.** Each is a construct the Rust `regex` crate compiles — reading several of them as a *different pattern* — while Loki, Prometheus and Tempo answer `400`. PulsusDB now refuses each one at the compile seams, before any engine sees it, so they are agreement rather than divergence:

| Class that left | Example | What the Rust crate read it as |
|---|---|---|
| Unicode properties outside RE2's fixed table | `\p{Alphabetic}`, `[\p{Alphabetic}]` | the full UCD, rather than RE2's `"Any"` + `unicode.Categories` + `unicode.Scripts` — 202 names in all |
| Repetition above RE2's `kMaxRepeat` of 1000 | `a{1001}`, `a{2,1001}`, `a{1001,}` | the repetition, uncapped |
| Repetition of a repetition | `a**`, `a*+`, `a++`, `a?*`, `a{2}{3}`, `a*??`, `a{2,3}+` | `a**` as `(a*)*`, **which matches every subject** including the empty string — a line filter carrying it returned the whole stream |
| An unrecognised POSIX class name | `[[:foo:]]`, `[a[:zzz:]]`, `[[:^foo:]]` | a nested class of the literal members `:`, `f`, `o` |
| Non-RE2 group heads | `(?x…)`, `(?u…)`, `(?i-u:…)`, `(?R)` | its own flags. **`(?R)` is NOT a match-everything construct** — `(?R)a` matches `"a"` and not `""`, `"b"` or `"x\r\ny"`; that correction was made on this issue and is kept here rather than dropped with the row |
| `\U`-form escapes | `\U0001F600` | a code point; RE2 has no `\u`/`\U` escape in any spelling |
| `\u{…}` escapes | `\u{263A}` | as above |
| `[a--b]` | `[a--b]` | set *difference* (§9.2) |
| A malformed line filter in a BARE `variants(...)` variant | `variants(count_over_time({app="x"} \|~ "(" [5m])) of (...)` | nothing compiled it at all — a pushable line filter is skipped by the pipeline compiler and a discarded prefix renders no SQL |

`(?#c)a` is deliberately **not** in that list and stays below: `#` is not one of the flags RE2's `parsePerlFlags` refuses on, and the Rust crate rejects the head as well, so it was already agreement everywhere but trace validation. The readings above are pinned over eleven subjects by `crates/pulsus-re2/tests/re2_reject_classes.rs`, the statuses by `crates/pulsus-read/tests/logqltest/corpus/b25_re2_reject_parity.test`, and the whole surface by `crates/pulsus-read/tests/logql_regex_accept_matrix.rs` — whose divergence table now contains **no** row in this direction at all.

| Lookaround | `(?=x)`, `(?!x)`, `(?<=x)`, `(?<!x)` | nothing decides it | trace validation only |
| Comment groups; a trailing backslash | `(?#c)a`, `a\` | nothing decides it | trace validation only |
| A pattern over PulsusDB's compile budget | `(?:(?:(?:(?:[0-9a-f]{32}){32}){32}){32})` (the crate's `CompiledTooBig`), or any pattern over §9.4's 96 MiB compile-allocation cap | nothing decides it — neither budget is RE2's, so a refusal for either says nothing about RE2's verdict | trace validation only |

**Correction (issue #291, measured 2026-08-09).** The row above used to read as though the *divergence* were confined to trace validation. Only the **acceptance** is. On every other route the same two budgets produce the **opposite** divergence — a `400` here against the reference's `200` — and that is measured at five sizes in §9.4's size row. Trace validation is where an over-budget pattern is still *accepted*; it is not where the disagreement lives.
**Removed by issue #400 Stage 1 (2026-08-10).** This table used to carry a row for an invalid-UTF-8 **escape** in the pattern's string literal (`"\xff"`), on the ground that our lexer dropped the backslash on an unknown escape and compiled the three ASCII characters `xff` while the reference saw one 0xFF byte. The lexer now carries the reference's own string grammar, so that pattern is a `400` here at every position — the opposite direction, and a deliberate narrowing recorded in §9.4 and ledgered as `logql-string-escape-non-utf8`.

**For LogQL this direction is measured position by position and checked in** (issue #246): `crates/pulsus-read/tests/logql_regex_accept_matrix.rs` puts every class to each of the sixteen LogQL constructs that carry a regex — on the digest-pinned v3.7.4 reference and through PulsusDB's own `parse → plan → compile` chain — and its live leg re-measures the reference half in CI. **After issue #400 Stage 2 it has no row in this direction left**: every LogQL point where PulsusDB served a pattern the reference refuses is now a refusal here too.

The variant case is worth naming because it was the last one and it was not a construct at all. A malformed regex in a **bare** `variants(...)` variant's own line filter was served here and refused by the reference — and only while that filter was PUSHABLE, and only while the variant was BARE. PulsusDB validates a bare variant's discarded prefix through the pipeline compiler, which skipped a pushable line filter entirely (its regex is validated on the SQL-rendering path, and a discarded prefix renders no SQL); putting the same filter after a `line_format` cleared the pushdown, so it was compiled and both sides refused it, and wrapping the variant in a vector aggregation made its whole pipeline live (issue #397) with the same effect. The planner now validates that filter's regex directly, and the pushdown DECISION is unchanged. Everything measured is enumerated in `logql-regex-accept-surface-divergence` (docs/benchmarks/logs-differential-ledger.md).

### 9.4 Patterns PulsusDB rejects that the reference accepts

The narrower and more disruptive direction. **Two** mechanisms produce it. The first, and the one the table below is entirely about, is *syntactic*: each row is a construct RE2 accepts and the Rust `regex` crate rejects, so a route that hands it to the crate answers `400`. Which routes those are differs by row, because the §9.1 rewrite changes some patterns and not others — that is the last column, using §9.1's two labels. The second is about *size* rather than syntax and applies to every row of §9.1's **in process** and **rewritten** rows equally; it has its own subsection after the table.

| Pattern class | Example | Rust `regex` error | Rejected on |
|---------------|---------|--------------------|-------------|
| `\Q…\E` literal quoting | `\Qa*\E`, a bare `\Q` | `unrecognized escape sequence` | **as written** and **rewritten** alike — the rewrite leaves it unchanged |
| Octal escapes | `\0`, `\12`, `\101` | `backreferences are not supported` | **as written** and **rewritten** alike |
| A repetition applied to a flag-setting group | `a(?i){2}`, `a(?i)*`, `a(?i)+`, `a(?i)?` | `repetition operator missing expression` | **as written** and **rewritten** alike |
| A repeated flag letter in a group head | `(?ss:ab)`, `(?ii)a`, `(?i-ii)a` | `duplicate flag` | **as written** and **rewritten** alike |
| An empty flag group | `(?)a` | `repetition operator missing expression` | **as written** and **rewritten** alike |
| Literal braces | `a{bbb}c`, `a{,5}`, `a{}` | `repetition quantifier expects a valid decimal` | **as written** only — the rewrite escapes the braces, so every **rewritten** route (all of metrics, LogQL `label_replace`, and since issue #624 part 3a a LogQL line filter run in process and `\| regexp`) accepts these |
| A repeated capture-group name | `(?P<n>a)(?P<n>b)` | `duplicate capture group name` | **as written** and **rewritten** alike. The reference's vendored regex parser has no duplicate-name check at all; its `| regexp` PARSER has one of its own (`duplicate extracted label name 'n'`), so that single LogQL construct agrees and every other one does not |
| A `Cs` (surrogate) property class | `\p{Cs}` | `Unicode property value not found` | **as written** and **rewritten** alike. `Cs` IS a `unicode.Categories` key, so `unicodeTable` resolves it and the reference serves it (`\p{Cs}` is `200`, measured); the Rust crate has no surrogate class. Found by issue #400 Stage 2's corpus sweep, in none of that issue's original eighteen classes |
| A digit-leading capture name | `(?P<1n>a)`, `(?P<0>a)` | `invalid capture group character` | **as written** and **rewritten** alike. The reference's rule is `isValidCaptureName` = `[A-Za-z0-9_]+`, whose own comment says "Python rejects names starting with digits. We don't enforce either of those" (`vendor/github.com/grafana/regexp/syntax/parse.go:1261-1272 @ v3.7.4`); the Rust crate requires an XID start. Also found by that sweep. Its mirror image — a name carrying a byte OUTSIDE `[A-Za-z0-9_]`, e.g. `(?P<n.x>a)` — is a `400` there and is now a `400` here too |

ClickHouse's RE2 accepts every row above, so a predicate it compiles is answered. On logs that rarely helps: §9.1's plan-time validity check compiles every LogQL regex except `label_replace`'s as written, so these are rejected before reaching ClickHouse even when they would have been pushed down — measured, `{app="x"} |~ "a{bbb}c"` is a plan-time rejection here and a `200` on Loki 3.7.4. On metrics the outcome follows §9.1's row: a selector that reaches storage is answered, one served from the warm label cache compiles the rewrite.

#### The size boundary — `regex-compile-budget` (issue #291)

Separately from syntax, a pattern can be refused here for what compiling it would COST. Two limits do that, and they are ours rather than RE2's:

- the Rust `regex` crate's own **10 MiB compiled-program limit** (`CompiledTooBig`), which has been in force since the first release; and
- PulsusDB's **96 MiB compile-allocation cap** (issue #291), which bounds the memory spent PRODUCING the program. The crate's limit does not: it governs only the last of three compile phases, so a valid 100 KB pattern could allocate 887 MB and still be refused afterwards.

Both answer `400 bad_data`; the second's message is `expression too large`, the same wording class the reference uses at its own boundary (`ErrLarge`, `vendor/github.com/grafana/regexp/syntax/parse.go:47 @ v3.7.4`).

**The reference has a boundary here too, and ours is tighter.** Loki, Prometheus and Tempo all parse user regexes with Go's `regexp/syntax` — Loki and Prometheus through the vendored `github.com/grafana/regexp` fork, Tempo through `prometheus/model/labels.NewFastRegexMatcher`, which uses the same fork — and it caps `maxHeight = 1000`, `maxSize = 128<<20/40` instructions and `maxRunes = 128<<20/4` (`syntax/parse.go:93,102-103,122-123 @ v3.7.4`; Go's standard library carries the identical constants). Those are *per-limit* caps on a parse tree, and they admit a **128 MB** one. Adopting them would mean adopting the unboundedness this cap exists to remove, which is why our boundary is not theirs.

Measured against `grafana/loki:3.7.4` at the wire, both before and after the cap landed:

| Pattern | Reference | PulsusDB |
|---------|-----------|----------|
| `\p{L}`×200 (1,000 B) | `200`, 49 ms | `200` |
| `(?i)\p{L}`×1000 | `200`, 1.33 s | `400` |
| `\w`×20000 | `200`, 35 ms | `400` |
| `\w`×40000 | `200`, 62 ms | `400` |
| `\p{L}`×20000 | `200`, 2.31 s | `400` |
| `\p{L}\|…` alternation, 10,013 atoms | `200` | `200` — the last size we accept |
| `\p{L}\|…` alternation, 10,014 atoms | `200` | `400` `expression too large` — the band opens |
| `\p{L}\|…` alternation, 12,728 atoms | `200` — the last size it accepts | `400` |
| `\p{L}\|…` alternation, 12,729 atoms | `400` `error parsing regexp: expression too large` | `400` |
| `a`×130000 (a plain literal) | `200`, 34 ms | `200` — length alone never refuses |

The rows before `(?i)\p{L}`×1000 and from 12,729 atoms on are agreement; the middle is the divergence. Both alternation boundaries were bisected one atom at a time rather than projected — ours over the estimator, the reference's against the pinned container — so the residue can be named exactly: **the reference serves and we refuse over `\p{L}|…` alternations of 10,014 to 12,728 atoms, a band 2,715 atoms wide against the 12,728 it accepts.** Outside that band the two agree on this family. **We refuse nothing on length alone**: a literal is the cheapest shape there is, `a`×292624 still estimates under the cap, and the 131,071-byte query-text cap bites long before this one does.

Ledgered as `regex-compile-budget` in `docs/benchmarks/logs-differential-ledger.md`, with the cap itself pinned by `crates/pulsus-re2/tests/regex_compile_budget.rs`.

**Accepted limit — the cap is per compile, not per query (issue #291, remainder closed 2026-08-11 with no code change).** Both bounds above are charged on **one** pattern. Nothing bounds what a single query's patterns cost in aggregate, and the shape that shows it was measured: 1,000 line filters of 89 bytes each — 95,009 query bytes, comfortably inside the 131,071-byte text cap — allocate **5.24 GB over 5.9 s** while peak resident memory stays at **3.6 MB**, because each compiled pattern is dropped as soon as it has been validated. Every individual compile is small and well-behaved, so a per-compile cap is structurally incapable of seeing it. **The reference has nothing query-scoped here either** — its `maxHeight`/`maxSize`/`maxRunes` are per-limit caps on one parse tree, as cited above — so this is an availability question rather than an accept/reject divergence: one request buying seconds of work and gigabytes of churn. It is accepted because nobody writes a thousand line filters, and where untrusted users *can* send queries the answer is a query timeout and a rate limit at the front door, which are operator controls rather than engine work. **If it is ever wanted, build the cheap version**: one counter capping the number of compiled patterns per query, or their total pattern bytes — not a budget threaded through the nine compile sites, which was planned and deliberately abandoned. Reopen if untrusted query access enters the threat model.

**`[a--b]` and `\u{263A}` — the correction, and its closure.** Issue #246 corrected this paragraph in 2026-08-08: it had said `[a--b]` was rejected by PulsusDB *and* by the reference, so agreement, when in fact that held only on the **rewritten** routes. On every LogQL route that compiled a pattern **as written** — twelve of the thirteen — `{app=~"[a--b]"}` was a `200` here and a `400` there, because the Rust crate reads it as set difference (§9.2); only `label_replace`, which rewrites first, agreed. `\u{263A}` split the same way. **Issue #400 Stage 2 closed both** at the compile seams rather than by widening the rewrite, so the original sentence is true again — and it is true for a different reason, which is why the trail is kept: agreement now comes from a reject-only pre-check that reads the reference's own parser, not from `re2_pattern_to_rust`. The deferred pattern-rewrite work on #331/#336 must not be credited with either. Point by point in `crates/pulsus-read/tests/logql_regex_accept_matrix.rs`.

**String escapes in a LogQL pattern: one root cause, two divergences, both FIXED by issue #400 Stage 1 (2026-08-10) — with one deliberate residual.** A LogQL double-quoted string used to be lexed by a `scan_double_quoted` that knew `\n`, `\t` and `\r` and handled **everything else by dropping the backslash and keeping the character**. The reference's grammar knows a great deal more and rejects what it does not know: `prometheus/util/strutil.Unquote` (`vendor/github.com/prometheus/prometheus/util/strutil/quote.go:66-231 @ v3.7.4`), which Loki's lexer calls on every string token (`pkg/logql/syntax/lex.go:190-201`). PulsusDB now implements that grammar, so **the spelling you write means what it means there**: `\a \b \f \n \r \t \v \\ \"`, `\xHH` (two hex digits, a raw byte), `\NNN` (exactly three octal digits), `\uXXXX` and `\UXXXXXXXX` — and anything else is a `400` with the offending escape named.

Three consequences worth knowing, each measured against the pinned v3.7.4 reference:

- **`\xHH` and `\NNN` are BYTES, so consecutive escapes compose.** `"\xc3\xa9"` is the single character `é`, not two characters.
- **A `\u`/`\U` surrogate decodes to U+FFFD** rather than being refused, because the reference's `utf8.EncodeRune` writes `RuneError` for an invalid rune. `"\ud800"` is a pattern for U+FFFD.
- **A backtick raw string still takes no escapes at all** (`quote.go:76-81`), which is why `` `\d+` `` remains the portable way to spell a regex class in LogQL. So does `"\\d+"`.

**What this changed for a user, and it is the reason the issue was raised.** Before the fix, `{app=~"\101"}` selected the stream whose `app` label is the literal text `101`, where the reference selects the stream whose `app` is `A` (Go octal for `A`). Both systems answered `200`, neither reported anything, and the two selections are **disjoint** — a query silently reading a different part of the store. `\x41`, `\u0041` and `\U00000041` had the same shape. The lines each escape now selects are pinned by `crates/pulsus-read/tests/logqltest/corpus/b24_string_escapes.test`, captured from the pinned container, and the decoded values byte by byte by `crates/pulsus-logql/tests/string_escapes.rs`.

**The other half was an accept-surface divergence and is also closed.** `\d`, `\w`, `\s`, `\0`, `\q` and `\'` are escapes the reference's string grammar does not define, so it answers `400 parse error at line 1, col N: invalid char escape` at its LEXER — before any regex parser, and therefore at every construct rather than at particular positions. PulsusDB used to accept them all and compile the backslash-stripped text (`d+`, `0`, `q`). It now refuses them. **The status is what is claimed, not the message text** (owner ruling on issue #246); ours names the escape and its byte offset.

**The one residual, and it is a deliberate narrowing rather than a leftover.** A literal whose decoded BYTES are not valid UTF-8 — reachable only through a lone `\xHH`/`\NNN` escape above `0x7F`, canonically `"\xff"` — is a `400` here at every position. The reference refuses it too wherever the pattern reaches its regex parser (the line filter, `| regexp`, `label_replace`, both `variants(...)` positions), but SERVES it at the five `NewFastRegexMatcher` sites — the selector, both label filters, `drop` and `keep` — which short-circuit a plain literal before parsing it. **At those five it answers `200` and nothing**, and it can only ever answer nothing here: every mounted ingest route materialises a line body and a label value into a Rust `String` (`crates/pulsus-write/src/protocols/otlp_logs.rs:37-55`), so no line and no label value in this store can contain an invalid-UTF-8 byte to match. You get an error where the reference gives you an empty result. Ledgered as `logql-string-escape-non-utf8`; TraceQL carries the identical ruling, and refuses `"\xc3\xa9"` as well, which LogQL does not.

**What is NOT closed by this.** The escape grammar is the STRING literal's. A backslash that survives into the REGEX — `\\u{263A}` written in a double-quoted string, or `\u{263A}` in a backtick one — is a regex-dialect question, and it is issue #400 **Stage 2** that closed it: that spelling is now a `400` here as it is there. What neither stage closed is §9.2's wrong-rows family — the class-algebra constructs and the `[X--Y]` shapes with `X <= 0x2D` — where both stores answer `200` and return different lines. That family is now an **accepted divergence** rather than an open defect; the ruling and the measurement are the next block.

**The class-algebra family — an accepted divergence, not a defect (issue #400, owner ruling 2026-08-12).** Eight patterns are accepted by **both** engines and read differently by each, so at §9.1's **as written** positions the same filter selects different lines with **no error on either side**:

```
[a&&b]   [a~~b]   [a[b]]   [[a][b]]   [\w&&\d]   [!--b]   [+--b]   [ --a]
```

The mechanism is §9.2's table, and it is one sentence: the Rust `regex` crate reads `&&`, `~~` and `--` inside a character class as **set operations** and `[…]` inside a class as a **nested class**, while RE2 has neither — its class parser recognises only `[:name:]`, `\p{…}` and a Perl class escape as structured members, so `&`, `~` and `[` are ordinary characters and `X-Y` is the only operator it has (`vendor/github.com/grafana/regexp/syntax/parse.go:1736-1825 @ grafana/loki v3.7.4 b318f282`; the fall-through to "single character or simple range" is `:1793`, the `hi < lo` rejection that makes `[a--b]` an error and `[!--b]` a valid `!`..`-` range is `:1806`). The consequence, measured 2026-08-12 against the pinned container over one line per subject:

```
{app="x"} | decolorize |~ "[a&&b]"
  reference: matches lines containing a, & or b
  PulsusDB:  matches nothing
```

The same shape holds for the other seven: `[\w&&\d]` matches every word character and `&` there (it is the union `[0-9A-Za-z_&]`) and only the digits here; `[!--b]` matches `! " # $ % & ' ( ) * + , -` and `b` there and only `!` here; `[a[b]]` matches an `a`, `[` or `b` followed by a literal `]` there, and an `a` or `b` anywhere here.

**Only the positions §9.1 marks as written are affected** — a parsed-label filter and `drop`/`keep`, plus `label_replace`. A line filter after a `line_format` or with an `ip(…)` alternative, and `| regexp`, were on this list until issue #624 part 3a, which compiles them rewritten: the measured example above, whose `| decolorize` cleared the pushdown so the filter ran in process, is a 2026-08-12 measurement of that earlier state, and the same query now agrees with the reference. Where the filter sits directly on the selector it is evaluated by ClickHouse's `match()`, which is RE2 itself and answers exactly as the reference does — measured subject for subject on ClickHouse 26.3.17.110, its hit set is identical to the reference's for all eight patterns.

**Why it is not fixed, and why that is a judgement rather than a finding.** The owner ruled on 2026-08-12 that the family stays as it is: writing `&&`, `~~` or a nested class inside a log-filter regex is not something a Grafana user does by accident, nobody has hit it, and while the fix is small the review cycle around it is not. It is recorded rather than closed because a silent difference in returned lines is exactly the kind of thing you cannot debug without being told it exists. If a class-algebra pattern gives you results you did not expect, spell the class out — `[ab&]` for `[a&&b]`, `[0-9A-Za-z_&]` for `[\w&&\d]` — which both engines read the same way. Ledgered as `logql-class-algebra-wrong-rows` in `docs/benchmarks/logs-differential-ledger.md`, with both sides' full selections and the subjects they were measured over.


### 9.5 How this was measured, and what is not covered

The tables above were produced by compiling each pattern against four engines and crossing the verdicts: Go's `regexp` run locally (**go1.25.5**, the toolchain on the machine that did the extraction — **the reference's own toolchain is `go1.26.5`**, declared at `go.mod:3 @ b318f282`, and the local one is named only so the extraction is reproducible), the digest-pinned `grafana/loki:3.7.4` oracle at the wire (`|~` and `{app=~…}`, accept = `2xx`, reject = `400`), ClickHouse 26.3.17.110's RE2, and the Rust `regex` crate 1.13.0 as PulsusDB compiles it. Go's `regexp` is the oracle of record because it can be run over the whole corpus; the container was probed on 26 patterns spanning most of the classes above, and agreed with Go on all 26, which is what licenses using Go in its place for the classes not probed at the wire. **The two toolchains were also measured to agree on the one set where a version difference would show** (issue #400 Stage 2): all 202 names `unicodeTable` accepts, extracted from the local go1.25.5 `unicode` package, were put to the go1.26.5 container individually — **202 accepted, 0 rejected** — and 23 names outside it (eleven Unicode-16/17 scripts such as `Garay`, and twelve PCRE-ish or case-variant spellings such as `Alphabetic`, `Assigned`, `Lc`) were each a `400`. Go and ClickHouse's RE2 agreed on everything except `\C`, which C++ RE2 accepts as "any byte" and Go rejects (PulsusDB rejects it, matching the reference).

**Re-measured on the ClickHouse version move (issue #376), and nothing moved.** The tables above were originally crossed against ClickHouse 24.8.14.39; the supported floor is now 26.3 LTS, so the ClickHouse-evaluated verdicts were re-taken on `26.3.17.110` and crossed against `24.8.14.39` construct by construct — the 26 constructs §9.2/§9.3/§9.4 name, each as `SELECT match(<subject>, <pattern>)` against both servers. **Every verdict is identical on the two versions**, accept and reject alike, including the `\C` disagreement above (`match('a', '\C')` is `1` on both, so C++ RE2 still accepts it as "any byte" where Go rejects it), the `a{1000}` accept / `a{1001}` reject boundary, `\p{L}` accept / `\p{Word}` and `\p{Alphabetic}` reject, and the `[a&&b]`/`[a~~b]`/`[a[b]]`/`[a--b]`/`[[:foo:]]` class readings. The four live crossings were re-run green against 26.3 in the same commit (`re2_screen_differential`, `logql_regex_accept_matrix`, `traces_regex_seal`, `accept_surface_wire`, plus the Tempo-backed `compare_value_differential`), which is what licenses re-attributing the version rather than only re-labelling it.

One ClickHouse regex behaviour DID move on that upgrade, and it is not in these tables because it was never a dialect difference: `OptimizedRegularExpression`'s required-substring analysis used to mis-read a `(?…)` flag-group head carrying no `i`, so `match('xaby', '(?s:ab)')` answered `0` on 24.8.14.39 where RE2 matches. That is fixed on 26.3.17.110 — all 28 recorded forms now agree with RE2. It is a ClickHouse defect. Issue #331 added the workaround and is closed; the workaround is still rendered, so no pattern's meaning changes for a user either way.

Stated gaps:

- The lists are **not proved exhaustive.** They come from the 4,315-pattern differential corpus plus targeted probes of every construct where the two grammars are known to differ; a construct in neither is not covered by anything above.
- **For LogQL, one narrower claim IS proved** (issue #246), and it is a claim about the reference's error taxonomy rather than about patterns. Of the sixteen `ErrorCode` constants the reference's vendored regex parser declares (`vendor/github.com/grafana/regexp/syntax/parse.go:28-48 @ v3.7.4`), **fourteen are raised by a named pattern** in `crates/pulsus-read/tests/logql_regex_accept_matrix.rs`, each tied to the container's own captured error body and re-put to the container by the live leg. The two that are not — `ErrInternalError` and `ErrInvalidCharClass` — are **declared and never raised anywhere in that package**, which is a statement about the source rather than the result of a probe; the live leg additionally fails if either is ever observed on the wire. The test fails if a code has neither. **This does not make the PATTERN set closed** — a taxonomy is not a grammar, and the classes above are still the ones we found rather than all the ones that exist.
- Two of those fourteen were briefly recorded as *unreachable*, and the mistake is worth naming because its shape recurs. `ErrInvalidUTF8` was excused on a probe that put a **raw** `%FF` byte in the `query=` parameter, which the LogQL scanner refuses first (`pkg/logql/syntax/query_scanner.go:264 @ v3.7.4`) — but the string **escape** `"\xff"` reaches the regex parser normally, and `{app="x"} |~ "\xff"` is a `400 … invalid UTF-8` (only the `NewFastRegexMatcher` sites — the selector, label filters, `drop`/`keep` — serve it, because they short-circuit a plain literal before parsing it). `ErrLarge` was excused on a probe of a *nested* repeat, which the repeat-product cap pre-empts (`repeatIsValid(re, 1000)`, `parse.go:434-437`) — but 4,000 copies of `a{999}`, 24,000 characters, reaches `maxSize`, which is `128<<20 / instSize` with `instSize = 40` = **3,355,443** instructions (the 33,554,432 quoted at the time is `maxRunes`, a different limit). **An unreachability claim is a claim about every route into a rule, so the probe's domain has to be the claim's domain.**
- ClickHouse's `match()` short-circuits some patterns to a plain substring search before compiling them, so a handful of syntactically invalid patterns (`x)(y`, `a\`) are neither rejected nor matched as regexes there. PulsusDB rejects both in process, matching the reference, so no query is known to reach that behaviour; it is recorded because it means ClickHouse is not, by itself, a complete acceptance oracle.
- Whether the reference's *error text* matches PulsusDB's is out of scope here: only accept-versus-reject is claimed. That is now an **owner ruling** rather than a convenience (issue #246, 2026-07-26 and 2026-08-08): the prose is not reproduced, no translation table exists, and two measurements license it — nothing branches on the text (the reference's own four non-vendor occurrences of `error parsing regexp` are all in its `_test.go` files), and byte parity is structurally unreachable without porting Go's parser, which was refused on #331, because Go quotes the offending **sub-token** rather than the pattern and `label_replace` quotes the anchored form where every other site quotes the bare one. What IS claimed and pinned is the **status**: `400` on both sides at every one of the 810 points that fixture probes. Ledgered as `logql-error-envelope` (the wording) and `logql-regex-accept-surface-divergence` (the decisions), docs/benchmarks/logs-differential-ledger.md.

## 10. Identifiers in a LogQL query

An **identifier** is the bare word a LogQL query uses for a label name: `{éx="m"}`, `| logfmt éx="b"`, `| json éx="b"`, `| label_format éx=ax`, `| drop éx`, `| unwrap éx`, `| éx > 1s`, `sum by (éx)`. PulsusDB accepts the same rune set for all of them, and that rune set is **not** ASCII-only.

Everything below was measured against the digest-pinned `grafana/loki:3.7.4` oracle (`.github/workflows/ci.yml`; the container's own `/loki/api/v1/status/buildinfo` reports `3.7.4` / `b318f282`) and is replayed on every CI run by `crates/pulsus-logql/tests/identifier_charset.rs`.

### 10.1 The rule, and where it comes from

An identifier is:

- **first rune:** `_`, or any rune in Unicode general category **`L`** (letter);
- **every later rune:** `_`, any rune in **`L`**, or any rune in general category **`Nd`** (decimal digit).

That is the reference's rule verbatim. Loki v3.7.4 builds its LogQL scanner on a vendored Go `text/scanner` and never assigns `IsIdentRune` (`pkg/logql/syntax/query_scanner.go:157` declares the hook, `:339-340` is its only use, and it is never set anywhere in the tree), so `text/scanner`'s default predicate applies unchanged:

```go
// pkg/logql/syntax/query_scanner.go:338-343 @ v3.7.4
return ch == '_' || unicode.IsLetter(ch) || unicode.IsDigit(ch) && i > 0
```

The leading rune goes through the same predicate at `i == 0` (`:675`), which is why a decimal digit may not lead.

### 10.2 The boundary — narrower than "non-ASCII is allowed"

The rule is **general category `L` and `Nd` only**. Three classes of rune that are commonly assumed to be letters or digits are not identifier runes, and PulsusDB refuses them exactly as the reference does:

| Spelling | Category | PulsusDB | Reference |
|---|---|---|---|
| `\| drop éx`, `\| drop 日本語`, `\| drop ʰx`, `\| drop ǅx` | `L` (Ll/Lo/Lm/Lt) | accept | `200` |
| `\| drop x٣`, `\| drop x३` | `Nd`, non-leading | accept | `200` |
| `\| drop ٣x`, `\| drop 3x` | `Nd`, leading | reject | `400` |
| `\| drop का` (U+0915 U+093E), `\| drop e\u{301}x` | `Mc` / `Mn` combining mark | reject | `400` |
| `\| drop xⅧ` (U+2167) | `Nl` letter-number | reject | `400` |
| `\| drop x½`, `\| drop x³` | `No` other-number | reject | `400` |
| `\| drop x🙂`, `\| drop x\u{200d}y`, `\| drop x\u{e000}`, `\| drop x\u{378}` | `So` / `Cf` / `Co` / `Cn` | reject | `400` |

No Rust standard-library predicate is this rule, which is why PulsusDB carries generated general-category tables rather than calling one: `char::is_alphabetic` covers 147,421 code points against Go's `L` 136,104 (it is true for U+093E and U+2167), and `char::is_numeric` covers 1,924 against Go's `Nd` 680 (true for U+00BD).

**Keywords fold with Go's simple case mapping, not with ASCII lowercasing.** The reference resolves a keyword by lowercasing the scanned token at lex time (`pkg/logql/syntax/lex.go:226`), and exactly two non-ASCII identifier runes lower to an ASCII letter — U+0130 `İ` → `i` and U+212A `K` (KELVIN SIGN) → `k`, enumerated over the whole code space. So `| <U+212A>EEP ax` is the `keep` stage here as it is there, and `| logfmt | addr = İP("1.2.3.4")` is the `ip` filter.

**Unicode version.** PulsusDB's tables are Unicode **16.0.0**; the reference's Go runtime is **15.0.0**. Measured across the whole code space, the difference is a strict one-directional superset — **+4,924** code points in `L` and **+80** in `Nd` here that are not there, and **zero** in the other direction — so no identifier the reference accepts is refused by PulsusDB. All of the extra code points are unassigned in Unicode 15.0. A committed 15.0.0 baseline (`crates/pulsus-logql/tests/unicode15/go-1.25.5-general-categories.txt`) makes that a test rather than a remembered measurement: it fails if the skew ever becomes two-directional.

### 10.3 Two positions PulsusDB serves and the reference does not

The reference tokenises a non-ASCII identifier at **every** position its grammar has (every production carrying `IDENTIFIER` in `pkg/logql/syntax/syntax.y`; the eighteen probed positions are enumerated in `crates/pulsus-logql/tests/identifier_charset.rs`), and then fails to serve two of them for reasons below its own lexer. PulsusDB serves both.

- **`{éx="m"}` — the reference answers `400`.** Its query-frontend re-serialises the parsed AST, and vendored Prometheus `labels.Matcher.String()` quotes any name outside `[A-Za-z_][A-Za-z0-9_]*` (`vendor/github.com/prometheus/prometheus/model/labels/matcher.go:81-104`, `shouldQuoteName` at `:97-104`), producing `{"éx"="m"}` — a form LogQL's own grammar has no production for. The proof that this is the round trip and not the lexer: `{"éx"="m"}` returns the byte-identical error at the identical column, `parse error at line 1, col 2: syntax error: unexpected STRING, expecting IDENTIFIER or }`.
- **`{app="x"} | éx="v"` — the reference does not answer at all.** The same re-serialisation, but here the rewritten query reaches the querier and `500`s, and the frontend retries it. Measured on the pinned container: the first probe returned `500` after 28.1 s; four further probes returned no HTTP status at all (`curl` exit 52, *Empty reply from server*) after 37.4, 37.5, 39.0 and 37.4 s. The container log shows `code=Code(500)` on `try=0` … `try=4` and then `(500) 37.39s Response: "failed to enqueue request"`.

Both are the reference's own defects, so reproducing them would not be parity — and the second one is a ~40 s hang PulsusDB would never reproduce anyway. Both are recorded in `docs/benchmarks/logs-differential-ledger.md` under `lexer-identifier-charset` and censused in `crates/pulsus-logql/tests/case_folding.rs`.

One further reference behaviour that "serves" must not paper over: with a **matching** stream, `{app="x"} | logfmt éx="b"` and `{app="x"} | label_format éx="y"` are a `500` there — `could not write JSON response: 1:75: parse error: unexpected character inside braces: 'é'` — because the response encoder re-parses the rendered label set. PulsusDB returns the label. The extraction destination keeps its bytes on both sides: the reference validates the identifier rather than sanitizing it (`pkg/logql/log/parser.go:518`), and over the line `ax=7 bx=8`, `sum by (éx) (count_over_time({…} | logfmt éx="ax" [1m]))` returns a series labelled `éx` there while `sum by (_x) (…)` returns none.

### 10.4 What is still stricter here

Keyword resolution. The reference resolves keywords at **lex** time, so a keyword spelling can never be an identifier payload there: `| drop json`, `| drop by`, `| drop ignoring`, `| drop KEEP` and `sum by (ignoring)` are all `400`, as is `| drop İgnoring` (U+0130 folds to `ignoring`). PulsusDB resolves keywords only at grammar positions that expect one, so it accepts all of them. This is an over-acceptance — a query that works here would fail against the reference, never the reverse — and it is recorded on issue #392, which stays open for it.

---

## 11. Cost API (CostQL)

Issue #1043. A bill source is registered with the files it will deliver, and listed; a bill is created as an import, sent in parts, committed, checked and then published: from that moment it counts, in place of the bill that its scope had before. PromQL queries ask what something costs by a cost name: §3.9.

```
POST /api/v1/cost/sources                                          register a source
GET  /api/v1/cost/sources                                          list the tenant's sources
PUT  /api/v1/cost/sources/{source_id}/manifests/{mapping_version}  register a manifest
POST /api/v1/cost/sources/{source_id}/imports                      create an import
PUT  /api/v1/cost/imports/{import_id}/parts/{part}                 send a part of it
POST /api/v1/cost/imports/{import_id}/commit                       say that it is whole
GET  /api/v1/cost/imports/{import_id}                              see how it stands
POST /api/v1/cost/imports/{import_id}/replay                       try again to publish it
```

The routes are mounted in the modes `all` and `writer`. They need CostQL's tables: set `PULSUS_COST_RETENTION_MONTHS` and `PULSUS_COST_REVISION_RETENTION_DAYS` when the database is first created ([configuration.md §7](configuration.md)). Bodies, but for a part's, are JSON of at most 1 MiB, whatever `Content-Type` says. `X-Scope-OrgID` names the tenant, as on every route.

**A field is accepted or refused, never stored without effect.** A body refused for what is in it, a `4xx`, is not stored. After a `503` it may have been, or may be a little later, when the servers could not all confirm it: send the same again.

**A repeat of a registration or a manifest is safe without a key of its own.** The same ID with the same content changes nothing and is answered as the first time; other content is `409`. A repeated create has its own rule (§11.4). Two bodies have the same content when their RFC 8785 forms are equal: the order of keys, spacing and `1.0` for `1` do not matter. A field left out and the same field given are different content. An `Idempotency-Key` header is ignored.

After the loss of a ClickHouse server these routes can for a time answer from an older state; [configuration.md, Consistency](configuration.md#consistency) says when, and how to rule it out.

### 11.1 `POST /api/v1/cost/sources`

```json
{"source_id": "gcp-main",
 "account_scope": ["01AB-23CD"],
 "expected_coverage": {"datasets": ["CostAndUsage"], "within_hours": 24}}
```

| Field | | Rule |
|---|---|---|
| `source_id` | required | 1 to 150 letters, digits, `_`, `.` or `-` |
| `account_scope` | required | a list of one or more non-empty texts, none twice: the billing accounts whose bills the source sends, spelled as `BillingAccountId` spells them. A line of another account is a fault |
| `expected_coverage` | required | exactly `datasets`, by §11.3's rule, and `within_hours`, a whole number from 1 to 8760: how long after an hour its charges are expected. This is the export delay of a manifest without `time` (§11.3) |
| `retention_class`, `failure_notifications`, `filter` | refused | not accepted yet |
| `credentials` | refused | PulsusDB holds no cloud credential |
| any other | refused | `<name>: unknown field` |

`201` for a new source and `200` for the same again, both with the fields that were sent, in the order above, and `registered_at`; `409` for the same `source_id` with other content. A registration cannot be changed.

### 11.2 `GET /api/v1/cost/sources`

```json
{"sources": [{"source_id": "gcp-main", "account_scope": ["01AB-23CD"],
              "expected_coverage": {"datasets": ["CostAndUsage"], "within_hours": 24},
              "registered_at": "2026-11-16T09:00:00.000Z",
              "mapping_versions": [1, 2],
              "manifest": {"mapping_version": 2, "focus_version": "1.5", "datasets": ["CostAndUsage"], "sequence_elements": ["export_time_us"]},
              "health": {"import_state": "published", "import_id": "96706d82b78edc3e371f0c0057581a63-1", "last_publication_at": "2026-11-16T09:04:11.512Z"}}]}
```

The tenant's own sources, by `source_id`. `manifest` is the newest, or `null`. `health.import_state` is the state of the source's newest import by the time of its create (§11.7), `none` without one; a validation does not count, nor does a create that left no import. It is `published` also where a later publication has replaced that import. `import_id` is the ID of that newest import, `null` without one. `last_publication_at` is when the source last had a bill published, `null` before the first.

### 11.3 `PUT /api/v1/cost/sources/{source_id}/manifests/{mapping_version}`

A manifest says what the source's files hold.

| Field | | Rule |
|---|---|---|
| `mapping_version` | required | a whole number from 0 to 9007199254740991, equal to the path's |
| `focus_version` | required | `1.0`, `1.1`, `1.2`, `1.3`, `1.4` or `1.5`, as a text |
| `datasets` | required | `["CostAndUsage"]`. The other datasets of FOCUS are not accepted yet |
| `sequence_elements` | required | a list of non-empty texts, none twice; empty when the source has no sequence |
| `correction_style` | optional | `replacement`, also when it is left out. `delta` and `ledger` are not accepted yet |
| `connector`, `connector_version` | optional | a non-empty text each |
| `providers` | optional | a list of non-empty texts, none twice: the `ServiceProviderName` values its lines can carry |
| `other_providers` | optional | `true` or `false`: whether lines can carry others besides |
| `scope_keys` | optional | a list of non-empty texts, none twice: a name for each element of a delivery's scope, in order. Some names have a meaning, below |
| `time` | optional | `{"granularity": "hour", "export_delay_hours": 24}`, both required: whether the source is complete by the `day` or by the `hour`, and how many hours after an hour its charges are in the export, a whole number from 0 to 8760. Without `time` it is `day`, and the registration's `within_hours` |
| `unsupplied` | optional | the lines on which the provider leaves a column without a value, below |
| `resource_id` | optional | how far a resource's identifier reaches: `{"unique": true}`, or `{"within": […]}` with one or more of `BillingAccountId`, `SubAccountId`, `RegionId`, `AvailabilityZone`, in this order |
| `conditions` | optional | a list of condition IDs of FOCUS 1.5, none twice, and only with `focus_version` `1.5`: what holds for the provider, below |
| `dataset_instance`, `columns`, `extensions`, `delivery_mechanism`, `financial_evidence`, `resources`, `features`, `quantity_tiers` | refused | not accepted yet |
| any other | refused | `<name>: unknown field` |

| A name in `scope_keys` | What the element says |
|---|---|
| `BillingAccountId` | the billing account that the delivery is for, one of the source's `account_scope`. Without this name each delivery is for all of them |
| `invoice_month`, `BillingPeriodStart` | the bill that it is for |
| `ChargePeriodStart` | with one of the two above, the day, as `2026-11-15`: the source is then **sent by day** (§11.4), and answers say up to when its costs are complete (§3.9) |

`unsupplied` is a list of `{"column": …, "rows": [[condition, …], …]}`. `column` is `ListCost`, `ContractedCost`, `ServiceName`, `ServiceProviderName` or `InvoiceIssuerName`, each at most once. A line is meant when every condition of one list in `rows` holds. A condition's `column` is a text column of Cost and Usage in the manifest's FOCUS version, or a name that begins `x_`, and its `is` takes:

| `is` | Exactly |
|---|---|
| `=`, `!=` | one more field: `value`, a text, or `other_column`, a column by the same rule |
| `in` | one more field: `values`, one or more texts |
| `null`, `not null` | no other field |

FOCUS 1.5 asks for some columns only under conditions, as for `PrincipalId` under `IncludesRequesterAttribution`. A column whose level is Conditional has to be in every file when all its conditions are declared; `ResourceType` alone has two, `IncludesProvisionedResources` and `IncludesResourceTypeAssignment`. Without the declaration it may be left out, and a Recommended column may always be.

`201` with `{"mapping_version":1}` for the source's first manifest or a version above its newest; `200` with the same body for the newest again; `409` for the newest with other content and for a version below it. Two higher versions sent at the same moment may both be registered.

A later manifest cannot change `scope_keys` or the granularity, and can only add providers; that `unsupplied` names `ServiceProviderName` has to stay too. Anything else is `409` (§11.9). To change them, register a new source. Do not send a cost again that the old source has sent: both would count. The old source keeps its cutoff, and totals that it can be in stop there; a filter on the account or the provider leaves it out.

### 11.4 `POST /api/v1/cost/sources/{source_id}/imports`

With this manifest, sent to `PUT /api/v1/cost/sources/gcp-main/manifests/1`, a source is sent by day:

```json
{"mapping_version": 1, "focus_version": "1.5", "datasets": ["CostAndUsage"],
 "sequence_elements": ["mapping_version", "export_time_us", "row_count"],
 "scope_keys": ["BillingAccountId", "invoice_month", "ChargePeriodStart"],
 "time": {"granularity": "hour", "export_delay_hours": 24}}
```

Its create for 15 November:

```json
{"delivery_id": "3eebbf68f4876d22ef9499b16d159ab54851af0b7d8ba0a70dffd5fa1dcc1687",
 "dataset": "CostAndUsage", "scope": ["01AB-23CD", "202611", "2026-11-15"],
 "source_read_at": "2026-11-15T16:05:00Z",
 "correction_style": "replacement", "sequence": [1, 1794758400000000, 4200],
 "mapping_version": 1, "focus_version": "1.5", "format": "parquet",
 "rows_per_part": 1000000, "part_count": 1, "row_count": 5,
 "content_hash": "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e",
 "control_totals": {"USD": {"billed": "11.691500000000", "effective": "18.891500000000"}}}
```

| Field | | Rule |
|---|---|---|
| `delivery_id` | required | 1 to 256 printable ASCII characters. It names the delivery within its source |
| `dataset` | required | `CostAndUsage` |
| `scope` | required | a list of non-empty texts; as many as the manifest's `scope_keys`, when it has them. The element that is the account is one of the source's `account_scope`, and the one that is the day is a date, `2026-11-15` |
| `source_read_at` | for a source sent by day | when you began to look for what is new in the provider's export, in UTC: `2026-12-02T06:05:00Z`. Required for a source that is sent by day, and refused for any other |
| `correction_style` | required | `replacement` |
| `sequence` | required | a list of whole numbers from 0 to 9007199254740991, as many as the manifest's `sequence_elements` |
| `mapping_version` | required | a registered version of the source's manifest |
| `focus_version` | required | the manifest's |
| `format` | required | `parquet` |
| `rows_per_part` | required | a whole number from 1 to 1000000 |
| `row_count` | required | a whole number from 0 to 9007199254740991: the lines of the whole delivery |
| `part_count` | required | `row_count` / `rows_per_part`, rounded up |
| `content_hash` | required | 64 lowercase hex digits: the SHA-256 of all line digests in order, below |
| `control_totals` | required | for each currency the sums `billed` and `effective`, each a decimal text with at most 26 whole digits and 12 places; `{}` is allowed |
| `validate_only` | optional | `true`: the lines are checked and never stored. The source has to exist, the manifest need not be registered |
| `manifest` | with `validate_only` | a manifest, by §11.3's rules; its `mapping_version` is the create's |
| `source_failure` | refused | not accepted yet |
| any other | refused | `<name>: unknown field` |

A line's digest is the SHA-256 of its text, which is the RFC 8785 array of its values over the delivered columns in byte order of their names, and a line feed. A decimal is a text with exactly 12 places, `"10.500000000000"`; a time `"2026-11-15T10:00:00.000000Z"`; a text as it is; a null `null`.

| The create | Answer |
|---|---|
| A delivery ID new to the source | `201`, the import (§11.7), `receiving` |
| The same, under a mapping version below the source's newest, or earlier than the bill that is published for its scope, below | `409`, the import, `quarantined`, `reason` `stale_sequence`. It takes no part |
| The same, with the sequence of the bill that is published for its scope | `409`, the import, `quarantined`, `reason` `sequence_conflict`, whatever its content |
| A delivery ID the source holds, with the same `content_hash` | `200`, the import as it stands: its own `rows_per_part`, its own `source_read_at` and the parts it holds. This is how a sender goes on after a stop |
| The same, with another `content_hash` | `409`, an import answer with `import_id` `null` and `reason` `sequence_conflict`. The import that is held stands |
| The same content again, when the import has expired | as a new delivery, under the next attempt |

**Which bill of a scope counts.** A scope is the source, the dataset and the texts of `scope`. Its bill is the one that was published last, and a bill is published only if it is later than that one. Where the manifest has `sequence_elements`, the one with the higher `sequence` is later: the first element that differs decides, as a number, so `[1, 5, 10]` is later than `[1, 5, 9]`. A sequence of another length, which only a newer manifest can bring, is later too. Where the manifest has none, the bill whose create came later is. This is asked at the create and again when the bill is published, since another may have been published between the two. A validation is never compared.

A validation is the same import again when its source, dataset, scope, sequence, manifest and `content_hash` are; its `delivery_id` does not count.

**Sending by day.** With `ChargePeriodStart` and `invoice_month` (or `BillingPeriodStart`) in `scope_keys`, costs are shown as they come, and each answer says so, until every account has caught up and the source has a complete day; from then on up to the time they are complete. An account has caught up once you have sent the day that holds the time of sending less the export delay, or a later one. Every account needs a delivery for every day. The day is written `2026-11-15`, and every line belongs to the scope's account and to that UTC day.

- **Send one for a day without charges too**, also for the running day: `row_count` 0, `part_count` 0, `control_totals` `{}`, no part, and commit it. From then on no later cost is shown until it comes.
- **A day on which one bill ends and the next begins needs a delivery under each**, without lines if it has no charges there. For a bill that ends at midnight US Pacific time this is the first of every month.
- **Send the oldest day first, and nothing of an account's later days until everything for the earlier ones is published.** If a delivery fails, the later days wait for it.
- **Say in `source_read_at` when you began to look for what is new in the provider's export**, not when you send: `2026-12-02T06:05:00Z`. For a file, up to when that has the export. What that had by then for the account's earlier days must be published first. A delivery that waited keeps its time.
- **Never send an older reading of a scope after a newer one**, as when old files are loaded again: PulsusDB does not compare the times. If the manifest names `sequence_elements`, a delivery whose `sequence` is lower than that of the scope's published one is refused, 409 `stale_sequence`. A source without a sequence has to write `[]` for both, and the last to arrive counts.
- Begin with the oldest day you will send. Send no delivery without lines for a day before your first whole one, or under a bill that did not run on the day, except to take charges back.

**Otherwise**, costs are shown as they come, and each answer says that they can be incomplete.

**For both.** Write a scope the same way every time: `202611` and `2026-11` are two deliveries, and their costs add up. Send an account's costs from one source only, and keep its `source_id`.

### 11.5 `PUT /api/v1/cost/imports/{import_id}/parts/{part}`

The body is one Parquet file, uncompressed or compressed with Snappy, of at most 2 GiB. `X-Pulsus-Part-SHA256` is its SHA-256 as 64 lowercase hex digits. Part `n` holds the lines (`n` − 1) × `rows_per_part` + 1 to `n` × `rows_per_part`, the last part those that are left.

`200` with `{"part":1}` when the part is held, now or already. **That says the bytes arrived, not that the lines are good**: a part with a fault is held too, and the import names the fault at once, since the same bytes sent again would have it again. `409` when the part is held with another SHA-256: a part with a fault cannot be replaced, and the corrected bill is sent as a new delivery.

| A column of the file | |
|---|---|
| a column of Cost and Usage in the import's FOCUS version | text: `STRING`, `JSON` or `ENUM`; a decimal: `DECIMAL` of any precision and scale; a time: `TIMESTAMP`, adjusted to UTC, in milli-, micro- or nanoseconds |
| a name that begins `x_` | text |
| any other | a fault |

Each fault has a `check`. `row_ordinal` is the line's number in the whole delivery, and 0 for the file; `column` is empty when it is no column's.

| `check` | Fault |
|---|---|
| `format` | not a Parquet file, cut short, with other lines than its footer says, compressed in another way, or text that is not UTF-8. The file is read no further |
| `unknown_column`, `repeated_column`, `column_type` | a column that is none of the above, a name twice, or another type |
| `missing_column` | a Mandatory column of the FOCUS version is not in the file |
| `conditional_column` | 1.5: a column that the manifest's `conditions` ask for is not in the file |
| `not_null` | a Mandatory column that may not be null is null. `ServiceName`, `ServiceProviderName` (before FOCUS 1.3 `ProviderName`) and `InvoiceIssuerName` may be on the lines that the manifest's `unsupplied` names for them. For `ListCost` and `ContractedCost` that list is about a delivered 0, and a null stays a fault |
| `account_scope` | `BillingAccountId` is none of the source's `account_scope` |
| `json_shape` | 1.5: a JSON column's value is not JSON, `RequesterDetails` is not a list of objects that each have `key` and `value`, or `SkuPriceDetails` is not an object |
| `allowed_value` | 1.5: in `SkuPriceDetails`, `TokenDirection` is not `Input` or `Output`, or `TokenCacheAction` is not `Uncached`, `Read`, `Write` or `Other`. Both may be left out |
| `allocated_service` | 1.5: `AllocatedMethodId` has a value and `AllocatedServiceName` has none |
| `commitment_billed` | `CommitmentDiscountStatus` is `Used` or `Unused` and `BilledCost` is not 0 |
| `PRECISION_LOSS` | a decimal with more than 26 whole digits or a digit past the 12th place, or a time with a part of a second |
| `time_range` | a time before 1970-01-01T00:00:00Z or after 2106-02-07T06:28:15Z |
| `row_count` | another number of lines than this part has |
| `too_large` | more than PulsusDB holds in memory: over 256 MiB at a time of the unfolded pages, dictionaries and footer of the file, which is then read no further; over 32 MiB of text on one line; or over 1,000 different values of `BillingCurrency` in the part, or one of over 1,000 bytes |

This route has no request deadline, since a body may take longer than that to arrive. It answers `503` instead when no byte came for 60 s, when the body is not whole an hour after the request began, and when the part is not stored 110 s after its last byte. What the disk takes counts in both. After any `503` the same part may be sent again. `PULSUS_DELIVERY_TENANT_PARTS` and `PULSUS_DELIVERY_SPOOL_BYTES` ([configuration.md §5](configuration.md)) say how many parts may be under way.

### 11.6 `POST /api/v1/cost/imports/{import_id}/commit`

Says that every part has been sent. It takes no body.

`202` with the import (§11.7), `committed`, once every part from 1 to `part_count` is held, with faults or without; a delivery without lines has no parts and is committed at once. The check then begins beside the request, and the `GET` shows its verdict. The same again is `202` with the import as it stands.

`409` while a part is missing. The import still takes parts:

```json
{"status": "error", "errorType": "conflict", "error": "2 of 3 parts are missing", "missing_parts": [2, 3]}
```

`missing_parts` has the first 1,000. An import that is quarantined or has expired is `409` too (§11.9).

| `check` | Fault of the delivery as a whole |
|---|---|
| `content_hash` | the SHA-256 of all line digests is not the create's `content_hash` |
| `control_totals` | the lines have a currency that the create does not name, or the other way round, or a sum differs; `column` is `BilledCost`, `EffectiveCost`, or one fault for each. The sums are compared to the 12th place |

These two are looked at only when no part has a fault. A verdict is final: a bill with the state `failed` and the reason `checks` is mended and sent as a new delivery.

**A bill that passes is published, without another request.** First every ClickHouse server that answers has to have its lines, which is asked for 10 s at a time; then the bill takes the place of the one its scope had, all its lines at once. If a later bill was published meanwhile, it is `quarantined` instead. If some server still lacks lines 10 minutes after the verdict, it is `failed` with the reason `load`, and can be replayed (§11.8). Until the new bill is published the old one counts. A validation ends at `validated`.

Four bills are checked or published at a time in one PulsusDB, three of them for one tenant. Where no place is free, and where a try ended before the bill was published, the import stays `committed` or `validated`, and the next commit, `GET`, repeated create or replay goes on with it. So a sender asks again until the state is another.

### 11.7 `GET /api/v1/cost/imports/{import_id}`

```json
{"import_id": "40c89f1246805bcf90c313cc3fb2e958-1", "state": "receiving", "rows_per_part": 1000000,
 "parts_held": [1], "reason": null, "active_sequence": null,
 "failures": [{"part": 1, "row_ordinal": 2, "column": "BilledCost", "check": "PRECISION_LOSS"}],
 "failures_total": 1, "replay_eligible": false, "control_totals": null}
```

Always these ten fields. `failures` names at most 1,000 faults of each part, then those of the delivery as a whole, whose `part` is `null`; `failures_total` counts all. `control_totals` has the sums of the delivered lines once the import is checked and none of its parts has a fault, as `{"USD": {"billed": "11.691500000000", "effective": "18.891500000000"}}`, also when it `failed`, so that they can be compared with the declared ones; otherwise `null`. `active_sequence` is the sequence of the bill that its scope has, for the states `published`, `superseded` and `quarantined` and for the `409` of another `content_hash` (§11.4): `[]` where the source has no sequence, and `null` when the scope has no bill. In every other state it is `null`. `replay_eligible` is `true` for `failed` with the reason `load` alone.

| `state` | `reason` | |
|---|---|---|
| `receiving` | `null` | it takes parts |
| `committed` | `null` | it has all its parts and has not been checked yet |
| `validated` | `null` | no fault was found. A bill is then published; a validation ends here |
| `published` | `null` | it is the bill of its scope |
| `superseded` | `null` | it was, and a later one has replaced it |
| `failed` | `checks` | `failures` says why |
| `failed` | `load` | its lines were not found on every server within 10 minutes. It can be replayed |
| `quarantined` | `stale_sequence` | its scope has a later bill, or its source a newer manifest (§11.4). It will not count |
| `quarantined` | `sequence_conflict` | its scope's bill has the same sequence and came from another delivery |
| `failed` | `expired` | 60 days have passed since its create. Its parts are dropped, and the same delivery may be created again |

### 11.8 `POST /api/v1/cost/imports/{import_id}/replay`

Tries again to publish a bill that is `failed` with the reason `load`. Nothing is sent or stored again. It takes no body.

`202` with the import (§11.7), `validated`; it has 10 more minutes. The same again is `202` with the import as it stands, also once it is published, superseded or quarantined. An import whose load never failed is `409`, whatever its state.

### 11.9 Errors

`{"status":"error","errorType":"...","error":"..."}`, §3's envelope, except in the first two rows and for `X-Pulsus-Explain: only`, which answer as on every other route. The first that applies is the answer.

| Cause | HTTP | `errorType` | `error` |
|---|---|---|---|
| A method the path does not have, without a login too | `405` and `Allow` | | |
| `PULSUS_AUTH_USER` is set and the login is absent or wrong | `401` | | |
| `X-Scope-OrgID` against its rule | `400` | `bad_data` | `invalid X-Scope-OrgID` |
| A body over 1 MiB | `413` | `bad_data` | `the body is over 1 MiB` |
| Not JSON, a name twice in one object, a field against its rule, a version that differs from the path's | `400` | `bad_data` | `<field>: <what it must be>` |
| The database was built without CostQL's settings | `503` | `unavailable` | `SOURCE_UNAVAILABLE: this database was built without CostQL` |
| ClickHouse is away, or the registration is not on every server that answers, and on `CLICKHOUSE_INSERT_QUORUM` of them, within 10 s | `503` | `unavailable` | `SOURCE_UNAVAILABLE: …; send it again` |
| A source the tenant does not have | `404` | `not_found` | `no source gcp-main` |
| A version below the newest | `409` | `conflict` | `VERSION_CONFLICT: manifest 1 is below the newest, 2` |
| A later manifest that changes what has to stay (§11.3) | `409` | `conflict` | `VERSION_CONFLICT: scope_keys: must stay as in manifest 1; register a new source` |
| The same ID with other content | `409` | `conflict` | `IDEMPOTENCY_CONFLICT: source gcp-main is registered with other content` |

A part is refused in this order, after the first three rows above:

| Cause | HTTP | `errorType` | `error` |
|---|---|---|---|
| `X-Pulsus-Part-SHA256` absent, given twice or against its rule | `400` | `bad_data` | `X-Pulsus-Part-SHA256: must be 64 lowercase hex digits` |
| The database was built without CostQL's settings | `503` | `unavailable` | as above |
| An import the tenant does not have; also for the commit, the `GET` and the replay | `404` | `not_found` | `no import 40c8…-1` |
| A part the import does not have | `400` | `bad_data` | `part: must be 1 to 3`, or `part: this import has no parts` |
| The import takes no parts; also for the commit | `409` | `conflict` | `VERSION_CONFLICT: import 40c8…-1 is quarantined`, or `… has expired; create it again` |
| A body over 2 GiB | `413` | `bad_data` | `the part is over 2147483648 bytes; send fewer rows per part` |
| Too many parts under way, no disk space for the part, or the part did not arrive in time | `503` | `unavailable` | `SOURCE_UNAVAILABLE: …; send it again` |
| The body's SHA-256 is not the header's | `400` | `bad_data` | `X-Pulsus-Part-SHA256: the body's SHA-256 is <hex>` |
| The part is held with other content | `409` | `conflict` | `IDEMPOTENCY_CONFLICT: part 1 is held with another SHA-256` |
| ClickHouse did not store the part, or not in time | `503` | `unavailable` | `SOURCE_UNAVAILABLE: …; send it again` |

After a commit, a part that is held is answered as before: `200` with the same SHA-256, `409` with another. A commit is also `409` `conflict` while parts are missing (§11.6). A replay of an import whose load never failed is `409` `conflict`, `VERSION_CONFLICT: import 40c8…-1 is validated; only a failed load can be replayed`, with its state.

### 11.10 Has every bill arrived?

Tenant `t1` has three sources that are sent by day, with 24 hours of export delay. The agent sends once a day. It is 2 January 2027, 09:22.

**Up to when is everything here?** Any cost query says it (§3.9):

```
GET /api/v1/query?query=sum(sum_over_time(costql:effective[1d]))
```

```json
{"warnings": ["data complete to 2027-01-01T00:00:00Z (aws-main)",
              "azure-main has not reported yet; its costs are not in this answer",
              "gcp-main has not caught up yet; its costs can be missing; still waiting for account A"],
 "cost": {"complete_until": [
   {"source_id": "aws-main", "granularity": "day", "from": "2026-12-29T00:00:00Z", "until": "2027-01-01T00:00:00Z"},
   {"source_id": "azure-main", "granularity": "day", "from": null, "until": null},
   {"source_id": "gcp-main", "granularity": "day", "from": null, "until": null}]}}
```

This is the part of the answer to look at; the amounts of that day are not complete yet.

| `until` | Means |
|---|---|
| No older than the agent's schedule allows | In time. Here 72 hours: 24 until the day is over, 24 of export delay, 24 until the agent runs again |
| Older | Late. The warning can name accounts |
| `null` | The source never delivered, has nothing complete yet, or is not sent by day. The warning says which |

**Which bill failed, and why?** The list of sources names the import, and the import has the faults:

```
GET /api/v1/cost/sources
GET /api/v1/cost/imports/96706d82b78edc3e371f0c0057581a63-1
```

```json
{"source_id": "gcp-main", "health": {"import_state": "failed", "import_id": "96706d82b78edc3e371f0c0057581a63-1", "last_publication_at": "2027-01-02T09:22:03.649Z"}}
{"state": "failed", "reason": "checks", "failures": [{"part": 1, "row_ordinal": 0, "column": "", "check": "format"}]}
```

Both answers are cut short here. This file was no Parquet file; §11.5 has each `check`. The list shows the newest import alone: a failed bill of account A is not seen there once the bill of account B has come.

**Tell me when one fails.** Collect PulsusDB's log into PulsusDB, as the `service_name` `pulsusdb`, and make this the rule of an alert, in LogQL:

```logql
sum by (tenant, source_id, import_id) (count_over_time({service_name="pulsusdb"} |= "a bill has been checked" | logfmt | outcome="failed" | validate_only="false" [1d]))
```

Any figure means that the bill has failed. It does not count bills: two requests at the same moment can both check one. A good bill that did not reach every server has a line `a try to publish a bill has ended` with `outcome="load_failed"`. An import that was never committed and has expired is in no line; its own answer says `expired`.

**Tell me when a source goes quiet.** Published within the last 7 days, and not within the last 26 hours:

```logql
sum by (tenant, source_id) (count_over_time({service_name="pulsusdb"} |= "a try to publish a bill has ended" | logfmt | outcome="published" [7d]))
unless
sum by (tenant, source_id) (count_over_time({service_name="pulsusdb"} |= "a try to publish a bill has ended" | logfmt | outcome="published" [26h]))
```

A source that is quiet for more than 7 days is no longer in it. `last_publication_at` in the list of sources shows it.

**Are the agent's requests refused?** `/metrics` counts every route and status since the program started:

```
pulsus_http_requests_total{route="/api/v1/cost/sources/{source_id}/imports",status="409"} 1
```

| `route` | `status` | Means |
|---|---|---|
| `…/sources/{source_id}/imports` | `409` | Read `reason` in the answer; §11.4 has each |
| `…/parts/{part}` | `503` | Not confirmed; the agent sends the same part again |
| Any | `401` | The agent's login |

`/metrics` is read without a login, so it names no tenant and no source, and has no count of failed bills.

---

## 12. Carbon API (CarbonQL)

Issue #1146. A source of emissions is registered, and then delivers what a cloud provider says of one billing account's month: the kilograms of CO2e of each service and place. A month is created as an import, sent in parts, committed, checked and published, as a bill is (§11): from that moment it counts, in place of what the account's month was before. PromQL queries ask for the figures by a carbon name: §3.10.

```
POST /api/v1/carbon/sources                                          register a source
GET  /api/v1/carbon/sources                                          list the tenant's sources
PUT  /api/v1/carbon/sources/{source_id}/manifests/{mapping_version}  register a manifest
POST /api/v1/carbon/sources/{source_id}/imports                      create an import
PUT  /api/v1/carbon/imports/{import_id}/parts/{part}                 send a part of it
POST /api/v1/carbon/imports/{import_id}/commit                       say that it is whole
GET  /api/v1/carbon/imports/{import_id}                              see how it stands
POST /api/v1/carbon/imports/{import_id}/replay                       try again to publish it
POST /api/v1/carbon/sources/{source_id}/reads                        say what became of a read that made no delivery
GET  /api/v1/carbon/sources/{source_id}/held                         see what is held of the source's months
```

They need CarbonQL's tables: set `PULSUS_CARBON_RETENTION_MONTHS` and `PULSUS_CARBON_REVISION_RETENTION_DAYS` when the database is first created ([configuration.md §7](configuration.md)). All that §11 says of modes, tenants, bodies, repeats, errors and their order holds here too, with `CarbonQL` for `CostQL`; below is what differs. §11.10 says how to see which source is late and which import failed; for emissions the lines of the log are `emissions have been checked` and `a try to publish emissions has ended`, and no query has `cost.complete_until`.

**Example.** Google's account `GB-1` for November 2026, as Google had it on 16 December at 06:00 UTC. The source is registered once, with its manifest:

```
POST /api/v1/carbon/sources                        {"source_id":"gcp-main"}                                              201
PUT  /api/v1/carbon/sources/gcp-main/manifests/1
  {"mapping_version":1,"provider":"gcp","unit":"billing_account",
   "row_key":["sub_account_id","sub_account_number","cloud_service","place"],
   "publishes":{"bases":["location","market"],"scopes_in":"one_row"},"published_by_day":21}                              201
```

Then the month:

```
POST /api/v1/carbon/sources/gcp-main/imports
  {"delivery_id":"gcp-GB-1-2026-11-a","scope":["GB-1","2026-11"],"cloud_time":"2026-12-16T06:00:00Z",
   "read_at":"2026-12-16T06:05:00Z","method_version":"17",
   "mapping_version":1,"format":"ndjson","rows_per_part":100000,"part_count":1,"row_count":3,
   "content_hash":"1aee646b741de88098845b2a2e0bba75358e051733a7ae32d345a053fa7cd56b"}                                    201
PUT  /api/v1/carbon/imports/51ab6025a1e1221ed0e407e1c2dac019-1/parts/1    three rows, zipped                             200
POST /api/v1/carbon/imports/51ab6025a1e1221ed0e407e1c2dac019-1/commit                                                    202
GET  /api/v1/carbon/imports/51ab6025a1e1221ed0e407e1c2dac019-1                                                           200
  {"import_id":"51ab6025a1e1221ed0e407e1c2dac019-1","state":"published","rows_per_part":100000,"parts_held":[1],"reason":null,
   "active_sequence":[17,0,0,1797400800000,1],"failures":[],"failures_total":0,"replay_eligible":false}
```

| Row | `sub_account_id` | `cloud_service` | `place` | Scope 1, 2 location-based, 2 market-based, 3 | Google's totals, kg |
|---|---|---|---|---|---|
| 1 | `data` | `BigQuery` | `us-central1` | 2, 60, 0, 18 | 80, 20 |
| 2 | `shop` | `Cloud Storage` | `europe-west1` | 1, 10, 2, 9 | 20, 12 |
| 3 | `shop` | `Compute Engine` | `europe-west1` | 2, 100, 20, 38 | 140, 60 |

November is now 240 kg location-based and 92 kg market-based. On 20 December Google corrects the month to 220 and 80 kg, and the source sends it under a new delivery ID: November is 220 and 80, and the first import is `superseded`.

### 12.1 A source and its manifest

A registration has `source_id` alone, by §11.1's rule.

| Field of a manifest | Rule. All are required | In a later manifest |
|---|---|---|
| `mapping_version` | §11.3's | higher |
| `provider` | at most 50 lowercase letters, digits and `_`, beginning with a letter | stays the same |
| `unit` | a non-empty text: what the provider publishes as a whole, such as `billing_account` | stays the same |
| `row_key` | one or more of `sub_account_id`, `sub_account_number`, `cloud_service_id`, `cloud_service`, `place`, `region`, `zone`, `country`, `resource_id`, `resource_group`, `resource_type`, `method_version`, `scope`, none twice: the fields that tell two rows apart. `scope` only with `"scopes_in":"rows"` | may change |
| `publishes` | `bases`: the names of the provider's totals, such as `location` and `market`, one or more, none of `both`, `not_applicable`, `not_stated`. `scopes_in`: `one_row`, or `rows` where each scope has a row of its own | may change |
| `published_by_day` | 1 to 28: the day by which the provider has published the month before. Until it is over, in UTC, an answer says `not yet published` of an account without that month, and a range up to now waits for it (§3.10); afterwards the account is named as missing | may change |
| `service_match`, `left_out`, `limits`, `method_statements` | refused: not accepted yet | |

Another provider or unit is `409`, `VERSION_CONFLICT: provider: must stay gcp, as in manifest 1; register a new source`. It is compared with the newest manifest that is registered, so send a source's first manifest and wait for its answer before the second: two sent at the same moment may both be registered although their provider or unit differ.

**An account belongs to the source that publishes it first.** Another source's delivery of the same provider and account, for any month, is `409`, `quarantined`, `other_source`. PulsusDB's log names the source that has the account.

### 12.2 `POST /api/v1/carbon/sources/{source_id}/imports`

`delivery_id`, `mapping_version`, `row_count`, `part_count`, `validate_only` and `manifest` are §11.4's. The others:

| Field | | Rule |
|---|---|---|
| `scope` | required | the account and the month, `["GB-1","2026-11"]` |
| `cloud_time` | required | when the provider made these figures, in UTC, with at most three places after the second. Not before the month is over, and for a new delivery at most 5 minutes after PulsusDB's clock |
| `read_at` | required | when this read of the month began, by the sender's clock and before its first request, in the form of `cloud_time`. At most 5 minutes after PulsusDB's clock. Two creates that differ in it alone are the same delivery, and the first one's stays |
| `method_version` | optional | the version of the provider's method, one to three whole numbers with or without a `v` before them: `17`, `v3.0.1`. Leave it out when the provider names none |
| `format` | required | `ndjson` |
| `rows_per_part` | required | 1 to 100000 |
| `content_hash` | required | 64 lowercase hex digits: the SHA-256 of the digests of all rows in order. A row's digest is the 32 bytes of the SHA-256 of its line with the line feed; the last line counts as if it had one |
| `accounts` | refused | not accepted yet |

**One delivery has one method version.** Every row names the create's, letter by letter, or none where the create names none. A month that the provider calculated by two methods cannot be sent as one delivery.

**Which delivery of a month counts.** PulsusDB makes the `sequence` of `method_version`, `cloud_time` and `mapping_version`; there is no such field to send. `v3.0.1` at the example's time and mapping version 1 is `[3,0,1,1797400800000,1]`; numbers that a version does not have are 0. The higher sequence is the later one, compared from the left, so deliveries can arrive in any order.

| | Answer |
|---|---|
| Earlier than the month's published one or a later `unchanged` (§12.5), or under a mapping version below the source's newest | `409`, `quarantined`, `stale_sequence` |
| As late as the published one, under another ID | `409`, `quarantined`, `sequence_conflict`. Where the sender's program has changed, raise `mapping_version` |
| A delivery ID the source holds, with the same account, month, sequence, text of `method_version` and `content_hash` | `200`, the import as it stands |
| The same ID with any of them changed | `409`, `import_id` `null`, `sequence_conflict` |
| After `failed` with `checks` | send the mended rows under a new ID. `cloud_time` stays |

- `cloud_time` is the provider's own: the last change of an export's partition, the time of an export run. Where the provider has none, take the moment before the first request for this account and month, never that of the sending: a reading that waited would count as newer. Two senders whose clocks differ by a minute can get two readings within that minute in the wrong order.
- Give one piece of work in one row, with all its bases in `amounts`. Where a cloud gives the location-based and the market-based figure of one resource in two rows, join them. Two rows with the same key are refused, `row_repeated`; two whose keys differ are two pieces of work, and each basis is then said to lack a part of the account.
- A month without emissions is a delivery with `row_count` and `part_count` 0 and the SHA-256 of nothing. It is 0 kg on each of the manifest's bases.
- There is no field that says "a part of the month". A list of the ten largest items must not be sent: it would count as the whole month.
- An import waits 24 hours for its commit, and is then `failed`, `expired`. Created again it is a new attempt: `201`, or `409` `stale_sequence` where a later delivery has been published since.
- A validation is the same import again when its source, account, month, text of `method_version`, sequence, manifest and `content_hash` are; its `delivery_id` does not count. `17` and `v17` are equal in the sequence, but not as texts: the rows have to name the one that the create names.

### 12.3 `PUT /api/v1/carbon/imports/{import_id}/parts/{part}`

The body is gzip, at most 256 MiB, and unfolds to at most 1 GiB: one JSON object a line, each at most 1 MiB. Over 256 MiB is `413`. `X-Pulsus-Part-SHA256` is that of the bytes as sent: zipped another way, a part that is held is `409`, so a sender skips those in `parts_held`. Parts of bills and of emissions share `PULSUS_DELIVERY_TENANT_PARTS`, `PULSUS_DELIVERY_SPOOL_BYTES` and the places of §11.6.

An absent field and `null` are the same; an empty text is a fault.

| Field of a row | | Rule |
|---|---|---|
| `provider`, `billing_account_id` | required | the manifest's provider; the scope's account |
| `sub_account_id`, `sub_account_number`, `sub_account_name`, `cloud_service_id`, `cloud_service`, `place`, `method_name`, `gwp_set` | optional | text |
| `place_level` | required | `zone`, `region`, `country`, `several_countries`, `global` or `not_given` |
| `region`, `zone`, `resource_id`, `resource_group`, `resource_type` | optional | text without a capital letter; `region` and `zone` without a space |
| `country` | optional | two capital letters |
| `period_start`, `period_end` | required | days, `2026-11-01`, within the month. The end is not part of the period and may be the first day of the next month |
| `method_version` | as the create | the create's |
| `calculation`, `market_from`, `gwp_years` | optional | `modelled`, `power` or `spend`; `data`, `documents` or `label`; 20 or 100 |
| `amounts` | required | one or more, below |
| `delivered` | required | a JSON object: what else the provider gave. It is stored as it was sent |

An amount has exactly `measure`, `emissions`; `scope`, `1`, `2`, `3` or `total`; `basis`, one of the manifest's, `both`, `not_applicable` or `not_stated`; `value`, a number as a text, `"0.029"` or `"1.5e-3"`; and `unit`, `kgCO2e`, `tCO2e`, `kgCO2` or `tCO2`. Scope and basis occur once at most, and all units of a row are of one gas. With `"scopes_in":"rows"` all amounts of a row have one scope, and none is `total`.

Each amount is stored in kilograms, rounded half to even to 12 places. The provider's totals are not added to its scopes: where all three scopes are there, they are the total, and a difference is stored beside them; where some are missing, what is left of the provider's total is stored as an amount of the scope `not_split`.

**The rows stand in rising order of their key, over all parts.** Compared field by field, in the order of `row_key`:

| | Rule | In order |
|---|---|---|
| Not given against a text | not given is first | `null`, `"data"`, `"shop"` |
| Two texts | by the bytes of their UTF-8 form, from the left; a text that begins another is before it | `"B"`, `"a"`, `"ab"`, `"z"`, `"é"` |
| Never | a language's rules, upper as lower case, accents, numbers as numbers | `"10"` is before `"9"` |

Compare the encoded bytes, nulls first, as BigQuery's `ORDER BY` does. JavaScript, Java and C# compare UTF-16, which differs beyond U+FFFF.

### 12.4 Faults

`column` is the path of the field, such as `amounts[2].unit`, and empty for the file; `row_ordinal` is the row's number in the whole delivery, and 0 for the file. An unknown name is cut after 100 characters. A fault in one field does not hide those that do not depend on it: an amount without a value is still `amount_twice` when its scope and basis have been there before.

| `check` | Fault |
|---|---|
| `format` | the file is not gzip, is cut short, or has bytes after its end; a line is no JSON object, is empty, or has a name twice |
| `too_large` | over 1 GiB unfolded, or a line over 1 MiB: the file is read no further. An amount over 26 whole digits |
| `row_count` | another number of rows than this part has |
| `unknown_field`, `not_null` | a name that is no field; a required field that is not given |
| `value` | not what the field allows; an amount, or `delivered`, that has a name twice |
| `not_in_delivery` | another provider, account or month than the delivery's |
| `version_differs` | another method version than the create's, or none where it has one |
| `amount_twice`, `one_gas`, `one_scope` | two amounts of one scope on one basis; units of two gases in one row; with `"scopes_in":"rows"`, a second scope or a `total` |
| `row_repeated` | the row before it has the same key. `column` is `row_key` |
| `row_order` | the row is below the one before it. `column` is the first key field that differs |
| `content_hash` | the delivery as a whole: the hash is not the create's |

Where the first row of a part is not above the last of the part before, the fault is found after the commit, and its `part` is `null`.

The import's answer is §11.7's without `control_totals`, and has one more `reason`: `other_source` for a `quarantined` import (§12.1), with `active_sequence` `null`.

### 12.5 A read that made no delivery

Azure refuses the sign-in for account `Z-2`. Its source says so, and an answer about November says `access denied` instead of `not known`:

```
POST /api/v1/carbon/sources/azure-main/reads
  {"scope":["Z-2","2026-11"],"outcome":"denied","read_at":"2026-12-20T06:00:00Z"}
201 {"state":"recorded","reason":null,"active_sequence":null}
```

Google's `GB-1` is read again on 28 December, and nothing has changed:

```
POST /api/v1/carbon/sources/gcp-main/reads
  {"scope":["GB-1","2026-11"],"outcome":"unchanged","read_at":"2026-12-28T06:00:00Z","method_version":"17",
   "cloud_time":"2026-12-16T06:00:00Z","mapping_version":1,
   "content_hash":"1aee646b741de88098845b2a2e0bba75358e051733a7ae32d345a053fa7cd56b"}
201 {"state":"recorded","reason":null,"active_sequence":[17,0,0,1797400800000,1]}
```

A record changes no kilogram. It says what the last read of an account's month came to: the one with the latest `read_at`, whether it was a delivery or a record and whichever source sent it, in whatever order they arrive. Of two at the same time a delivery or `unchanged` is the last.

| `outcome` | Sent when | An answer says, where nothing is published | Beside a figure |
|---|---|---|---|
| `unchanged` | The month was read whole, and its content is the one held | refused, `not_held` | nothing |
| `denied` | The cloud says so for this account | `access denied` | `access denied since 2026-12-20` |
| `read_failed` | A page, a file or a request failed | `published, not captured` | `could not be read since 2026-12-20` |
| `not_whole` | What was read is limited, or cannot be shown to hold the whole account | `not known: the export does not hold the whole account` | `no whole export since 2026-12-20` |
| `not_listed` | An account the sender expects is not among those its sign-in sees | `not known: the sign-in does not see it` | `not seen by the sign-in since 2026-12-20` |
| `not_in_export` | The cloud published the month, and the customer's table lacks it | `not in the customer's export` | `not in the customer's export since 2026-12-20` |
| `gone` | The cloud offers the month no longer | `no longer offered by the cloud` | nothing: what was captured stays |
| `empty_answer` | The whole account was read without an error and without a row, and the cloud does not mark the month as finished | `not known: the last read returned nothing` | `reads return nothing since 2026-12-20` |
| `not_yet_published` | The cloud has nothing for the month yet | `due, but not yet published` | `read as not yet published since 2026-12-20` |

Until the day `published_by_day` of the next month is over, the last two are `not yet published`. The others are told at once.

| Field | | Rule |
|---|---|---|
| `scope` | required | as in a create. The month is not after the current one: `scope[1]: 2027-02 has not begun` |
| `outcome` | required | one of the nine |
| `read_at` | required | as in a create |
| `reason` | optional, with `read_failed` only | 1 to 200 characters, none a control character. Users see it as it is, as the `reason` of `carbonql:coverage`: no names of files or people |
| `cloud_time`, `mapping_version`, `content_hash` | required with `unchanged`, refused with any other | as in a create: those of this read |
| `method_version` | with `unchanged` only | as in a create; left out when the provider names none |

| The first that fits | Answer |
|---|---|
| The tenant has no such source | `404`, `no source gcp-main` |
| The source has no manifest, or `unchanged` names one that was never registered | `400`, `gcp-main has no manifest`; `mapping_version: version 3 is not registered` |
| The same record is there | `200`, `recorded` |
| The account is another source's (§12.1) | `409`, `refused`, `other_source` |
| `unchanged`, earlier than what the month has, or under an older manifest than the newest | `409`, `refused`, `stale_sequence`: drop the reading |
| `unchanged`, with the month's sequence and another `content_hash` | `409`, `refused`, `sequence_conflict`: raise `mapping_version` and deliver |
| `unchanged`, and the month is not held, or with another `content_hash`, `method_version` or `mapping_version` | `409`, `refused`, `not_held`: deliver it |
| Any other | `201`, `recorded` |

`active_sequence` is the month's after the request, as in a create. **An `unchanged` moves the order:** once the 40 kg of the 14th are confirmed by a read of the 16th, a delivery of the 15th that was delayed is `stale_sequence`.

**What is held.** `GET …/held?from=2026-10&to=2026-11` names the months, both included, at most 36:

```json
{"held":[
 {"scope":["GB-1","2026-10"],"sequence":null,"content_hash":null,"last_read":{"outcome":"read_failed","read_at":"2026-12-16T05:00:00.000Z","reason":"query 1 failed"}},
 {"scope":["GB-1","2026-11"],"sequence":[17,0,0,1797400800000,1],"content_hash":"1aee646b741de88098845b2a2e0bba75358e051733a7ae32d345a053fa7cd56b","last_read":{"outcome":"delivered","read_at":"2026-12-16T06:05:00.000Z","reason":null}}]}
```

`sequence` is the highest that this source has sent in a delivery or an `unchanged`, and `content_hash` the content it stands for. `last_read` is that of the account's month, whichever source sent it. A month without an entry was never published or reported by this source. The list is a help and no promise: PulsusDB decides again at each request.

**What a sender does.** It may skip a month only if it knows the cloud's time, the method version and its own mapping version without reading the month, all three are those of `sequence`, and `last_read` is `delivered` or `unchanged`. Otherwise it reads, and the first that fits is what it sends:

| The read | It sends |
|---|---|
| Did not end: no access, no such month, an error, a part missing | the record with the outcome for it |
| Is limited, or cannot be shown to hold the whole account | `not_whole` |
| Has no row, and the cloud does not mark the month as finished | `empty_answer` |
| Has the held hash, method version and mapping version | `unchanged`, every time, with this read's `read_at` and the cloud's time |
| Any other | a delivery, with `row_count` 0 if it has no row |

It sends a record of the first three if its outcome or reason differs from `last_read`, or if that one is a week old. An empty answer proves nothing: the 40 kg of October stay, with a warning. Only a finished delivery without rows is 0.

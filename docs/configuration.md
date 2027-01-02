# PulsusDB Configuration

PulsusDB is configured by environment variables, optionally layered over a YAML file (`--config <path>`). Precedence: CLI flags (`--config`, `--mode` — the only two flags) > environment variables > YAML > defaults; an environment variable set to the empty string counts as unset. Every option of the binary has a sane single-node default: `pulsusdb` with only `CLICKHOUSE_SERVER` set is a working deployment, once `schema/schema.sh` has built the database with the retention it requires (§7).

## 1. Core

| Variable | Default | Description |
|----------|---------|-------------|
| `PULSUS_MODE` | `all` | `all` \| `writer` \| `reader` |
| `PULSUS_HOST` | `0.0.0.0` | HTTP bind address |
| `PULSUS_PORT` | `3100` | HTTP port |
| `PULSUS_LOG_LEVEL` | `info` | `error` \| `warn` \| `info` \| `debug` \| `trace` |
| `PULSUS_AUTH_USER` / `PULSUS_AUTH_PASSWORD` | unset | enable HTTP Basic auth when both set |
| `PULSUS_ADMIN_USER` / `PULSUS_ADMIN_PASSWORD` | `admin` | the admin UI's own HTTP Basic pair ([api.md](api.md) §7), which opens `/admin/` and no other route. Each variable set overrides its own half; empty, or null in the file, a half keeps its default. While the password is `admin` the server logs a warning at startup: change it |
| `PULSUS_COMPAT_ENDPOINTS` | `false` | mount third-party-compatible query aliases and ingest receivers ([api.md §8](api.md)); the PulsusDB API and OTLP ingestion are always on |
| `PULSUS_CORS_ORIGIN` | `*` | `Access-Control-Allow-Origin` value |
| `PULSUS_QUERY_TIMEOUT` | `2m` | hard per-query timeout. With CostQL, keep it below `1h`: the lines of a replaced bill go an hour after they were found, and a report still reading them would come out too small |
| `PULSUS_MEMORY_LIMIT_BYTES` | unset | the most memory the process may use; unset, the smallest of its control groups' limits and the machine's memory. When less than a quarter of it, or 2 GiB if that is less, is left, the read request that holds the most can be ended with an error ([api.md](api.md#a-query-stopped-because-memory-is-short)), and the others go on. It is told to stop if it holds more than half of that rest divided by the number of queries running, or if less than half of that rest is left. PulsusDB first waits, for up to 500 ms, if a query it has stopped still holds memory, or if requests that are ending are about to free enough. This is no guarantee. A stopped query goes on until it next waits or returns; a check on the way can cut work short. Queries that arrive together can take memory faster than they are ended. The system can then end the process. In one test, 16 comparisons of 150,000 series each, sent together at a limit of 512 MiB, did that in one of two runs. `0` is refused. Set it where other programs share the machine or the group |
| `PULSUS_SLOW_QUERY_THRESHOLD` | `2s` | a query request (PromQL `query` and `query_range`, LogQL `query` and `query_range`, TraceQL search, metrics and trace lookup, and the profile queries) that takes at least this long, from arriving to the last byte of its answer, writes one `slow_query` warning to the log saying where its time went: its route, tenant, request id, range and step, query text (masked as [below](#slow-query-log-masking), the quoted field cut to 1024 bytes, with the text's full length), the read cache's and the memory route's outcome, the other servers' answers, the waits for the evaluation and memory slots, each ClickHouse statement's `query_id` with the statements' count, time waiting on ClickHouse, rows and bytes returned, evaluation time, time writing and compressing the answer and time waiting on the client, and the answer's series, points and bytes. It also counts once in `pulsus_slow_queries_total{cause}`, `cause` the largest part of its time: `clickhouse`, `eval`, `encode`, `client`, `eval_slot`, `memory_slot`, `peers` or `other`. A duration; `0s` logs every query request, and `off` none |
| `PULSUS_TLS_CERT` | unset | path to a PEM certificate chain (leaf first) for the HTTP listener. Both `PULSUS_TLS_CERT` and `PULSUS_TLS_KEY` set ⇒ the single `PULSUS_HOST:PULSUS_PORT` listener terminates TLS and is **TLS-only** (health probes and every client must use `https`); both unset ⇒ plaintext; exactly one set ⇒ startup error (fail closed). Policy is rustls's safe defaults — TLS 1.2 minimum, safe ciphers, ALPN `http/1.1`, then `h2` for gRPC clients — with no tuning knobs; certificate rotation requires a restart. An empty-string value counts as unset, like every variable |
| `PULSUS_TLS_KEY` | unset | path to the matching PEM private key (PKCS#8, PKCS#1, or SEC1). Missing/unreadable/malformed cert or key — or a key that doesn't match the certificate — fails startup before the listener binds. See `PULSUS_TLS_CERT` for the pairing rule |

### Slow query log masking

The query text on a `slow_query` line is masked by a fixed rule set, the common one for log masking. Every rule applies to the text inside each string literal of the query (`"…"` and `'…'` with backslash escapes, `` `…` `` as written) and to the text outside them; each match's secret is written `<redacted>`. A literal compared against one of the keys below, as in `{password="…"}`, is written `"<redacted>"` whole. Forms outside these rules are not masked.

- **`key=value` and `key: value` pairs:** the value, when the key is one of `password`, `passwd`, `pwd`, `pass`, `secret`, `client_secret`, `token`, `access_token`, `refresh_token`, `id_token`, `api_key`, `apikey`, `x-api-key`, `auth`, `authorization`, `proxy-authorization`, `credential`, `credentials`, `private_key`, `session`, `sessionid`, `cookie`, `set-cookie`, `signature` or `sig`, in any case, with `_`, `-` and `.` alike. A quoted value (`"…"`, `'…'`, `` `…` ``, or `\"…\"` inside a literal) is one value, quotes and spaces included.
- **Authorization schemes:** the credential after `Basic`, `Bearer`, `Negotiate`, `NTLM`, `AWS4-HMAC-SHA256` or `SCRAM-*`, and the whole parameter list after `Digest`, quotes included: to the end of the string literal it is in, or to the end of its line outside one.
- **Token shapes:** JSON web tokens; AWS access key ids (`AKIA…`, `ASIA…`); GitHub tokens (`ghp_`, `gho_`, `ghs_`, `ghu_`, `github_pat_`); Slack tokens (`xoxa-`, `xoxb-`, `xoxp-`, `xoxr-`, `xoxs-`); Google API keys (`AIza…`); private-key PEM blocks.
- **Personal data:** email addresses; payment card numbers, 13 to 19 digits that pass the Luhn check; the `user:password` part of a URL (`scheme://user:pass@`).

## 2. ClickHouse connection

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_SERVER` | `localhost` | host (single-endpoint deployments; superseded by `CLICKHOUSE_SERVERS` when that is set) |
| `CLICKHOUSE_SERVERS` | unset | comma-separated multi-endpoint list `host[:port][=zone]` for connection spreading — e.g. `ch1:8123=az-a,ch2:8123=az-a,ch3:8123=az-b`. Omitted port ⇒ `CLICKHOUSE_HTTP_PORT`; omitted zone ⇒ unzoned. See [Connection spreading & AZ affinity](#connection-spreading--az-affinity). IPv6 literals (which contain `:`) must use the YAML `clickhouse.servers:` objects, not this flat form. With CostQL, add a new server, or one whose disk was replaced, here and to the cluster only when `SYSTEM SYNC REPLICA` has ended on it for `cost_publications` |
| `CLICKHOUSE_HTTP_PORT` | `8123` | HTTP-interface port — the port the chosen transport uses ([ADR 0001](decisions/0001-clickhouse-client.md)); also the per-endpoint port fallback for `CLICKHOUSE_SERVERS` entries that omit one |
| `CLICKHOUSE_PORT` | `9000` | native-protocol port; reserved for the documented fallback client, unused by the current transport |
| `CLICKHOUSE_DB` | `pulsus` | database; created by `schema/schema.sh`, never by the binary — startup refuses when it does not exist |
| `CLICKHOUSE_PROTO` | `http` | `http` \| `https` (TLS to ClickHouse). `native` is reserved for the fallback client and rejected at startup with an error citing ADR 0001. `schema/schema.sh` reads it and `CLICKHOUSE_TLS_CA_FILE` too, and takes `http` or `https` |
| `CLICKHOUSE_AUTH` | `default:` | `user:password` |
| `CLICKHOUSE_TLS_SKIP_VERIFY` | `false` | accept self-signed certificates |
| `CLICKHOUSE_TLS_CA_FILE` | unset | a PEM file of the CA certificates an `https` server's certificate must chain to, in place of the public roots; a file that cannot be read stops startup. For the PulsusDB process: unset, each server's certificate and name are checked against the public root set built into the binary, and the host's own certificate store is not read; `CLICKHOUSE_TLS_SKIP_VERIFY` overrides it. `schema/schema.sh` checks the certificate against this file when it is set and against the host's certificate store when it is not, and ignores `CLICKHOUSE_TLS_SKIP_VERIFY` |
| `PULSUS_CH_POOL_SIZE` | `8` | connections per process. Accepted range `1..=8000`: values above the ceiling are rejected at config load — an unbounded pool disables the connection cap and can exceed the 32-bit tokio semaphore permit bound at startup. Scale tuning routes to #25. The readiness probe's `SELECT 1` has one connection of its own beside these. |
| `CLICKHOUSE_INSERT_QUORUM` | `0` | replicas that must confirm a block before an insert is acknowledged (`0` = off, `1` = rejected at startup — a silent no-op in ClickHouse — `>= 2` = active quorum). Integer-only — `auto`/majority is unsupported. Only meaningful on `Replicated*` engines; see [Consistency](#consistency) |
| `CLICKHOUSE_INSERT_QUORUM_PARALLEL` | `true` | allow parallel quorum inserts; only applied when `CLICKHOUSE_INSERT_QUORUM > 0` |
| `CLICKHOUSE_INSERT_QUORUM_TIMEOUT` | `120s` | quorum wait bound; must be `0 < timeout <=` `PULSUS_QUERY_TIMEOUT` when quorum is enabled (the insert deadline otherwise preempts the wait). Reconciled to the default `PULSUS_QUERY_TIMEOUT`; ClickHouse's own default is 600s |
| `CLICKHOUSE_SELECT_SEQUENTIAL_CONSISTENCY` | `false` | reads see all prior quorum-committed writes (read-your-writes); off by default |

### The database user's grants

`schema/schema.sh` and the binary connect as the same user, `CLICKHOUSE_AUTH`. It needs every privilege on the database (`CLICKHOUSE_DB`, `pulsus` below), which `schema/schema.sh` drops and creates, and `SELECT` on the `system` database, whose tables both read (`system.parts`, `system.tables` and `system.databases` among them). A clustered deployment (`PULSUS_CLUSTER` set) also needs `CLUSTER`, for its `ON CLUSTER` statements, and `REMOTE`, for its `cluster()` and `clusterAllReplicas()` reads, on every server. The server's refusal names that privilege `READ ON REMOTE`; `GRANT READ ON REMOTE` grants the same privilege, and `SHOW GRANTS` prints either as `REMOTE ON *.*`:

```sql
GRANT ALL ON pulsus.* TO pulsus;
GRANT SELECT ON system.* TO pulsus;
-- clustered deployments only
GRANT CLUSTER ON *.* TO pulsus;
GRANT REMOTE ON *.* TO pulsus;
```

The user the setup form generates, `users.d/pulsus-user.xml`, is declared without grants of its own, so the server gives it every privilege except user and role management, these included.

### Consistency

Defaults are all-off: writes are not quorum-committed and reads may hit a lagging replica. This preserves the lowest-latency behaviour on single-node and non-replicated deployments (quorum inserts *throw* on a plain `MergeTree`). On a `Replicated*` multi-replica cluster you can opt in to strong consistency — `CLICKHOUSE_INSERT_QUORUM > 0` makes an insert wait for that many replicas to confirm (so an ack survives a replica loss), and `CLICKHOUSE_SELECT_SEQUENTIAL_CONSISTENCY=true` gives read-your-writes. Both cost, and the two costs are different in kind: a quorum write waits for replication, and **a sequential read does not wait — it fails**, because `select_sequential_consistency`'s own catalogue entry says the server "will generate an exception" when the client reaches a partial replica. That is why they are opt-in — enable them only where the durability/read-your-writes guarantee is worth the round-trip cost. The quorum timeout is bounded by `PULSUS_QUERY_TIMEOUT` (the insert deadline that bounds the whole insert), so it is rejected at startup if it exceeds — or is zero while quorum is enabled.

Two further constraints are enforced fail-fast at startup so a config never promises a guarantee ClickHouse will not honour:

- **`CLICKHOUSE_INSERT_QUORUM = 1` is rejected.** ClickHouse disables quorum writes below 2, so `1` is a silent no-op. Use `0` to disable quorum, or `>= 2` for an active quorum.
- **`CLICKHOUSE_SELECT_SEQUENTIAL_CONSISTENCY = true` requires non-parallel quorum inserts.** Read-your-writes only holds when quorum inserts are enabled *and* non-parallel, so seq-consistency is rejected unless `CLICKHOUSE_INSERT_QUORUM >= 2` **and** `CLICKHOUSE_INSERT_QUORUM_PARALLEL = false`. (The startup error names the exact keys and required values rather than silently forcing parallel off.)
- **CostQL, CarbonQL and a lost server.** With `CLICKHOUSE_INSERT_QUORUM = 0`, a registration can be acknowledged while one server alone holds it. If that server then goes away, and another comes back that has not copied the registration, their routes answer from the older state: the list shows the earlier manifest as the newest, registering that one again is `200`, registering the missing one again is `503`, and an import can be unknown or in an earlier state, a published bill among them, with the bill it replaced counting until then. Nothing acknowledged is replaced, and it mends by itself once the first server is back. Set `CLICKHOUSE_INSERT_QUORUM = 2` to rule this out for the loss of any one server: nothing is then acknowledged before two servers hold it. Every server of the cluster holds a copy of the registrations and of what is known of each import, so for them any two servers do. The setting applies to every insert PulsusDB makes, though, and the tables that are divided over the shards, a bill's lines, logs and metrics among them, need two servers in every shard: while a shard has only one left, inserts to it are refused.

The hard requirements are columnar bulk-insert/fetch performance and reliable DDL + `INSERT ... SELECT` maintenance statements; which transport serves which statement class is an implementation detail settled by the M0 client benchmark (docs/decisions/0001). `CLICKHOUSE_PORT`/`CLICKHOUSE_HTTP_PORT` both remain configurable so either split works.

## 3. Schema

Retention is not set here: `schema/schema.sh` takes it (§7), and the binary reads it back from the database.

| Variable | Default | Description |
|----------|---------|-------------|
| `PULSUS_STORAGE_POLICY` | unset | ClickHouse storage policy for the created tables. With `PULSUS_COLD_VOLUME` set (§7), the tables that never move are created without it. `schema/schema.sh` refuses, before it drops anything, a policy any server of the cluster lacks |
| `PULSUS_TRACEQL_INDEXED_ATTRIBUTES` | empty | comma-separated trace attributes `spans` carries a bloom-filter index for, each `span.<key>` or `event.<key>`, the key dot-separated segments of letters, digits, `_` and `-`; at most 16, none twice, each key at most 128 bytes. `schema/schema.sh` checks the list before it contacts the server and builds one index per item and the reader hints a search whose filter requires `key = "<string>"` on one. Changing it is a schema rebuild; a reader and a schema that disagree answer the same, only slower. Each index adds about 3–5 MB to a `spans` insert or merge at the default `PULSUS_BATCH_BYTES`, and 41–53 B more per span in a push larger than that |
| `PULSUS_LOG_ROLLUP_RESOLUTION` | `5s` | bucket size of the derived log count/bytes rollup (table named for it, e.g. `log_metrics_5s`); raw log/metric samples always store source timestamps verbatim — no resolution is assumed or imposed anywhere. A whole number with no leading zero and nothing around it, then `ms`, `s`, `m`, `h`, `d` or `w`, of at most 12, 9, 8, 6, 5 or 4 digits respectively, here and in `schema/schema.sh` ([grammar boundaries](#grammar-boundaries)) |
| `PULSUS_METRICS_DEDUP_WINDOW` | `10000` | how many recent blocks `metric_landing` and each of the eight tables the views maintain remember for deduplication, so a resend of a block the server already accepted is dropped before it is stored again. The token of a metrics samples insert that travels alone in its batch is derived from its tenant and parsed content ([api.md §1.0](api.md)), so the window also covers a client's resend of the same push whose samples insert also travels alone, to any PulsusDB process: no sample, series or exemplar is stored twice, and only `metric_landing` itself, whose rows no query returns (its readers are the first rollup level's build, which removes the copies, and the label cache's registration feed, which keeps one entry per series), may hold a resend received in a later hour until `PULSUS_METRICS_LANDING_RETENTION_HOURS` drops it. A push's descriptors carry a token of their own, so `metric_metadata` may hold a descriptor more than once; `/api/v1/metadata` reports it once ([api.md §1.0](api.md)). It sets ClickHouse's deduplication window for these tables — `replicated_deduplication_window` on a cluster, `non_replicated_deduplication_window` on a single node — which counts blocks as ClickHouse defines them (ClickHouse's documentation of those two MergeTree settings); [api.md §1.0](api.md) says how many inserts a metrics push makes. **Which engine setting carries it follows the deployment**: a clustered deployment renders these tables `Replicated*`, where the window in force is the replicated engines' own. On a single node there is no companion **time** window, the engine having `non_replicated_deduplication_window` and no seconds-based counterpart there. On a cluster there is one, and it is pinned at the server's own default of one hour rather than configured: a deployment that lowered it below the landing budget would forget a block's token while the writer is still entitled to resend under it. A whole number from `1` to `1000000` with no sign or leading zero; anything else is rejected at config load and by `schema/schema.sh` ([grammar boundaries](#grammar-boundaries)) |
| `PULSUS_LOG_DEDUP_WINDOW` | `10000` | how many recent blocks `log_landing` and each of the five tables the views maintain remember for deduplication, so a resend of a block the server already accepted is dropped before it is stored again. It sets ClickHouse's deduplication window for these tables — `replicated_deduplication_window` on a cluster, `non_replicated_deduplication_window` on a single node — which counts blocks as ClickHouse defines them (ClickHouse's documentation of those two MergeTree settings); [api.md §1.0](api.md) says how many pushes a log or trace insert carries. **Which engine setting carries it follows the deployment**: a clustered deployment renders these tables `Replicated*`, where the window in force is the replicated engines' own. On a cluster there is a companion **time** window, and it is pinned at the server's own default of one hour rather than configured — a deployment that lowered it below the landing budget would forget a block's token while the writer is still entitled to resend under it. A whole number from `1` to `1000000` with no sign or leading zero; anything else is rejected at config load and by `schema/schema.sh` ([grammar boundaries](#grammar-boundaries)) |
| `PULSUS_TRACE_DEDUP_WINDOW` | `10000` | how many recent blocks `trace_landing` and each of the eight tables the views maintain remember for deduplication, so a resend of a block the server already accepted is dropped before it is stored again. The shape is `PULSUS_LOG_DEDUP_WINDOW`'s, whole, including which engine setting carries it and the pinned companion time window on a cluster. A whole number from `1` to `1000000` with no sign or leading zero; anything else is rejected at config load and by `schema/schema.sh` ([grammar boundaries](#grammar-boundaries)) |
| `PULSUS_PROFILE_DEDUP_WINDOW` | `10000` | how many recent blocks `profile_landing` and each of the six tables the views maintain remember for deduplication, so a resend of a block the server already accepted is dropped before it is stored again. The shape is `PULSUS_LOG_DEDUP_WINDOW`'s, whole, including which engine setting carries it and the pinned companion time window on a cluster. A whole number from `1` to `1000000` with no sign or leading zero; anything else is rejected at config load and by `schema/schema.sh` ([grammar boundaries](#grammar-boundaries)) |

## 4. Clustering

| Variable | Default | Description |
|----------|---------|-------------|
| `PULSUS_CLUSTER` | unset | ClickHouse cluster name; enables `ON CLUSTER` DDL, `Replicated*` engines, and `_dist` tables |
| `PULSUS_DIST_SUFFIX` | `_dist` | suffix of the Distributed tables PulsusDB names: readers query through them, and on a cluster every log, metric, trace and profiles push, and every ad hoc profile upload, is inserted into `log_landing`, `metric_landing`, `trace_landing` or `profile_landing` with it appended (set differently for cross-cluster read topologies, where the writing processes keep the suffix their own cluster's wrappers carry); the service graph reads the cluster and database that `spans` plus this suffix names |
| `PULSUS_SKIP_UNAVAILABLE_SHARDS` | `false` | on a cluster, what a logs, metrics or trace read does when a shard cannot be reached or does not have the table. `false`: the read fails. `true`: it answers from the other shards, leaving that shard's data out, with no error. The label cache's own statements always read every shard; a pass that cannot is retried at the next interval. |
| `PULSUS_AVAILABILITY_ZONE` | unset | this node's own availability zone; when set, the connection pool sends writes to `CLICKHOUSE_SERVERS` endpoints whose zone matches first, and read requests too when `PULSUS_READ_SPREAD` is `zone` (see below). An explicit value always wins over `PULSUS_AZ_DETECT` |
| `PULSUS_AZ_DETECT` | `off` | when `PULSUS_AVAILABILITY_ZONE` is unset, auto-detect this node's zone from cloud instance metadata at startup: `off` \| `aws` \| `gcp` \| `azure` \| `auto` (tries each). Detection is fail-soft (any failure/timeout ⇒ unzoned) |
| `PULSUS_READ_SPREAD` | `all` | which `CLICKHOUSE_SERVERS` endpoint a read request is sent to: `all` \| `zone`. `all`: any healthy endpoint, whatever its zone, taking turns, so one process's requests use every server. `zone`: an endpoint in this node's zone first, as for writes, and another zone only when none of those is healthy. Every statement of one request goes to that one endpoint. Writes, schema statements and the readiness probe follow `PULSUS_AVAILABILITY_ZONE` under either value. With one endpoint, or no zone known, the two values behave the same |
| `PULSUS_PEERS` | unset | the servers this server calls to join the cluster, and its start-up quorum, as `name=host:port` entries separated by commas; the lists need not match across servers. Unset turns off the recent store and the memory route (`PULSUS_RECENT_METRICS_BYTES`). Membership is live: it runs on the `all` role whenever the recent store is on, a list naming only this server included, and a server joins through any member it reaches ([api.md §7](api.md)). A server answers `/ready` `503` until it is accepted: a majority of the names in its own list are members, and every other member lists it. The majority is needed only until it is first accepted after a start. It then stays ready until it leaves, is removed, or is cut off from the other members ([api.md §7](api.md)). Three servers are the smallest cluster that removes a dead server itself; with two, an operator does. Name at least one other running server in the list of a server that joins a cluster: with only its own name it is a cluster of one, and ready, until another server reaches it. Until it and all the others ask each other, answers from its memory can leave out their samples, and theirs the samples pushed to it, with no sign of it: each sample for up to 15 minutes, and in a graph for up to an hour more, as long as the read cache keeps a point. The samples are in ClickHouse. Keep the servers' clocks in step: a query answered from memory can miss the last samples of a server that was removed when its clock was ahead. A query asks every other member for the samples it holds ([api.md §3.1](api.md)), and a range query that uses its read cache, for which it keeps no usable points and whose database it read within 10 s, asks every other member that answered within 5 s with the same build for the points it keeps ([api.md §3.2](api.md)); each answers the others on `PULSUS_PEER_LISTEN`. Every server that takes metric writes must be a member: a server that is not is never asked, and a query could miss what it ingested. The member whose name sorts first among this server and the members it finds ready runs the label cache's statements. This server asks that member for its label cache every 5 s, or every half `PULSUS_CACHE_TTL` when that is shorter (`POST /peer/v1/promql/labels`) and copies it only when their `PULSUS_CACHE_WINDOW` values are equal; it then reads ClickHouse itself only once its copy is 2 × `PULSUS_CACHE_TTL` old. When the two values differ, this server copies nothing and reads ClickHouse itself every `PULSUS_CACHE_TTL`. A starting server is ready once a pass that member started after it arrives and it has copied that pass; when the values differ, once it has built its own after that member's first answer, which carries the member's `PULSUS_CACHE_WINDOW`; or once it has built its own when no such pass arrives within 2 × `PULSUS_CACHE_TTL`. |
| `PULSUS_PEER_SELF` | unset | this server's name in `PULSUS_PEERS`; required when `PULSUS_PEERS` is set, and the server refuses to start if the name is not in the list |
| `PULSUS_PEER_LISTEN` | this server's `PULSUS_PEERS` entry | the bind address where this server answers the other members' calls; the address other members call is the one in this server's own `PULSUS_PEERS` entry. The listener opens on the `all` role whenever `PULSUS_PEERS` is set and `PULSUS_RECENT_METRICS_BYTES` is above 0, a list naming only this server included. A port that cannot be bound stops startup. TLS on it follows `PULSUS_TLS_CERT` and `PULSUS_TLS_KEY`, and every listed server must have the same TLS setting. The calls are not authenticated: keep this port on a private network that only the listed servers reach |
| `PULSUS_PEER_TLS_CA_FILE` | unset | with TLS on, a PEM file of the CA certificates another server's certificate must chain to; unset, the public root set built into the binary. A file that cannot be read stops startup |

**A replica that does not answer.** On a cluster, every landing insert and the three reads of every replica (the read cache's replica lag and database identity, and the replica lag on `/admin/api/v1/database` and `/metrics`) give a connection to another ClickHouse server 100 ms to open, where ClickHouse's default is 1 s per try. An insert passes over a replica whose address drops packets after 100 ms and writes another; each read leaves it out after 0.3 s. A connection ClickHouse already had open to that replica still waits 5 s the first time it is used after the replica went away; no setting changes that. Replicas of one cluster more than 100 ms apart are not supported (issue #888).

### Connection spreading & AZ affinity

By default PulsusDB dials one ClickHouse endpoint (`CLICKHOUSE_SERVER`/`CLICKHOUSE_HTTP_PORT`) and relies on the `_dist` tables for cross-shard fan-out. Setting `CLICKHOUSE_SERVERS` instead makes the connection pool hold one client **per endpoint** and spread separate queries across them (a single streaming cursor stays pinned to one endpoint for its whole life). The concurrency bound (`PULSUS_CH_POOL_SIZE`) is unchanged — it is a total, not per-endpoint, limit.

Selection is **round-robin over the healthy endpoints, by class.** A **write** (every insert, every schema or maintenance statement, and the readiness probe) goes first to the endpoints whose `zone` matches this node's `PULSUS_AVAILABILITY_ZONE`, round-robin among them, which saves cross-AZ network cost. It goes to other zones only when none of those answers. A write whose statement fails in transport, or runs past its deadline, demotes its endpoint for a short cooldown, and its next statement goes elsewhere; a write that times out waiting for a free connection demotes nothing. A **read request** (one logs, metrics or traces request; one poll of a live tail; one pass of the label cache, of rollup level discovery or of the read cache's poll; the startup checks) is given one healthy endpoint when it starts, taking turns: any endpoint when `PULSUS_READ_SPREAD` is `all`, the local zone first when it is `zone`. Every statement of the request goes to that endpoint, because on a cluster the server a read is sent to decides which replicas answer it, and statements answered by different replicas can disagree while a block is still being copied. If the endpoint fails during the request (connection, IO or a network-class server code; never a bad-SQL or logic error), it is demoted. If another endpoint is healthy at that moment, the request's partial results are dropped and it runs once more, from the start, on an endpoint other than the one that failed, whatever that endpoint's health by then; its answer is that second run's. A live tail repeats the failed read (a poll, or a read of its catch-up) the same way. If no other endpoint is healthy when the request fails, or the second run fails too, the error is returned; no read runs more than twice. A read that times out returns its error and demotes nothing, and is not run again. There is no health ping on the healthy hot path.

A demoted endpoint recovers via a **background re-probe**, not by relying on request traffic to rediscover it: every 5s a pass re-pings only demoted endpoints whose cooldown has expired, promoting one back to healthy after 2 consecutive successful pings (hysteresis, so a flapping endpoint can't thrash in and out). Each probe borrows one permit from the pool's own concurrency budget via a non-queuing attempt — it never waits behind real requests, so it can only use genuinely idle capacity, and a saturated pool simply defers recovery to the next 5s tick. Once promoted, it is used again: writes prefer it again from their next statement when it is local, and read requests are given it again in their turn.

`PULSUS_AZ_DETECT` populates this node's zone from the provider metadata service when you have not set `PULSUS_AVAILABILITY_ZONE` explicitly: AWS uses IMDSv2 (token-required), GCP `metadata.google.internal`, Azure the instance-metadata endpoint. It is a one-time startup probe, individually time-bounded, and fail-soft — off-cloud or when IMDS is blocked it simply leaves the zone unset. The zone strings it returns (e.g. `us-east-1a`, `us-central1-a`) must match the `=zone` labels you give `CLICKHOUSE_SERVERS` for affinity to take effect.

**Topology requirement:** on a cluster, every server PulsusDB inserts through — the one `CLICKHOUSE_SERVER` names, or each one `CLICKHOUSE_SERVERS` lists, and every server behind a front end at those addresses — must be a cluster member that hosts the `PULSUS_DIST_SUFFIX` wrapper tables, the four landing wrappers among them (`log_landing_dist`, `metric_landing_dist`, `trace_landing_dist` and `profile_landing_dist` at the default suffix). An insert through a server without them fails. Each of those servers must hold the same definition of `PULSUS_CLUSTER` — the same shards, in the same order, with the same weights and the same replicas — and give every shard `internal_replication = true`, as the setup generator and the chart write it. Given that, a log, trace or profiles push goes through its table's wrapper, keyed on its receive stamp, so the push and every resend the writer makes of it reach one shard; a push the client sends again that is stored as a new push (`docs/api.md` §1.0) carries a new receive stamp and may reach another shard. A metrics push goes through `metric_landing`'s wrapper, keyed on each series' fingerprint — the key of every metrics table's wrapper — so all of a series' rows sit on one shard, and every resend of the push reaches the same shards whichever writer sends it. Each wrapper writes one live replica of a block for replication to copy to the rest. A server whose definition orders the shards differently may send a resend to another shard, where it is stored again; one without `internal_replication = true` writes every replica itself. PulsusDB detects neither. For reads, the server a request is sent to coordinates every statement of it, and that server's own replicas serve its shard, so every statement of one read request goes to one server.

With CostQL, add a new server, or one whose disk was replaced, to `CLICKHOUSE_SERVERS` and to the cluster only when `SYSTEM SYNC REPLICA` has ended on it for `cost_publications`.

See [docs/connection-spreading.md](connection-spreading.md) for the pool architecture, the failover model, and the AZ auto-detection flow (with a diagram).

Deployment topologies:

1. **Single node** — one `pulsusdb` (mode `all`), one ClickHouse. No cluster vars.
2. **Split tiers** — N × `PULSUS_MODE=writer` behind an ingest LB, M × `PULSUS_MODE=reader` behind a query LB, same ClickHouse.
3. **Sharded ClickHouse** — set `PULSUS_CLUSTER`; run `PULSUS_CLUSTER=<name> schema/schema.sh` once (or the chart's init Job) to create the replicated + distributed tables; writers/readers as in (2). Every replica of a shard must run with the same ClickHouse server time zone (the server `timezone` setting), and that zone must not change while the cluster is serving; UTC is recommended. The service-graph job reads a time another replica of its shard wrote in that replica's zone.
4. **Cross-cluster reads** — a reader pointed at a query-only ClickHouse cluster whose `_dist`-suffixed tables front the storage cluster; set `PULSUS_DIST_SUFFIX` accordingly.

## 5. Writer

| Variable | Default | Description |
|----------|---------|-------------|
| `PULSUS_BATCH_BYTES` | `16MiB` | the per-push byte ceiling, for metrics, logs, traces and profiles alike (issues #603 and #602): a push whose estimated landing bytes exceed it is refused whole, `413` on the OTLP routes and on the others as [api.md](api.md) gives, because no push's samples, lines or spans are divided among inserts ([api.md §1.0](api.md) says how a metrics push is written). A batch of log, trace or profiles pushes closes before its summed estimate would exceed it ([api.md §1.0](api.md)). A landing row's estimate is the row the writer holds — the union of that signal's target tables' columns — plus the text and arrays that row owns, so the figure is what the push occupies in memory rather than what it eventually stores. Accepted range `1..=17179869184` bytes (16 GiB): values above the ceiling are rejected at config load, since they would defeat the per-push byte ceiling. Scale tuning routes to #25 |
| `PULSUS_BATCH_MS` | `200` | the cadence at which the push-suppression index ages an unsettled claim. **It triggers no flush** (issues #603 and #602): a log, trace or profiles push waits in the queue until a worker takes it, and then while its batch forms, which `PULSUS_LANDING_BATCH_MS` bounds from the moment a worker takes the batch's first push. Accepted range `1..=200000` ms: values above the ceiling are rejected at config load, since they would keep an unsettled claim open. Scale tuning routes to #25 |
| `PULSUS_LANDING_BATCH_MS` | `1000` | how long a landing worker keeps adding queued log, trace, profiles or metrics pushes to the insert it is forming. A batch closes at the first of: this long after its first push was taken; the next push would bring its rows to the signal's `PULSUS_*_LANDING_MAX_ROWS`, its estimate above `PULSUS_BATCH_BYTES`, or its inclusive UTC-date span above `100` days; at once when one of its pushes would otherwise reach its 120 s landing budget; shutdown. Every push of a batch shares its outcome ([api.md §1.0](api.md)). A metrics batch waits for a second push at most `min(this, 300 ms)` after its first push is taken; when it waits at all is in [api.md §1.0](api.md). `0` sends every push as its own insert. Accepted range `0..=10000` ms |
| `PULSUS_INSERT_MODE` | `sync` | `sync` \| `async` default when `X-Pulsus-Async` absent |
| `PULSUS_INGEST_QUEUE_BYTES` | `256MiB` | the bytes each signal's writer may buffer before `429` backpressure. A push of any signal is charged the same estimate `PULSUS_BATCH_BYTES` bounds — each landing insert it makes ([api.md §1.0](api.md)), its rows, its settings and its claim; a metrics push that makes two is admitted only if both fit — and holds each insert's charge until the insert carrying it has committed or has been spooled (issues #603 and #602). The settings are charged at what the widest set any signal sends allocates, measured from the sets themselves, so a trace push's larger set is covered. Accepted range `1..=274877906944` bytes (256 GiB): values above the ceiling are rejected at config load, since they would defeat the memory backpressure guard. A value below `PULSUS_BATCH_BYTES` is rejected too: a push between the two would be answered `429` for ever. Scale tuning routes to #25 |
| `PULSUS_LOG_PATTERNS` | `true` | ingest-time log-pattern extraction (M7-C3): `true` extracts a deterministic template per log line and pre-aggregates it into `log_patterns`; `false` disables all extraction and every `log_patterns` append (zero write-path work) — the `GET /api/logs/v1/patterns` endpoint stays mounted and returns empty data |
| `PULSUS_DISCOVER_LOG_LEVELS` | `true` | ingest-time log-level detection (issue #483): `true` attaches a `detected_level` structured-metadata pair to **every** log entry on every log-ingest path — the Loki push receiver (both encodings) and the OTLP logs receiver — resolved from a pre-existing `detected_level` pair, then a stream label, then the entry's other structured metadata, then the entry itself (the OTLP severity number, or the line parsed as JSON/logfmt, or a word-bounded scan of the whole line), falling through to `unknown`; `false` attaches nothing at all and stores a client-supplied `detected_level` exactly as sent. The value is what makes level colouring in a log view and the breakdown in a log-volume histogram work for a stream whose level is in the line body rather than in a label. It never enters `log_streams_idx`, so `/labels` and `/detected_labels` do not list it |
| `PULSUS_INGEST_DEDUP` | `true` | retried-push suppression (issue #494, extended to the trace push by issue #586 — so it covers a log push, a metric push, a trace push and a profiles push). A client that retries a push after a network timeout would otherwise store its entries, samples or spans twice; for logs that means `count_over_time`/`sum_over_time` return doubled values while `rate` looks right; a second copy of a metrics sample changes no answer but counts toward `PULSUS_PROMQL_MAX_SAMPLES` ([api.md §1.0](api.md)). `true` means a content-identical push that reaches **the same writer process** inside `PULSUS_INGEST_DEDUP_WINDOW` is admitted or not, and answered, as [api.md §1.0](api.md)'s retry table sets out; `false` restores the doubling for logs, traces and profiles, while a metrics push keeps the guard in ClickHouse that [api.md §1.0](api.md) describes only when its samples insert and the original's each travelled alone in their batch |
| `PULSUS_INGEST_DEDUP_WINDOW` | `5m` | how long one writer remembers an accepted push, on all three signals. A content-identical push arriving after this has elapsed is a new push and is stored, a metrics push stored a second time unless its samples insert and the original's each travelled alone and ClickHouse still remembers the token ([api.md §1.0](api.md)). Accepted range `1s..=1h`; values outside this range are rejected at config load |
| `PULSUS_INGEST_DEDUP_MAX_BYTES` | `16MiB` | **per signal, and there are three of them from issue #586 on**: the bound on the whole suppression index — the reserved claim table plus every live registration of a blocked sync caller. The index reserves its collections once at construction and never grows them, so this is a hard bound: at it, a push is refused `429` with `pulsus_ingest_dedup_shed_total` (claim table) or `pulsus_ingest_dedup_wait_shed_total` (waiters) and nothing is stored. Accepted range `1MiB..=1GiB`; values outside this range are rejected at config load. Scale tuning routes to #25 |
| `PULSUS_METRICS_LANDING_RETRIES` | `3` | resends of a failed metrics landing insert (issue #603). Every resend carries the same `insert_deduplication_token` — derived from the push's tenant and the sample, histogram sample and exemplar rows it inserts for a samples insert that travels alone in its batch, and minted for any other batch and for a descriptor block ([api.md §1.0](api.md)) — and the identical batch, so a resend of one the server already accepted stores nothing twice while `PULSUS_METRICS_DEDUP_WINDOW` still holds it. The **wall-clock** bound on the whole loop — the queue wait, every attempt and every sleep, from the push's admission — is 120 s, not this count; whichever binds first ends it. Accepted range `0..=10` |
| `PULSUS_METRICS_LANDING_INSERTERS` | `4` | insert workers on the metrics landing queue, so how many landing inserts can be in flight at once. The queue itself is bounded by bytes, not by length: `PULSUS_INGEST_QUEUE_BYTES` is the only gate. Accepted range `1..=64` |
| `PULSUS_METRICS_LANDING_MAX_ROWS` | `1048576` | per-push landing row ceiling, counted over samples, histogram samples, exemplars, series registrations and descriptors together. A push at or above it is refused `413` naming its own size and both limits, never divided among inserts — two inserts of one push's samples could commit a prefix, and a prefix is not all-or-nothing ([api.md §1.0](api.md) says how a metrics push is written). `PULSUS_BATCH_BYTES` is the matching per-push byte ceiling. The same figure is pinned as each landing insert's `max_insert_block_size`, so an admitted push is strictly under the size the server would split a block at, and the three byte limits that also form blocks (`max_insert_block_size_bytes`, `min_insert_block_size_bytes`, `input_format_max_block_size_bytes`) are pinned to take no part in it whatever a server profile sets them to — the row count is then the only thing that ends a block, and `PULSUS_BATCH_BYTES` is what bounds the block's size. Accepted range `1000..=10000000` |
| `PULSUS_LOG_LANDING_RETRIES` | `3` | resends of a failed logs landing insert (issue #603). Every resend carries the same minted `insert_deduplication_token` and the identical batch of pushes ([api.md §1.0](api.md)), so a resend of one the server already accepted stores nothing twice while `PULSUS_LOG_DEDUP_WINDOW` still holds it. The **wall-clock** bound on the whole loop — the queue wait, every attempt and every sleep, from the push's admission — is 120 s, not this count; whichever binds first ends it. Accepted range `0..=10` |
| `PULSUS_LOG_LANDING_INSERTERS` | `4` | insert workers on the logs landing queue, so how many landing inserts can be in flight at once. The queue itself is bounded by bytes, not by length: `PULSUS_INGEST_QUEUE_BYTES` is the only gate. Accepted range `1..=64` |
| `PULSUS_LOG_LANDING_MAX_ROWS` | `1048576` | per-push landing row ceiling, counted over log lines, stream registrations and pattern aggregates together. A push at or above it is refused `413` naming its own size and both limits, never split — two blocks can commit a prefix, and a prefix is not all-or-nothing. `PULSUS_BATCH_BYTES` is the matching per-push byte ceiling. The same figure is pinned as each landing insert's `max_insert_block_size`, exactly as the metrics key's is. Accepted range `1000..=10000000` |
| `PULSUS_TRACE_LANDING_RETRIES` | `3` | resends of a failed traces landing insert. Every resend carries the same minted `insert_deduplication_token` and the identical batch of pushes ([api.md §1.0](api.md)), so a resend of one the server already accepted stores nothing twice while `PULSUS_TRACE_DEDUP_WINDOW` still holds it. The **wall-clock** bound on the whole loop — the queue wait, every attempt and every sleep, from the push's admission — is 120 s, not this count; whichever binds first ends it. Accepted range `0..=10` |
| `PULSUS_TRACE_LANDING_INSERTERS` | `4` | insert workers on the traces landing queue, so how many landing inserts can be in flight at once. The queue itself is bounded by bytes, not by length: `PULSUS_INGEST_QUEUE_BYTES` is the only gate. Accepted range `1..=64` |
| `PULSUS_TRACE_LANDING_MAX_ROWS` | `1048576` | per-push landing row ceiling, counted over spans, resources, tag names and tag values together. A push at or above it is refused `413` naming its own size and both limits, never split — two blocks can commit a prefix, and a prefix is not all-or-nothing. `PULSUS_BATCH_BYTES` is the matching per-push byte ceiling, and a push whose spans fall on more than 100 distinct UTC dates is refused `413` as well. The same figure is pinned as each landing insert's `max_insert_block_size`, exactly as the other two signals' keys are. Accepted range `1000..=10000000` |
| `PULSUS_PROFILE_LANDING_RETRIES` | `3` | resends of a failed profiles landing insert. Every resend carries the same minted `insert_deduplication_token` and the identical batch of pushes ([api.md §1.0](api.md)), so a resend of one the server already accepted stores nothing twice while `PULSUS_PROFILE_DEDUP_WINDOW` still holds it. The **wall-clock** bound on the whole loop — the queue wait, every attempt and every sleep, from the push's admission — is 120 s, not this count; whichever binds first ends it. Accepted range `0..=10` |
| `PULSUS_PROFILE_LANDING_INSERTERS` | `4` | insert workers on the profiles landing queue, so how many landing inserts can be in flight at once. The queue itself is bounded by bytes, not by length: `PULSUS_INGEST_QUEUE_BYTES` is the only gate. Accepted range `1..=64` |
| `PULSUS_PROFILE_LANDING_MAX_ROWS` | `1048576` | per-push landing row ceiling, counted over series, entries, samples, stacks and locations together. A push at or above it is refused `413`, or `400` on the profile routes [api.md §1.0](api.md) names, naming its own size and both limits, never split — two blocks can commit a prefix, and a prefix is not all-or-nothing. `PULSUS_BATCH_BYTES` is the matching per-push byte ceiling. The same figure is pinned as each landing insert's `max_insert_block_size`, exactly as the other signals' keys are. Accepted range `1000..=10000000` |
| `PULSUS_PROFILE_MAX_BODY_BYTES` | `256MiB` | the largest request body `POST /v1development/profiles` reads, as sent and again once decompressed; a larger one is refused `413` in plain text, `profile payload size exceeds limit of 268 MB` or `uncompressed profile payload size exceeds limit of 268 MB`, the figure in the reference's SI units. The gRPC `ProfilesService/Export` call has the same cap, the 5-byte frame prefix not counted, and answers a larger message `INVALID_ARGUMENT` with the same text as `grpc-message` ([api.md §1.1](api.md)). `0` turns the cap off |
| `PULSUS_DELIVERY_TENANT_PARTS` | `3` | the parts of bills and emissions, counted together, that one tenant may have under way at a time in one PulsusDB, `1` to `3`: four are read and stored at a time, so one is always left for another tenant. A part is under way from its first byte until the row that says it is held is stored, or it is refused; if its request ends early, until the write or the insert it had begun has ended. One more is answered `503`, and its sender sends it again |
| `PULSUS_DELIVERY_SPOOL_BYTES` | `8GiB` | the disk space the files of all arriving parts of bills and emissions may take in one PulsusDB. A part counts, until its file is closed, as its `Content-Length`, or without one as the largest that a part of its kind may be, 2 GiB for a bill and 256 MiB for emissions; one with no room is answered `503`. At least 2 GiB × (`PULSUS_DELIVERY_TENANT_PARTS` + 1), so that one tenant alone always leaves room for the largest part of another |
| `PULSUS_METRICS_EXP_HISTOGRAM_MODE` | `classic` | `classic` \| `native` \| `dual` — how OTLP exponential histograms are stored (see below) |
| `PULSUS_OTLP_TRANSLATION_STRATEGY` | `UnderscoreEscapingWithSuffixes` | `NoUTF8EscapingWithSuffixes` \| `UnderscoreEscapingWithSuffixes` \| `UnderscoreEscapingWithoutSuffixes` \| `NoTranslation` — how OTLP metric and label names are rewritten on `POST /v1/metrics` (see below) |
| `PULSUS_OTLP_PROMOTE_SCOPE_METADATA` | `false` | promote the instrumentation scope's name, version, schema URL and attributes onto every metric series as `otel_scope_*` labels |

`PULSUS_METRICS_EXP_HISTOGRAM_MODE` selects how OTLP **exponential-histogram** data points are ingested (M7-A4). `classic` (default) keeps the existing behavior byte-for-byte: each data point is flattened to cumulative `<name>_bucket{le}`/`<name>_sum`/`<name>_count` float series. `native` instead stores the sparse native histogram (schema, spans, delta-encoded buckets) in `metric_hist_samples` under the base metric name, and stamps `value_type = 1` on that series' kind-2 landing row. `dual` emits **both** — the classic float series (suffixed names) and one base-name native row; their fingerprints are disjoint so they never collide. Flipping the mode mid-stream leaves a series' pre-flip classic history and post-flip native history as disjoint series (a visible gap), which is expected, not a defect.

`PULSUS_OTLP_TRANSLATION_STRATEGY` and `PULSUS_OTLP_PROMOTE_SCOPE_METADATA` mirror Prometheus v3.13.0's `otlp.translation_strategy` and `otlp.promote_scope_metadata`, **value for value and default for default** (issue #461), so a value copied out of a Prometheus `otlp:` block means the same thing here. The four spellings are the reference's own and are case-sensitive.

At the default, `UnderscoreEscapingWithSuffixes`, an OTLP metric name is escaped to `[a-zA-Z0-9:_]` and gains its unit and type suffixes (`app.checkout.request.count` with unit `1`, a monotonic Sum, is stored as `app_checkout_request_count_total`; `http.server.duration` with unit `s` becomes `http_server_duration_seconds`), and an attribute key is escaped to `[a-zA-Z0-9_]` with a `key`/`key_` prefix where it would otherwise start with `_` or a digit. `NoUTF8EscapingWithSuffixes` keeps the OTLP name and adds suffixes; `UnderscoreEscapingWithoutSuffixes` escapes and adds none; `NoTranslation` stores both verbatim — which makes a dotted name unreachable from PromQL except as `{__name__="…"}`, so it is experimental upstream too.

**Three rewrites are not gated by the strategy and happen under every value**: `job` is derived from `service.namespace`/`service.name`, `instance` from `service.instance.id`, and the resource's remaining attributes are published as a `target_info` series rather than copied onto every metric series. The `_bucket`/`_sum`/`_count` suffixes are likewise constants, not part of the naming strategy.

Every deliberate difference from the reference on this path is recorded in [benchmarks/metrics-differential-ledger.md](benchmarks/metrics-differential-ledger.md).

A batch that exhausts its insert retry budget is spooled to `./spool/{poison,uncertain}/<table>/` (relative to the process's working directory — a documented constant, not yet a `PULSUS_*` variable). In the published container image (§10), the working directory is `/var/lib/pulsusdb`, owned by the non-root `pulsus` user, so this resolves to `/var/lib/pulsusdb/spool/`; mount a volume over that path if spooled batches need to survive a container restart.

A part of a bill ([api.md §11.5](api.md)) or of emissions ([§12.5](api.md)) is kept on disk while it is read, as a file without a name under `./spool/delivery/`, beside the folders above. Give that volume at least `PULSUS_DELIVERY_SPOOL_BYTES` of free space. The file's space is free again when its lines are read or it is refused, or when PulsusDB stops. If a write to the disk outlasts the time its sender has, the sender is answered, and the space and the place of its tenant stay taken until that write has ended.

A trace request is also bounded **before** any of that, by a fixed ceiling on the bytes its decode materializes: 256 MiB, on `POST /v1/traces` and on the Zipkin receiver alike. It is not a knob — there is no `PULSUS_*` variable for it — and it is **not** `PULSUS_INGEST_QUEUE_BYTES` above, which is the separate queue bound that still applies after admission. The estimate is taken from wire lengths and counts what the decode stores: every attribute once, where it is stored (an array or key-value list at six times its wire bytes, bytes at twice), and every span with what it copies — the span row itself, the service name twice, the scope's attributes, name, version and schema url, and a resource row with the resource's attributes, schema url and entity references. Each piece is charged before it is built and the decode stops at the first charge that crosses the ceiling, so a refused request has built at most what fits under it, and nothing of it is admitted or stored; the Zipkin receiver charges the same measure block by block while it converts the request. The refusal is the whole-request `400` each receiver already returns for it ([api.md §1.1](api.md) for the native route, §8.2 for the other — they do not share an error envelope).

## 6. Reader

| Variable | Default | Description |
|----------|---------|-------------|
| `PULSUS_CACHE_TTL` | `60s` | how often the label cache reads the series registrations received since its last pass; a server that copies another's label cache (`PULSUS_PEERS`) reads them itself once its copy is twice this old |
| `PULSUS_CACHE_MAX_SERIES` | `50000` | **per-selector** match cap before falling back to a SQL JOIN (not a cache size limit) — an aggregate over the selector, or over a range function of it, that ClickHouse computes ([api.md §3.6](api.md)) looks its series up in a statement of its own first and sends them back as a table, however many they are — and the most series a PromQL selector with no metric name may resolve to: through the label index with no `__name__` matcher (issue #635), and in the label cache, or in the lookup sent where the cache cannot answer, with one (issue #988). More is `422`. A selector with no metric name and a `__name__` regex or negated matcher (`{__name__=~"node_.+"}`), when the label cache answers it, is read as one list of its series. If that list would be 8 MiB (8,388,608 bytes) of query text or more, the request is refused `422 query_too_broad` before any statement is sent. A request the label cache does not answer is never refused this way. Accepted range `1..=50000000`: values above the ceiling are rejected at config load, since they would make the series-cardinality guards unreachable. Scale tuning routes to #25 |
| `PULSUS_CACHE_WINDOW` | `24h` | active-series window loaded into the cache; the cache only answers queries whose data window lies inside it — older ranges always resolve from `metric_series` in ClickHouse. Reader RAM ≈ active series × (about 58 B + 7.5 B per label), plus each distinct label name and value once per tenant: about 163 B per series at 14 labels, about 0.76 GiB at 5M active series. An update holds about 1.1× that. A server copying another's label cache (`PULSUS_PEERS`) also holds the copy's compressed bytes while applying it. A server copies another's label cache only when their values of this setting are equal, and otherwise reads ClickHouse itself. |
| `PULSUS_PROMQL_MAX_SAMPLES` | `50000000` | evaluation sample budget per query, enforced on the metrics read path (issue #138): counts **the rows this process materialises**, charged per row inside the drain loop, and aborts on the first over-budget row, returning `422 query_too_broad` naming this knob. Exactly-at-budget succeeds. Series/label hydration, cardinality probes, and discovery endpoints never charge it (they carry their own caps). **What a row IS depends on the route, and issue #549 is where the two stopped coinciding.** On the ordinary route a row is one fetched `metric_samples` or `metric_hist_samples` row (histogram rows count 1 each, pre-dedup and pre-merge); on the pushed aggregate (issues #549 and #579) a row is one **run** row — a stretch of consecutive grid points over which a group's answer does not change — counted as the node's statements return it, before the runs are expanded into the node's answer; an aggregate over a range function that ClickHouse computes ([api.md §3.6](api.md): `rate`, `max_over_time` and seventeen more) is charged its runs the same way, and nothing for the row that counts native histograms or says how far a level is built; a run costs 1 and a row that tells a fact costs nothing. Both are the same quantity, which is what the cap exists to bound: the rows this process holds. The number of rows ClickHouse read off storage to produce them is deliberately not counted — a database of this kind is built to read billions of rows and reduce them, so that number says nothing about this process's memory (owner ruling, 2026-09-17). **The set of requests the cap admits therefore moves in both directions on the queries the push takes**: a query whose sample rows exceed the cap but whose runs do not is served where it was refused (400 series over an hour at a 15 s step: 96,400 sample rows, 964 runs), and a short query whose runs exceed its sample rows is refused where it was served (three one-sample series in one group, counted: 3 sample rows, 5 runs). **Semantics diverge from Prometheus's `--query.max-samples`** (per-step in-eval peak accounting): PulsusDB drains a read fully before evaluation, so what it drains IS the memory event being bounded. Accepted range `1..=50000000000`: values above the ceiling are rejected at config load, since they would make the sample budget unreachable. Scale tuning routes to #25 |
| `PULSUS_COST_MAX_SERIES` | `10000` | the most series a query of costs ([api.md §3.9](api.md)) may answer with; one with more is `422`, `QUERY_LIMIT_EXCEEDED`. 1 to 1000000 |
| `PULSUS_COST_MAX_ROWS_READ` | `1000000000` | the most rows a query of costs may make ClickHouse read, the lines of bills and the published bills together; one that needs more is `422`, `QUERY_LIMIT_EXCEEDED`. Must be >= 1 |
| `PULSUS_CARBON_MAX_SERIES` | `10000` | the most series a query of emissions ([api.md §3.10](api.md)) may answer with; one with more is `422`, `QUERY_LIMIT_EXCEEDED`. 1 to 1000000 |
| `PULSUS_PROMQL_LOOKBACK` | `5m` | staleness/lookback delta |
| `PULSUS_PROMQL_EXPERIMENTAL_FUNCTIONS` | `false` | permit the experimental slice of the pinned Prometheus function registry (mirrors upstream `--enable-feature=promql-experimental-functions`); the machine-checked inventory of what it gates is `crates/pulsus-promql/tests/promqltest/coverage/function-coverage.json` |
| `PULSUS_PROMQL_MAX_METRIC_FANOUT` | `1000` | cap on how many metric names one PromQL selector with a regex/negated `__name__` matcher and no concrete name (e.g. `{__name__=~"http_.*"}`) may fan out to (a selector with no metric name and no `__name__` matcher, e.g. `{job="api"}`, resolves through the label index instead, issue #635); in a PromQL query it applies to the label cache's walk only: where the cache cannot answer, the selector is looked up in ClickHouse and `PULSUS_CACHE_MAX_SERIES` is the bound (issue #988). Resolved from the warm label cache into a single `metric_name IN (...)` fetch — exceeding the cap returns "query too broad", never an unbounded scan. Accepted range `1..=1000000`: values above the ceiling are rejected at config load, since they would make the fan-out guard unreachable. **Query-text interaction (issue #35):** a fanout configured near the 1,000,000 ceiling can render a `metric_name IN (...)` list past the 8 MiB read-path query-text budget before the fanout guard itself would trip — such a query fails a deterministic `422 query_too_broad` rather than an opaque ClickHouse parse error. No config-load cross-check between the fanout ceiling and the query-text budget is possible: rendered width depends on stored metric-name lengths, unknowable at config load. Scale tuning routes to #25 |
| `PULSUS_PROMQL_MAX_CACHE_SCAN` | `200000` | independent cap on how many resident label-cache entries (metric names plus candidate fingerprints) one regex/negated-`__name__` selector's resolution may *examine* before it is rejected as too broad — distinct from `PULSUS_PROMQL_MAX_METRIC_FANOUT` (which bounds only the matched result): a selector whose matchers yield few or no matches can still examine the whole resident cache. Above the default, which sits above `PULSUS_CACHE_MAX_SERIES`, no legitimate warm resolution false-rejects. Accepted range `1..=200000000`: values above the ceiling are rejected at config load, since they would make the scan-budget guard unreachable (an O(resident cache) walk per query). Scale tuning routes to #25 |
| `PULSUS_PROMQL_MAX_INFO_SERIES` | `100000` | pathological-cardinality backstop on a PromQL `info()` node's synthetic `*_info` metadata-family selector — how many series that family may resolve to before the query is rejected `422 query_too_broad`, enforced BEFORE any sample fetch is issued. Distinct from `PULSUS_PROMQL_MAX_METRIC_FANOUT` (bounds distinct metric *names*, not series) and `PULSUS_PROMQL_MAX_CACHE_SCAN` (bounds examined, not matched, cache entries); a backstop above realistic scrape-target-fleet size, not identifying-label narrowing. Accepted range `1..=100000000`: values above the ceiling are rejected at config load, since they would make the cardinality backstop unreachable. Scale tuning routes to #25 |
| `PULSUS_PROMQL_MAX_REPLICA_DELAY` | `5s` | on a cluster, each access to a Distributed table by a PromQL statement the dispatcher recognises as reading one table per access skips the replicas whose copy of that table lags by this or more, the copy on the same host included: that copy is still preferred while it is within the limit, and passed over for another replica once it is not; another table in the same statement can still be read from that host when its copy is within the limit (ClickHouse's `max_replica_delay_for_distributed_queries`, on every such statement). A statement that filters through a subquery reading another table is sent without these three settings, and the server's own replica choice applies to it, as before this part. Such statements are: an uncached or degraded selector; the exemplar reads; label discovery; and the label cache's sweep. Every aggregate that ClickHouse computes ([api.md §3.6](api.md)), over an instant selector, over a range function or over two of them combined, keeps them, read raw or from a rollup level: its series are sent beside it as a table, after their own lookup where the cache does not list them; whole seconds from `1s` to `3600s`. When every copy of a table on a shard lags that much, the read still answers (`fallback_to_stale_replicas_for_distributed_queries = 1`): from the copy on the host running the statement when it holds one, whatever that copy's delay against the others, and otherwise from the remote copy with the least delay; a chart is then missing what that copy has not yet received until it catches up. Two replicas within the limit can still differ by a build for a moment: a chart can then read its newest step low once, and is right on the next refresh. Each replica's lag is `pulsus_clickhouse_replica_delay_seconds` on `/metrics` and `replicas` on `/admin/api/v1/database`. |
| `PULSUS_LOGQL_SCAN_BUDGET_BYTES` | `50GiB` | approximate best-effort per-query scan guard, **not** a hard byte ceiling: a first page alone over budget fails `QueryTooBroad`, but once at least one page has returned a spent budget (or a later page tripping its cap) returns the survivors so far with `data.stats.pulsus_partial` set; actual bytes scanned can exceed it under query parallelism / shard count (see `PULSUS_LOGQL_PIPELINE_SCAN_FACTOR`). Accepted range `1..=54975581388800` bytes (50 TiB): values above the ceiling are rejected at config load, since they would defeat the per-query scan guard. Scale tuning routes to #25 |
| `PULSUS_LOGQL_PIPELINE_SCAN_FACTOR` | `10` | LogQL pipeline first-page fetch-size hint (must be >= 1): when a query pipeline contains an in-engine dropping stage that cannot push down to SQL (a label filter, or a line filter placed after `line_format`), the engine keyset-pages `limit × factor` rows at a time through the pipeline until the true `limit` fills, the window is exhausted, or the byte scan budget is spent — responses fill exactly to `limit` (no under-return) and never over-return. This is no longer an oversample-and-truncate ceiling; a larger factor only sizes the first page (fewer round-trips). `PULSUS_LOGQL_SCAN_BUDGET_BYTES` is an approximate best-effort scan guard, not a hard byte ceiling: if the first page alone exceeds the budget the query fails `QueryTooBroad`, but once at least one page has returned a spent budget (or a later page tripping its positive cap) returns the survivors so far with `data.stats.pulsus_partial` set — never a zero/unlimited cap. Because ClickHouse enforces the cap per read block per concurrent reader (per thread, per shard), actual bytes can exceed the budget, growing with parallelism and shard count **One label filter is no longer such a stage (issue #544):** an equality or inequality over a **structured-metadata** name compiles into the statement and the request `LIMIT` goes with it, so no paging happens and this factor does not apply. The factor still governs every other dropping stage, and it governs this one again on either fallback: rendered fragments over `MAX_METADATA_FRAGMENT_BYTES`, or a selected stream carrying both the filter's name and that name without its `_extracted` suffix as labels. |
| `PULSUS_LOGQL_MAX_ENTRIES_LIMIT` | `5000` | the most log lines one request may ask for: `limit` on a log query (docs/api.md §2.1) and `line_limit` on the detected-fields routes (§2.6.3). A larger value is `400`. A metric query returns no log lines, so its `limit` is not checked against this. A request that sends neither gets 100 lines, or this setting if it is lower. Below 100, such a request behaves as one that sends the setting itself, for example `limit=50` on a log query or `line_limit=50` for detected fields: it returns or samples fewer lines, and a query with a stage that drops lines after the read fetches smaller pages (that number × `PULSUS_LOGQL_PIPELINE_SCAN_FACTOR` rows), so it can take more of them. Raising it allows larger answers, sorts and pages; the bytes of an answer stay bounded separately. Accepted range `1..=5000000`: anything else is rejected at config load, `0` included. YAML `reader.logql_max_entries_limit` |
| `PULSUS_TEMPLATE_TIMEZONE` | `UTC` | IANA timezone the LogQL `line_format`/`label_format` template time functions (`now`, `date`, `toDate`, `__timestamp__`, …) render local times in. **Server configuration, never host state:** the process `$TZ` and `/etc/localtime` are not consulted, so every node carrying this configuration renders the same text for the same query — the reference resolves the zone per host, which makes one query return different text depending on which server answered it. Set it to the zone your fleet runs in to get exactly the reference's behaviour; it simply has to be stated rather than inherited (see docs/benchmarks/logs-differential-ledger.md, `template-timezone-configured`). An unknown zone name is rejected at config load, never silently replaced |
| `PULSUS_TRACEQL_SCAN_BUDGET_ROWS` | `50000000` | per-query row scan cap on every trace-search read (`max_rows_to_read`, throw); exceeding returns `422 query_too_broad`. The span-name and `q`-narrowed tag-value reads test the newest whole 5-minute buckets holding `R` spans and answer, `R` = max(1, min(10,000,000, this cap / (2 × the statement's `spans` and `traces` reads))) (`docs/api.md` §4.3), except a service-narrowed span-key or resource-key read, which answers from the bucket catalogue there; they reach this cap when one shard's 5-minute bucket at the cut holds more than about `R` spans, or when the cap is set below what one read of every part in the window costs — non-indexable searches are budget-limited, never silently slow. The error origins (`docs/api.md` §4.6) are under it too: an error span inside the window counts twice, one in the five minutes after its end once. Must be >= 1 (`0` is ClickHouse's *unlimited* sentinel — it would silently disable the budget). Accepted range `1..=50000000000`: values above the ceiling are rejected at config load. Scale tuning routes to #25 |
| `PULSUS_TRACEQL_MAX_DEPTH` | `64` | the parent links past which the `>>` and `<<` structural operators refuse a chain. A chain deeper than the bound, in a trace holding a span of every side the search needs, answers `422 query_too_broad`, unless `>>` finds its match within the bound; a cycle is answered, not refused. The limit decides only when a chain is refused: the statement walks every chain to its end, so a lower value does not make it cheaper. `1`–`10000`; `0` is rejected at startup. YAML `reader.traceql_max_depth` |
| `PULSUS_TRACEQL_MAX_SERIES` | `1000` | safety cap on distinct output series a TraceQL metrics `by(...)` query may resolve, any key and up to five of them (issues #182, #596); the metrics statement counts its series inside itself, over the route's own window, and a breach is `422 query_too_broad`, never a silent subset. A `compare()` counts the values it keeps after `topN` on both sides plus four per key (#597). Other ungrouped metrics queries are not capped. Scale tuning routes to #25 |
| `PULSUS_TRACEQL_TAG_LOOKBACK` | `20m` | the window a `/api/traces/v1/tag/{tag}/values` read (and its two aliases) covers when the client sends no usable `start`/`end` (issue #478). Applies only to the reads that touch the span tables — the span-`name` dropdown and any value dropdown narrowed by `q`; an unnarrowed attribute-value read is still the catalog read, bounded by retention alone, and ignores this. The window is `[start, end)` at nanosecond precision, and the reads test at most its newest whole buckets holding `R` spans, `R` = max(1, min(10,000,000, `PULSUS_TRACEQL_SCAN_BUDGET_ROWS` / (2 × the statement's `spans` and `traces` reads))) (`docs/api.md` §4.3), so the knob decides both what a dropdown shows and what it reads. 20 minutes is near what the reference covers for a request without a range: its live store's blocks, kept for 20 minutes after they end. Must be > 0 |
| `PULSUS_LOGQL_READ_MAX_MEMORY_BYTES` | `8589934592` | per-query ClickHouse memory ceiling on **every** LogQL read (`max_memory_usage` + `max_bytes_before_external_group_by=0`, throw-not-spill); a breach returns `422 query_too_broad` naming this knob, never a `500` carrying the raw server exception (issue #398). **One exception, which never turns an answer into a refusal:** when the read that breaches is a lowered metric statement — the bucketed, sliding or reduced read (docs/query-to-sql.md) — the query is not refused; it is run again on the raw-scan read, which carries this same ceiling and returns the `422` if it breaches too. The failed attempt costs at most this ceiling in memory, released before the second read starts, and the time it ran. A timeout of a lowered statement is returned as a timeout, as for any read. Applied at the single settings origin every LogQL dispatch site goes through, including the stage-1 stream resolution `/query_range`, `/series`, `/detected_labels`, `/detected_fields` and `/stats` all share. **Two behaviour notes.** (1) `max_bytes_before_external_group_by=0` overrides an operator profile that enabled spill-to-disk: a wide aggregation that would previously have finished slowly now returns a loud `422` — deliberate, and consistent with every TraceQL read's `PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES`. (2) `max_memory_usage` is per query **per server**: each shard bounds its own execution and the coordinator bounds its own; it is not a cluster-wide total. Must be >= 1 (`0` is ClickHouse's *unlimited* sentinel — it would silently disable the guard). Accepted range `1..=549755813888` bytes (512 GiB): values above the ceiling are rejected at config load. Scale tuning routes to #25 |
| `PULSUS_PROMQL_READ_MAX_MEMORY_BYTES` | `8589934592` | the same per-query memory ceiling on every PromQL read (issue #398), including the label cache's background statements. A breach on a request returns `422` with `errorType: "execution"` — the envelope Prometheus itself returns for a memory refusal — never a `500`. A breach on the **sweep** is unchanged in behaviour: it is logged and the cache keeps answering from what it holds, so a degraded cache still answers `200` with results that may no longer reflect the store. Same per-server, throw-not-spill and `>= 1` rules as `PULSUS_LOGQL_READ_MAX_MEMORY_BYTES`; accepted range `1..=549755813888` bytes. Scale tuning routes to #25 |
| `PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES` | `8589934592` | the same per-query memory ceiling on every TraceQL read (issue #398) — search, tag/tag-value catalog discovery, trace metrics, the service graph, the error origins, and the trace-by-id point read (which previously carried no settings at all). A service graph with a `step` holds a digest per edge and step, so it needs more of it than one without. A breach returns `422 query_too_broad` naming this knob. Same per-server, throw-not-spill and `>= 1` rules; accepted range `1..=549755813888` bytes. Scale tuning routes to #25 |
| `PULSUS_QUERY_EVAL_CONCURRENCY` | `256` | process-wide bound on concurrent CPU-bound PromQL evaluations offloaded onto the blocking pool (the read path's one `spawn_blocking(evaluate)` site); a query past the limit waits (bounded by `PULSUS_QUERY_TIMEOUT`; a breach on the metrics query surface is `503` `timeout` since issue #471, not the `408` this line used to name), never a hard rejection. Default sits below tokio's 512 blocking-pool ceiling yet above realistic heavy-query fan-in, so the uncontended fast path is the norm. Accepted range `1..=256000`: values above the ceiling are rejected at config load — an unbounded value disables the eval bound and can exceed the tokio semaphore permit bound at startup. Scale tuning routes to #25 |
| `PULSUS_TAIL_POLL_INTERVAL` | `1s` | how often an idle (caught-up) live-tail connection re-polls for new rows (must be > 0) |
| `PULSUS_TAIL_MAX_DELAY` | `5s` | ceiling on a tail client's `delay_for` param (docs/api.md §2.4); larger requests are clamped |
| `PULSUS_TAIL_MAX_CONNECTIONS` | `100` | process-wide cap on concurrent tail WebSocket connections; the next one is rejected `429` before the upgrade. Accepted range `1..=100000`: values above the ceiling are rejected at config load — an unbounded cap disables the 429 guard and can exceed the tokio semaphore permit bound at startup. Scale tuning routes to #25 |
| `PULSUS_TAIL_MAX_ENTRIES_PER_FRAME` | `1000` | bound on the per-frame `dropped_entries` representative sample sent to a slow consumer (the exact count always arrives as `dropped_total`). Accepted range `0..=1000000` (`0` = totals-only mode: exact `dropped_total`, empty sample): values above the ceiling are rejected at config load, since they would unbound the retained sample. Scale tuning routes to #25 |
| `PULSUS_TAIL_CHANNEL_DEPTH` | `4` | undelivered tail frames buffered ahead of a slow WebSocket writer before the oldest frame is evicted into `dropped_entries`/`dropped_total`. Accepted range `1..=4000`: values above the ceiling are rejected at config load, since they would make the eviction bound unreachable (an unbounded frame queue). Scale tuning routes to #25 |
| `PULSUS_TAIL_SEND_TIMEOUT` | `30s` | per-send deadline on a tail WebSocket write; a client that stops reading past it is disconnected |
| `PULSUS_TAIL_MAX_FETCH_LIMIT` | `5000` | hard cap on one tail poll's fetched-row `LIMIT`; a client `limit` above it is silently clamped before the query is built. Accepted range `1..=5000000`: values above the ceiling are rejected at config load, since they would make the pre-query clamp inert. Scale tuning routes to #25 |
| `PULSUS_TAIL_CATCHUP_SLICE` | `60s` | maximum time window one tail query may read lines from or sort; backlog catch-up proceeds one slice per query, re-polling immediately until caught up (must be > 0). One query reads timestamps only and may span more: when a stream's labels become readable late, it finds where that stream's lines between `start` and the cursor begin (docs/api.md §2.4) |
| `PULSUS_READ_CACHE_BYTES` | `256MiB` | memory for the read cache of `/api/v1/query_range` answers ([api.md §3.2](api.md)), counted over every allocation an answer keeps; past it the least recently used answer is evicted. `0` turns the cache off. Reader and `all` roles; each process keeps its own, and an `all` process with membership on can copy another member's kept answer into it ([api.md §3.2](api.md)). A sample sent more than 60 s after its own timestamp can be missing from the points an answer kept before it arrived, or before the label cache next listed its series, until they are evaluated again, at most an hour after they were first kept (api.md §3.2) |
| `PULSUS_READ_CACHE_TENANT_SHARE` | `50` | an eviction priority, in percent of `PULSUS_READ_CACHE_BYTES`, `1` to `100`: when room is needed, a tenant whose kept answers hold more than this loses its own least recently used answer first; an answer larger than this share is not kept. It is not a cap: a tenant may hold more while the cache has room |
| `PULSUS_RECENT_METRICS_BYTES` | `256MiB` | `all` role with `PULSUS_PEERS` set: memory for the metric samples this server committed in the last 15 minutes; float samples are held compressed, one stream per series, and a series whose value has not changed and whose samples are evenly spaced holds none; on a typical scrape mix (one sample every 10–60 s) that is about 5 bytes a sample with the series' own overhead, so the default holds about 57 million; an instant `/api/v1/query`, or a `/api/v1/query_range` evaluation (a whole range, or the newest points of one answered from the read cache), whose samples all lie there is answered from it with no ClickHouse statement when every condition of [api.md §3.1](api.md) holds. Past the budget the oldest minute is dropped (a tenant holding more than half loses its own first), and queries reaching into it go to ClickHouse, and a series' samples up to 5 minutes older than the window can stay in memory until the next 10 s sweep trims them; they are never returned and count toward the budget. A tenant whose samples were all dropped keeps a record of a few hundred bytes, the bound that sends those queries to ClickHouse, for 15 minutes after the dropped minute; these records count toward the budget, so with many such tenants the store can hold more than the budget with no samples. `0` turns it off |
| `PULSUS_RECENT_REQUEST_WARN_BYTES` | `128MiB` | the bytes one memory-answered request may hold before it is logged: the samples it gathers from every listed server, the series ids the other listed servers send, the series built from the samples (the list holding them included) and the result. It is predicted before anything is copied: first this server's own samples, from their counts and the label cache's series, then each listed server's answer from its counts as it arrives, added to what is already held. It is checked again after gathering this server's samples, after each answer, after building the series, after each step of a range evaluation (counting what the step allocated) and after evaluating. A request past it is still answered from memory; it is logged once as a warning, with its tenant, query, step, the bytes held when it passed and the most it held, and counted in `pulsus_recent_request_warnings_total`. The series this server holds of the metric that the selector does not select are checked where they lie and count nothing. |
| `PULSUS_RECENT_REQUEST_LIMIT_BYTES` | `1GiB` | the most one memory-answered request may hold, counted and checked as for `PULSUS_RECENT_REQUEST_WARN_BYTES`; at least that value. Past it the request stops at the next check and is answered `422`, `errorType` `execution`, with the error `query needs more than <N> bytes of memory (PULSUS_RECENT_REQUEST_LIMIT_BYTES)`; it is not sent to ClickHouse. A result already produced is answered. One request can pass it by the histogram buckets of one listed server's answer, which are counted once decoded, or by what one evaluation step allocates. A listed server refuses to send more than the smaller of the asking server's value and its own, and the request is answered `422` the same way. The limit is per request: the `PULSUS_RECENT_MAX_CONCURRENT` requests at once hold at most that many times it. |
| `PULSUS_RECENT_MAX_CONCURRENT` | `4` | memory-answered requests at once on this server; a request arriving when all are taken waits for one, up to its deadline |
| `PULSUS_PEER_MAX_CONCURRENT` | `16` | answers to other servers' calls this server builds at once; a call arriving when all are taken waits for one: a samples call until 20 ms before the asking server stops waiting (at most 200 ms after its first call, and never past its request's deadline), a read cache call up to 200 ms; then it is refused, and the asking server sends a samples query to ClickHouse or, for a read cache call, uses another server's answer or evaluates the request ([api.md §3.2](api.md)) |
| `PULSUS_PROFILES_MAX_QUERY_LENGTH` | `24h` | the longest window a profiles query may cover (issue #821, `docs/api.md` §5), measured after the start is raised to the lookback floor; longer is `400 invalid_argument`, `the query time range exceeds the limit`. Must be > 0 |
| `PULSUS_PROFILES_MAX_QUERY_LOOKBACK` | `7d` | how far back a profiles query may reach: a window's start is raised to now minus this, and a window that ends before it answers empty with no statement sent. Must be > 0 |
| `PULSUS_PROFILES_SCAN_BUDGET_ROWS` | `50000000` | per-statement row cap on every profiles read (`max_rows_to_read`, throw); exceeding returns `429 resource_exhausted`, `query_too_broad: PULSUS_PROFILES_SCAN_BUDGET_ROWS`. Must be >= 1 (`0` is ClickHouse's *unlimited*) |
| `PULSUS_PROFILES_MAX_TREE_NODES` | `4194304` | the most result rows one profiles statement may return (`max_result_rows`, throw); exceeding returns `429 resource_exhausted`. Must be >= 1 |
| `PULSUS_PROFILES_MAX_NODES_DEFAULT` | `8192` | the flame graph's node count when a `SelectMergeStacktraces` request sends no `maxNodes` or `0` (issue #823, `docs/api.md` §5): the merged tree is trimmed to it. Must be >= 1 and <= `PULSUS_PROFILES_MAX_NODES_MAX` |
| `PULSUS_PROFILES_MAX_NODES_MAX` | `1048576` | the largest `maxNodes` a flame graph request may send; above it, or negative, is `400 invalid_argument`. Must be >= 1 |
| `PULSUS_PROFILES_MAX_RESULT_BYTES` | `268435456` | the most result bytes one profiles statement may return (`max_result_bytes`, throw); exceeding returns `429 resource_exhausted`. Must be >= 1 |
| `PULSUS_PROFILES_QUERY_MEMORY_BYTES` | `4294967296` | per-statement ClickHouse memory ceiling on every profiles read (`max_memory_usage` + `max_bytes_before_external_group_by=0`, throw-not-spill); a breach returns `429 resource_exhausted`. Must be >= 1 |

## 7. Retention (`schema/schema.sh`)

These variables are read by `schema/schema.sh` alone. They are not configuration of the binary and have no YAML key: a YAML file naming `retention_days` or a `*_landing_retention_hours` key is refused at load as an unknown key.

| Variable | Default | Description |
|----------|---------|-------------|
| `PULSUS_RETENTION_DAYS` | none: required | `R` in the table below, in days. A whole number from `1` to `4294967295` with no leading zero; unset or anything else is refused before the server is contacted ([errors](#schemaschemash-errors)). The script writes it into the TTLs marked `R` below, into each rollup level's (`L`) when `PULSUS_ROLLUP_RETENTION_DAYS` is unset, into the five metric catalogue tables' (`C`) as their least, and into the database comment `retention_days=<N>`; the four landing tables' TTLs (`H`) take their own hours |
| `PULSUS_METRICS_LANDING_RETENTION_HOURS` | `6` | `H` for `metric_landing`, in hours. A whole number from `1` to `168` ([errors](#schemaschemash-errors)). It also sets when a rollup stage's row is due (the table below): 9 h after it is staged for the 60 s level's stage and 11 h for the 720 s level's at the defaults. A stage row is kept at least that long and is removed only by a later TTL merge. A level whose build stops long enough that the stage rows it needs are gone builds those buckets from the level below itself, which reads more but loses nothing. The label cache reads the last 50 minutes of series registrations from `metric_landing`, which the minimum of 1 keeps. |
| `PULSUS_LOG_LANDING_RETENTION_HOURS` | `6` | `H` for `log_landing`, with the same rule |
| `PULSUS_TRACE_LANDING_RETENTION_HOURS` | `6` | `H` for `trace_landing`, with the same rule |
| `PULSUS_PROFILE_LANDING_RETENTION_HOURS` | `6` | `H` for `profile_landing`, with the same rule |
| `PULSUS_ROLLUP_LEVELS` | `60,720,7200,86400` | the rollup levels in seconds, smallest first; empty for none. Its rules are [errors](#schemaschemash-errors) 8-15. Choose levels above the scrape interval: a level at or below it holds about one sample per series and bucket or fewer, so it stores more than raw and saves no rows |
| `PULSUS_ROLLUP_RANGES` | `10800,57600,604800,7776000` | the query range in seconds from which each level is the largest a PromQL range query may read ([api.md](api.md) §3.6), one per level, in level order; a range below the first reads raw. Read only when there are levels, and empty for none. Stored in each level table's comment. Its rules are [errors](#schemaschemash-errors) 16-20 |
| `PULSUS_ROLLUP_COUNTER_BUCKETS` | `5` | the buckets of a level under 720 s that a `rate` or `increase` range covers at least for that level to answer it; from 720 s one bucket answers. Stored in each level table's comment. A whole number from `2` to `1000` with no leading zero ([errors](#schemaschemash-errors)). One bucket would give a `rate` window one point at the levels under 720 s. The distances in [api.md](api.md) §3.6 hold for `5` |
| `PULSUS_COLD_VOLUME` | unset: nothing moves | the volume of `PULSUS_STORAGE_POLICY` (§3) that old parts move to; letters, digits and `_`. Requires the policy; the volume must not be the policy's first, and the policy's `move_factor` must be `0` (`schema/schema.sh` checks every server before it drops anything, exit `1`) |
| `PULSUS_METRICS_HOT_DAYS` | none: required when `PULSUS_COLD_VOLUME` is set, refused when it is not | days after which a metric sample's part moves to the cold volume, from `1` to `PULSUS_RETENTION_DAYS`; the retention itself renders no move rule. Either way the tables stay on the policy, so a new part can still be written to the cold volume when the local volume is full (Tiering, below) |
| `PULSUS_LOGS_HOT_DAYS` | as above | the same for log lines and the log rollups |
| `PULSUS_TRACES_HOT_DAYS` | as above | the same for spans and the trace tables read by time |
| `PULSUS_PROFILES_HOT_DAYS` | as above | the same for profile samples and entries |
| `PULSUS_ROLLUP_RETENTION_DAYS` | unset: every level keeps `PULSUS_RETENTION_DAYS` | each level's retention in days, comma-separated, one per level of `PULSUS_ROLLUP_LEVELS` in its order. Each a whole number from `PULSUS_RETENTION_DAYS` to `4294967295` with no leading zero (set and empty is refused as an empty item), and each but the last at least ⌈the next level's switch point (`PULSUS_ROLLUP_RANGES`) ÷ 86400⌉ + 1, so a range that selects a level finds every day it touches: with the default switch points the first three levels need at least `2`, `8`, `91`. The metric catalogue keeps the largest of `PULSUS_RETENTION_DAYS` and these (`C` below) |
| `PULSUS_ROLLUP_HOT_DAYS` | unset: no level moves | each level's move age in days, one per level; refused when `PULSUS_COLD_VOLUME` is unset. Each a whole number from `1` to that level's retention (set and empty is refused as an empty item); the retention itself renders no move rule |
| `PULSUS_COST_RETENTION_MONTHS` | unset: no cost table | the months the lines of a bill are kept (CostQL), a whole number from `1` to `1200`. Set together with the next one: with both the script builds CostQL's tables ([schemas.md §10](schemas.md)) and states the two values in `cost_sources`' comment; with neither it builds none, and the cost routes answer `503` ([api.md §11](api.md)); one alone is refused ([errors](#schemaschemash-errors)) |
| `PULSUS_COST_REVISION_RETENTION_DAYS` | unset: no cost table | the days a bill's replaced versions are kept, counted from when they were replaced, a whole number from `1` to `36500`. Their lines are removed a day later. Fixed for the life of the database: another value, shorter or longer, is a rebuild with the script, which drops the database. Do not change the comment by hand: a shorter value removes at the next run, a longer one brings nothing back |
| `PULSUS_CARBON_RETENTION_MONTHS` | unset: no carbon table | the months the rows of emissions are to be kept (CarbonQL), a whole number from `1` to `1200`. No published row is removed by it yet. Set together with the next one: with both the script builds CarbonQL's tables ([schemas.md §11](schemas.md)) and states the two values in `carbon_sources`' comment; with neither it builds none, and the carbon routes answer `503` ([api.md §12](api.md)); one alone is refused ([errors](#schemaschemash-errors)) |
| `PULSUS_CARBON_REVISION_RETENTION_DAYS` | unset: no carbon table | the days replaced deliveries of emissions are to be kept, a whole number from `1` to `36500`. None is removed by it yet |

**The binary reads the retention from the database.** At startup it reads the database comment and is not ready until the comment is exactly `retention_days=<N>`; its retry warning names the script. The trace read floor (a read that selects spans by a window reads no span that started `N` days or more before the request, [api.md](api.md) §4), the live-tail lower bound (`N` days and one more before the request) and `/api/v1/status/runtimeinfo`'s `storageRetention` all use that `N`. Changing retention is a rebuild with the script, which drops the database.

**When a row goes.** `R` is `PULSUS_RETENTION_DAYS` and `H` the table's landing hours. `L` is a level's `PULSUS_ROLLUP_RETENTION_DAYS` item, `R` when that is unset, and `C`, the metric catalogue's retention, the largest of `R` and every `L`. A row is due at the time below, computed in whole seconds and capped at `4294967295` (2106-02-07). The server deletes due rows only during a TTL merge, which it runs on a table at most once per `merge_with_ttl_timeout`: `3600` s on the four landing tables and the rollup stages, the server's default `14400` s on every other. "Whole part" keeps a part until every row in it is due, and a part never spans two partitions. "Row by row" deletes each due row.

| Table | Due at | Removed | Partition |
|-------|--------|---------|-----------|
| `log_landing` | `received_ms` + `H` hours | whole part | hour of `received_ms` |
| `log_metrics_<res>` | `bucket_ns` + `R` days | whole part | UTC day of `bucket_ns` |
| `log_patterns` | `bucket_ns` + `R` days | whole part | UTC day of `bucket_ns` |
| `log_samples` | `timestamp_ns` + `R` days | whole part | UTC day of `timestamp_ns` |
| `log_streams` | the end of the UTC month `month` + `R` days | whole part | `month`, a UTC month |
| `log_streams_idx` | the end of the UTC month `month` + `R` days | whole part | `month`, a UTC month |
| `metric_exemplars` | `unix_milli` + `R` days | whole part | UTC day of `unix_milli` |
| `metric_hist_samples` | `unix_milli` + `R` days | whole part | UTC day of `unix_milli` |
| `metric_label_index` | the end of the UTC day of `last_seen` + `C` days | row by row | none |
| `metric_label_values` | the end of the UTC day of `last_seen` + `C` days | row by row | none |
| `metric_labels` | the end of the UTC day of `last_seen` + `C` days | row by row | none |
| `metric_landing` | `received_ms` + `H` hours | whole part | hour of `received_ms` |
| `metric_metadata` | `updated_ns` + `C` days | row by row | none |
| `metric_samples` | `unix_milli` + `R` days | whole part | UTC day of `unix_milli` |
| `metric_samples_<N>s` | the end of the UTC day of `t_end − 1 ms` + `L` days; the first level's last-sample rows, the end of the UTC day of `t_end − 1 ms` + `min(⌈H ÷ 24⌉ + 1, L)` days | whole part | UTC day of `t_end − 1 ms`, last-sample rows apart |
| `metric_samples_<N>s_stage` | `staged_at` + `H` + 2 × ⌈the next level ÷ 3600 s⌉ + 1 hours | whole part | hour of `staged_at` |
| `metric_series` | the end of the UTC day `day` + `C` days | whole part | `day`, a UTC day |
| `profile_adhoc` | `uploaded_at` + `R` days | whole part | UTC day of `uploaded_at` |
| `profile_entries` | `timestamp_ns` + `R` days | whole part | UTC day of `timestamp_ns` |
| `profile_landing` | `received_ms` + `H` hours | whole part | hour of `received_ms` |
| `profile_locations` | the end of the UTC day `day` + 1 day + `R` days | whole part | `day`, the UTC day the row was received |
| `profile_samples` | `timestamp_ns` + `R` days | whole part | UTC day of `timestamp_ns` |
| `profile_series` | the end of the UTC day `day` + `R` days | whole part | `day`, a UTC day |
| `profile_settings` | never: the table has no TTL, and a `Delete` writes a row that hides the setting | — | none |
| `profile_stacks` | the end of the UTC day `day` + 1 day + `R` days | whole part | `day`, the UTC day the row was received |
| `resources` | the end of the UTC day `day` + `R` days | whole part | `day`, a UTC day |
| `service_bucket_resources` | the start of the 5-minute `bucket` + `R` days | whole part | UTC day of `bucket` |
| `service_edges` | `minute` + `R` days; `minute` − 240 s + `R` days on a row whose `conn_type` is empty | whole part | UTC day of `minute` |
| `spans` | `start_ns` + `R` days | whole part | UTC day of `start_ns` |
| `error_spans` | `start_ns` + `R` days | whole part | UTC day of `start_ns` |
| `tag_bucket_values` | the start of the 5-minute `bucket` + `R` days | whole part | UTC day of `bucket` |
| `tag_names` | the end of the UTC day of `last_start_ns` + `R` days | row by row | none |
| `tag_values` | the end of the UTC day of `last_start_ns` + `R` days | row by row | none |
| `trace_landing` | `received_ms` + `H` hours | whole part | hour of `received_ms` |
| `traces` | the end of the UTC day of `last_start_ns` + `R` days | whole part | `day`, the UTC day of the earliest of the trace's spans in one push |

With `PULSUS_COLD_VOLUME` set, a table of a Tiering family (below) also moves to the cold volume at its time column plus its family's `…_HOT_DAYS`; it is still removed at the time above. `profile_stacks` and `profile_locations` keep a row one day longer than a day table's rule, because a sample that names a stack can carry a timestamp after the stack's receive day ends.

CostQL's claimed tables, `cost_sources`, `cost_manifests`, `cost_imports`, `cost_import_steps`, `cost_import_parts` and `cost_publications`, have no TTL: a row is written once and stands. So do CarbonQL's, whose names begin with `carbon_`, and its `carbon_rows`. Three others have one:

| Table | A row expires at | Dropped by | Partition |
|---|---|---|---|
| `focus_rows_CostAndUsage` | the start of the month of `BillingPeriodStart` + `PULSUS_COST_RETENTION_MONTHS` + 1 months | whole part | month of `BillingPeriodStart` |
| `cost_import_digests` | `arrived_at` + 90 days | whole part | month of `arrived_at` |
| `carbon_import_digests` | `arrived_at` + 90 days | whole part | month of `arrived_at` |

An hour is in the server's time zone. `month` is the UTC month of the log lines a stream registration covers; `last_seen` is the latest sample instant a series registration carried; `last_start_ns` is, in `tag_names` and `tag_values`, the latest start of a span carrying the tag and, in `traces`, the latest start of the trace's spans. A row due at the end of a UTC day plus `R` outlives every part of a table partitioned by UTC day that holds the samples or spans it describes, so a registration or index row that was stored is never dropped while its data is stored. It does not make one exist: data can be stored without its registration — a push answered `500`, or `503` on [api.md §1.1](api.md)'s routes, after part of it was stored ([api.md §1.0](api.md)), or a stream whose registration its writer held while the tables lost it ([api.md §2.3](api.md)) — until a later push stores one. The landing tables' rows are read by nothing once their views have run, so their expiry deletes nothing a query reads. The metric catalogue keeps `C` days, so the same holds for a rollup level kept longer than raw.

### Removing old bill lines

Every PulsusDB in the mode `all` or `writer` looks for such lines once when it starts and then every 24 hours, also when there is nothing to remove: it reads the keys of all stored bill lines and the rows of all imports there have been, 10,000 batches at a time, on two threads. In a trial with 1,460,000 imports and 365,000 stored batches, a look at all of them took 77 s, and 311 s of processor time over three servers; one that finds 100,000 to remove ends sooner. What is found goes an hour later. Ten PulsusDBs that start together look ten times.

ClickHouse then writes the parts that hold these lines anew, on every server that has them, in its threads for merges. Each part needs its own size in free room while it is written, and several may be written at once. `system.parts` shows the sizes for `focus_rows_CostAndUsage` (`bytes_on_disk`, `active`), `system.merges` what is being written now; there is no fixed ceiling, so look again as bills grow. Other tables' merges wait longer meanwhile.

If PulsusDB warns each day that a removal is unfinished, the warning has ClickHouse's reason: mostly a full disk or a server that is behind. If it warns that a server does not answer, nothing is removed until all servers of the cluster do; take one that is gone for good out of the cluster's configuration. If it warns that old bills wait for a server, that server does not copy `cost_publications`: see its `system.replication_queue`. The next run goes on by itself, and until then the old lines cost space and change no answer.

A new server that answers alone before it has copied `cost_publications` could make a report leave out a bill: see "Topology requirement".

PulsusDB's database user must see every row of its tables. A row policy or a filter on them is not supported: a bill that PulsusDB cannot see looks like one that was never published, and its lines would be removed.

### Tiering

With `PULSUS_STORAGE_POLICY` and `PULSUS_COLD_VOLUME` set, `schema/schema.sh` gives each table of a family a second TTL rule that moves its parts to the cold volume. A family whose move age equals `PULSUS_RETENTION_DAYS` gets no move rule.

| Family | Tables | Moves after |
|--------|--------|-------------|
| metrics | `metric_samples`, `metric_hist_samples`, `metric_exemplars` | `PULSUS_METRICS_HOT_DAYS` |
| logs | `log_samples`, `log_metrics_<res>`, `log_patterns` | `PULSUS_LOGS_HOT_DAYS` |
| traces | `spans`, `error_spans`, `tag_bucket_values`, `service_bucket_resources`, `service_edges` | `PULSUS_TRACES_HOT_DAYS` |
| profiles | `profile_samples`, `profile_entries` | `PULSUS_PROFILES_HOT_DAYS` |
| levels | `metric_samples_<N>s` | its `PULSUS_ROLLUP_HOT_DAYS` item; no move rule when that is unset or equals the level's retention |
| never moves | `log_landing`, `log_streams`, `log_streams_idx`, `metric_labels`, `metric_label_index`, `metric_label_values`, `metric_landing`, `metric_metadata`, `metric_series`, `profile_adhoc`, `profile_landing`, `profile_locations`, `profile_series`, `profile_settings`, `profile_stacks`, `resources`, `tag_names`, `tag_values`, `trace_landing`, `traces`, and each rollup stage `metric_samples_<N>s_stage` | created without `storage_policy`, on the server's `default` policy |

A part moves when its newest row is older than the move age, so a UTC day `D` of raw data with move age `H` is local until `D + 1 + H` days; rows written for a day already moved go straight to the cold volume. A level's UTC day `D` with move age `H` is local until `D + 1 + H` days, as raw data is.

**A table on the policy can reach the cold volume without a move rule.** When the policy's first volume has no space for a new part — an insert, a merge or a replica's fetch — the server writes that part to the next volume that has space, the cold volume here. `move_factor` `0` stops the server moving existing parts to free space; it does not stop this. So a table on the policy — a family's table before its move age, a family whose move age equals `PULSUS_RETENTION_DAYS`, or a rollup level before its move age or without one — is local only while the local volume has room. The tables in the last row are not on the policy and cannot reach the cold volume.

Every server carries the policy, the same on every replica of every shard. For example, with `PULSUS_STORAGE_POLICY=tiered` and `PULSUS_COLD_VOLUME=cold`:

```xml
<clickhouse>
  <storage_configuration>
    <disks>
      <cold_store>
        <type>s3</type>
        <endpoint>https://BUCKET-ENDPOINT/BUCKET/pulsus/{shard}/{replica}/</endpoint>
        <use_environment_credentials>true</use_environment_credentials>
      </cold_store>
      <cold_cache>
        <type>cache</type>
        <disk>cold_store</disk>
        <path>CACHE-DIRECTORY</path>
        <max_size>CACHE-BYTES</max_size>
      </cold_cache>
    </disks>
    <policies>
      <tiered>
        <volumes>
          <hot><disk>default</disk></hot>
          <cold><disk>cold_cache</disk></cold>
        </volumes>
        <move_factor>0</move_factor>
      </tiered>
    </policies>
  </storage_configuration>
</clickhouse>
```

### `schema/schema.sh` errors

Each is printed as `schema.sh: <message>` on standard error, and the script exits with the code shown. Rows 3 to 44 are the settings, checked in this order before the server is contacted, the first that fails reported. `<what>` is `database`, `cluster`, `dist_suffix` or `storage_policy` in row 3 and the variable's name in rows 6, 7 and 24 to 26; `<1>` is the argument in row 2, the first level in row 15, and `PULSUS_ROLLUP_RETENTION_DAYS` or `PULSUS_ROLLUP_HOT_DAYS` in rows 27 and 28; `<months_name>` and `<days_name>` in rows 42 to 44 are the two retention settings of CostQL or of CarbonQL; other `<…>` are values. Rows 46 to 48 print the statement or the server's answer after them.

| # | Message | Exit |
|---|---|---|
| 1 | `--mode takes single or cluster` | 2 |
| 2 | `unknown argument <1>` | 2 |
| 3 | `<what> must be letters, digits and underscores: <value>` | 2 |
| 4 | `PULSUS_RETENTION_DAYS is not set; retention has no default (docs/configuration.md §7)` | 2 |
| 5 | `PULSUS_RETENTION_DAYS must be a whole number of days from 1 to 4294967295: <retention_days>` | 2 |
| 6 | `<what> must be a whole number of hours from 1 to 168: <value>` | 2 |
| 7 | `<what> must be a whole number of blocks from 1 to 1000000: <value>` | 2 |
| 8 | `PULSUS_ROLLUP_LEVELS: an empty item in '<rollup_levels>'` | 2 |
| 9 | `PULSUS_ROLLUP_LEVELS: <item> is not a whole number of seconds from 1 to 86400` | 2 |
| 10 | `PULSUS_ROLLUP_LEVELS: <item> does not divide a day (86400)` | 2 |
| 11 | `PULSUS_ROLLUP_LEVELS: <item> is below 60 and does not divide 60` | 2 |
| 12 | `PULSUS_ROLLUP_LEVELS: <prev> then <item>: the levels must increase` | 2 |
| 13 | `PULSUS_ROLLUP_LEVELS: <item> is not a multiple of <prev>` | 2 |
| 14 | `PULSUS_ROLLUP_LEVELS: more than 8 levels` | 2 |
| 15 | `PULSUS_ROLLUP_LEVELS: the first level <1> outlives metric_landing: 2 × <period> + 870 > <metrics_landing_hours> × 3600` | 2 |
| 16 | `PULSUS_ROLLUP_RANGES: an empty item in '<rollup_ranges>'` | 2 |
| 17 | `PULSUS_ROLLUP_RANGES: <item> is not a whole number of seconds from 1 to 999999999` | 2 |
| 18 | `PULSUS_ROLLUP_RANGES: <n_ranges> ranges for <n_levels> levels: give one for each level` | 2 |
| 19 | `PULSUS_ROLLUP_RANGES: <prev> then <item>: the ranges must increase` | 2 |
| 20 | `PULSUS_ROLLUP_RANGES: <item> is shorter than its level <level>` | 2 |
| 21 | `PULSUS_ROLLUP_COUNTER_BUCKETS: <counter_buckets> is not a whole number from 2 to 1000` | 2 |
| 22 | `PULSUS_COLD_VOLUME is set and PULSUS_STORAGE_POLICY is not` | 2 |
| 23 | `cold_volume must be letters, digits and underscores: <cold_volume>` | 2 |
| 24 | `<what> is not set; with PULSUS_COLD_VOLUME set each of PULSUS_METRICS_HOT_DAYS, PULSUS_LOGS_HOT_DAYS, PULSUS_TRACES_HOT_DAYS and PULSUS_PROFILES_HOT_DAYS is required` | 2 |
| 25 | `<what> is set and PULSUS_COLD_VOLUME is not` | 2 |
| 26 | `<what> must be a whole number of days from 1 to <retention_days>: <value>` | 2 |
| 27 | `<1>: an empty item in '<2>'` | 2 |
| 28 | `<1>: <list_n> items for <level_n> levels` | 2 |
| 29 | `PULSUS_ROLLUP_RETENTION_DAYS: <item> for the <level>s level is not a whole number of days from <retention_days> to 4294967295` | 2 |
| 30 | `PULSUS_ROLLUP_RETENTION_DAYS: <item> for the <level>s level is too short: the next level's switch point, <from> s, requires <need> retention days` | 2 |
| 31 | `PULSUS_ROLLUP_HOT_DAYS is set and PULSUS_COLD_VOLUME is not` | 2 |
| 32 | `PULSUS_ROLLUP_HOT_DAYS: <item> for the <level>s level is not a whole number of days from 1 to <keep>` | 2 |
| 33 | `--mode cluster needs PULSUS_CLUSTER set to the cluster name` | 2 |
| 34 | `PULSUS_LOG_ROLLUP_RESOLUTION must be a whole number with no leading zero, then ms (at most 12 digits), s (9), m (8), h (6), d (5) or w (4): <rollup>` | 2 |
| 35 | `PULSUS_TRACEQL_INDEXED_ATTRIBUTES: an empty item in '<indexed>'` | 2 |
| 36 | `PULSUS_TRACEQL_INDEXED_ATTRIBUTES: <item>: a resource attribute is read through resource_id, which the span table already indexes` | 2 |
| 37 | `PULSUS_TRACEQL_INDEXED_ATTRIBUTES: <item>: the scope must be span. or event.` | 2 |
| 38 | `PULSUS_TRACEQL_INDEXED_ATTRIBUTES: <item>: the key must be dot-separated segments of letters, digits, '_' and '-'` | 2 |
| 39 | `PULSUS_TRACEQL_INDEXED_ATTRIBUTES: <item>: the key is longer than 128 bytes` | 2 |
| 40 | `PULSUS_TRACEQL_INDEXED_ATTRIBUTES: <item> is listed twice` | 2 |
| 41 | `PULSUS_TRACEQL_INDEXED_ATTRIBUTES: names more than 16 attributes` | 2 |
| 42 | `<months_name> and <days_name> are set together or not at all` | 2 |
| 43 | `<months_name> must be a whole number of months from 1 to 1200: <months>` | 2 |
| 44 | `<days_name> must be a whole number of days from 1 to 36500: <revision_days>` | 2 |
| 45 | `the lines above carry a token this script does not render` | 2 |
| 46 | `CLICKHOUSE_PROTO must be http or https: <proto>` | 2 |
| 47 | `the server refused a request; it said:` | curl |
| 48 | `the server refused this statement:` | 1 |
| 49 | `the server said:` | 1 |
| 50 | `clickhouse at <server>:<port> did not answer within <wait_seconds>s` | 1 |
| 51 | `could not read a version from '<version>'` | 1 |
| 52 | `clickhouse <version> is below the minimum supported version 26.11` | 1 |
| 53 | `cluster '<cluster>' is not defined on <server>:<port>` | 1 |
| 54 | `only <live> of <want_hosts> hosts in cluster '<cluster>' answered within <wait_seconds>s; ON CLUSTER DDL would fail on the rest` | 1 |
| 55 | `<policy_what> is defined on <policy_have> of <policy_want> hosts; every server's configuration must carry it (docs/configuration.md §3)` | 1 |
| 56 | `the file ends in an unterminated statement` | 1 |

### Grammar boundaries

The values at each edge of the two grammars. The dedup-window grammar applies to the four `PULSUS_*_DEDUP_WINDOW` environment variables, as the binary and `schema/schema.sh` read them; a YAML `*_dedup_window` is an integer, held only to `1..=1000000`, and the chart's values schema does not expose these keys. The log-rollup-resolution grammar applies to `PULSUS_LOG_ROLLUP_RESOLUTION` and the YAML `log_rollup_resolution` as the binary reads them, to the variable as `schema/schema.sh` reads it, and to the chart's `log_rollup_resolution`. The tests read this table.

| Result | Grammar | Value |
|---|---|---|
| accepted | dedup window | `1`, `1000000` |
| refused | dedup window | `0`, `01`, `+5`, ` 5`, `1000001`, `10000000`, `1.0` |
| accepted | log rollup resolution | `1ms`, `5s`, `1h`, `2d`, `1w`, `999999999999ms`, `999999999s`, `99999999m`, `999999h`, `99999d`, `9999w` |
| refused | log rollup resolution | `1000000000000ms`, `1000000000s`, `100000000m`, `1000000h`, `100000d`, `10000w`, `0s`, `05s`, ` 5s`, `5s `, `5ns`, `1.5s`, `5` |

## 8. Ruler (M7)

| Variable | Default | Description |
|----------|---------|-------------|
| `PULSUS_RULER_ENABLED` | `false` | mount rule APIs + evaluation loop (mode `all` only) |
| `PULSUS_RULER_POLL_INTERVAL` | `30s` | rule-group reload cadence |
| `PULSUS_RULER_MAX_RESULT_BYTES` | `10MiB` | per-rule evaluation result cap |

## 9. YAML file

Every variable in §§1–6 and §8 maps 1:1 into YAML (env var wins on conflict); §7's are the script's alone. This is the **complete** document schema — unknown keys are rejected; every key shown with its default:

```yaml
# root scalars
mode: all                        # all | writer | reader
host: 0.0.0.0
port: 3100
log_level: info                  # error | warn | info | debug | trace
auth_user: null                  # both set => basic auth; one-sided => startup error
auth_password: null              # secret: never appears in redacted output
admin_user: admin                # the admin UI's pair; /admin/ is always mounted
admin_password: admin            # secret: never appears in redacted output; change it
compat_endpoints: false
cors_origin: "*"
query_timeout: 2m
slow_query_threshold: 2s         # a duration, or off
memory_limit_bytes: null          # the most memory the process may use; null: the smallest of its control groups' limits and the machine's memory
tls_cert: null                   # PEM cert chain path; with tls_key set, the one listener is TLS-only
tls_key: null                    # PEM private key path; one-sided => startup error
storage_policy: null
traceql_indexed_attributes: []   # PULSUS_TRACEQL_INDEXED_ATTRIBUTES
log_rollup_resolution: 5s
metrics_dedup_window: 10000           # blocks each metrics table remembers for deduplication
log_dedup_window: 10000               # blocks each logs table remembers for deduplication
trace_dedup_window: 10000             # blocks each traces table remembers for deduplication
profile_dedup_window: 10000           # blocks each profiles table remembers for deduplication
cluster: null                    # ClickHouse cluster name; enables distributed DDL
dist_suffix: _dist
skip_unavailable_shards: false
availability_zone: null          # this node's AZ; pool prefers clickhouse.servers whose zone matches (§4)
az_detect: off                   # off | aws | gcp | azure | auto — detect zone from cloud instance
                                 # metadata at startup when availability_zone is unset (fail-soft)
read_spread: all                 # all | zone — each read request goes to any server, or to this node's zone first (§4)
peers: []                       # name=host:port entries (§4)
peer_self: null
peer_listen: null
peer_tls_ca_file: null
exp_histogram_mode: classic      # classic | native | dual
otlp_translation_strategy: UnderscoreEscapingWithSuffixes   # UnderscoreEscapingWithSuffixes | UnderscoreEscapingWithoutSuffixes
                                 # | NoUTF8EscapingWithSuffixes | NoTranslation
otlp_promote_scope_metadata: false

clickhouse:
  server: localhost
  port: 9000
  http_port: 8123
  database: pulsus
  auth: "default:"               # user:password, split on first colon; password is secret
  proto: http                    # http | https  (native rejected at startup — ADR 0001)
  tls_skip_verify: false
  tls_ca_file: null              # PEM CA file for https; null = the public roots
  pool_size: 8
  insert_quorum: 0               # replicas that must confirm a block (0 = off; Replicated* only). §Consistency
  insert_quorum_parallel: true   # only applied when insert_quorum > 0
  insert_quorum_timeout: 120s    # 0 < timeout <= query_timeout when insert_quorum > 0 (deadline preempts otherwise)
  select_sequential_consistency: false  # read-your-writes; adds latency, off by default
  servers: []                    # multi-endpoint spreading (overrides `server` when non-empty).
                                 # Each entry: {host, http_port?, zone?}; http_port falls back to
                                 # clickhouse.http_port. IPv6 literal hosts must use this object form,
                                 # not CLICKHOUSE_SERVERS. e.g.:
                                 #   servers:
                                 #     - {host: ch1, zone: az-a}
                                 #     - {host: ch2, http_port: 8123, zone: az-b}

writer:
  batch_bytes: 16MiB
  batch_ms: 200
  landing_batch_ms: 1000         # log, trace, profiles and metrics batch window; 0 sends every push alone
  insert_mode: sync              # sync | async
  ingest_queue_bytes: 256MiB
  log_patterns: true
  discover_log_levels: true
  ingest_dedup: true
  ingest_dedup_window: 5m
  ingest_dedup_max_bytes: 16MiB
  metrics_landing_retries: 3     # resends of a failed metrics landing insert
  metrics_landing_inserters: 4   # insert workers on the metrics landing queue
  metrics_landing_max_rows: 1048576   # per-push landing row ceiling
  log_landing_retries: 3         # resends of a failed logs landing insert
  log_landing_inserters: 4       # insert workers on the logs landing queue
  log_landing_max_rows: 1048576       # per-push landing row ceiling
  trace_landing_retries: 3       # resends of a failed traces landing insert
  trace_landing_inserters: 4     # insert workers on the traces landing queue
  trace_landing_max_rows: 1048576     # per-push landing row ceiling
  profile_landing_retries: 3     # resends of a failed profiles landing insert
  profile_landing_inserters: 4   # insert workers on the profiles landing queue
  profile_landing_max_rows: 1048576   # per-push landing row ceiling
  profile_max_body_bytes: 256MiB      # largest OTLP profiles request body; 0 is no cap
  delivery_tenant_parts: 3     # parts of bills and emissions one tenant may have under way
  delivery_spool_bytes: 8GiB   # disk space all parts under way may take

reader:
  cache_ttl: 60s
  cache_max_series: 50000
  cache_window: 24h
  promql_max_samples: 50000000
  cost_max_series: 10000
  cost_max_rows_read: 1000000000
  carbon_max_series: 10000
  promql_lookback: 5m
  promql_experimental_functions: false
  promql_max_metric_fanout: 1000
  promql_max_cache_scan: 200000
  promql_max_info_series: 100000
  logql_scan_budget_bytes: 50GiB
  logql_pipeline_scan_factor: 10
  logql_max_entries_limit: 5000
  template_timezone: UTC          # IANA zone for LogQL template time functions; never the host's
  traceql_scan_budget_rows: 50000000
  traceql_max_depth: 64
  traceql_max_series: 1000
  traceql_tag_lookback: 20m
  logql_read_max_memory_bytes: 8589934592
  promql_read_max_memory_bytes: 8589934592
  promql_max_replica_delay: 5s
  traceql_read_max_memory_bytes: 8589934592
  query_eval_concurrency: 256
  tail_poll_interval: 1s
  tail_max_delay: 5s
  tail_max_connections: 100
  tail_max_entries_per_frame: 1000
  tail_channel_depth: 4
  tail_send_timeout: 30s
  tail_max_fetch_limit: 5000
  tail_catchup_slice: 60s
  read_cache_bytes: 256MiB
  read_cache_tenant_share: 50
  recent_metrics_bytes: 256MiB
  recent_request_warn_bytes: 128MiB
  recent_request_limit_bytes: 1GiB
  recent_max_concurrent: 4
  peer_max_concurrent: 16
  profiles_max_query_length: 24h
  profiles_max_query_lookback: 7d
  profiles_scan_budget_rows: 50000000
  profiles_max_tree_nodes: 4194304
  profiles_max_result_bytes: 268435456
  profiles_query_memory_bytes: 4294967296
  profiles_max_nodes_default: 8192
  profiles_max_nodes_max: 1048576

ruler:
  enabled: false
  poll_interval: 30s
  max_result_bytes: 10MiB
```

Durations accept `ms|s|m|h|d|w` (`log_rollup_resolution` without spaces or a leading zero and with a digit cap per unit, §3); byte sizes accept binary units (`KiB/MiB/GiB/TiB`), decimal units (`KB/MB/GB/TB`), or a bare integer of bytes.

## 10. Quickstart (podman compose / docker compose)

```yaml
services:
  clickhouse:
    image: clickhouse/clickhouse-server:26.11.11.13
    # A password: without one the image lets the passwordless `default`
    # user connect only from inside its own container. Change it here and in
    # `CLICKHOUSE_AUTH` below.
    environment:
      CLICKHOUSE_PASSWORD: change-me
    volumes: [ clickhouse-data:/var/lib/clickhouse ]
    configs:
      - source: clickhouse-server
        target: /etc/clickhouse-server/config.d/pulsusdb.xml

  # The schema. The binary creates none, so this one-shot service builds it
  # before the server starts: it drops the database and applies
  # `schema/schema.sql` fresh. Set `PULSUS_CLUSTER` here too for a sharded
  # ClickHouse.
  schema:
    image: ghcr.io/digitalis-io/pulsusdb:latest
    entrypoint: [ "/usr/local/share/pulsusdb/schema/schema.sh" ]
    environment:
      CLICKHOUSE_SERVER: clickhouse
      CLICKHOUSE_AUTH: default:change-me
      PULSUS_RETENTION_DAYS: "7"
    # `schema.sh` waits for the server to answer before it sends anything.
    depends_on:
      clickhouse: { condition: service_started }

  pulsusdb:
    image: ghcr.io/digitalis-io/pulsusdb:latest
    environment:
      CLICKHOUSE_SERVER: clickhouse
      CLICKHOUSE_AUTH: default:change-me
    ports: [ "3100:3100" ]
    depends_on:
      clickhouse: { condition: service_started }
      schema: { condition: service_completed_successfully }

  otel-collector:
    image: otel/opentelemetry-collector-contrib:latest
    volumes: [ ./otel-config.yaml:/etc/otelcol-contrib/config.yaml ]
    ports: [ "4317:4317", "4318:4318" ]
    depends_on: [ pulsusdb ]

volumes:
  clickhouse-data:

# From ClickHouse 26.11, symbolizing `trace_log` makes `SYSTEM FLUSH LOGS`
# take tens of seconds.
configs:
  clickhouse-server:
    content: |-
      <clickhouse>
          <trace_log><symbolize>false</symbolize></trace_log>
      </clickhouse>
```

`otel-config.yaml` — the collector receives OTLP from your applications and pushes everything to PulsusDB:

```yaml
receivers:
  otlp:
    protocols: { grpc: { endpoint: 0.0.0.0:4317 }, http: { endpoint: 0.0.0.0:4318 } }

exporters:
  otlphttp:
    endpoint: http://pulsusdb:3100

service:
  pipelines:
    logs:    { receivers: [otlp], exporters: [otlphttp] }
    metrics: { receivers: [otlp], exporters: [otlphttp] }
    traces:  { receivers: [otlp], exporters: [otlphttp] }
    # profiles pipeline requires a collector build with the experimental profiles signal
```

Query via the PulsusDB API (`/api/logs/v1`, `/api/v1`, `/api/traces/v1`, `/api/profiles/v1`). To use existing dashboards or datasources that speak third-party observability APIs, set `PULSUS_COMPAT_ENDPOINTS=true` and point them at `http://pulsusdb:3100`.

**Minimum supported ClickHouse: 26.11** (26.8 to 26.10 return wrong values from wide parts when a read skips granules, so series go missing; servers before 26.3 do not tag an HTTP-200 mid-stream exception, so it cannot be told apart from result text — issue #412). `schema/schema.sh` verifies the server version before it sends anything and refuses an older server; the serving process verifies it again at startup.

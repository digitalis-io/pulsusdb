This is a living record, updated as ClickHouse issues that affect PulsusDB are found.

# ClickHouse issues that affect PulsusDB

Each entry says what goes wrong, which ClickHouse versions it affects, where it is fixed or what replaces
it, and what PulsusDB does about it. "Not established" means no source we hold says.

| Issue | Affected versions | Fix or replacement | PulsusDB action |
|---|---|---|---|
| [1. A read that skips granules returns other granules' values](#1-a-read-that-skips-granules-returns-other-granules-values) | 26.8.21.10, 26.8.55.16, 26.8.56.12, 26.9.46.12, 26.10.2.103, 26.10.22.17 | 26.11.11.13 (upstream pull request 125446) | Minimum version 26.11; every pin is 26.11.11.13 |
| [2. `trace_log` symbolization makes a log flush slow](#2-trace_log-symbolization-makes-a-log-flush-slow) | 26.11 onwards | None; it is a default | `<trace_log><symbolize>false</symbolize></trace_log>` |
| [3. The 26.11 container image isolates the server's filesystem](#3-the-2611-container-image-isolates-the-servers-filesystem) | The 26.11 image | None; it is the image's configuration | `<filesystem_isolation>disabled</filesystem_isolation>` |
| [4. A `text` index read leaves a wrong count in the condition cache](#4-a-text-index-read-leaves-a-wrong-count-in-the-condition-cache) | 26.3.29.7; the full range is not established | Correct on 26.8.21.10 | Minimum version moved to 26.8, then 26.11; PulsusDB no longer uses a `text` index |
| [5. `tokenbf_v1` and `ngrambf_v1` are deprecated](#5-tokenbf_v1-and-ngrambf_v1-are-deprecated) | Not established | The `text` index | Uses both today, for storage (#757) |
| [6. A case-insensitive alternation misses rows on an n-gram index (ClickHouse #124866, ours)](#6-a-case-insensitive-alternation-misses-rows-on-an-n-gram-index) | 26.3.29.7, 26.8.21.10 | Open; candidate fix in upstream pull request 126999 | The exact regex is kept away from the index |
| [7. A streamed error after HTTP 200 cannot be told apart from data](#7-a-streamed-error-after-http-200-cannot-be-told-apart-from-data) | Before 26.3 (seen on 24.8.14.39) | 26.3 | Version floor, and a patch to the vendored client |
| [8. A `(?…)` flag group breaks `match()`'s substring shortcut](#8-a--flag-group-breaks-matchs-substring-shortcut) | 24.8.14.39 | Correct on 26.3.17.110 | Pattern rewrite, still rendered |
| [9. `match()` lets `.` match a newline](#9-match-lets--match-a-newline) | Every version | None; it is how ClickHouse compiles patterns | `(?-s)` prefix on PromQL matchers |
| [10. An invalid regex is not reported when no row reaches it](#10-an-invalid-regex-is-not-reported-when-no-row-reaches-it) | Not established | None | A constant probe per regex matcher |
| [11. A JSON integer past 64 bits reads as a string](#11-a-json-integer-past-64-bits-reads-as-a-string) | 26.8 onwards | None; it is a change in behaviour | Such values go to the in-process route |
| [12. A compressed reply uses ZSTD from 26.10](#12-a-compressed-reply-uses-zstd-from-2610) | 26.10 onwards | None; it is a default | The client asks for LZ4 by name |
| [13. Nine new settings change parallel-replica reads](#13-nine-new-settings-change-parallel-replica-reads) | 26.11.11.13 | None; new settings | All nine exempted; parallel replicas stay off (#943) |
| [14. Reordered conditions skip a per-row refusal](#14-reordered-conditions-skip-a-per-row-refusal) | 26.11.11.13; 26.8.21.10 is not affected | None; new default | Both reorderings off on statements that carry a refusal (#943) |
| [15. `org_id = ''` becomes `empty(org_id)` and loses read-in-order](#15-org_id---becomes-emptyorg_id-and-loses-read-in-order) | 26.11.11.13; 26.8.21.10 is not affected | None; the rewrite is a default | The tenant is `org_id IN (<t>)` in three reads (#943) |
| [16. The series-cap refusal is skipped when a comparison excludes every series](#16-the-series-cap-refusal-is-skipped-when-a-comparison-excludes-every-series) | 26.11.11.13; 26.8.21.10 is not affected | None | Cap and comparison in one predicate (#943) |
| [17. The query condition cache skews a measurement taken by subtraction](#17-the-query-condition-cache-skews-a-measurement-taken-by-subtraction) | 26.11.11.13; 26.8.21.10 is not affected | None; the cache is on by default | Tests turn the cache off where they measure (#943) |

## 1. A read that skips granules returns other granules' values

**What goes wrong.** On a Wide part written with `min_columns_to_activate_adaptive_write_buffer = 1`, a
read that skips granules can return the `fingerprint` values of other granules. Series go missing from the
answer. Example: `avg by (k)(rate(...))` came back as the mean over 199 series instead of 200, because four
series in granules 9 to 11 were returned under their neighbours' IDs.

The fault is in `CompressedReadBufferFromFile::seek`. After a read leaves a used block of exactly S bytes in
the buffer, a seek to (block P, offset S) is treated as already in place, and reading starts at offset 0 of
block P instead.

PulsusDB's test `multi_name_shapes_answer_identically`, in
`crates/pulsus-read/tests/live_metrics_pushed_rate.rs`, found it. It failed on some runs and not others,
because the part layout changes from run to run.

**Affected.** 26.8.21.10, 26.8.55.16, 26.8.56.12, 26.9.46.12, 26.10.2.103 and 26.10.22.17.

**Fixed.** 26.11.11.13, by upstream pull request 125446 (merge commit 840c468d, merged 2026-11-09). It
has no backport label, and 26.10.22.17 does not contain it. Whether earlier 26.11 releases carry it is not
established.

**PulsusDB.** The minimum version is 26.11, and every image pin is 26.11.11.13 (#943). The version check
is `check_version` in `crates/pulsus-schema/src/checks.rs`, and `schema/schema.sh` checks the same.
The development cluster was upgraded on 2026-12-05. The tables still set
`min_columns_to_activate_adaptive_write_buffer = 1` (`schema/schema.sql`).

## 2. `trace_log` symbolization makes a log flush slow

**What goes wrong.** From 26.11, `system.trace_log` symbolizes stacks. That makes a log flush about 80
times as CPU-heavy. A flush that took 0.13 to 0.32 s on 26.8 takes 15 to 34 s on 26.11, and
`SYSTEM FLUSH LOGS` runs past the 30 s timeout the live tests use.

**Affected.** 26.11 onwards.

**Fix.** None; it is the default.

**PulsusDB.** Nothing reads `trace_log.symbols`, so symbolization is off:
`<trace_log><symbolize>false</symbolize></trace_log>`. It is in `ci/clickhouse-cluster/config.d/server.xml`,
which every CI server mounts, and in the quickstart example in `docs/configuration.md` (#943). The
ClickHouse deployment role, kept outside this repository, sets it with `clickhouse_trace_log_symbolize`,
default `false`.

## 3. The 26.11 container image isolates the server's filesystem

**What goes wrong.** The 26.11 container image turns on `filesystem_isolation` (`best_effort`) in its
bundled configuration. Then nothing can run inside the container: the shell and the probe commands that
health checks call are absent, and `clickhouse-client` run as root fails. Every health check stays
unhealthy.

**Affected.** The 26.11 image.

**Fix.** None; it is the image's configuration.

**PulsusDB.** `<filesystem_isolation>disabled</filesystem_isolation>` in
`ci/clickhouse-cluster/config.d/server.xml` and in the quickstart example in `docs/configuration.md`
(#943).

## 4. A `text` index read leaves a wrong count in the condition cache

**What goes wrong.** With a `text` index, a statement that filters the body and puts its other condition in
an explicit `PREWHERE` leaves a query-condition-cache entry under that condition. The next statement with
the same condition counts too few rows. Example, on 300,000 lines:

```sql
SELECT count() FROM logs PREWHERE service = 'api' WHERE body LIKE '%panic%';  -- 100, correct
SELECT count() FROM logs WHERE service = 'api';                               -- 65,536, expected 300,000
```

An absent needle leaves the next count at 0. Turning off any of `query_plan_direct_read_from_text_index`,
`use_skip_indexes_on_data_read` or `use_query_condition_cache` on the first statement corrects it.

**Affected.** 26.3.29.7, measured 2026-10-09. The full range is not established.

**Fixed.** The same statements give 300,000 on 26.8.21.10, measured 2026-10-09. The upstream change and
the first release carrying it are not established. ClickHouse #104781 has the same symptom with a
`bloom_filter` index and was fixed in 26.3.13.13; its own reproduction is correct on 26.3.29.7, so this is
a different case.

**PulsusDB.** While the log body used a `text` index, every LogQL read sent
`query_plan_direct_read_from_text_index = 0` (#624 part 3b). This defect is why the minimum version moved
from 26.3 to 26.8 in October (#624 part 3d). The body index is now a pair of bloom filters (entry 5), so
#757 removed the setting. The minimum version is now 26.11 (entry 1).

## 5. `tokenbf_v1` and `ngrambf_v1` are deprecated

**What it is.** `tokenbf_v1` (whole tokens) and `ngrambf_v1` (n-grams) are bloom-filter skip indexes used
for text search. ClickHouse calls them deprecated: it closed a defect report against `ngrambf_v1` (#124801)
with "ngrambf_v1 index is deprecated". Its replacement is the full-text `text` index, generally available
from 26.2. An open ClickHouse proposal (#120192) suggests a single `bloom_filter` skip index with a
tokenizer and automatic sizing.

**Affected.** Which release deprecated them is not established. 26.8.21.10 creates both with no setting,
warning or log line. Whether a later release warns or refuses them is not established.

**PulsusDB.** The log body index has changed four times:

| Change | Index on `log_samples` |
|---|---|
| Before #624 | `tokenbf_v1` and `ngrambf_v1` on `body` |
| #624 part 3b, 2026-10-09 | `text(tokenizer = ngrams(4))` on `body`, replacing both |
| #758, 2026-10-30 | `text(tokenizer = splitByNonAlpha)` on `upperUTF8(lowerUTF8(body))`, whole words |
| #757, 2026-11-02 | back to `tokenbf_v1` on `upperUTF8(lowerUTF8(body))` and `ngrambf_v1` on `body` |
| #839, 2026-11-12 | the `ngrambf_v1` index moves to `lowerUTF8(body)` |

Today PulsusDB uses the two bloom filters (`schema/schema.sql`). #757 moved back to them for storage: about
8 bytes a line for both against about 44 for the whole-word `text` index, computed rather than measured.
When #624 part 3b moved the other way, the `text` index measured 138,152,395 bytes against 10,771,909 for
the bloom-filter pair, on 1,400,100 lines.

## 6. A case-insensitive alternation misses rows on an n-gram index

PulsusDB raised this as ClickHouse #124866, "text index with ngrams tokenizer ignores (?i) in
match(s, '(?i)(a|b)') and misses rows", on 2026-10-09.

**What goes wrong.** With an n-gram index, `match()` with `(?i)` and an alternation inside brackets finds
only rows where the word has the same case as in the pattern. Example, over 1,000,000 rows:

```sql
SELECT count() FROM logs WHERE match(message, '(?i)(denied|refused)');                            -- 10
SELECT count() FROM logs WHERE match(message, '(?i)(denied|refused)') SETTINGS use_skip_indexes = 0;  -- 30
```

The words taken from inside the brackets lose the `(?i)`, so their n-grams are looked up in the case they
are written in. It happens with the `text` index (`ngrams` tokenizer) and with `ngrambf_v1`. The
`ngrambf_v1` report, #124801, was closed because that index is deprecated, so #124866 reports it against
the `text` index.

**Affected.** 26.3.29.7 and 26.8.21.10.

**Status.** Open. Upstream pull request 126999, opened 2026-10-20 and not merged, says it closes #124866.
No fix version is established.

**PulsusDB.** A `|~` or `!~` pattern that turns case-insensitivity on renders
`match(identity(body), …)`, which no index reads (`regex_predicate` in
`crates/pulsus-read/src/logql/predicate.rs`). In front of it, a positive filter carries a check on its
lower-cased literals, `multiSearchAny(lowerUTF8(body), [...])`, which the `ngrambf_v1` index on
`lowerUTF8(body)` does read (`alternative_checks`, same file, #839). The answer comes from the exact
`match()`.

## 7. A streamed error after HTTP 200 cannot be told apart from data

**What goes wrong.** When a query fails after the server has started sending results with HTTP 200, the
error text arrives in the body with no header or marker. A client cannot tell where the results end and the
error begins.

**Affected.** Before 26.3; seen on 24.8.14.39.

**Fixed.** 26.3 marks a streamed exception and gives its length.

**PulsusDB.** The minimum version moved to 26.3 for this (#376) and is now 26.11. The vendored client reads
the marker and searches the result bytes only when the server declared none (#412,
`vendor/clickhouse/PATCHES.md` §2).

## 8. A `(?…)` flag group breaks `match()`'s substring shortcut

**What goes wrong.** `match()` extracts a substring every match must contain and skips rows without it. A
flag group whose flags carry no `i` leaked its own characters into that substring, so rows were silently
dropped. Example: `match('xaby', '(?s:ab)')` answered 0.

**Affected.** 24.8.14.39.

**Fixed.** All 28 recorded forms are correct on 26.3.17.110. The upstream change is not established.

**PulsusDB.** Patterns with such a head are still rewritten before they are sent (#331,
`clickhouse_match_strategy` in `crates/pulsus-re2/src/re2_syntax.rs`).

## 9. `match()` lets `.` match a newline

**What goes wrong.** ClickHouse compiles `match()` patterns with the regex engine's `dot_nl` option on, so `.` matches a
newline. PromQL reads `.` as not matching a newline.

**Affected.** Every version. **Fix.** None; it is how ClickHouse compiles patterns.

**PulsusDB.** PromQL label matcher patterns are sent with a `(?-s)` prefix
(`crates/pulsus-read/src/metrics/dispatch.rs`, `docs/schemas.md`). For LogQL's line filters and
`| regexp`, the database's reading is the answer, by the owner's decision of 2026-10-09 (#624 part 3a,
`docs/api.md`).

## 10. An invalid regex is not reported when no row reaches it

**What goes wrong.** ClickHouse compiles a `match()` pattern only when it evaluates it on a row. A selector
over a metric with no rows in the window returns an empty success for an invalid pattern, where an error is
expected.

**Affected.** Not established. **Fix.** None.

**PulsusDB.** The read carries one `0 * match('', <pattern>) = 0` line per regex matcher. ClickHouse folds
that constant while analysing the query, so a bad pattern fails before any part is read (#315,
`docs/schemas.md`).

## 11. A JSON integer past 64 bits reads as a string

**What goes wrong.** From 26.8, an integer outside `[-2^63, 2^64)` in a JSON document reads back as a
quoted string, where 26.3 refused the document. A LogQL count over `| json` would then group
`{"code":18446744073709551616}` as `code="18446744073709551616"` instead of `1.8446744073709552e+19`.

**Affected.** 26.8 onwards. **Fix.** None; it is a change in behaviour. Whether ClickHouse treats it as a
defect is not established.

**PulsusDB.** A quoted value of 19 or more digits is left to the in-process route (#624 part 3d,
`crates/pulsus-read/src/logql/sql.rs`).

## 12. A compressed reply uses ZSTD from 26.10

**What goes wrong.** From 26.10, a reply to a `compress=1` request is compressed with
`network_compression_method`, which defaults to ZSTD. The vendored client decodes only LZ4, so every reply
failed and PulsusDB never became ready. 26.8.21.10 answers with LZ4 whatever the setting says.

**Affected.** 26.10 onwards. **Fix.** None; it is the default.

**PulsusDB.** The vendored client adds `network_compression_method=lz4` to every request that asks for a
compressed reply (`vendor/clickhouse/PATCHES.md` §5).

## 13. Nine new settings change parallel-replica reads

**What changed.** 26.11.11.13 adds nine settings to the families PulsusDB pins or exempts: five
`automatic_parallel_replicas_*` settings (`ignore_thresholds`, `max_duplicated_read_ratio`,
`remember_boundary`, `statistics_drift_ratio`, `undecided_retry_after_executions`), three that tune a
parallel-replica read (`parallel_replicas_allow_merge_tables`, `parallel_replicas_for_object_storage_tables`,
`parallel_replicas_for_queries_with_multiple_tables`), and `distributed_group_by_top_k`, an internal setting the
initiator sends only in parallel-replica mode. The test `every_answer_family_member_is_pinned_or_exempt`
failed with the nine names missing.

**Affected.** 26.11.11.13. **Fix.** None; they are new settings.

**PulsusDB.** All nine are exempt in `ANSWER_FAMILIES` (`crates/pulsus-clickhouse/src/settings.rs`). The
first eight take effect only with parallel replicas on, and every read pins `enable_parallel_replicas = 0`. At 0
and 2, `distributed_group_by_top_k` changed no measured count, local or across two shards (#943).

## 14. Reordered conditions skip a per-row refusal

**What goes wrong.** A TraceQL `!attr` condition is checked per row by a demand,
`(throwIf(<non-boolean present>, msg) + toUInt8(E)) = 1`, which refuses the query when the attribute is not a
boolean. 26.11 adds `short_circuit_function_evaluation_reorder_arguments` (default 1). With
`allow_reorder_prewhere_conditions` (1 on both versions), it evaluates the cheaper condition first. When that
condition excludes the offending row, the demand never runs and the refusal becomes an empty answer. Example:
in a sibling search, `parent_span_id != ''` excludes the root span holding a string `x`. 26.8.21.10 answers code
395; 26.11.11.13 answers with nothing. Over 30 relation cases, 30 refused on 26.8.21.10 and 20 on 26.11.11.13.

**Affected.** 26.11.11.13; 26.8.21.10 is not affected. **Fix.** None; the new setting defaults to on.

**PulsusDB.** A statement that carries at least one demand is sent with `allow_reorder_prewhere_conditions = 0`
and `short_circuit_function_evaluation_reorder_arguments = 0`; with both at 0, all 30 cases refuse again. Other
statements are sent as before, and the SQL is unchanged. The helper is `keep_demand_order` in
`crates/pulsus-read/src/traces/exec.rs` (#943).

## 15. `org_id = ''` becomes `empty(org_id)` and loses read-in-order

**What goes wrong.** In 26.11, `optimize_empty_string_comparisons` (default 1 on both versions) also rewrites
`LowCardinality` columns. `org_id = ''` becomes `empty(org_id)`, the read loses its fixed key prefix, and with it
read-in-order. Example: the tag cut over 3 × 50,000 spans read 37,360 rows in reverse order on 26.8.21.10, and
all 150,000 on 26.11.11.13. `org_id IN ('')` and `org_id = 'blue'` are not rewritten.

**Affected.** 26.11.11.13; 26.8.21.10 is not affected. **Fix.** None; the rewrite is a default.

**PulsusDB.** Three reads render the tenant as `org_id IN (<t>)`: the tag cut and the tag-name read
(`crates/pulsus-read/src/traces/spans/tags.rs`), and the LogQL statement
`metric_raw_samples_sliding_with_rx` (`crates/pulsus-read/src/logql/sql.rs`). The tenant check accepts that form only with the request's own single
literal (`crates/pulsus-read/src/traces/tenant_scope.rs`). On 26.11.11.13 the tag cut reads 29,168 rows in reverse
order with the same answer. Every other string comparison keeps the rewrite (#943).

## 16. The series-cap refusal is skipped when a comparison excludes every series

**What goes wrong.** A grouped TraceQL metrics instant query with a comparison filters twice: the series cap
(`WHERE over = 0`, where `over` is a `throwIf`) and then the comparison. 26.11 merges the two layers and
evaluates the comparison first. With four series, a cap of 3 and a comparison that excludes every series,
26.8.21.10 refuses with the cap and 26.11.11.13 answers with 0 series. Example:
`{} | count_over_time() by(resource.service.name) > 100`.

**Affected.** 26.11.11.13; 26.8.21.10 is not affected. **Fix.** None.

**PulsusDB.** When the query is grouped and has a comparison, the cap and the comparison are one predicate,
`(over + toUInt8(<c>)) = 1`. `+` does not short-circuit, so the cap is checked on every row. This restores the
cap refusal on both versions with no extra read (`instant_sql` in `crates/pulsus-read/src/traces/spans/metrics.rs`,
#943).

## 17. The query condition cache skews a measurement taken by subtraction

**What goes wrong.** A test measured one table's rows as the difference between two runs: the statement as
sent, then the same text with that table swapped for an empty one. On 26.11.11.13 the first run fills the query
condition cache, and the second run skips a granule of another table on the strength of it. The difference was
1,024 rows, or −1,024 with the runs in the other order, though the statement read no row of the measured table.
26.8.21.10 gave 0 either way. The product's answer is not affected.

**Affected.** 26.11.11.13; 26.8.21.10 is not affected. **Fix.** None; the cache is on by default.

**PulsusDB.** The test's `rows_read` sends `use_query_condition_cache = 0` and reads the setting back from
`system.query_log` (`crates/pulsus-read/tests/live_metrics_rollup.rs`), as the gates in
`crates/pulsus-read/tests/query_log_gates.rs` already did (#943).

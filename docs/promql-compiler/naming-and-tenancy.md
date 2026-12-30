# The two renderers: series naming and tenancy

Every statement names two things that have gone wrong before: **which tenant** it reads and **which series** it reads. In the target, each is written by exactly one renderer, and nothing else may write it (I4, I6).

## 1. Series naming

### 1.1 Today: six forms, chosen route by route

| form | SQL | used by (today) |
|---|---|---|
| inline list | `fingerprint IN ('…', …)` (`render_fingerprint_list`, `sample_sql.rs:521`) | listed raw reads, routed reads, level pushes up to 256 series, the histogram scope |
| lookup inside | `fingerprint IN (<lookup>)`, repeated at each use | cache-miss reads, raw pushed aggregates, join sides, routed misses |
| set from an array | `WITH … AS level_ids` … `IN (SELECT arrayJoin(level_ids))` (`grouped_sql.rs:1869`, `:1872`) | level pushes above 256 series or from a lookup (#983) |
| `has()` over an array | `WITH CAST([…]) AS ids0` … `has(ids0, fingerprint)` (`sample_sql.rs:400`) | the merged listed read |
| scalar tuple | `(SELECT (groupArray(fingerprint), …)) AS mem` … `IN fps` | name-less pushed aggregates |
| lookup statement | a separate statement whose rows become a list | a cache miss with at most 128 series held (`exec.rs:3074`) |

**All of them prune.** On dev's ClickHouse 26.11.11.13, `EXPLAIN indexes = 1` on `metric_samples` with 130 IDs and a 6 h window shows `fingerprint in 130-element set`, 438 of 370,217 granules. That holds for the inline list, `has()` over an array, the set from an array, the nested lookup, and the set from a looked-up array alike. The choice between forms is therefore about repeated lookups, planning work and text size, not pruning.

### 1.2 Target: one rule, `names::render`

| `naming` | form | text |
|---|---|---|
| `Listed`, at most 256 series | **inline** | the IDs at each read; members from the list |
| `Listed`, more than 256 | **array once** | `CAST([…], 'Array(UInt128)') AS series_ids` in `WITH`; reads `fingerprint [GLOBAL] IN (SELECT arrayJoin(series_ids))` |
| `Lookup` | **array from the lookup, once** | `(SELECT groupUniqArray(fingerprint) FROM (<lookup>)) AS series_ids`; a grouped join keeps its own copy |
| `Listed`, rendered text over the text cap | **external** (step P3) | the IDs, ranks and labels sent as an external-data table on the same HTTP request; `IN (SELECT fp FROM ids)` |
| any, at the cap, before P3 | **legacy** | the shape's statement as today |

Rationale for the boundary at 256 (measured in #983): below about 130 series no form is reliably faster, and setting up the array costs about 4 ms. A grouped join reading its IDs through the array used up to 10 % more memory, hence the exception. Above 256 series, writing the list once instead of three or four times removes most of the text: 808 IDs once is 39,689 bytes against 74,331 inline twice. Parsing that text is what dominates planning for wide panels.

Members (the rank and group key each series contributes):
- a plain aggregate with no grouping and one metric name needs **no join**: rank is ID order;
- `by (…)` writes only the grouped labels;
- `without (…)` writes all labels;
- a join side keeps every label, because vector matching reads labels the outer grouping drops.

**External data, measured on dev.** A 45-ID external table:
- with `EXPLAIN indexes = 1`: `fingerprint in 45-element set`, `Granules: 118/581430`;
- `metric_samples_dist … GLOBAL IN (SELECT fp FROM ids)`: 62,988 rows of exactly 45 series.

The query text stays constant-size whatever the list length, and membership is the list's, not a fresh lookup's.

### 1.3 Replica selection follows the form

The dispatcher keeps the three lag-guard settings (`max_replica_delay_for_distributed_queries`, `fallback_to_stale_replicas_for_distributed_queries`, `prefer_localhost_replica`, `exec.rs:5300`) only for a statement whose every `IN (…)` is free of a table read (`one_table_per_access`, `dispatch.rs:213`; scoping, `dispatch.rs:280`). So the form decides which replica serves the statement:
- an inline or array form keeps the guard;
- a nested lookup drops it.

`Statement.settings` records the effective settings. Lag measures delay, not row inclusion, so any listed read can differ from a lookup read at a moment when replicas disagree.

## 2. Tenancy

### 2.1 The predicate

Every metrics table read carries `org_id = <tenant>`, or `hs.org_id = <tenant>` for the aliased histogram table, written from the request's `Tenant` (`TenantSql::sql_literal`, `metrics/mod.rs:181`, `:185`; escaped by `ch_string`, `logql/escape.rs:52`).

**The one exception:** the level build markers, `kind = 1 AND org_id = '' AND fingerprint = 0` (`rollup.rs:809`, `grouped_sql.rs:1186`). Each shard writes them once for every tenant; they carry no tenant data. A non-default tenant's read must still see them, so that it cuts its answer at the newest bucket built.

### 2.2 Today and target

| | today | target (step 6) |
|---|---|---|
| where the predicate is written | 34 production call sites of `sql_literal()` across six files, plus one hand-written `format!("org_id = {} AND ({})", …)` for the histogram scope (`exec.rs:3806`) | `table_read(table, alias, &tenant)` only |
| where the tenant comes from | passed by argument through every builder | `CompiledQuery.tenant`, nowhere else |
| how it is checked | per-statement tests | the tenancy contract before every phase ([contracts.md](contracts.md)): every metrics `FROM` has its predicate; the build-marker disjunct is checked as its own disjunct |

### 2.3 Why the fixture needs two tenants with the same labels

A fingerprint is a hash of the label set, not of the tenant. Two tenants with identical labels therefore share IDs. An ID list from the wrong tenant, or a read missing its predicate, returns the other tenant's rows **under valid IDs**.

The step 0 test data therefore runs every case in tenants `''` and `t2`, with identical labels, different values, and one series only in `t2`. On dev data copied to two tenants, deleting the predicate from one read of the raw aggregate changed its answer digest from `13b80ae8486f` to `a708e210ad17`, so the fixture detects the defect.

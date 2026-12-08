Archived 2026-12-07: replaced by the CostQL functional design (wiki `costql-functional-design`).

# CostQL technical design: bill ingest

**Design only. Nothing in this document is built.** Part of #923 (epic #921), one of three documents
under [`technical-design.md`](technical-design.md), which holds the shared decisions (T1 to T26), the
owner's decisions on #923 and the parts list. This document covers files, attempts, retries, ownership,
overwrite and append, push, collection, the stage and publication. The high-level design
([`design.md`](design.md), "the HLD") and its decisions D1 to D29 bind it.

Every SQL statement and DDL block below carries a label such as `[I7]`. Each was run, as shown with its
placeholders filled, on a single node and on a two-shard cluster of ClickHouse 26.8.21.10; the run and
its results are in [`measure/ingest/`](../measure/ingest/) (§10).

## 1. Tables

This document owns `cost_usage`, `cost_usage_stage`, `cost_deliveries`, `cost_scope_owners` and the view
`cost_usage_focus`. The tokens are those of `schema/schema.sql`; `{{cost_retention_months}}` is
`PULSUS_COST_RETENTION_MONTHS` (T15).

```sql
-- [I1]
CREATE TABLE IF NOT EXISTS {{db}}.cost_usage{{on_cluster}}
(
    org_id LowCardinality(String),
    source_provider LowCardinality(String),
    focus_version LowCardinality(String),
    delivery_id LowCardinality(String),
    cost_source LowCardinality(String),
    received_at DateTime64(3, 'UTC'),
    AllocatedMethodDetails Nullable(String) CODEC(ZSTD(1)),
    AllocatedMethodId LowCardinality(Nullable(String)),
    AllocatedResourceId Nullable(String) CODEC(ZSTD(1)),
    AllocatedResourceName Nullable(String) CODEC(ZSTD(1)),
    AllocatedTags Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    AvailabilityZone LowCardinality(Nullable(String)),
    BilledCost Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    BillingAccountId LowCardinality(String),
    BillingAccountName LowCardinality(Nullable(String)),
    BillingAccountType LowCardinality(String),
    BillingCurrency LowCardinality(String),
    BillingPeriodEnd DateTime('UTC'),
    BillingPeriodStart DateTime('UTC'),
    CapacityReservationId Nullable(String) CODEC(ZSTD(1)),
    CapacityReservationStatus LowCardinality(Nullable(String)),
    ChargeCategory LowCardinality(String),
    ChargeClass LowCardinality(Nullable(String)),
    ChargeDescription LowCardinality(Nullable(String)),
    ChargeFrequency LowCardinality(String),
    ChargePeriodEnd DateTime('UTC') CODEC(Delta(4), ZSTD(1)),
    ChargePeriodStart DateTime('UTC') CODEC(Delta(4), ZSTD(1)),
    CommitmentDiscountCategory LowCardinality(Nullable(String)),
    CommitmentDiscountId Nullable(String) CODEC(ZSTD(1)),
    CommitmentDiscountName LowCardinality(Nullable(String)),
    CommitmentDiscountQuantity Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    CommitmentDiscountStatus LowCardinality(Nullable(String)),
    CommitmentDiscountType LowCardinality(Nullable(String)),
    CommitmentDiscountUnit LowCardinality(Nullable(String)),
    CommitmentProgramEligibilityDetails Nullable(String) CODEC(ZSTD(1)),
    ConsumedQuantity Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    ConsumedUnit LowCardinality(Nullable(String)),
    ContractApplied Nullable(String) CODEC(ZSTD(1)),
    ContractedCost Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    ContractedUnitPrice Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    EffectiveCost Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    HostProviderName LowCardinality(Nullable(String)),
    InvoiceDetailId Nullable(String) CODEC(ZSTD(1)),
    InvoiceId LowCardinality(Nullable(String)),
    InvoiceIssuerName LowCardinality(String),
    ListCost Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    ListUnitPrice Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    PricingCategory LowCardinality(Nullable(String)),
    PricingCurrency LowCardinality(Nullable(String)),
    PricingCurrencyContractedUnitPrice Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    PricingCurrencyEffectiveCost Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    PricingCurrencyListUnitPrice Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    PricingQuantity Nullable(Decimal(38, 12)) CODEC(ZSTD(1)),
    PricingUnit LowCardinality(Nullable(String)),
    ProviderName LowCardinality(String),
    PublisherName LowCardinality(String),
    RegionId LowCardinality(Nullable(String)),
    RegionName LowCardinality(Nullable(String)),
    ResourceId Nullable(String) CODEC(ZSTD(1)),
    ResourceName Nullable(String) CODEC(ZSTD(1)),
    ResourceType LowCardinality(Nullable(String)),
    ServiceCategory LowCardinality(String),
    ServiceName LowCardinality(String),
    ServiceProviderName LowCardinality(String),
    ServiceSubcategory LowCardinality(String),
    SkuId LowCardinality(Nullable(String)),
    SkuMeter LowCardinality(Nullable(String)),
    SkuPriceDetails Nullable(String) CODEC(ZSTD(1)),
    SkuPriceId Nullable(String) CODEC(ZSTD(1)),
    SubAccountId LowCardinality(Nullable(String)),
    SubAccountName LowCardinality(Nullable(String)),
    SubAccountType LowCardinality(Nullable(String)),
    Tags Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    x_columns Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    alloc_labels Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    service_provider_name LowCardinality(String) ALIAS if(ServiceProviderName != '', ServiceProviderName, ProviderName),
    INDEX idx_charge_start ChargePeriodStart TYPE minmax GRANULARITY 1,
    INDEX idx_charge_end ChargePeriodEnd TYPE minmax GRANULARITY 1
)
--@single  ENGINE = MergeTree
--@cluster ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/{{db}}.cost_usage', '{replica}')
PARTITION BY (org_id, source_provider, BillingAccountId, BillingPeriodStart)
ORDER BY (org_id, BillingPeriodStart, ServiceName, ResourceId, ChargePeriodStart)
TTL BillingPeriodStart + toIntervalMonth({{cost_retention_months}})
SETTINGS old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, ttl_only_drop_parts = 1, index_granularity = 8192, allow_nullable_key = 1, auto_statistics_types = ''{{storage_policy_local}};
```

The 67 FOCUS columns are every Cost and Usage column of FOCUS 1.0 to 1.4 (D10). A column is `Nullable`
when any of those versions allows it null (47 columns), so a historical null stays null; so are the four
costs, which FOCUS never allows null but which a file can still leave empty (§4); the other 16 hold `''`
for a missing value. `Tags` and `AllocatedTags` are maps (D4), whose null reads as an empty map.

| column | holds |
|---|---|
| `org_id`, `source_provider`, `focus_version` | the tenant (D3), the export's provider (D28), the declared version or `unknown` (D26) |
| `delivery_id` | the attempt that published the row (§2) |
| `cost_source` | `billed`, or `allocated` for the allocator's rows ([`tid-allocation.md`](tid-allocation.md)) |
| `x_columns` | every file column that is no FOCUS 1.0 to 1.4 column, under its own name; empty values left out |
| `alloc_labels` | an allocated row's telemetry labels; empty on a bill row |
| `service_provider_name` | the computed column of HLD §4.1; no storage |

```sql
-- [I2]
CREATE TABLE IF NOT EXISTS {{db}}.cost_usage_stage{{on_cluster}} AS {{db}}.cost_usage
ENGINE = MergeTree
PARTITION BY (org_id, source_provider, BillingAccountId, BillingPeriodStart)
ORDER BY (org_id, BillingPeriodStart, ServiceName, ResourceId, ChargePeriodStart)
TTL BillingPeriodStart + toIntervalMonth({{cost_retention_months}})
SETTINGS old_parts_lifetime = 60, index_granularity = 8192, allow_nullable_key = 1, auto_statistics_types = ''{{storage_policy_local}};
```

The stage has the columns, keys and storage policy `REPLACE PARTITION` and `ATTACH PARTITION … FROM`
require, and `cost_usage`'s TTL: a part keeps the expiry it was written with, so a stage without it
published parts expiring in 1970 (`ttl-*.txt`). It is not replicated; only the attempt holding a scope's
lease (§5), on its pinned endpoint (T7), writes that scope's partition. There is no landing table.

```sql
-- [I3]
CREATE TABLE IF NOT EXISTS {{db}}.cost_deliveries{{on_cluster}}
(
    org_id LowCardinality(String),
    delivery_id String,
    content_key String,
    source LowCardinality(String),
    mechanism LowCardinality(String),
    focus_version LowCardinality(String),
    source_provider LowCardinality(String),
    BillingAccountId LowCardinality(String),
    BillingPeriodStart DateTime('UTC'),
    state LowCardinality(String),
    files Array(String) CODEC(ZSTD(1)),
    rows UInt64,
    violations Map(LowCardinality(String), String),
    received_at DateTime64(3, 'UTC'),
    applied_at DateTime64(3, 'UTC')
)
--@single  ENGINE = MergeTree
--@cluster ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/{{db}}.cost_deliveries', '{replica}')
PARTITION BY toYYYYMM(received_at)
ORDER BY (org_id, delivery_id, source_provider, BillingAccountId, BillingPeriodStart)
TTL toDateTime(received_at) + toIntervalMonth({{cost_retention_months}})
SETTINGS old_parts_lifetime = 60, ttl_only_drop_parts = 1, index_granularity = 8192{{storage_policy_local}};
```

One row per attempt and scope and state: `publishing` before the swap, `applied` or `emptied` after.
`files` lists what the attempt delivered to the scope, each as `<path>|<size>|<modification time>` for a
collected file or `push:<SHA-256>` for a pushed body; `content_key` is the hex of `compose128`
(`crates/pulsus-model/src/fingerprint.rs:84`) over the tenant, the source, the provider and the sorted
`files`. No read of a cost answer reads this table.

```sql
-- [I4]
CREATE TABLE IF NOT EXISTS {{db}}.cost_scope_owners{{on_cluster}}
(
    org_id LowCardinality(String),
    source_provider LowCardinality(String),
    BillingAccountId LowCardinality(String),
    BillingPeriodStart DateTime('UTC'),
    version UInt64,
    owner_source LowCardinality(String),
    owner_since DateTime64(3, 'UTC'),
    lease_holder String,
    lease_until DateTime64(3, 'UTC'),
    published_at DateTime64(3, 'UTC'),
    weights_hash UInt64,
    changed_by String
)
--@single  ENGINE = MergeTree
--@cluster ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/{{db}}.cost_scope_owners', '{replica}')
ORDER BY (org_id, source_provider, BillingAccountId, BillingPeriodStart, version)
TTL BillingPeriodStart + toIntervalMonth({{cost_retention_months}})
--@single  SETTINGS old_parts_lifetime = 60, index_granularity = 8192, enable_block_number_column = 1, non_replicated_deduplication_window = 100000{{storage_policy_local}};
--@cluster SETTINGS old_parts_lifetime = 60, index_granularity = 8192, enable_block_number_column = 1, replicated_deduplication_window = 100000, replicated_deduplication_window_seconds = 3600{{storage_policy_local}};
```

Every change of a scope's record adds a row with the next version (§5); no row is replaced.
`lease_holder` is the attempt id holding the publication lease, empty when free. `published_at` and
`weights_hash` are inputs of the hourly timer ([`tid-allocation.md`](tid-allocation.md)).

```sql
-- [I5]
CREATE VIEW IF NOT EXISTS {{db}}.cost_usage_focus{{on_cluster}} AS
SELECT org_id, focus_version,
    AllocatedMethodDetails, AllocatedMethodId, AllocatedResourceId, AllocatedResourceName,
    AllocatedTags, AvailabilityZone, BilledCost, BillingAccountId, BillingAccountName,
    BillingAccountType, BillingCurrency, BillingPeriodEnd, BillingPeriodStart, CapacityReservationId,
    CapacityReservationStatus, ChargeCategory, ChargeClass, ChargeDescription, ChargeFrequency,
    ChargePeriodEnd, ChargePeriodStart, CommitmentDiscountCategory, CommitmentDiscountId,
    CommitmentDiscountName, CommitmentDiscountQuantity, CommitmentDiscountStatus,
    CommitmentDiscountType, CommitmentDiscountUnit, CommitmentProgramEligibilityDetails,
    ConsumedQuantity, ConsumedUnit, ContractApplied, ContractedCost, ContractedUnitPrice,
    EffectiveCost, HostProviderName, InvoiceDetailId, InvoiceId, InvoiceIssuerName, ListCost,
    ListUnitPrice, PricingCategory, PricingCurrency, PricingCurrencyContractedUnitPrice,
    PricingCurrencyEffectiveCost, PricingCurrencyListUnitPrice, PricingQuantity, PricingUnit, RegionId,
    RegionName, ResourceId, ResourceName, ResourceType, ServiceCategory, ServiceName,
    service_provider_name AS ServiceProviderName, ServiceSubcategory, SkuId, SkuMeter, SkuPriceDetails,
    SkuPriceId, SubAccountId, SubAccountName, SubAccountType, Tags
FROM {{db}}.cost_usage
WHERE cost_source = 'billed';
```

Direct SQL reads the view, never `cost_usage`, whose allocated rows would count a node twice (HLD §4).
On a cluster all five are as T1 and the owner's decision Q2 set: `cost_usage`, `cost_deliveries` and
`cost_scope_owners` are `ReplicatedMergeTree` on `/clickhouse/tables/all/`, the stage a `MergeTree` on
each node, the view on each node.

## 2. A delivery attempt

A delivery is one pushed body, or one group of collected files (§9), with one mechanism per scope,
`overwrite` or `append`. Each attempt, a retry included, gets a random 128-bit **attempt id**: the lease
holder, and the `delivery_id` of every row it publishes. Every statement of an attempt goes to one
endpoint (`ChClient::pinned()`, T7).

```mermaid
sequenceDiagram
    participant S as Push or collection
    participant A as Attempt
    participant O as cost_scope_owners
    participant G as cost_usage_stage
    participant U as cost_usage
    S->>A: a body or a group of files
    A->>A: 1. covered scopes and the header, without writing
    A->>O: 2. read each covered scope's record
    alt a scope belongs to another source
        A-->>S: refused, naming the owner, nothing written
    else all free or its own
        A->>O: 3. take each lease, claiming the free scopes
        A->>A: 4. what is new for each scope
        A->>G: 5. drop those scopes' stage partitions, parse each file once into them, check
        alt a file is refused
            A->>G: drop the partitions
            A-->>S: refused, nothing published
        else every file parsed
            loop each scope with something new
                A->>U: 6. REPLACE, ATTACH or DROP the scope's partition
                A->>G: 7. drop the stage partition
            end
            A-->>S: applied, or nothing new
        end
        A->>O: 8. release every lease, giving back unused claims
    end
```

*Figure 1. One attempt. Nothing is written before step 3. Every file of the delivery is parsed and checked
before the first swap, so a refused file publishes no scope. Each scope is replaced whole; between two
scopes' swaps a reader sees the first new and the second old (§7). Every lease taken is released in step
8 on every path.*

| step | statements | §  |
|---|---|---|
| 1 | push: none (PulsusDB scans the spooled body); collection: `[I21]`, then `[I6]` | 3, 4 |
| 2 | `[I7]` | 5 |
| 3 | `[I8]` then `[I9]`, per scope | 5 |
| 4 | `[I10]` (overwrite) or `[I11]` (append), per scope | 6 |
| 5 | `[I12]` per scope; the parse `[I13]` once per file; `[I19]`; the allocator's rows ([`tid-allocation.md`](tid-allocation.md)) | 4, 6 |
| 6, 7 | per scope: `[I14]`, `[I7]` for the lease, `[I15]`, `[I16]` or `[I17]`, `[I18]`, `[I12]` | 6 |
| 8 | `[I8]`, `[I9]` per scope | 5 |

An unchanged delivery costs the scope read (collection), `[I7]`, a lease and a release per covered scope
(two writes and two read-backs each), and `[I10]` or `[I11]` per scope; it writes no bill row.

## 3. Covered scopes

A scope is (`org_id`, `source_provider`, `BillingAccountId`, `BillingPeriodStart`), one partition (D19,
owner's decision Q1). An attempt's **covered scopes** are found before anything is written (D29, owner's
decision Q5):

| delivery | how | covered scopes |
|---|---|---|
| push | PulsusDB writes the body to a file under `cost.spool_dir`, hashing it (SHA-256), then reads the `BillingAccountId` and `BillingPeriodStart` of every row from that file | the pushing tenant's scope of every distinct pair |
| collection | `[I21]` reads each file's header and first row (the same rows ClickHouse reads to learn a file's columns before any query of it); `[I6]` reads the group's files in full for their scope columns. With the one parse, a collected file is read twice in full (Q5) | per rule, below |

```sql
-- [I6] the scopes of a collected group; {source} is the group's table function call
SELECT _path,
       {org_id expression} AS org_id,
       ifNull(nullIf(nullIf(toString(BillingAccountId), ''), 'NULL'), '') AS account,
       parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(BillingPeriodStart), ''), 'NULL'), 'UTC') AS period
FROM {source}
GROUP BY _path, org_id, account, period
ORDER BY _path, org_id, account, period
SETTINGS input_format_csv_use_best_effort_in_schema_inference = 0
```

```sql
-- [I21] a collected file's header; {source} as in [I6]
SELECT * FROM {source} LIMIT 0
SETTINGS input_format_csv_use_best_effort_in_schema_inference = 0, input_format_max_rows_to_read_for_schema_inference = 1
FORMAT TSVWithNames
```

| routing rule | `{org_id expression}` | covered scopes of an overwrite |
|---|---|---|
| push | `'{X-Scope-OrgID}'` | the scopes the body has |
| whole bill | `'{source tenant}'` | the scopes the files have |
| by sub-account | `transform(ifNull(nullIf(nullIf(toString(SubAccountId), ''), 'NULL'), ''), [{ids}], [{tenants}], '{source tenant}')` | for each (account, billing period) the files have, the source tenant's and each named tenant's |
| by tag | the same over the tag's value (§4's `Tags` expression) | as by sub-account |

An overwrite empties a covered scope the files have no rows for (HLD §5); an append covers only scopes
it has rows for. `[I6]` returns, per file, the scopes it holds, which §6's append rule uses.

## 4. Parsing

ClickHouse parses every file (T4): a pushed body through `input()`, a collected file through the
object-storage table function named by its source, with the settings `input_format_with_names_use_header
= 1`, `format_csv_allow_single_quotes = 0`, `input_format_csv_trim_whitespaces = 0` and, for a collected
CSV file, `input_format_csv_use_best_effort_in_schema_inference = 0`, so every CSV field is read as the
string the file holds and keeps its spaces; a Parquet column is read as its own type. With `c` = `nullIf(nullIf(toString(<file
column>), ''), 'NULL')` (an empty field and the word `NULL` are null, T17):

| stored column | expression |
|---|---|
| a nullable FOCUS string column, the four JSON detail columns | `c`; null when the file lacks the column |
| a never-null FOCUS string column | `ifNull(c, '')` |
| a period column | `assumeNotNull(parseDateTimeBestEffortOrNull(c, 'UTC'))`, checked |
| the four costs | `toDecimal128OrNull(c, 12)`, checked; a null amount stays null |
| a nullable decimal column | `toDecimal128OrNull(c, 12)` |
| `Tags`, `AllocatedTags` | a map: string values unquoted, `true` as `'true'` (D4), numbers as written, `null` as `''` |
| `x_columns` | `mapFilter((k, v) -> v != '', map('<name>', ifNull(c, ''), …))` over the non-FOCUS columns |

**Refusals.** What the table cannot hold or a read cannot place refuses the file whole, each a
`throwIf` in the `WHERE` (`422` with its message, ClickHouse code 395): a null `BillingAccountId` or
`BillingCurrency`; a period column that does not parse; a decimal column that is present and does not
parse; a period ending before it starts.

**Version rules are reported, not refused.** For the declared version, each column whose definition says
"Allows nulls: False" should be present when it is Mandatory and non-null in every row the file
supplies it for:

| version | Mandatory and never null | never null when supplied |
|---|---|---|
| 1.0, 1.1, 1.2 | `BilledCost`, `BillingAccountId`, `BillingCurrency`, `BillingPeriodEnd`, `BillingPeriodStart`, `ChargeCategory`, `ChargePeriodEnd`, `ChargePeriodStart`, `ContractedCost`, `EffectiveCost`, `InvoiceIssuerName`, `ListCost`, `ProviderName`, `PublisherName`, `ServiceCategory`, `ServiceName` | 1.0: `ChargeFrequency`; 1.1: and `ServiceSubcategory`; 1.2: and `BillingAccountType` |
| 1.3 | those of 1.2 and `ServiceProviderName` | as 1.2 |
| 1.4 | those of 1.3 without `ProviderName` and `PublisherName` | as 1.2, and `PricingCurrency`, `PricingCurrencyEffectiveCost` |

The lists are the column definitions at the specification's tags `v1.0` to `v1.4`. After the parse,
`[I19]` reports, per scope and column, the count of the attempt's staged rows that break them, or
`missing` for a Mandatory column the file lacks; each scope's report goes into its `cost_deliveries`
row's `violations` and its entry of the push response, and is logged. The rows are stored as the file has them (D10): the FOCUS
project's own published 1.0 sample leaves `ContractedCost` null in 7 of its 1,000 rows, against 1.0's
rule, and refusing would refuse that provider's whole bill. So a 1.2 or 1.3 row's null `PricingCurrency`
is stored null and not reported, and a 1.4 row's is stored null and reported (owner's decision Q9,
[`technical-design.md`](technical-design.md) §2). A collected file's version
is its metadata file's `FocusVersion`, else the source's `focus_version`, else `unknown`, which has no
version rules; a push's is its `focus_version` parameter.

Each file is parsed once, into every covered scope that takes something new from it: `{scope filter}` is
`(<account>, <period>) IN (…)` over `[I6]`'s account and period expressions and the list of those scopes,
with the routing expression added for a routed source. The parse of fixture F's 1.2 file (§11), as run:

```sql
-- [I13]
INSERT INTO {{db}}.cost_usage_stage (org_id, source_provider, focus_version, delivery_id, cost_source, received_at, BillingAccountId, BillingCurrency, BillingPeriodStart, BillingPeriodEnd, ChargePeriodStart, ChargePeriodEnd, ChargeCategory, ChargeClass, ResourceId, PricingCurrency, InvoiceIssuerName, ProviderName, PublisherName, ServiceCategory, ServiceName, BilledCost, EffectiveCost, ListCost, ContractedCost, x_columns)
SELECT
    '{tenant}',
    'P',
    '1.2',
    '{attempt}',
    'billed',
    now64(3),
    ifNull(nullIf(nullIf(toString(`BillingAccountId`), ''), 'NULL'), ''),
    ifNull(nullIf(nullIf(toString(`BillingCurrency`), ''), 'NULL'), ''),
    assumeNotNull(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`BillingPeriodStart`), ''), 'NULL'), 'UTC')),
    assumeNotNull(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`BillingPeriodEnd`), ''), 'NULL'), 'UTC')),
    assumeNotNull(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`ChargePeriodStart`), ''), 'NULL'), 'UTC')),
    assumeNotNull(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`ChargePeriodEnd`), ''), 'NULL'), 'UTC')),
    ifNull(nullIf(nullIf(toString(`ChargeCategory`), ''), 'NULL'), ''),
    nullIf(nullIf(toString(`ChargeClass`), ''), 'NULL'),
    nullIf(nullIf(toString(`ResourceId`), ''), 'NULL'),
    nullIf(nullIf(toString(`PricingCurrency`), ''), 'NULL'),
    ifNull(nullIf(nullIf(toString(`InvoiceIssuerName`), ''), 'NULL'), ''),
    ifNull(nullIf(nullIf(toString(`ProviderName`), ''), 'NULL'), ''),
    ifNull(nullIf(nullIf(toString(`PublisherName`), ''), 'NULL'), ''),
    ifNull(nullIf(nullIf(toString(`ServiceCategory`), ''), 'NULL'), ''),
    ifNull(nullIf(nullIf(toString(`ServiceName`), ''), 'NULL'), ''),
    toDecimal128OrNull(nullIf(nullIf(toString(`BilledCost`), ''), 'NULL'), 12),
    toDecimal128OrNull(nullIf(nullIf(toString(`EffectiveCost`), ''), 'NULL'), 12),
    toDecimal128OrNull(nullIf(nullIf(toString(`ListCost`), ''), 'NULL'), 12),
    toDecimal128OrNull(nullIf(nullIf(toString(`ContractedCost`), ''), 'NULL'), 12),
    mapFilter((k, v) -> v != '', map('x_Note', ifNull(nullIf(nullIf(toString(`x_Note`), ''), 'NULL'), '')))
FROM input('`BillingAccountId` Nullable(String), `BillingCurrency` Nullable(String), `BillingPeriodStart` Nullable(String), `BillingPeriodEnd` Nullable(String), `ChargePeriodStart` Nullable(String), `ChargePeriodEnd` Nullable(String), `ChargeCategory` Nullable(String), `ChargeClass` Nullable(String), `ResourceId` Nullable(String), `PricingCurrency` Nullable(String), `InvoiceIssuerName` Nullable(String), `ProviderName` Nullable(String), `PublisherName` Nullable(String), `ServiceCategory` Nullable(String), `ServiceName` Nullable(String), `BilledCost` Nullable(String), `EffectiveCost` Nullable(String), `ListCost` Nullable(String), `ContractedCost` Nullable(String), `x_Note` Nullable(String)')
WHERE throwIf(isNull(nullIf(nullIf(toString(`BillingAccountId`), ''), 'NULL')), 'BillingAccountId is missing') = 0
  AND throwIf(isNull(nullIf(nullIf(toString(`BillingCurrency`), ''), 'NULL')), 'BillingCurrency is missing') = 0
  AND throwIf(isNull(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`BillingPeriodEnd`), ''), 'NULL'), 'UTC')), 'BillingPeriodEnd is missing or is not a date and time') = 0
  AND throwIf(isNull(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`BillingPeriodStart`), ''), 'NULL'), 'UTC')), 'BillingPeriodStart is missing or is not a date and time') = 0
  AND throwIf(isNull(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`ChargePeriodEnd`), ''), 'NULL'), 'UTC')), 'ChargePeriodEnd is missing or is not a date and time') = 0
  AND throwIf(isNull(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`ChargePeriodStart`), ''), 'NULL'), 'UTC')), 'ChargePeriodStart is missing or is not a date and time') = 0
  AND throwIf(isNotNull(nullIf(nullIf(toString(`BilledCost`), ''), 'NULL')) AND isNull(toDecimal128OrNull(nullIf(nullIf(toString(`BilledCost`), ''), 'NULL'), 12)), 'BilledCost is not a number') = 0
  AND throwIf(isNotNull(nullIf(nullIf(toString(`ContractedCost`), ''), 'NULL')) AND isNull(toDecimal128OrNull(nullIf(nullIf(toString(`ContractedCost`), ''), 'NULL'), 12)), 'ContractedCost is not a number') = 0
  AND throwIf(isNotNull(nullIf(nullIf(toString(`EffectiveCost`), ''), 'NULL')) AND isNull(toDecimal128OrNull(nullIf(nullIf(toString(`EffectiveCost`), ''), 'NULL'), 12)), 'EffectiveCost is not a number') = 0
  AND throwIf(isNotNull(nullIf(nullIf(toString(`ListCost`), ''), 'NULL')) AND isNull(toDecimal128OrNull(nullIf(nullIf(toString(`ListCost`), ''), 'NULL'), 12)), 'ListCost is not a number') = 0
  AND throwIf(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`ChargePeriodEnd`), ''), 'NULL'), 'UTC') < parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`ChargePeriodStart`), ''), 'NULL'), 'UTC'), 'ChargePeriodEnd ends before it starts') = 0
  AND throwIf(parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`BillingPeriodEnd`), ''), 'NULL'), 'UTC') <= parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(`BillingPeriodStart`), ''), 'NULL'), 'UTC'), 'BillingPeriodEnd ends before it starts') = 0
  AND {scope filter}
FORMAT CSVWithNames
```

```sql
-- [I19] the version rules broken, per scope, for fixture F's 1.2 header
SELECT org_id, source_provider, BillingAccountId, BillingPeriodStart,
       mapFilter((k, v) -> v != '0', map('BilledCost', toString(countIf(isNull(BilledCost))), 'ChargeCategory', toString(countIf(ChargeCategory = '')), 'ContractedCost', toString(countIf(isNull(ContractedCost))), 'EffectiveCost', toString(countIf(isNull(EffectiveCost))), 'InvoiceIssuerName', toString(countIf(InvoiceIssuerName = '')), 'ListCost', toString(countIf(isNull(ListCost))), 'ProviderName', toString(countIf(ProviderName = '')), 'PublisherName', toString(countIf(PublisherName = '')), 'ServiceCategory', toString(countIf(ServiceCategory = '')), 'ServiceName', toString(countIf(ServiceName = ''))))
FROM {{db}}.cost_usage_stage
WHERE delivery_id = '{attempt}'
GROUP BY org_id, source_provider, BillingAccountId, BillingPeriodStart
```

## 5. The scope record: owner and lease

A scope's record is its `cost_scope_owners` row with the highest `version`, the smallest `_block_number`
among rows of that version. A free scope has none (version 0). It changes only by compare-and-set:

1. `[I7]` reads the records of the scopes in question, at time `r`.
2. If more than 60 s have passed since `r`, read again. Otherwise `[I8]` inserts one row with version
   `v + 1` and `changed_by` the attempt id, under the token `cost-scope/<hex of compose128 over the
   scope>/<v + 1>`. The insert passes no `async_insert` setting, so the `0` that
   `insert_settings_with` (`crates/pulsus-clickhouse/src/client.rs:304`) sets stays. On a cluster it is a quorum insert.
3. `[I9]` reads back every row of version `v + 1`, every 200 ms for at most 30 s. The write is won only
   if every row it returns is this attempt's.

```sql
-- [I7] the records, one per scope that has one; {consistency} is 1 on a cluster, 0 on one node
SELECT org_id, source_provider, BillingAccountId, BillingPeriodStart, version, owner_source, lease_holder, lease_until, owner_since, published_at, weights_hash
FROM {{db}}.cost_scope_owners
WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) IN ({scopes})
ORDER BY org_id, source_provider, BillingAccountId, BillingPeriodStart, version DESC, _block_number ASC
LIMIT 1 BY org_id, source_provider, BillingAccountId, BillingPeriodStart
SETTINGS select_sequential_consistency = {consistency}
```

```sql
-- [I8] one write; {quorum} is ", insert_quorum = 'auto', insert_quorum_parallel = 0" on a cluster
INSERT INTO {{db}}.cost_scope_owners (org_id, source_provider, BillingAccountId, BillingPeriodStart, version, owner_source, owner_since, lease_holder, lease_until, published_at, weights_hash, changed_by)
SETTINGS insert_deduplicate = 1, insert_deduplication_token = '{token}'{quorum}
VALUES ({scope}, {v + 1}, '{owner}', {owner_since}, '{holder}', {lease_until}, {published_at}, {weights_hash}, '{attempt}')
```

```sql
-- [I9] the read-back
SELECT changed_by
FROM {{db}}.cost_scope_owners
WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({scope}) AND version = {v + 1}
SETTINGS select_sequential_consistency = {consistency}
```

Every write copies the record's `owner_since`, `published_at` and `weights_hash` from `[I7]` unless the
operation changes them:

| operation | precondition on the record | row written |
|---|---|---|
| take the lease | owner empty or this source; lease empty or `lease_until` past | owner this source (claimed if it was empty, `owner_since` now), `lease_holder` the attempt id, `lease_until` now + 1 h |
| release | `lease_holder` this attempt | lease cleared; `published_at` now and `weights_hash` the weights used, only when a scope was published |
| give back a claim | this attempt claimed it and published nothing in it | owner empty, lease cleared |
| transfer (operator) | lease empty or past | owner the new source |

**Why one writer wins.** Two writers of `v + 1` send one token; while it is in the window, ClickHouse
keeps the first block and drops the second (through Keeper, ClickHouse's coordination service, on a
cluster; through the table's deduplication log on one node). On a cluster the quorum insert returns
only once a majority of replicas hold the row, and `select_sequential_consistency = 1` reads only from a
replica holding every quorum write, so a read-back sees every row of `v + 1` that was acknowledged
(`insert_quorum_parallel = 0` serialises quorum inserts into the table; a writer refused by that, code
286, is a loser and reads again). The window is 100,000 blocks, and 3,600 s on a cluster; a writer inserts within
60 s of its read. If a token were ever forgotten and both rows landed, a writer that reads back after
both sees two rows and loses, and the record names the earlier block: at most one winner, possibly
none, and a loser retries. Measured on 26.8 (`cas-*.txt`), on each layout: 20 races of two sources and
10 of one source each had exactly one winner, each caller's own outcome checked, and a second take while
the first's lease was live was refused (the runner fails otherwise); with a one-block window, the
eviction order of the review gave A the win and B the loss; with both read-backs delayed, both lost and
the record named A.

```mermaid
sequenceDiagram
    participant A as Attempt of source A
    participant B as Attempt of source B
    participant O as cost_scope_owners
    A->>O: read scope S: no record
    B->>O: read scope S: no record
    A->>O: insert version 1, owner A, token S/1
    B->>O: insert version 1, owner B, token S/1
    Note over O: the second block with token S/1 is dropped
    A->>O: read back version 1: only A's row
    B->>O: read back version 1: A's row
    A->>A: proceeds
    B->>B: refused, naming owner A, having written nothing
```

*Figure 2. The first-delivery race (D29). Two attempts of one source race the same way: different
attempt ids, one winner.* An attempt covering several scopes takes their leases in scope order; refused
at a later scope, it gives back its claims, so two first deliveries overlapping in time and scopes can
leave a claim row and its give-back row (T18).

## 6. Publishing a scope

Under the scope's lease, on the pinned endpoint. Deliveries and the hourly timer
([`tid-allocation.md`](tid-allocation.md)) publish through the same steps; only how the stage is filled
differs. `{s}` is the scope's partition tuple.

**Is there anything new.** An overwrite is skipped only when the scope holds exactly its snapshot, which
`[I10]` reads from the rows the scope holds: the rows of that one overwrite attempt and no appended row,
or no row after an emptying overwrite of the same content. So a retry of the current snapshot publishes
nothing, an overwrite after an append replaces the appended rows (design.md:338), and returning to an
earlier snapshot publishes it again. An append parses only the files `[I11]` does not
list as already delivered to the scope by any applied attempt of either mechanism, so a file added to a
closed group is appended alone and an unchanged group publishes nothing.

```sql
-- [I10] the scope's current snapshot: the content key of the one overwrite attempt whose rows are all of the
-- scope's billed rows, or of an emptying overwrite when the scope has no rows; '' otherwise
SELECT multiIf(n = 1 AND k != '', k, n = 0 AND last.1 = 'emptied', last.2, '')
FROM (SELECT
  (SELECT uniqExact(delivery_id) FROM {{db}}.cost_usage
   WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({scope}) AND cost_source = 'billed') AS n,
  (SELECT any(content_key) FROM {{db}}.cost_deliveries
   WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({scope}) AND mechanism = 'overwrite'
     AND delivery_id IN (SELECT DISTINCT delivery_id FROM {{db}}.cost_usage
                         WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({scope}) AND cost_source = 'billed')) AS k,
  (SELECT argMax((toString(state), content_key), applied_at) FROM {{db}}.cost_deliveries
   WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({scope}) AND state IN ('applied', 'emptied')) AS last)
SETTINGS select_sequential_consistency = {consistency}
```

```sql
-- [I11] the file revisions already delivered to the scope: by an applied attempt, or by a publishing one whose rows the scope holds
SELECT DISTINCT arrayJoin(files)
FROM {{db}}.cost_deliveries
WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({scope})
  AND (state IN ('applied', 'emptied')
       OR (state = 'publishing' AND delivery_id IN (SELECT DISTINCT delivery_id FROM {{db}}.cost_usage
                                                   WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({scope}))))
SETTINGS select_sequential_consistency = {consistency}
```

`[I14]` and `[I18]` are quorum inserts on a cluster, as `[I8]` is, and `[I10]` and `[I11]` read with
`select_sequential_consistency`, so a retry on another replica sees every recorded publication.

**The steps.** Drop the stage partitions of every scope taking something new (`[I12]`), so the stage holds
nothing of an earlier attempt or timer run; fill them (the parse `[I13]` once per file, or the timer's
copy), refusing the whole delivery if any file fails; add the allocator's rows; then per scope record
`publishing` (`[I14]`); read the lease again (`[I7]`) and stop if it is gone; swap (`[I15]` overwrite
with rows, `[I16]` append, `[I17]` an overwrite of a covered scope with no rows, since 26.8 refuses
`REPLACE PARTITION` from an empty source, code 36); record the result (`[I18]`); drop the stage partition
(`[I12]`); release.

```sql
-- [I12]
ALTER TABLE {{db}}.cost_usage_stage DROP PARTITION {s};
-- [I14]
INSERT INTO {{db}}.cost_deliveries (org_id, delivery_id, content_key, source, mechanism, focus_version, source_provider, BillingAccountId, BillingPeriodStart, state, files, rows, violations, received_at, applied_at)
SETTINGS async_insert = 0{quorum}
VALUES ({tenant}, '{attempt}', '{content_key}', '{source}', '{mechanism}', '{version}', {provider}, {account}, {period}, 'publishing', {files}, {rows}, {violations}, now64(3), now64(3));
-- [I15]
ALTER TABLE {{db}}.cost_usage REPLACE PARTITION {s} FROM {{db}}.cost_usage_stage;
-- [I16]
ALTER TABLE {{db}}.cost_usage ATTACH PARTITION {s} FROM {{db}}.cost_usage_stage;
-- [I17]
ALTER TABLE {{db}}.cost_usage DROP PARTITION {s};
-- [I18]
INSERT INTO {{db}}.cost_deliveries (org_id, delivery_id, content_key, source, mechanism, focus_version, source_provider, BillingAccountId, BillingPeriodStart, state, files, rows, violations, received_at, applied_at)
SETTINGS async_insert = 0{quorum}
VALUES ({tenant}, '{attempt}', '{content_key}', '{source}', '{mechanism}', '{version}', {provider}, {account}, {period}, '{applied or emptied}', {files}, {rows}, {violations}, now64(3), now64(3))
```

Measured on both layouts (`publish-*.txt`), with fixture F through these statements and `[I13]`:

| sequence | November, billing period |
|---|---|
| deliveries 1 to 3 | the HLD's totals |
| a whole retry of delivery 1 or 3; a retry after an attempt interrupted with its stage filled | unchanged, `nothing new` |
| snapshot 1 after snapshot 2 | USD 300 |
| the closed group replayed; then with one file of USD 5 added | unchanged; USD 255, EUR 10 |
| two timer-style copies | unchanged |
| snapshot 2 overwritten after that append; then again | USD 250, EUR 10; `nothing new` |
| an emptying overwrite, repeated | no rows; `nothing new` |
| two files for scopes A and B, B's with an amount `ten` | refused, code 395; neither scope has a row |
| one file for accounts A and B, B's `PublisherName` empty | each scope's `violations`: A `{}`, B `{'PublisherName':'1'}` |
| an unchanged delivery after a publication that wrote `weights_hash` 867 | the record's `owner_since`, `published_at` unchanged, `weights_hash` still 867 |
| cluster: an append of USD 5 on node 1 while node 2 fetches no delivery history; then the retry on node 2; then again on node 1 | `[I14]` fails (code 319, quorum not reached), nothing swapped, 100; published, 105, one `applied` row for the file; `nothing new`, 105 |

Every published part expires at its billing period plus the retention; each delivery history row holds
its scope's staged row count.

## 7. What an observer sees when part of an attempt fails

| what fails | stored | a reader sees | next |
|---|---|---|---|
| step 2, another owner | nothing | no change | `409` naming the owner |
| the parse, a check, of any file | the attempt's stage partitions, dropped; every file is parsed before the first swap | no change in any scope | `422`; collection skips the files until they change |
| between two scopes' swaps | the first new, the second old | each scope whole | the retry finds the first current (`[I10]`) or delivered (`[I11]`) and publishes the second |
| after a swap, before `[I18]` | the scope new, a `publishing` row, the lease held | the new rows | the lease expires within the hour; the retry finds the rows by their attempt id |
| the endpoint dies | that node's stage partitions | no change, or the scopes already swapped | the retry runs on another endpoint and drops its stage partitions first |
| `[I14]` cannot reach its quorum | the `publishing` row on fewer replicas; nothing swapped | no change | the retry, on any replica, publishes |
| a replica has not fetched a swap | the previous part there | the previous snapshot | the replica fetches it; measured 0.46–1.92 s ([`technical-design.md`](technical-design.md) §4) |

## 8. Push

`POST /api/cost/v1/push`, on the collector role (T8). The body is one FOCUS CSV file with a header,
plain or gzip, of the tenant in `X-Scope-OrgID` (D18); it may hold any number of billing accounts and
periods. PulsusDB spools it under `cost.spool_dir` (default the system temporary directory), at most
`cost.push_max_bytes`, finds its covered scopes (§3), admits it (§5), and streams the spooled file to
ClickHouse through `insert_formatted_body` once, with every covered scope it publishes in `{scope
filter}`. The spool file is deleted when the attempt ends.

| parameter | required | meaning |
|---|---|---|
| `source` | yes | 1 to 64 bytes of `[A-Za-z0-9_.-]`; ownership is recorded as `push:<source>` |
| `provider` | yes | `source_provider` (D28) |
| `mechanism` | yes | `overwrite` or `append` |
| `focus_version` | no | `1.0` to `1.4`; absent is `unknown` |

| status | when | body |
|---|---|---|
| `200` | published, or nothing new | `{"delivery_id","content_key","scopes":[{"billing_account_id","billing_period","state","rows","violations"}]}`, `state` `applied`, `emptied` or `unchanged`, `violations` the counts of `[I19]` |
| `400` | a parameter missing or malformed; no header line | `{"error"}` |
| `409` | a covered scope has another owner | `{"error","owner"}` |
| `413` | the body exceeds `cost.push_max_bytes` | `{"error"}` |
| `422` | a refusal of §4, or a scope or period column absent | `{"error"}`, the refusal's message |
| `503` | a lease held by another attempt after 60 s | `{"error"}` |

## 9. Collection

Each configured source is collected every `interval` (default 1 h): list the files with `[I20]`, whose
`{listing}` is `<table function>(<named collection>, url = '<glob>', format = 'One')` (run with
`file('<glob>', 'One')`; the `One` format reads no data); group them by `delivery_key` (a regular expression
with one capture group over `_path`, default the directory); wait for a group whose newest file is
younger than `settle` (default 10 minutes); run one attempt per group, oldest first, one at a time per
source. Each covered scope takes the source's `mechanism.open` while its billing period's end is in the
future and `mechanism.closed` after. §6's rules decide what is new, so an unchanged group costs its scope read, the
records, a lease and a release per scope, and `[I10]` or `[I11]`; it writes no bill row. Credentials stay in a ClickHouse named collection; PulsusDB holds none.

**How the generators deliver.** The documentation linked from the FOCUS project's "get started" page
was read on 2026-12-03 for all nineteen generators the HLD §8 lists. Their names are left out of this
document by the project's rule for public text; the letters map to names in #923's record.

| channel | generators | what PulsusDB needs |
|---|---|---|
| files in object storage, replaced per billing period | A (daily; each refresh overwrites its billing period's partition; Parquet or gzip CSV), B (daily month-to-date and monthly previous month; CSV or Parquet; optional overwrite of the previous report) | a source per export; `delivery_key` the period or run directory; overwrite in both states |
| files in object storage, added over time | C (every six hours, about six hours of usage each, up to 24 hours late; gzip CSV by usage date), E (a daily or hourly export to the operator's bucket), F (a scheduled export to object storage) | a source; `delivery_key` the file; append in both states |
| a file from a command | J (one CSV per range of billing periods) | push |
| an HTTP API returning FOCUS rows | K, L, M (hourly, JSON or CSV), N, O, P, Q | an operator's job fetching to a file, then push |
| a table or view in the generator's data warehouse | D, R | an operator's export of each billing period to object storage as a whole snapshot; overwrite |
| unknown | G: the page read names a FOCUS "export" feature but not where it delivers; H, I, S: their pages are built by script and gave the reader used no text | — |

L's and P's pages also gave no text; their channel is from their link's title. Mechanism, frequency and
lateness are all stated only for A, B and C; the rest state a channel and at most a frequency. None of
the fourteen whose pages were read states a delivery's mechanism inside the file, which is why each source
states it (HLD §6.1).

```sql
-- [I20] the files of a source
SELECT _path, _size, _time FROM {listing} ORDER BY _path
```

## 10. Measurement record

[`measure/ingest/`](../measure/ingest/) holds the runner, `run_ingest.py`, which reads this document,
extracts every labelled statement, fills its placeholders from one table per scenario, runs it on the
single node and on the cluster, and writes `statements-single.txt` and `statements-cluster.txt`: label,
the statement as sent in full, and the result. Its scenarios produce `publish-*.txt`, `cas-*.txt`,
`cas-evicted.txt`, `record-read-*.txt`, `ttl-*.txt`, `validation-*.txt`, `samples-*.txt` and `listing-*.txt`.

## 11. Tests

Each test is written first and fails before its part. Fixtures are written by test code from HLD §9's
tables, never typed: **fixture F** in FOCUS 1.2 (every 1.2 mandatory column; `ProviderName` and
`PublisherName` `"Prövider Ltd. "`; n1's `PricingCurrency` null) and 1.4 (every 1.4 mandatory column;
`ServiceProviderName` `"Prövider Ltd. "`; `PricingCurrency` `USD`). **The published 1.0 sample** is the
FOCUS project's `focus_sample.csv` (1,000 rows, CC BY 4.0), and **the provider's file** the first 1,000
rows of a provider's own published FOCUS 1.0 example export (generator B's, MIT licence), both committed
as adapted copies with provider names replaced and their notices kept (owner's decision Q6).

| id | file | setup | assertion | expected | fails without the part because |
|---|---|---|---|---|---|
| S1 | `crates/pulsus-schema/tests/schema_file.rs` | render both modes | the five objects; the three replicated on `/clickhouse/tables/all/`; the stage carries the TTL | §1 | they do not exist |
| S2 | same | `schema/schema.sh --print` without `PULSUS_COST_RETENTION_MONTHS` | refusal | exit 2, the variable named | it is not read |
| P1 | `crates/pulsus-costql/tests/live_costql_publish.rs` | F's deliveries 1 to 3 and t2's, 1.4 | per-currency sums over `cost_usage_focus` by billing period and by calendar month | every row of HLD §9's table | nothing publishes |
| P2 | same | deliveries of snapshot 1 and snapshot 2 alternately, 20 each, while a reader reads November 500 times | the set of values read; the count of each | exactly {300, 250}, each at least once | a swap in pieces shows another value; a publisher stuck on one snapshot shows one |
| P3 | same | an attempt of delivery 1 stopped after its parse, before its swap; then a new attempt | November | 300 | the stage keeps the stopped attempt's rows (600) |
| P4 | same | F's 1.2 shape into t1, t2; 1.4 into t3, t4 | totals; `ServiceProviderName` in the view; raw `ProviderName`, `PublisherName` | equal; `"Prövider Ltd. "` in both; byte-equal in 1.2 rows, empty in 1.4 rows | a version is converted or a historical column lost |
| P5 | same | a file with `x_Note`; a file with no version | `x_columns`; `focus_version` | the value; `unknown` | the column is dropped; the file refused |
| P6 | same | one file per refusal of §4; a 1.4 file with an empty `PricingCurrency`; a 1.2 file with an empty `PricingCurrency`; a 1.2 file with an empty `PublisherName` | the response; the stored value; `violations` | `422` with the refusal's message, nothing stored; then accepted each time, the value stored null or `''`, `violations` `{'PricingCurrency': '1'}`, `{}`, `{'PublisherName': '1'}`; a 1.2 file without the `PublisherName` column: `{'PublisherName': 'missing'}` | a refusal is missing, or version rules are not by version |
| P15 | same | one 1.2 delivery of accounts A and B, A's `PublisherName` set and B's empty | each scope's `violations` | A `{}`, B `{'PublisherName': '1'}` | the count is per attempt |
| P7 | same | snapshot 1, snapshot 2, snapshot 1 again | November | 300, 250, 300 | the content check compares with past content |
| P8 | same | November closed, source `mechanism.closed` `append`: the same group again; then the group with one added file of USD 5 | November | 250 and EUR 10; then 255 and EUR 10 | the group is re-appended (500, then 505) |
| P9 | same | F's 1.2 shape | n1's `PricingCurrency`; `delete_ttl_info_max` of the published parts, both layouts | null; billing period + retention | nulls become `''`; parts expire in 1970 |
| P10 | same | two timer-style publications of one scope in a row | the scope's sum; publications in `query_log` | unchanged; two | the stage is not dropped first (twice the bill) |
| P11 | same | snapshot 2; an append of USD 5; snapshot 2 again; snapshot 2 again | November after each | 250, 255, 250, 250 with no publication | the content check finds the old snapshot among the rows |
| P12 | same | an emptying overwrite twice | the second's `state` | `unchanged` | the empty snapshot has no identity |
| P13 | same | one delivery: a valid file for scope A, a file for scope B with a bad amount | A, B; the response | no rows in either; `422` | a scope is swapped before the last file is parsed |
| P14 | same, cluster | node 2's `cost_deliveries` fetches stopped; an append of USD 5 on node 1; then, fetches still stopped, the scope's sum; fetches started; the retry on node 2 | the first attempt's error; the sum while stopped; `applied` rows for the file after the retry | code 319; unchanged; exactly one | `[I14]` is not a quorum insert, so the first attempt swaps while node 2 lacks its record |
| O1 | `crates/pulsus-costql/tests/live_costql_scope.rs` | 20 times: sources A and B, each through its own endpoint, to one free scope at once | each caller's outcome; rows; records | one `200`, one `409` naming the winner; the winner's rows; one owner | both admitted |
| O2 | same | 20 times: the same delivery started at once by two collector processes; then a second attempt while the first holds the lease | each outcome; publications in `query_log` | one publication; the second `503` | both publish |
| O3 | same | A owns X; B delivers rows to free Y and owned X | B's outcome; X, Y; records; stage | `409`; unchanged; Y has no record; nothing staged | B writes before admission |
| O4 | same | as O3 with B's routed delivery emptying X | as O3 | as O3 | an emptied scope is not checked |
| O5 | same | `[I7]` over three scopes, one free | rows returned | two, each with its own scope columns | the scope keys are dropped |
| H1 | `crates/pulsus-server/tests/live_costql_push.rs` | push F, tenants t1 and t2; the same push again; a one-tenant body of two accounts | statuses; t2; publications on the repeat; scopes of the third | `200`; 70; none (`unchanged`); two | no content check, or one scope per push |
| H2 | same | over the limit; no `mechanism`; a bad date | statuses | `413`, `400`, `422` | no checks |
| C1 | `crates/pulsus-costql/tests/live_costql_collect.rs` | two files in one directory written with `INSERT INTO FUNCTION file(…)`; a `file` source | after one pass, then a second | one attempt; the second publishes nothing | no collector |
| C2 | same | routing by sub-account; then a re-delivery without one tenant's rows | that tenant's scope | its rows, then empty | routing or emptying absent |
| C3 | same | the published sample and the provider's file as sources | rows; scopes; `x_columns`; per nullable column, nulls stored against `NULL` and empty fields in the file | 1,000 each; 4 and 1; `Id`, the provider's `x_` columns, each value byte-equal to the file's field (`x_BillingExchangeRateDate` `2024-06-01T00:00Z`); equal counts | a column, a null or a value's text is lost |

## 12. Parts

| part | issue | builds | needs | accepted by |
|---|---|---|---|---|
| 1.1 | #924 | §1's tables and view; `PULSUS_COST_RETENTION_MONTHS`; the schema tests | — | S1, S2 |
| 1.2 | #924 | `crates/pulsus-costql`: attempts (§2), covered scopes (§3), parsing (§4), the scope record (§5), publishing (§6); `ChClient::pinned()`, `insert_formatted_body`; driven from tests | 1.1 | P1–P15, O1–O5 |
| 1.3 | #924 | the collector role, push (§8) with its spool, collection (§9), `CostConfig`, `pulsus_cost_*` series, the 1.3 rows of the index's documentation table | 1.2 | H1, H2, C1–C3 |

## 13. What this document cannot see

- A provider's live export was not collected; the provider's file is a published example.
- Only the `file` table function was run; an object-storage function with a named collection was not.
- A ClickHouse restart between a claim and its read-back, and replica lag combined with a forgotten
  token, were not run (§5).
- `[I18]` failing its quorum after a swap, with the retry on a replica that has not fetched the swap, can
  publish an append twice; it was not run.
- Five generators' pages gave no text and four generators' channel is not determined (§9).

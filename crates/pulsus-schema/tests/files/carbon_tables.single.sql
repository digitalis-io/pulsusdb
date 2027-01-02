CREATE TABLE IF NOT EXISTS pulsus.carbon_sources
(
    tenant_id LowCardinality(String),
    source_id String,
    sha256 String,
    content String CODEC(ZSTD(3)),
    registered_at DateTime64(3, 'UTC'),
    claim_id UInt128
)
ENGINE = MergeTree
ORDER BY (tenant_id, source_id)
SETTINGS
non_replicated_deduplication_window = 2000000000,
    old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, index_granularity = 8192
COMMENT 'carbon_retention_months=24 carbon_revision_retention_days=90';
CREATE TABLE IF NOT EXISTS pulsus.carbon_manifests
(
    tenant_id LowCardinality(String),
    source_id String,
    mapping_version UInt64,
    sha256 String,
    content String CODEC(ZSTD(3)),
    registered_at DateTime64(3, 'UTC'),
    claim_id UInt128
)
ENGINE = MergeTree
ORDER BY (tenant_id, source_id, mapping_version)
SETTINGS
non_replicated_deduplication_window = 2000000000,
    old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, index_granularity = 8192;
CREATE TABLE IF NOT EXISTS pulsus.carbon_publications
(
    tenant_id LowCardinality(String),
    epoch UInt64,
    source_id String,
    scope Array(String),
    scope_key UInt128,
    sequence Array(UInt64),
    mapping_version UInt64,
    identity String,
    attempt UInt32,
    batches Array(UUID),
    row_count UInt64,
    provider LowCardinality(String),
    billing_account_id String,
    usage_month Date,
    bases Array(LowCardinality(String)),
    method_version String,
    cloud_time DateTime64(3, 'UTC'),
    outcome LowCardinality(String),
    read_at DateTime64(3, 'UTC'),
    reason String,
    content_hash String,
    sub_accounts Array(Tuple(id String, number String)),
    arrived_at DateTime64(3, 'UTC'),
    published_at DateTime64(3, 'UTC'),
    claim_id UInt128,
    INDEX by_scope scope_key TYPE bloom_filter GRANULARITY 1,
    INDEX by_month usage_month TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY (tenant_id, epoch)
SETTINGS
non_replicated_deduplication_window = 1000000,
    old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, index_granularity = 8192;
CREATE TABLE IF NOT EXISTS pulsus.carbon_rows
(
    tenant_id LowCardinality(String),
    usage_month Date,
    batch_id UUID,
    row_id FixedString(16),
    provider LowCardinality(String),
    billing_account_id LowCardinality(String),
    sub_account_id LowCardinality(Nullable(String)),
    sub_account_number LowCardinality(Nullable(String)),
    sub_account_name LowCardinality(Nullable(String)),
    cloud_service_id LowCardinality(Nullable(String)),
    cloud_service LowCardinality(Nullable(String)),
    place_level LowCardinality(String),
    place LowCardinality(Nullable(String)),
    region LowCardinality(Nullable(String)),
    zone LowCardinality(Nullable(String)),
    country LowCardinality(Nullable(String)),
    resource_id Nullable(String) CODEC(ZSTD(3)),
    resource_group LowCardinality(Nullable(String)),
    resource_type LowCardinality(Nullable(String)),
    period_start Date,
    period_end Date,
    method_name LowCardinality(Nullable(String)),
    method_version LowCardinality(Nullable(String)),
    calculation LowCardinality(Nullable(String)),
    gas LowCardinality(String),
    gwp_set LowCardinality(Nullable(String)),
    gwp_years Nullable(UInt16),
    market_from LowCardinality(Nullable(String)),
    `amounts.measure` Array(LowCardinality(String)),
    `amounts.scope` Array(LowCardinality(String)),
    `amounts.basis` Array(LowCardinality(String)),
    `amounts.kg` Array(Decimal(38, 12)),
    `amounts.total_on` Array(Array(LowCardinality(String))),
    shape LowCardinality(String) MATERIALIZED toJSONString((`amounts.measure`, `amounts.scope`, `amounts.basis`, `amounts.total_on`, arrayMap(kg -> kg < 0, `amounts.kg`), market_from, gas, gwp_years, method_version, calculation)),
    total_differences Map(LowCardinality(String), Decimal(38, 12)),
    amounts_sent String CODEC(ZSTD(5)),
    delivered String CODEC(ZSTD(5))
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(usage_month)
ORDER BY (tenant_id, usage_month, batch_id, row_id)
SETTINGS index_granularity = 8192;

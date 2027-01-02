CREATE TABLE IF NOT EXISTS pulsus.cost_sources ON CLUSTER 'prod'
(
    tenant_id LowCardinality(String),
    source_id String,
    sha256 String,
    content String CODEC(ZSTD(3)),
    registered_at DateTime64(3, 'UTC'),
    claim_id UInt128
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/pulsus.cost_sources', '{replica}')
ORDER BY (tenant_id, source_id)
SETTINGS
replicated_deduplication_window = 2000000000, replicated_deduplication_window_seconds = 3153600000,
    old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, index_granularity = 8192
COMMENT 'cost_retention_months=24 cost_revision_retention_days=90';
CREATE TABLE IF NOT EXISTS pulsus.cost_manifests ON CLUSTER 'prod'
(
    tenant_id LowCardinality(String),
    source_id String,
    mapping_version UInt64,
    sha256 String,
    content String CODEC(ZSTD(3)),
    registered_at DateTime64(3, 'UTC'),
    claim_id UInt128
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/pulsus.cost_manifests', '{replica}')
ORDER BY (tenant_id, source_id, mapping_version)
SETTINGS
replicated_deduplication_window = 2000000000, replicated_deduplication_window_seconds = 3153600000,
    old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, index_granularity = 8192;
CREATE TABLE IF NOT EXISTS pulsus.cost_imports ON CLUSTER 'prod'
(
    tenant_id LowCardinality(String),
    identity String,
    attempt UInt32,
    source_id String,
    content_hash String,
    content String CODEC(ZSTD(3)),
    quarantine_reason LowCardinality(String),
    validate_only Bool,
    account_scope Array(String),
    created_at DateTime64(3, 'UTC'),
    claim_id UInt128
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/pulsus.cost_imports', '{replica}')
ORDER BY (tenant_id, identity, attempt)
SETTINGS
replicated_deduplication_window = 2000000000, replicated_deduplication_window_seconds = 2592000,
    old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, index_granularity = 8192;
CREATE TABLE IF NOT EXISTS pulsus.cost_import_steps ON CLUSTER 'prod'
(
    tenant_id LowCardinality(String),
    identity String,
    attempt UInt32,
    step_number UInt32,
    outcome LowCardinality(String),
    failures Array(Tuple(row_ordinal UInt64, column_name String, check_name LowCardinality(String))),
    happened_at DateTime64(3, 'UTC'),
    claim_id UInt128
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/pulsus.cost_import_steps', '{replica}')
ORDER BY (tenant_id, identity, attempt, step_number)
SETTINGS
replicated_deduplication_window = 2000000000, replicated_deduplication_window_seconds = 2592000,
    old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, index_granularity = 8192;
CREATE TABLE IF NOT EXISTS pulsus.cost_import_parts ON CLUSTER 'prod'
(
    tenant_id LowCardinality(String),
    identity String,
    attempt UInt32,
    part UInt64,
    sha256 String,
    bytes UInt64,
    row_count UInt64,
    batch_id UUID,
    totals Map(String, Tuple(billed Decimal(76, 12), effective Decimal(76, 12))),
    faults Array(Tuple(row_ordinal UInt64, column_name String, check_name LowCardinality(String))),
    faults_total UInt64,
    held_at DateTime64(3, 'UTC'),
    claim_id UInt128
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/pulsus.cost_import_parts', '{replica}')
ORDER BY (tenant_id, identity, attempt, part)
SETTINGS
replicated_deduplication_window = 2000000000, replicated_deduplication_window_seconds = 2592000,
    old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, index_granularity = 8192;
CREATE TABLE IF NOT EXISTS pulsus.cost_import_digests ON CLUSTER 'prod'
(
    tenant_id LowCardinality(String),
    batch_id UUID,
    first_row UInt64,
    digests String CODEC(NONE),
    arrived_at DateTime('UTC')
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/pulsus.cost_import_digests', '{replica}')
PARTITION BY toYYYYMM(arrived_at)
ORDER BY (tenant_id, batch_id, first_row)
TTL arrived_at + INTERVAL 90 DAY
SETTINGS
    ttl_only_drop_parts = 1, old_parts_lifetime = 60, index_granularity = 8192;
CREATE TABLE IF NOT EXISTS pulsus.cost_publications ON CLUSTER 'prod'
(
    tenant_id LowCardinality(String),
    epoch UInt64,
    source_id String,
    dataset LowCardinality(String),
    scope Array(String),
    scope_key UInt128,
    sequence Array(UInt64),
    mapping_version UInt64,
    identity String,
    attempt UInt32,
    batches Array(UUID),
    row_count UInt64,
    charged_from DateTime('UTC'),
    charged_until DateTime('UTC'),
    billed_from DateTime('UTC'),
    billed_until DateTime('UTC'),
    reported_account String,
    day_begun DateTime('UTC'),
    day_ended DateTime('UTC'),
    known_until DateTime('UTC'),
    caught_up UInt8,
    bills Array(Tuple(String, DateTime('UTC'), DateTime('UTC'))),
    arrived_at DateTime64(3, 'UTC'),
    published_at DateTime64(3, 'UTC'),
    claim_id UInt128,
    INDEX by_scope scope_key TYPE bloom_filter GRANULARITY 1,
    INDEX by_charges (charged_from, charged_until) TYPE minmax GRANULARITY 1,
    INDEX by_bills (billed_from, billed_until) TYPE minmax GRANULARITY 1
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/all/pulsus.cost_publications', '{replica}')
ORDER BY (tenant_id, epoch)
SETTINGS
replicated_deduplication_window = 2000000000, replicated_deduplication_window_seconds = 2592000,
    old_parts_lifetime = 60, min_compressed_bytes_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_fetch = 1, index_granularity = 8192;

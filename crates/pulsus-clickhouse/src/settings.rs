//! Per-query (never per-connection) ClickHouse settings injection.
//!
//! Settings are applied via the `clickhouse` crate's per-request builder
//! (`Query::with_setting` / `Insert::with_setting`, sent as HTTP query
//! parameters) rather than concatenated into the SQL text: a `SETTINGS`
//! clause appended textually would collide with `CREATE TABLE ...
//! ENGINE = MergeTree ... SETTINGS index_granularity = ...`, which is
//! table-engine syntax, not query settings. Because settings travel with
//! the request rather than being `SET` on a session, a setting like
//! `optimize_skip_unused_shards = 1` chosen for one clustered read can
//! never leak into a later, unrelated query that reuses the same pooled
//! connection (edge case #2 — distributed-correctness risk of
//! session-scoped settings on a pooled connection).

use std::time::Duration;

/// Renders a [`Duration`] as the fractional-seconds string ClickHouse's
/// `max_execution_time` setting expects, shared by both the per-query
/// [`QuerySettings::with_max_execution_time`] and `insert_block`'s
/// server-side bound so the two render identically. Rounds up so a
/// sub-second remainder is not silently dropped to a stricter-than-requested
/// deadline.
pub(crate) fn max_execution_time_secs(duration: Duration) -> String {
    let secs = duration.as_secs_f64().max(0.001);
    format!("{secs:.3}")
}

/// `format_binary_max_object_size`, the server's own default on ClickHouse
/// 26.3.29.7 and, in its words, "The maximum allowed number of paths in a
/// single Object for JSON type RowBinary format".
///
/// **The decode gate and the pin carry this one constant**, so neither can
/// admit what the other refuses: a span whose stored paths would exceed it is
/// refused at decode with a `400`, where without the gate the push would be
/// admitted and the insert would fail after the block was sent.
pub const MAX_JSON_PATHS_PER_VALUE: u64 = 100_000;

/// `max_partitions_per_insert_block`, the server's own default on ClickHouse
/// 26.3.29.7. `spans`, `traces` and `resources` are partitioned by UTC day,
/// so one view's insert produces one part per distinct day in the push and
/// the server throws above this many.
///
/// **The admission gate and the pin carry this one constant**, for the reason
/// [`MAX_JSON_PATHS_PER_VALUE`] gives: a push whose spans fall on more dates
/// than this is refused `413` at admission rather than answered `200` with
/// its spans and resources absent from the new tables.
pub const MAX_PARTITIONS_PER_INSERT_BLOCK: u64 = 100;

/// How long a statement's server waits to open a connection to another
/// server of the cluster, in milliseconds, plain and TLS (issue #888). The
/// server's own default is 1000 per try, three tries per replica.
pub const REPLICA_CONNECT_TIMEOUT_MS: u64 = 100;

/// The same two settings as [`QuerySettings::replica_connect_timeout`], for
/// a statement that carries its settings in its text:
/// `connect_timeout_with_failover_ms = 100,
/// connect_timeout_with_failover_secure_ms = 100`.
pub fn replica_connect_timeout_clause() -> String {
    format!(
        "connect_timeout_with_failover_ms = {REPLICA_CONNECT_TIMEOUT_MS}, \
         connect_timeout_with_failover_secure_ms = {REPLICA_CONNECT_TIMEOUT_MS}"
    )
}

/// The settings that can turn a read into a partial or changed answer that
/// still succeeds (#603 plan, "Answer pins"). Every read of every signal sends them.
pub const ANSWER_PIN_NAMES: [&str; 17] = [
    "skip_unavailable_shards",
    "skip_unavailable_shards_mode",
    "optimize_skip_unused_shards",
    "distributed_group_by_no_merge",
    "enable_parallel_replicas",
    "max_parallel_replicas",
    "distinct_overflow_mode",
    "group_by_overflow_mode",
    "join_overflow_mode",
    "read_overflow_mode",
    "read_overflow_mode_leaf",
    "result_overflow_mode",
    "set_overflow_mode",
    "sort_overflow_mode",
    "timeout_overflow_mode",
    "timeout_overflow_mode_leaf",
    "transfer_overflow_mode",
];

/// One family: its `LIKE` rules, and the members it does not pin, each with its reason.
pub struct AnswerFamily {
    pub name: &'static str,
    pub like: &'static [&'static str],
    pub exempt: &'static [(&'static str, &'static str)],
}

/// The four families of settings a pin decision covers (#603 plan, "Answer
/// pins"): each family's `LIKE` rules over `system.settings.name`, and every
/// member it does not pin, by exact name, with the reason. A live test
/// (`every_answer_family_member_is_pinned_or_exempt`) fails when the server
/// lists a member that is neither in [`ANSWER_PIN_NAMES`] nor named here.
pub const ANSWER_FAMILIES: [AnswerFamily; 4] = [
    AnswerFamily {
        name: "PF1 shard routing and availability",
        like: &["%skip_unavailable_shards%", "%skip_unused_shards%"],
        exempt: &[
            ("max_skip_unavailable_shards_num", SKIP_TO_ERROR),
            ("max_skip_unavailable_shards_ratio", SKIP_TO_ERROR),
            ("optimize_skip_unused_shards_limit", ONLY_WHILE_PRUNING),
            ("optimize_skip_unused_shards_nesting", ONLY_WHILE_PRUNING),
            ("optimize_skip_unused_shards_rewrite_in", ONLY_WHILE_PRUNING),
            (
                "force_optimize_skip_unused_shards",
                ONLY_WHILE_PRUNING_ERROR,
            ),
            (
                "force_optimize_skip_unused_shards_nesting",
                ONLY_WHILE_PRUNING_ERROR,
            ),
            (
                "allow_nondeterministic_optimize_skip_unused_shards",
                ONLY_WHILE_PRUNING,
            ),
        ],
    },
    AnswerFamily {
        name: "PF2 per-shard result merging",
        like: &[
            "distributed_group_by%",
            "%group_by_sharding_key%",
            "distributed_aggregation%",
        ],
        exempt: &[
            (
                "optimize_distributed_group_by_sharding_key",
                "it acts only while pruning is on (alone it gave 8 of 8, measured)",
            ),
            (
                "distributed_aggregation_memory_efficient",
                "it changes memory use, not rows",
            ),
            ("distributed_group_by_top_k", PF2_TOP_K),
        ],
    },
    AnswerFamily {
        name: "PF3 parallel replicas",
        like: &["%parallel_replica%", "%parallel_reading_from_replicas%"],
        exempt: &[
            (
                "allow_experimental_parallel_reading_from_replicas",
                "the same setting: system.settings.alias_for of enable_parallel_replicas names it",
            ),
            ("parallel_replicas_count", PR_INTERNAL),
            ("parallel_replica_offset", PR_INTERNAL),
            ("parallel_replicas_custom_key", PR_SPLIT),
            ("parallel_replicas_custom_key_range_lower", PR_SPLIT),
            ("parallel_replicas_custom_key_range_upper", PR_SPLIT),
            ("parallel_replicas_mode", PR_SPLIT),
            ("automatic_parallel_replicas_mode", PR_AUTOMATIC),
            (
                "automatic_parallel_replicas_min_bytes_per_replica",
                PR_AUTOMATIC,
            ),
            (
                "automatic_parallel_replicas_ignore_thresholds",
                PR_AUTOMATIC,
            ),
            (
                "automatic_parallel_replicas_max_duplicated_read_ratio",
                PR_AUTOMATIC,
            ),
            (
                "automatic_parallel_replicas_remember_boundary",
                PR_AUTOMATIC,
            ),
            (
                "automatic_parallel_replicas_statistics_drift_ratio",
                PR_AUTOMATIC,
            ),
            (
                "automatic_parallel_replicas_undecided_retry_after_executions",
                PR_AUTOMATIC,
            ),
            (
                "cluster_for_parallel_replicas",
                "names the cluster a parallel-replica read uses; read only while the mode is on",
            ),
            ("parallel_replicas_allow_in_with_subquery", PR_TUNE),
            ("parallel_replicas_allow_materialized_views", PR_TUNE),
            ("parallel_replicas_allow_view_over_mergetree", PR_TUNE),
            ("parallel_replicas_connect_timeout_ms", PR_TUNE),
            ("parallel_replicas_filter_pushdown", PR_TUNE),
            ("parallel_replicas_for_cluster_engines", PR_TUNE),
            ("parallel_replicas_for_non_replicated_merge_tree", PR_TUNE),
            (
                "parallel_replicas_index_analysis_only_on_coordinator",
                PR_TUNE,
            ),
            ("parallel_replicas_insert_select_local_pipeline", PR_TUNE),
            ("parallel_replicas_local_plan", PR_TUNE),
            ("parallel_replicas_mark_segment_size", PR_TUNE),
            ("parallel_replicas_min_number_of_rows_per_replica", PR_TUNE),
            ("parallel_replicas_only_with_analyzer", PR_TUNE),
            ("parallel_replicas_plan_based", PR_TUNE),
            ("parallel_replicas_prefer_local_join", PR_TUNE),
            ("parallel_replicas_prefer_local_replica", PR_TUNE),
            ("parallel_replicas_support_projection", PR_TUNE),
            ("parallel_replicas_allow_merge_tables", PR_TUNE),
            ("parallel_replicas_for_object_storage_tables", PR_TUNE),
            (
                "parallel_replicas_for_queries_with_multiple_tables",
                PR_TUNE,
            ),
            ("parallel_replicas_custom_key_filter_type", PR_OBSOLETE),
            (
                "parallel_replicas_min_number_of_granules_to_enable",
                PR_OBSOLETE,
            ),
            (
                "parallel_replicas_single_task_marks_count_multiplier",
                PR_OBSOLETE,
            ),
        ],
    },
    AnswerFamily {
        name: "PF4 overflow modes",
        like: &["%overflow_mode%"],
        exempt: &[],
    },
];

const SKIP_TO_ERROR: &str = "it can only turn a skip into an error";
const ONLY_WHILE_PRUNING: &str = "it acts only while pruning is on, which happens only on sharded \
     trace reads, whose placement follows the key";
const ONLY_WHILE_PRUNING_ERROR: &str =
    "it acts only while pruning is on, and can only raise an error";
const PR_INTERNAL: &str = "an internal setting the initiator sets up; no measured combination \
     without enable_parallel_replicas = 1 changed an answer";
const PR_SPLIT: &str = "it chooses how replicas split a read; measured, no split happens while \
     the pins hold";
const PR_AUTOMATIC: &str = "automatic mode requires enable_parallel_replicas != 0";
const PR_TUNE: &str = "it tunes a parallel-replica read and takes effect only while the mode is on";
const PF2_TOP_K: &str = "an internal parallel-replica setting, sent by the initiator only in \
     that mode; at 2 it changed no measured answer";
const PR_OBSOLETE: &str = "obsolete (tier = 'Obsolete'); the server ignores it";

/// An ordered list of `(key, value)` ClickHouse settings, applied to exactly
/// one statement.
#[derive(Clone, Default, Debug)]
pub struct QuerySettings(Vec<(String, String)>);

impl QuerySettings {
    /// Starts an empty settings set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets (or overrides, if already present) one ClickHouse setting.
    pub fn set(mut self, key: &str, val: impl ToString) -> Self {
        let val = val.to_string();
        if let Some(existing) = self.0.iter_mut().find(|(k, _)| k == key) {
            existing.1 = val;
        } else {
            self.0.push((key.to_string(), val));
        }
        self
    }

    /// The value of the query parameter `name`, which the statement reads as
    /// `{name:Type}` (issue #1043): sent as `param_<name>` beside the
    /// settings, so a value never stands in the statement's text.
    pub fn parameter(self, name: &str, value: &str) -> Self {
        // The server reads a parameter in its tab-separated text form.
        let escaped = value
            .replace('\\', "\\\\")
            .replace('\t', "\\t")
            .replace('\n', "\\n");
        self.set(&format!("param_{name}"), escaped)
    }

    /// `connect_timeout_with_failover_ms` and
    /// `connect_timeout_with_failover_secure_ms` at
    /// [`REPLICA_CONNECT_TIMEOUT_MS`].
    pub fn replica_connect_timeout(self) -> Self {
        self.set(
            "connect_timeout_with_failover_ms",
            REPLICA_CONNECT_TIMEOUT_MS,
        )
        .set(
            "connect_timeout_with_failover_secure_ms",
            REPLICA_CONNECT_TIMEOUT_MS,
        )
    }

    /// The value of one setting, if present. Introspection only (tests /
    /// gate assertions); the client applies settings via
    /// [`Self::apply_to_query`], not through this accessor.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// Issue #560: the two block-deduplication settings pinned on every
    /// insert into a source table whose derived tables are maintained by
    /// materialized view, so a repeated identical block is recognised by
    /// those tables' own deduplication windows whatever the server profile
    /// says.
    ///
    /// Two byte-identical blocks of samples or log entries can be two
    /// genuine pushes, so a signal whose repeat is a resend of one batch
    /// pairs these with a per-batch token rather than relying on the
    /// content: see [`Self::landing_insert`].
    pub fn deduplicate_through_views() -> Self {
        Self::new()
            .set("deduplicate_insert", "enable")
            .set("deduplicate_blocks_in_dependent_materialized_views", 1)
    }

    /// The settings every insert of one metrics landing block carries
    /// (issue #603): [`Self::deduplicate_through_views`], plus the token
    /// the writer minted for that block — repeated byte-identical on every
    /// resend, so a resend of a block the server already accepted stores
    /// nothing twice — plus **every limit that decides where one block
    /// ends**, so one push is never split into two.
    ///
    /// **Seven settings decide where a block ends or whether it is
    /// deduplicated, and only two of them count rows.** The server forms
    /// blocks as it parses the request body, and its own entry
    /// for `max_insert_block_size` states when one is emitted: "A block is
    /// emitted when either condition is met: Min thresholds (AND): Both
    /// min_insert_block_size_rows AND min_insert_block_size_bytes are
    /// reached — Max thresholds (OR): Either max_insert_block_size OR
    /// max_insert_block_size_bytes is reached". Three more names carry their
    /// own emit rule. Every default and quotation below is read from the
    /// server's own `system.settings` at 26.3.29.7 — the same catalogue the
    /// startup check reads, which is why each of the seven is in
    /// `pulsus_schema::REQUIRED_SERVER_NAMES` and none is sent on the
    /// strength of a name somebody remembered. The two lists are checked
    /// against each other, both ways, by
    /// `the_settings_read_back_at_startup_are_the_ones_the_landing_insert_sends`:
    ///
    /// | name | default | pinned to | what its own entry says |
    /// |---|---|---|---|
    /// | `max_insert_block_size` | 1048449 | `max_rows` | the maximum pair's row half; `max_insert_block_size_rows` carries `alias_for = max_insert_block_size` in the same catalogue, and `0` is not accepted (`NonZeroUInt64`) |
    /// | `max_insert_block_size_bytes` | 0 | `0` | "0 — setting does not participate in block formation" |
    /// | `min_insert_block_size_rows` | 1048449 | `max_rows` | the minimum pair's row half — its entry states the same emit rule, quoted above: the pair emits only when both halves are reached |
    /// | `min_insert_block_size_bytes` | 268402944 | `0` | "0 — setting does not participate in block formation" |
    /// | `input_format_max_block_size_bytes` | 0 | `0` | "Limits the size of the blocks formed during data parsing in input formats in bytes … 0 means no limit in bytes" |
    /// | `input_format_max_block_wait_ms` | 0 | `0` | "Limits the maximum time in milliseconds to wait before emitting a block during parsing in row-based input formats. 0 means no limit." |
    /// | `input_format_connection_handling` | 0 | `0` | "if the connection closes unexpectedly, any remaining data in the buffer will be parsed and processed instead of being treated as an error … Enabling this option disables parallel parsing and **makes deduplication impossible**" |
    ///
    /// So every byte limit and the wait are pinned to the value their own
    /// entry calls "no limit" or "does not participate", the connection
    /// handling to the value that leaves deduplication possible, and both
    /// row counts to the ceiling admission has already refused a larger push
    /// against. A row count is then the only thing left that can end a
    /// block, and no admitted push reaches it — under either reading of the
    /// minimum pair's AND, since a pair whose byte half does not participate
    /// either never fires or fires at the same row ceiling.
    ///
    /// **The last of the seven is not a splitting problem.** A setting that
    /// makes deduplication impossible defeats the token, which is the whole
    /// of the retry safety: a resend of a block the server already committed
    /// would store it twice. It is pinned for that reason and not because it
    /// divides a push.
    ///
    /// Pinned rather than inherited, exactly as the deduplication pair is:
    /// the defaults of four of them already sit where this pins them, but a
    /// server profile may set any, and then a push well inside the row
    /// ceiling becomes several blocks and a prefix of it can commit alone.
    ///
    /// **What pinning them off costs.** A deployment that set a byte limit
    /// to bound the memory one insert takes does not get it on this insert.
    /// What bounds this block instead is the per-push byte ceiling
    /// (`PULSUS_BATCH_BYTES`), which refuses the push whole before anything
    /// is queued. A deployment that enabled connection handling to salvage a
    /// broken upload's buffered rows does not get that on this insert
    /// either; a broken upload is instead a failed attempt the writer
    /// resends under the same token.
    ///
    /// **In the class, and closed somewhere else.** Each of these decides
    /// block formation or deduplication for some insert, and none needs a pin
    /// here:
    ///
    /// | name | why not pinned here |
    /// |---|---|
    /// | `async_insert` | every insert this client makes already pins it to `0` (issue #376, [`crate::ChClient::insert_settings_of`]); its default flipped to `1` at 26.2, and an asynchronous insert buffers one query's rows for a flush that combines queries |
    /// | `async_insert_deduplicate`, `async_insert_max_data_size`, `async_insert_poll_timeout_ms`, `wait_for_async_insert` | each takes effect only for an asynchronous insert, which the pin above rules out |
    /// | `insert_deduplicate` | `deduplicate_insert`'s own entry: "The setting overrides `insert_deduplicate` and `async_insert_deduplicate` settings", and this insert pins it to `enable` |
    /// | `deduplicate_insert_select` | its entry scopes it to `INSERT SELECT`; this is `INSERT … FORMAT RowBinary…` |
    /// | `input_format_parallel_parsing` | its entry: "Supported only for TabSeparated (TSV), TSKV, CSV and JSONEachRow formats" — not the `RowBinary` family this client writes |
    /// | `max_parsing_threads`, `min_chunk_bytes_for_parallel_parsing` | both belong to parallel parsing, which `input_format_parallel_parsing`'s entry supports for the four formats above and not for this one: the first is its thread count, the second what one thread takes |
    /// | `materialized_views_squash_parallel_inserts` | squashing combines blocks into bigger ones and never divides one, and a single-block insert gives each view one block to push. The part-per-thread case its entry names needs `max_insert_threads`, whose own entry scopes it to `INSERT SELECT` |
    /// | `max_partitions_per_insert_block` | it refuses a block, it does not split one; every row of a push carries one `received_ms`, so the block lies in one partition |
    ///
    /// **How the set was derived.** Two searches over the 1,550 rows of
    /// `system.settings` at 26.3.29.7, both here literally so their counts can
    /// be re-run — swap `count()` for `name` to list what each returns:
    ///
    /// ```sql
    /// -- A, 96 rows: the class by its own words.
    /// WITH lower(concat(name, ' ', description)) AS x
    /// SELECT count() FROM system.settings
    /// WHERE position(x, 'block') > 0 OR position(x, 'dedup') > 0
    ///
    /// -- B, 104 rows: of the rest, the neighbouring words.
    /// WITH lower(concat(name, ' ', description)) AS x
    /// SELECT count() FROM system.settings
    /// WHERE NOT (position(x, 'block') > 0 OR position(x, 'dedup') > 0)
    ///   AND arrayExists(w -> position(x, w) > 0,
    ///       ['squash', 'flush', 'emit', 'buffer', 'batch', 'queue',
    ///        'parsing', 'parsed', 'split', 'duplicat'])
    /// ```
    ///
    /// Every name in A whose own description concerns this statement is in one
    /// of the two tables above. **Every name in B is accounted for here**, in
    /// nine groups that do not overlap and add to 104, so nothing rests on a
    /// figure a reader cannot re-derive:
    ///
    /// 1. **Already in the second table above (7).** `async_insert`,
    ///    `async_insert_max_data_size`, `async_insert_poll_timeout_ms`,
    ///    `input_format_parallel_parsing`,
    ///    `materialized_views_squash_parallel_inserts`, `max_parsing_threads`,
    ///    `min_chunk_bytes_for_parallel_parsing`.
    ///
    /// 2. **An input format's own rule, or a type- or schema-inference rule
    ///    (27).** Each decides how the request's bytes become values, never when
    ///    a block ends; most of them name a format this insert does not use.
    ///    `cast_string_to_date_time_mode`, `date_time_input_format`,
    ///    `enable_parsing_to_custom_serialization`, `format_schema`,
    ///    `input_format_json_defaults_for_missing_elements_in_named_tuple`,
    ///    `input_format_json_ignore_unnecessary_fields`,
    ///    `input_format_json_read_arrays_as_strings`,
    ///    `input_format_json_read_bools_as_numbers`,
    ///    `input_format_json_read_bools_as_strings`,
    ///    `input_format_json_read_numbers_as_strings`,
    ///    `input_format_json_read_objects_as_strings`,
    ///    `input_format_orc_row_batch_size`,
    ///    `input_format_parquet_enable_json_parsing`,
    ///    `input_format_parquet_enable_row_group_prefetch`,
    ///    `input_format_try_infer_dates`, `input_format_try_infer_datetimes`,
    ///    `input_format_values_accurate_types_of_literals`,
    ///    `input_format_values_deduce_templates_of_expressions`,
    ///    `input_format_values_interpret_expressions`,
    ///    `json_type_escape_dots_in_keys`,
    ///    `max_dynamic_subcolumns_in_json_type_parsing`, `precise_float_parsing`,
    ///    `schema_inference_make_columns_nullable`, `session_timezone`,
    ///    `type_json_allow_duplicated_key_with_literal_and_nested_object`,
    ///    `type_json_skip_duplicated_paths`,
    ///    `type_json_use_partial_match_to_skip_paths_by_regexp`.
    ///
    /// 3. **The SQL parser's own limits, or a function's own behaviour (8).**
    ///    `formatdatetime_parsedatetime_m_is_month_name`, `max_ast_depth`,
    ///    `max_ast_elements`, `max_parser_backtracks`, `max_query_size`,
    ///    `parsedatetime_e_requires_space_padding`,
    ///    `parsedatetime_parse_without_leading_zeros`,
    ///    `splitby_max_substrings_includes_remaining_string`.
    ///
    /// 4. **The read path, or a `SELECT` rewrite (17).**
    ///    `apply_prewhere_after_final`,
    ///    `cluster_table_function_buckets_batch_size`,
    ///    `correlated_subqueries_use_in_memory_buffer`, `enable_vertical_final`,
    ///    `external_storage_max_read_bytes`, `external_storage_max_read_rows`,
    ///    `merge_tree_compact_parts_min_granules_to_multibuffer_read`,
    ///    `merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability`,
    ///    `optimize_duplicate_order_by_and_distinct`,
    ///    `parallel_replicas_custom_key`,
    ///    `parallel_replicas_custom_key_range_lower`,
    ///    `parallel_replicas_custom_key_range_upper`, `query_plan_split_filter`,
    ///    `read_in_order_use_buffering`,
    ///    `split_intersecting_parts_ranges_into_layers_final`,
    ///    `split_parts_ranges_into_intersecting_and_non_intersecting_final`,
    ///    `union_default_mode`.
    ///
    /// 5. **A buffer or a limit on a file or network channel (18)** — a cache,
    ///    object storage, an archive, a temporary file, the HTTP transport. None
    ///    of them forms a block. `archive_adaptive_buffer_max_size_bytes`,
    ///    `azure_list_object_keys_size`,
    ///    `distributed_cache_prefer_bigger_buffer_size`,
    ///    `filesystem_cache_allow_background_download`,
    ///    `filesystem_cache_prefer_bigger_buffer_size`,
    ///    `filesystem_cache_segments_batch_size`, `http_headers_read_timeout`,
    ///    `http_max_multipart_form_data_size`, `http_response_buffer_size`,
    ///    `http_wait_end_of_query`, `max_download_buffer_size`,
    ///    `max_read_buffer_size`, `max_read_buffer_size_local_fs`,
    ///    `max_read_buffer_size_remote_fs`, `prefetch_buffer_size`,
    ///    `s3_list_object_keys_size`, `temporary_files_buffer_size`,
    ///    `write_through_distributed_cache_buffer_size`.
    ///
    /// 6. **An output format (3):** the response, nothing on the way in.
    ///    `output_format_parquet_batch_size`,
    ///    `output_format_parquet_bloom_filter_flush_threshold_bytes`,
    ///    `output_format_sql_insert_max_batch_size`.
    ///
    /// 7. **Another table engine's, another storage engine's, or a background
    ///    subsystem of the server's (18).**
    ///    `allow_experimental_object_storage_queue_hive_partitioning`,
    ///    `allow_experimental_s3queue`,
    ///    `background_buffer_flush_schedule_pool_size`,
    ///    `backup_restore_batch_size_for_keeper_multi`,
    ///    `backup_restore_batch_size_for_keeper_multiread`,
    ///    `database_replicated_initial_query_timeout_sec`,
    ///    `distributed_background_insert_batch`,
    ///    `distributed_background_insert_split_batch_on_failure`,
    ///    `distributed_directory_monitor_batch_inserts`,
    ///    `distributed_directory_monitor_split_batch_on_failure`,
    ///    `mysql_max_rows_to_insert`, `s3queue_allow_experimental_sharded_mode`,
    ///    `s3queue_default_zookeeper_path`,
    ///    `s3queue_enable_logging_to_s3queue_log`,
    ///    `s3queue_keeper_fault_injection_probability`,
    ///    `s3queue_migrate_old_metadata_to_buckets`,
    ///    `stream_like_engine_allow_direct_select`,
    ///    `stream_like_engine_insert_queue`.
    ///
    /// 8. **After the block rather than where it ends (1):** it delays the flush
    ///    of the part the block became.
    ///    `max_insert_delayed_streams_for_parallel_write`.
    ///
    /// 9. **Diagnostics, the client, or query admission (5).**
    ///    `apply_settings_from_server`, `jemalloc_enable_profiler`,
    ///    `log_comment`, `queue_max_wait_ms`, `trace_profile_events_list`.
    ///
    /// **What none of this closes** is a setting that ends a block without
    /// using any of those words in its description; against that the only
    /// closure is the catalogue's own emit rule, quoted at the top, which
    /// enumerates the conditions for format parsing.
    ///
    /// **Nothing else divides one request into blocks.** The vendored client
    /// flushes its buffer to the socket every `MIN_CHUNK_SIZE` bytes
    /// (`vendor/clickhouse/src/insert.rs:18`), but those are transfer chunks
    /// of one `INSERT … FORMAT RowBinary…` request rather than blocks, and
    /// the condition that client states for an atomic insert is the row one
    /// alone (`vendor/clickhouse/README.md:157`).
    ///
    /// **A landing insert fails when a view does not write (issue #623).**
    /// Each signal's views turn one landing row into rows of several tables
    /// — a metric series into its lookup row and its activity row — and a
    /// push that stored one without the other would answer wrongly with
    /// nothing to say so. Four view settings are pinned to the server's own
    /// defaults, so a profile cannot make a failed view a stored push; the
    /// writer's resend under the same token then writes what is missing:
    ///
    /// | setting | pinned to | why |
    /// |---|---|---|
    /// | `materialized_views_ignore_errors` | `0` | **what an error does.** The server's own words: "Allows to ignore errors for MATERIALIZED VIEW, and deliver original block to the table regardless of MVs". At `1` a view's exception is ignored, the insert **succeeds**, and the target is short behind a `200` — the silent-loss shape the whole design exists to prevent |
    /// | `ignore_materialized_views_with_dropped_target_table` | `0` | the same class. `InsertDependenciesBuilder::observePath`, on a view whose target table cannot be locked: `if (!ignore_materialized_views_with_dropped_target_table) throw Exception(UNKNOWN_TABLE, …)` then `LOG_INFO(…); return false;` — so at `1` the view is **skipped and the insert returns success**, with that target's rows silently absent |
    /// | `min_insert_block_size_rows_for_materialized_views` | `0` | **the block-forming class above, reaching the part of the path its pins do not.** `createSelectInsertContext` *overrides* `min_insert_block_size_rows` with this value for a **view's** insert alone, so the pin on the non-view variant does not govern there; a profile could reshape one view's output into several blocks, each its own commit into the target |
    /// | `min_insert_block_size_bytes_for_materialized_views` | `0` | the same, for bytes |
    ///
    /// **On a cluster every landing block goes through its landing table's
    /// wrapper (issue #494 parts 1 and 1b).** The writer names
    /// `<landing table><PULSUS_DIST_SUFFIX>`: `log_landing` and `trace_landing`
    /// are keyed on `cityHash64(received_ms)`, so a push and every resend the
    /// writer makes of that block reach one shard whichever server receives
    /// them; `metric_landing` is keyed on `cityHash64(fingerprint)`, so every
    /// row of a series reaches the shard every metrics table's wrapper names.
    /// Every landing insert carries the five pins below, and
    /// [`Self::trace_landing_insert`] builds on this one. Single-node they
    /// change nothing, as no wrapper is named:
    ///
    /// | setting | pinned to | why |
    /// |---|---|---|
    /// | `distributed_foreground_insert` | `1` | **what an acknowledgement means.** The server's default is `0`, "data is inserted in background mode": on a cluster the landing insert goes through its wrapper, and the two per-trace views insert into a routing table. At `0` the wrapper queues the block on the receiving server's disk and answers first. At `1` the insert "succeeds only after all the data is saved on all shards (at least one replica for each shard if `internal_replication` is true)". **It is pinned here and not on the table**: a `Distributed` table accepts the clause on a `CREATE` and the server keeps nothing — the setting is absent from `SHOW CREATE TABLE` and from `system.tables.create_table_query`, and `ALTER TABLE … MODIFY SETTING` answers `Code: 48`. The chain that makes the query pin reach the view's insert is `InsertDependenciesBuilder::createSelectInsertContext` copying the parent context and changing four named settings, and `StorageDistributed::write` computing `insert_sync` from the context it is given |
    /// | `insert_shard_id` | `0` | **where a row is placed.** The shard follows the sharding key and nothing else. `DistributedSink::writeSync`: `if (settings[Setting::insert_shard_id]) { start = insert_shard_id - 1; end = insert_shard_id; }` — the whole block goes to that one shard and the sharding expression is not consulted. A hash-pruned read then looks on the shard `cityHash64(trace_id)` selects while the rows are elsewhere: wrong answers on a cluster from a setting nobody pinned |
    /// | `skip_unavailable_shards` | `0` | **a shard is never skipped.** The engine has a skip path for an unreachable shard or a missing remote table (`src/Storages/Distributed/DistributedSink.cpp:105-129` at `v26.8.21.10-lts`); at `1` a skipped shard would make the insert succeed with nothing stored. Measured on 26.8, the insert failed with code 279 at both values; the pin holds whatever a profile sets |
    /// | `prefer_localhost_replica` | `0` | **the coordinator's own replica is not special.** At the default `1` a coordinator that is a replica of the target shard writes only locally and never tries the peer: measured on 26.8 with the local replica's table detached, the insert answered code 60. At `0` it writes one live replica of the shard |
    /// | `timeout_overflow_mode` | `throw`, its own declared default | **whether running past the deadline is an error or a success that need not be complete.** Pinned on traces first, and on logs and metrics since issue #494 part 1: `PULSUS_QUERY_TIMEOUT` accepts a value as small as one second. Every insert this client makes carries `max_execution_time` (`ChClient::insert_settings_with`). Measured on 26.8.21.10, one source table with two views, one of them slower than a one-second `max_execution_time`: under `break` the insert **succeeded** with the slow view's target empty; under `throw` it failed with `Code: 159`. Pinned so a profile cannot turn a slow view into a silent loss |
    ///
    /// Two more, on every landing insert since issue #494 part 2, when log
    /// and metrics pushes gained the 100-date admission ceiling traces had:
    /// a log line's, a metric sample's and a span's dates each feed a table
    /// partitioned by UTC day.
    ///
    /// | setting | pinned to | why |
    /// |---|---|---|
    /// | `max_partitions_per_insert_block` | `100` | **a limit that refuses a block rather than dividing it.** `spans`, `traces` and `resources` are partitioned by UTC day, so a view's insert touches one part per day the push's spans fall in. A profile that lowered this to 1 would fail every push that straddles midnight |
    /// | `throw_on_max_partitions_per_insert_block` | `1` | the same limit's other half. At `0` the server does not store part of the block: the throw in `MergeTreeDataWriter::buildScatterSelector` sits inside the row loop behind `&& throw_on_limit`, so with it false the loop completes the selector over every row and the whole block is accepted, one part per partition, with a warning. **What `0` costs is the ceiling, not the block** — the admission date gate would then be refusing pushes the server would have taken. Pinned so the gate and the engine cannot disagree about the same limit |
    ///
    /// Two more, on every landing insert since issue #888, through
    /// [`Self::replica_connect_timeout`]:
    ///
    /// | setting | pinned to | why |
    /// |---|---|---|
    /// | `connect_timeout_with_failover_ms` | `100` | **how long one try at a replica waits to connect.** On a cluster the wrapper writes one replica of the shard, tried in turn. At the server's default 1000, a replica whose address drops packets holds the insert, and this process's connection lease, 1 s per try (issue #888). A connect within one region takes milliseconds. An insert that reaches no replica fails `Code: 279` as before; a try that does not connect has sent no row |
    /// | `connect_timeout_with_failover_secure_ms` | `100` | the same, when the cluster's servers talk TLS |
    pub fn landing_insert(token: &str, max_rows: u64) -> Self {
        Self::deduplicate_through_views()
            .set("insert_deduplication_token", token)
            .set("max_insert_block_size", max_rows)
            .set("max_insert_block_size_bytes", 0)
            .set("input_format_max_block_size_bytes", 0)
            .set("min_insert_block_size_rows", max_rows)
            .set("min_insert_block_size_bytes", 0)
            .set("input_format_connection_handling", 0)
            .set("input_format_max_block_wait_ms", 0)
            .set("materialized_views_ignore_errors", 0)
            .set("ignore_materialized_views_with_dropped_target_table", 0)
            .set("min_insert_block_size_rows_for_materialized_views", 0)
            .set("min_insert_block_size_bytes_for_materialized_views", 0)
            .set("distributed_foreground_insert", 1)
            .set("insert_shard_id", 0)
            .set("skip_unavailable_shards", 0)
            .set("prefer_localhost_replica", 0)
            .set("timeout_overflow_mode", "throw")
            .set(
                "max_partitions_per_insert_block",
                MAX_PARTITIONS_PER_INSERT_BLOCK,
            )
            .set("throw_on_max_partitions_per_insert_block", 1)
            .replica_connect_timeout()
    }

    /// The settings every insert of one traces landing block carries (issues
    /// #584 to #586): [`Self::landing_insert`] whole, plus **five further
    /// pins of three classes the metrics set did not need**.
    ///
    /// The rule behind the set, stated once so it does not grow without
    /// bound: **pin what a profile could use to make an answer wrong or a
    /// loss silent; disclose what it could only use to make a push fail
    /// loudly.** Every value below except `parallel_view_processing` is this
    /// server's own default, read out of
    /// `system.settings` on ClickHouse 26.3.29.7 with
    /// `SELECT name, value, default FROM system.settings WHERE name IN (…)`,
    /// so pinning changes nothing where a deployment keeps them.
    /// `parallel_view_processing` is set for speed and changes no stored row.
    /// Each is in
    /// `pulsus_schema::REQUIRED_SERVER_NAMES` and none is sent on the
    /// strength of a name somebody remembered; the two lists are derived
    /// from each other, both ways, by
    /// `the_settings_read_back_at_startup_are_the_ones_the_trace_insert_sends`.
    ///
    /// | setting | pinned to | class, and why it is in the set |
    /// |---|---|---|
    /// | `input_format_binary_read_json_as_string` | `0` | **how the block's bytes are read.** At `1` the server reads a `JSON` column from RowBinary as a JSON *string*, and the writer sends the native binary form. A profile that set it would make every trace push fail, or store the encoder's bytes as text |
    /// | `format_binary_max_object_size` | `100000` | the same class: it bounds the paths one JSON value may carry in RowBinary. A profile that lowered it would refuse spans the decode gate admitted, after the block was sent. The decode gate and this pin carry the **same constant**, so neither can admit what the other refuses |
    /// | `parallel_view_processing` | `1` | **how the views run.** The server's default is `0`, which runs the landing table's eight views one after another inside each insert, so a sync push waits for their sum. At `1` they run concurrently. Measured on the local cluster (26.8.21.10) with four insert workers: the landing insert's p50 fell from 212 ms to 85 ms and one writer's sustained rate rose from 12.3 to 19.8 pushes a second. Each view still deduplicates its own block by the insert's token, so a retry stores nothing twice whatever order the views ran in |
    /// | `json_type_escape_dots_in_keys` | `0` | **what path a value is stored under.** Its description says it escapes dots "during parsing", and this path sends paths in the binary form rather than parsing text — but nothing read here establishes that the binary form is unaffected, and if it were affected every stored path would differ from what the encoder renders. Pinned because the question is open, not because the effect is known |
    /// | `type_json_skip_duplicated_paths` | `0` | the block-forming class again. At `1` a repeated path in one value "will be ignored and only the first one will be inserted instead of an exception" — the same result the writer's own per-scope deduplication produces, which is why it must stay the **only** mechanism: at `1` a writer that emitted a duplicate would be silently absorbed instead of erroring |
    ///
    /// **`async_insert` is deliberately not in the set, because it is already
    /// pinned one layer down.** [`crate::ChClient::insert_settings_of`]
    /// begins every insert's settings with `async_insert = 0` and then
    /// applies the call's own settings on top by key, so every insert this
    /// client makes carries the pin whether or not a signal's constructor
    /// names it. A second pin here would state one rule twice. What the query
    /// pin cannot reach is the `MergeTree` setting of the same name, which the
    /// landing table's own `CREATE` handles.
    pub fn trace_landing_insert(token: &str, max_rows: u64) -> Self {
        Self::landing_insert(token, max_rows)
            .set("input_format_binary_read_json_as_string", 0)
            .set("format_binary_max_object_size", MAX_JSON_PATHS_PER_VALUE)
            .set("parallel_view_processing", 1)
            .set("json_type_escape_dots_in_keys", 0)
            .set("type_json_skip_duplicated_paths", 0)
    }

    /// docs/schemas.md §7 clustered-reader settings block, emitted exactly:
    /// `optimize_skip_unused_shards`, `optimize_distributed_group_by_sharding_key`,
    /// `distributed_aggregation_memory_efficient`, `prefer_localhost_replica`
    /// (all `1`), and `skip_unavailable_shards` per the caller-supplied flag
    /// (`PULSUS_SKIP_UNAVAILABLE_SHARDS`).
    pub fn clustered_reader(skip_unavailable_shards: bool) -> Self {
        Self::new()
            .set("optimize_skip_unused_shards", 1)
            .set("optimize_distributed_group_by_sharding_key", 1)
            .set("distributed_aggregation_memory_efficient", 1)
            .set("prefer_localhost_replica", 1)
            .set("skip_unavailable_shards", u8::from(skip_unavailable_shards))
    }

    /// The answer pins (#603 plan, "Answer pins"): every setting in
    /// [`ANSWER_PIN_NAMES`], so a server profile cannot turn a read into a
    /// partial or changed answer that still succeeds.
    ///
    /// `prune_by_sharding_key` is `optimize_skip_unused_shards`: true only
    /// where rows are placed by the sharding key (sharded trace reads). Logs
    /// and metrics rows sit on the shard their push's receive stamp selects,
    /// not the one their table's key does, so their reads pass `false`. `skip_unavailable_shards` is
    /// `PULSUS_SKIP_UNAVAILABLE_SHARDS`; its mode is pinned so "unavailable"
    /// means unreachable or missing the table, never a shard's error. Every
    /// overflow mode is `throw`: a read that hits a limit fails rather than
    /// answering with what it had read. A caller that means to cut an answer
    /// short sets its own mode after this.
    pub fn answer_pins(self, prune_by_sharding_key: bool, skip_unavailable_shards: bool) -> Self {
        let mut settings = self
            .set("skip_unavailable_shards", u8::from(skip_unavailable_shards))
            .set(
                "skip_unavailable_shards_mode",
                "unavailable_or_table_missing",
            )
            .set(
                "optimize_skip_unused_shards",
                u8::from(prune_by_sharding_key),
            )
            .set("distributed_group_by_no_merge", 0u64)
            .set("enable_parallel_replicas", 0u64)
            .set("max_parallel_replicas", 1u64);
        for name in &ANSWER_PIN_NAMES[6..] {
            settings = settings.set(name, "throw");
        }
        settings
    }

    /// Couples the client-side deadline to the server-side
    /// `max_execution_time` (edge case #4 — a query-timeout split-brain
    /// otherwise leaves the server running an abandoned query, or the
    /// client cancelling a query the server would have finished).
    pub fn with_max_execution_time(self, duration: Duration) -> Self {
        self.set("max_execution_time", max_execution_time_secs(duration))
    }

    /// Write-side quorum consistency (issue #114). Returns `self` unchanged
    /// when `quorum == 0` (quorum off — the default, byte-for-byte the
    /// pre-#114 insert): the `insert_quorum_parallel`/`insert_quorum_timeout`
    /// values are only meaningful alongside a non-zero quorum. When
    /// `quorum > 0` all three are emitted so behaviour is pinned regardless
    /// of the server default. `timeout` is rendered in **milliseconds**
    /// (`as_millis`) — ClickHouse's unit for `insert_quorum_timeout`.
    pub fn with_insert_quorum(self, quorum: u64, parallel: bool, timeout: Duration) -> Self {
        if quorum == 0 {
            return self;
        }
        self.set("insert_quorum", quorum)
            .set("insert_quorum_parallel", u8::from(parallel))
            .set("insert_quorum_timeout", timeout.as_millis())
    }

    /// Read-side sequential consistency (issue #114). Sets
    /// `select_sequential_consistency = 1` iff `enabled`; emits nothing when
    /// `false` (the default — byte-for-byte the pre-#114 select).
    pub fn with_select_sequential_consistency(self, enabled: bool) -> Self {
        if enabled {
            self.set("select_sequential_consistency", 1)
        } else {
            self
        }
    }

    /// Iterates the `(key, value)` pairs so a caller (e.g. `insert_block`)
    /// can apply them to an `Insert` builder, which has no typed settings
    /// helper of its own.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &str)> + '_ {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Public introspection twin of [`Self::iter`] (same posture as
    /// [`Self::get`]): lets a caller outside this crate compare its own
    /// settings' exact `(key, value)` entry set against another builder's
    /// — issue #35's `xtask` bench drift guard needs exactly this to prove
    /// its settings never diverge from production's without reaching into
    /// `pub(crate)` internals.
    pub fn entries(&self) -> impl Iterator<Item = (&str, &str)> + '_ {
        self.iter()
    }

    /// The bytes this settings set's own allocations hold: the vector by
    /// **capacity**, and every key and value string by capacity.
    ///
    /// Introspection for one caller (same posture as [`Self::get`] and
    /// [`Self::entries`]): the metrics landing path charges its queue for
    /// everything a sealed block retains, one settings set included, and the
    /// case that prices a block walks it with this. A figure over the strings'
    /// lengths would understate what the allocator holds, which is what the
    /// charge has to cover.
    pub fn allocated_bytes(&self) -> u64 {
        self.0.capacity() as u64 * std::mem::size_of::<(String, String)>() as u64
            + self.text_capacity()
    }

    /// The bytes every key and value string holds, **by capacity** — the
    /// text half of [`Self::allocated_bytes`], which the metrics landing
    /// charge prices as its own term (issue #623).
    pub fn text_capacity(&self) -> u64 {
        self.0
            .iter()
            .map(|(k, v)| (k.capacity() + v.capacity()) as u64)
            .sum()
    }

    /// How many settings the set carries.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the set carries no setting.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Applies every `(key, value)` pair to a `clickhouse::query::Query`
    /// builder as per-request settings (sent as HTTP query parameters, not
    /// SQL text).
    pub(crate) fn apply_to_query(
        &self,
        mut query: clickhouse::query::Query,
    ) -> clickhouse::query::Query {
        for (key, value) in &self.0 {
            query = query.with_setting(key, value);
        }
        query
    }

    /// Renders the ` SETTINGS k=v, ...` SQL suffix this settings set would
    /// produce if it were textually inlined. Used only for introspection /
    /// tests — the client applies settings via [`Self::apply_to_query`],
    /// never by concatenating this into SQL text.
    #[cfg(test)]
    pub(crate) fn render_suffix(&self) -> String {
        if self.0.is_empty() {
            return String::new();
        }
        let body = self
            .0
            .iter()
            .map(|(k, v)| format!("{k} = {v}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!(" SETTINGS {body}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_settings_render_no_suffix() {
        assert_eq!(QuerySettings::new().render_suffix(), "");
    }

    #[test]
    fn set_renders_key_value_pairs() {
        let settings = QuerySettings::new().set("max_threads", 4);
        assert_eq!(settings.render_suffix(), " SETTINGS max_threads = 4");
    }

    #[test]
    fn a_parameter_travels_beside_the_settings_escaped() {
        let settings = QuerySettings::new()
            .parameter("tenant", "t1")
            .parameter("source_id", "a\\b\tc\nd");
        let sent: Vec<(&str, &str)> = settings.entries().collect();
        assert_eq!(
            sent,
            [("param_tenant", "t1"), ("param_source_id", r"a\\b\tc\nd")]
        );
    }

    /// Issue #35: `entries()` is the public introspection twin of the
    /// crate-private `iter()` — the bench drift guard's exact-entry-set
    /// equality check depends on this being complete and in insertion
    /// order.
    #[test]
    fn entries_exposes_every_key_value_pair_in_insertion_order() {
        let settings = QuerySettings::new()
            .set("max_query_size", 8_388_608u64)
            .set("query_id", "abc");
        let got: Vec<(&str, &str)> = settings.entries().collect();
        assert_eq!(
            got,
            vec![("max_query_size", "8388608"), ("query_id", "abc")]
        );
    }

    #[test]
    fn set_overrides_existing_key_rather_than_duplicating() {
        let settings = QuerySettings::new()
            .set("max_threads", 4)
            .set("max_threads", 8);
        assert_eq!(settings.render_suffix(), " SETTINGS max_threads = 8");
    }

    #[test]
    fn clustered_reader_emits_exactly_the_five_schemas_settings() {
        let settings = QuerySettings::clustered_reader(true);
        assert_eq!(
            settings.render_suffix(),
            " SETTINGS optimize_skip_unused_shards = 1, \
             optimize_distributed_group_by_sharding_key = 1, \
             distributed_aggregation_memory_efficient = 1, \
             prefer_localhost_replica = 1, skip_unavailable_shards = 1"
        );
    }

    #[test]
    fn clustered_reader_respects_skip_unavailable_shards_flag() {
        let settings = QuerySettings::clustered_reader(false);
        assert!(
            settings
                .render_suffix()
                .ends_with("skip_unavailable_shards = 0")
        );
    }

    #[test]
    fn with_max_execution_time_renders_seconds() {
        let settings = QuerySettings::new().with_max_execution_time(Duration::from_secs(30));
        assert_eq!(
            settings.render_suffix(),
            " SETTINGS max_execution_time = 30.000"
        );
    }

    /// AC1 (issue #114): an enabled quorum emits all three keys, with
    /// `insert_quorum_timeout` in milliseconds (`as_millis`); a zero quorum
    /// emits nothing (off = pre-#114 insert).
    #[test]
    fn with_insert_quorum_emits_the_trio_in_ms_and_nothing_when_off() {
        let settings = QuerySettings::new().with_insert_quorum(2, false, Duration::from_secs(5));
        assert_eq!(
            settings.render_suffix(),
            " SETTINGS insert_quorum = 2, insert_quorum_parallel = 0, insert_quorum_timeout = 5000"
        );
        let off = QuerySettings::new().with_insert_quorum(0, true, Duration::from_secs(5));
        assert_eq!(off.render_suffix(), "");
    }

    /// **Every setting that forms, ends or emits a block, and every setting
    /// that decides whether the insert is deduplicated, is pinned** (issue
    /// #603 code review rounds 7 and 8, finding 1). The set and the
    /// catalogue quote behind each value are in [`QuerySettings::
    /// landing_insert`]'s own table; this is that table as assertions, one
    /// per pin and exact, because a pin that is merely present can still
    /// carry the wrong value.
    ///
    /// Two of them decide a block by counting rows (`max_insert_block_size`
    /// and `min_insert_block_size_rows`, both at the ceiling admission has
    /// already refused a larger push against), three by counting bytes, one
    /// by elapsed time, and the last by whether a broken connection's
    /// buffered rows are processed at all — which is the one that disables
    /// deduplication, and so defeats the token rather than splitting a push.
    #[test]
    fn the_landing_insert_pins_every_limit_that_forms_a_block() {
        let settings = QuerySettings::landing_insert("tok-1", 1_048_576);
        assert_eq!(
            settings.get("max_insert_block_size"),
            Some("1048576"),
            "the row ceiling admission refuses against"
        );
        assert_eq!(
            settings.get("max_insert_block_size_bytes"),
            Some("0"),
            "the byte limit on the blocks an insert forms must not participate"
        );
        assert_eq!(
            settings.get("input_format_max_block_size_bytes"),
            Some("0"),
            "nor the byte limit on the blocks the input format forms"
        );
        assert_eq!(
            settings.get("min_insert_block_size_rows"),
            Some("1048576"),
            "the minimum pair emits a block when BOTH are reached, so the row \
             half is pinned to the same ceiling as the maximum's"
        );
        assert_eq!(
            settings.get("min_insert_block_size_bytes"),
            Some("0"),
            "and the byte half must not participate"
        );
        assert_eq!(
            settings.get("input_format_connection_handling"),
            Some("0"),
            "the one that makes deduplication impossible when enabled, which \
             defeats the token rather than splitting the push"
        );
        assert_eq!(
            settings.get("input_format_max_block_wait_ms"),
            Some("0"),
            "nor may a block be emitted because time passed"
        );
        assert_eq!(
            settings.get("insert_deduplication_token"),
            Some("tok-1"),
            "the minted token is what makes a resend safe"
        );
        assert_eq!(
            settings.get("deduplicate_insert"),
            Some("enable"),
            "it overrides insert_deduplicate and async_insert_deduplicate, so \
             one pin closes all three"
        );
        assert_eq!(
            settings.get("deduplicate_blocks_in_dependent_materialized_views"),
            Some("1"),
            "and the views each check their own window"
        );
        assert_eq!(
            settings.entries().count(),
            23,
            "the pinned set is closed: a setting added to it without a row in \
             landing_insert's table, and without its required-name entry, is \
             a name sent on somebody's memory"
        );
    }

    /// **2-U1 (issue #494 part 1b): every landing insert pins the five
    /// placement settings**, metrics and logs through
    /// [`QuerySettings::landing_insert`] and traces through
    /// [`QuerySettings::trace_landing_insert`], each at the same value. On a
    /// cluster every landing table is written through its `Distributed`
    /// wrapper.
    #[test]
    fn every_landing_insert_pins_the_five_placement_settings() {
        const PINS: [(&str, &str); 5] = [
            ("distributed_foreground_insert", "1"),
            ("insert_shard_id", "0"),
            ("skip_unavailable_shards", "0"),
            ("prefer_localhost_replica", "0"),
            ("timeout_overflow_mode", "throw"),
        ];
        let landing = QuerySettings::landing_insert("tok-1", 1_048_576);
        let traces = QuerySettings::trace_landing_insert("tok-1", 1_048_576);
        for (key, value) in PINS {
            assert_eq!(landing.get(key), Some(value), "landing_insert: {key}");
            assert_eq!(traces.get(key), Some(value), "trace_landing_insert: {key}");
        }
    }

    /// **T3 (issue #888): every landing insert pins the replica connect
    /// timeout**, logs and metrics through [`QuerySettings::landing_insert`]
    /// and traces through [`QuerySettings::trace_landing_insert`], both
    /// names at 100 ms.
    #[test]
    fn every_landing_insert_pins_the_replica_connect_timeout() {
        let landing = QuerySettings::landing_insert("tok-1", 1_048_576);
        let traces = QuerySettings::trace_landing_insert("tok-1", 1_048_576);
        for key in [
            "connect_timeout_with_failover_ms",
            "connect_timeout_with_failover_secure_ms",
        ] {
            assert_eq!(landing.get(key), Some("100"), "landing_insert: {key}");
            assert_eq!(traces.get(key), Some("100"), "trace_landing_insert: {key}");
        }
    }

    /// **2-U17 (issue #494 part 2): every landing insert pins the partition
    /// limit**, not the trace insert alone: log and metrics pushes gained the
    /// 100-date admission ceiling, and the server refuses a block above
    /// `max_partitions_per_insert_block` partitions only while
    /// `throw_on_max_partitions_per_insert_block` is on.
    #[test]
    fn every_landing_insert_pins_the_partition_limit() {
        let settings = QuerySettings::landing_insert("t", 1_048_576);
        assert_eq!(settings.get("max_partitions_per_insert_block"), Some("100"));
        assert_eq!(
            settings.get("throw_on_max_partitions_per_insert_block"),
            Some("1")
        );
    }

    /// **W1 (issue #623): a landing insert fails when a view does not
    /// write.** The four view settings are pinned to the server's own
    /// defaults, so a profile cannot turn a failed view into a stored push
    /// with a target row missing: an error in a view, or a view whose target
    /// is gone, fails the push and the resend under the same token writes
    /// what is missing; and a view's own insert is not divided into blocks
    /// the source block was not.
    #[test]
    fn the_landing_insert_pins_the_four_view_settings() {
        let settings = QuerySettings::landing_insert("t1", 1_048_576);
        for key in [
            "materialized_views_ignore_errors",
            "ignore_materialized_views_with_dropped_target_table",
            "min_insert_block_size_rows_for_materialized_views",
            "min_insert_block_size_bytes_for_materialized_views",
        ] {
            assert_eq!(settings.get(key), Some("0"), "{key}");
        }
    }

    /// The row ceiling is a deployment's value, and **both** row limits
    /// follow it: a deployment at the floor of its range gets the same
    /// one-block guarantee as one at the default, because the pin that ends
    /// a block by counting rows is the same figure admission refuses
    /// against.
    #[test]
    fn both_row_limits_follow_the_deployments_own_ceiling() {
        for max_rows in [1_000u64, 1_048_576, 10_000_000] {
            let settings = QuerySettings::landing_insert("tok-1", max_rows);
            let want = max_rows.to_string();
            assert_eq!(settings.get("max_insert_block_size"), Some(want.as_str()));
            assert_eq!(
                settings.get("min_insert_block_size_rows"),
                Some(want.as_str())
            );
        }
    }

    /// **The trace landing insert's pin set is exactly the landing one plus
    /// the five the trace path needs**, and the two sets are compared as
    /// **sets**, with the difference taken against those five — so
    /// neither an added pin nor a removed one passes.
    ///
    /// It is the only place in this change that writes a setting name as a
    /// literal. The classes behind the five, and the catalogue
    /// quotation behind each value, are
    /// [`QuerySettings::trace_landing_insert`]'s own doc comment.
    ///
    /// **`async_insert` is not one of them, and its absence is asserted.**
    /// `ChClient::insert_settings_with` pins it on every insert this client
    /// makes, so a second pin here would state one rule twice; the `MergeTree`
    /// setting of the same name is not reachable from a query setting at all
    /// and is pinned on the landing table's own `CREATE`.
    #[test]
    fn the_trace_landing_insert_pins_every_setting_this_design_names() {
        use std::collections::BTreeMap;

        const WANT: &[(&str, &str)] = &[
            ("input_format_binary_read_json_as_string", "0"),
            ("format_binary_max_object_size", "100000"),
            ("parallel_view_processing", "1"),
            ("json_type_escape_dots_in_keys", "0"),
            ("type_json_skip_duplicated_paths", "0"),
        ];

        let base = QuerySettings::landing_insert("tok-1", 1_048_576);
        let traces = QuerySettings::trace_landing_insert("tok-1", 1_048_576);
        let base_entries: BTreeMap<&str, &str> = base.entries().collect();
        let trace_entries: BTreeMap<&str, &str> = traces.entries().collect();

        let added: BTreeMap<&str, &str> = trace_entries
            .iter()
            .filter(|(k, _)| !base_entries.contains_key(**k))
            .map(|(k, v)| (*k, *v))
            .collect();
        let want: BTreeMap<&str, &str> = WANT.iter().copied().collect();
        assert_eq!(
            added, want,
            "the difference against the metrics landing insert is exactly the \
             five pins this design names"
        );

        for (key, value) in &base_entries {
            assert_eq!(
                trace_entries.get(key),
                Some(value),
                "{key} must keep the value the metrics landing insert gives it"
            );
        }

        assert_eq!(
            traces.get("async_insert"),
            None,
            "async_insert is pinned one layer down, for every insert this \
             client makes; a second pin here would state one rule twice"
        );
    }

    /// CK1 (#603 follow-up): the answer pins are exactly the pinned list, in
    /// order, with each value, for both arguments in both values; and no
    /// family exempts a name it also pins.
    #[test]
    fn answer_pins_set_exactly_the_pinned_list() {
        for prune in [false, true] {
            for skip in [false, true] {
                let settings = QuerySettings::new().answer_pins(prune, skip);
                let got: Vec<(&str, &str)> = settings.entries().collect();
                let mut want: Vec<(&str, String)> = vec![
                    ("skip_unavailable_shards", u8::from(skip).to_string()),
                    (
                        "skip_unavailable_shards_mode",
                        "unavailable_or_table_missing".to_string(),
                    ),
                    ("optimize_skip_unused_shards", u8::from(prune).to_string()),
                    ("distributed_group_by_no_merge", "0".to_string()),
                    ("enable_parallel_replicas", "0".to_string()),
                    ("max_parallel_replicas", "1".to_string()),
                ];
                for name in &ANSWER_PIN_NAMES[6..] {
                    want.push((name, "throw".to_string()));
                }
                let want: Vec<(&str, &str)> = want.iter().map(|(k, v)| (*k, v.as_str())).collect();
                assert_eq!(got, want, "prune {prune}, skip {skip}");
                let names: Vec<&str> = got.iter().map(|(k, _)| *k).collect();
                assert_eq!(
                    names,
                    ANSWER_PIN_NAMES.to_vec(),
                    "prune {prune}, skip {skip}"
                );
            }
        }
        for family in &ANSWER_FAMILIES {
            for (name, _) in family.exempt {
                assert!(
                    !ANSWER_PIN_NAMES.contains(name),
                    "{} both pins and exempts {name}",
                    family.name
                );
            }
        }
    }

    /// AC2 (issue #114): sequential consistency emits `= 1` only when
    /// enabled; nothing when disabled (off = pre-#114 select).
    #[test]
    fn with_select_sequential_consistency_emits_one_only_when_enabled() {
        let on = QuerySettings::new().with_select_sequential_consistency(true);
        assert_eq!(
            on.render_suffix(),
            " SETTINGS select_sequential_consistency = 1"
        );
        let off = QuerySettings::new().with_select_sequential_consistency(false);
        assert_eq!(off.render_suffix(), "");
    }
}

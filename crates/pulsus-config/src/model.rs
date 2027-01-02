//! Typed configuration model. Every struct and field here matches
//! docs/configuration.md §9's complete YAML schema 1:1 — root-level
//! scalars stay flat (not nested) so that a documented `port: 3100`
//! at the YAML root deserializes correctly under `deny_unknown_fields`
//! (see the issue #2 architect amendment). Only the genuinely-grouped
//! subsystems (`clickhouse`, `writer`, `reader`, `ruler`)
//! are nested objects.
//!
//! Every struct carries `#[serde(default, deny_unknown_fields)]` plus a
//! hand-written `Default` impl encoding the documented default — this is
//! the single source of truth for defaults. `#[serde(default)]` at the
//! container level fills any field missing from the input with the value
//! from `Default::default()`, so a partial YAML object (only some keys
//! present) still resolves every other key to its documented default.
//! `deny_unknown_fields` turns a typo'd YAML key into an actionable parse
//! error instead of silently ignoring it.

use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::ConfigError;
use crate::secret::Secret;
use crate::timezone::TemplateTimezone;
use crate::units::{ByteSize, HumanDuration};

/// The complete effective configuration (docs/configuration.md §9).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    // §1 Core
    pub mode: Mode,
    pub host: String,
    pub port: u16,
    pub log_level: LogLevel,
    pub auth_user: Option<String>,
    pub auth_password: Option<Secret>,
    /// `PULSUS_ADMIN_USER` / `PULSUS_ADMIN_PASSWORD` (issue #746): the admin
    /// UI's own Basic pair, `admin` / `admin` unless set (the defaults below).
    pub admin_user: Option<String>,
    pub admin_password: Option<Secret>,
    pub compat_endpoints: bool,
    pub cors_origin: String,
    pub query_timeout: HumanDuration,
    /// `PULSUS_SLOW_QUERY_THRESHOLD` (issue #956): a query request that
    /// takes at least this long writes one `slow_query` log line; `None`
    /// (`off`) writes none.
    #[serde(with = "crate::units::off_or_duration")]
    pub slow_query_threshold: Option<HumanDuration>,
    /// `PULSUS_MEMORY_LIMIT_BYTES` (issue #990): the most memory the process
    /// may use; past most of it the largest read request is ended with an
    /// error. `None`: the smallest of its control groups' limits and
    /// the machine's memory.
    pub memory_limit_bytes: Option<ByteSize>,
    /// `PULSUS_TLS_CERT` (issue #174): path to a PEM certificate chain
    /// (leaf first) for the HTTP listener. Both `tls_cert` and `tls_key`
    /// set ⇒ the single `host:port` listener terminates TLS; both unset ⇒
    /// plaintext; exactly one set ⇒ hard startup error (fail closed, the
    /// `auth_user`/`auth_password` pairing precedent). A plain path — key
    /// material never enters `Config`, so no `Secret` wrapper is needed
    /// and the redacted `/config` dump shows it verbatim.
    pub tls_cert: Option<String>,
    /// `PULSUS_TLS_KEY` (issue #174): path to the matching PEM private key
    /// (PKCS#8/PKCS#1/SEC1). See [`Config::tls_cert`] for the pairing rule.
    pub tls_key: Option<String>,
    // §3 Schema
    pub storage_policy: Option<String>,
    /// `PULSUS_TRACEQL_INDEXED_ATTRIBUTES` (issue #595 part 2).
    pub traceql_indexed_attributes: Vec<String>,
    #[serde(deserialize_with = "crate::units::de_log_rollup_resolution")]
    pub log_rollup_resolution: HumanDuration,
    /// `PULSUS_METRICS_DEDUP_WINDOW` (issue #603): how many recent blocks
    /// the landing table and each of the four derived metric tables
    /// remember for deduplication, so a resend of a block the server
    /// already accepted is dropped before it is stored a second time.
    ///
    /// **A count, and there is no companion time window**, because the
    /// engine has no such setting for a non-replicated table: only
    /// `non_replicated_deduplication_window` exists. A block is therefore
    /// remembered until that many newer blocks have arrived and is never
    /// forgotten on a timer, which is the safe direction for a resend.
    /// Accepted range `1..=1000000`.
    pub metrics_dedup_window: u64,
    /// `PULSUS_LOG_DEDUP_WINDOW` (issue #603): how many recent blocks the
    /// logs landing table and each of the five derived logs tables remember
    /// for deduplication, so a resend of a block the server already accepted
    /// is dropped before it is stored a second time.
    ///
    /// **A count of blocks.** Which setting carries it is rendered from the
    /// deployment's own shape: a clustered deployment renders these tables
    /// `Replicated*`, where the engine's own window is
    /// `replicated_deduplication_window`. The seconds half of a replicated
    /// window is pinned rather than configured — a deployment that lowered it
    /// below the landing budget would forget a token while the writer is
    /// still entitled to resend under it. Accepted range `1..=1000000`.
    pub log_dedup_window: u64,
    /// `PULSUS_TRACE_DEDUP_WINDOW` (issues #584 to #586): how many recent
    /// blocks the traces landing table and each of the five derived trace
    /// tables remember for deduplication, so a resend of a block the server
    /// already accepted is dropped before it is stored a second time.
    ///
    /// **A count of blocks**, with the same shape as the logs key's: see
    /// [`Self::log_dedup_window`]. Accepted range `1..=1000000`.
    pub trace_dedup_window: u64,
    /// `PULSUS_PROFILE_DEDUP_WINDOW` (issue #813): how many recent blocks
    /// the profiles landing table and each of the five derived profile
    /// tables remember for deduplication, so a resend of a block the server
    /// already accepted is dropped before it is stored a second time.
    ///
    /// **A count of blocks**, with the same shape as the logs key's: see
    /// [`Self::log_dedup_window`]. Accepted range `1..=1000000`.
    pub profile_dedup_window: u64,
    // §4 Clustering
    pub cluster: Option<String>,
    pub dist_suffix: String,
    pub skip_unavailable_shards: bool,
    /// This PulsusDB node's own availability zone (issue #43). When set,
    /// the ClickHouse connection pool prefers endpoints (see
    /// `clickhouse.servers`) whose `zone` matches, failing over to other
    /// zones only when no local endpoint answers. Left unset (and
    /// `az_detect: off`), the pool spreads evenly across all endpoints.
    pub availability_zone: Option<String>,
    /// `PULSUS_AZ_DETECT` (issue #43): when `availability_zone` is not set
    /// explicitly, how to determine this node's zone from cloud instance
    /// metadata at startup (`off` — the default — leaves it unset).
    pub az_detect: AzDetect,
    /// `PULSUS_READ_SPREAD` (issue #803): which `clickhouse.servers`
    /// endpoint a read request is sent to — `all` (default), any healthy
    /// endpoint, taking turns; `zone`, this node's zone first, as writes.
    pub read_spread: ReadSpread,
    /// `PULSUS_PEERS` (issue #917): each `name=host:port`; issue #948: the
    /// servers to call and the start-up quorum; the lists need not match.
    /// Empty: no recent store and no memory route.
    pub peers: Vec<String>,
    /// `PULSUS_PEER_SELF` (issue #917): this server's name in `peers`.
    /// Required when `peers` is set; set without it is an error.
    pub peer_self: Option<String>,
    /// `PULSUS_PEER_LISTEN` (issue #917): `host:port` where this server
    /// answers the other servers' calls; unset, this server's own `peers`
    /// entry.
    pub peer_listen: Option<String>,
    /// `PULSUS_PEER_TLS_CA_FILE` (issue #917): with TLS on, the PEM file of
    /// the CA certificates another server's certificate must chain to;
    /// unset, the public roots.
    pub peer_tls_ca_file: Option<String>,
    /// `PULSUS_METRICS_EXP_HISTOGRAM_MODE` (M7-A4, issue #120): how OTLP
    /// exponential-histogram data points are stored. `classic` (default,
    /// current behavior unchanged) flattens to `_bucket`/`_sum`/`_count`
    /// float series; `native` stores the sparse native histogram in
    /// `metric_hist_samples`; `dual` emits both (disjoint fingerprints).
    pub exp_histogram_mode: ExpHistogramMode,
    /// `PULSUS_OTLP_TRANSLATION_STRATEGY` (issue #461): how OTLP metric and
    /// label names are rewritten on `POST /v1/metrics`. Mirrors Prometheus
    /// v3.13.0's `otlp.translation_strategy`
    /// (`otlptranslator@v1.0.0/strategy.go:248-315`) value-for-value; the
    /// default is the reference's own default
    /// (`config.DefaultOTLPConfig`, `config/config.go` @ `v3.13.0`).
    pub otlp_translation_strategy: OtlpTranslationStrategy,
    /// `PULSUS_OTLP_PROMOTE_SCOPE_METADATA` (issue #461): when `true`, the
    /// instrumentation scope's name/version/schema URL and its attributes
    /// are promoted onto every metric series as `otel_scope_*` labels
    /// (`metrics_to_prw.go:446-475` @ `v3.13.0`). Off by default, matching
    /// the reference.
    pub otlp_promote_scope_metadata: bool,
    // Nested subsystem objects
    pub clickhouse: ClickHouseConfig,
    pub writer: WriterConfig,
    pub reader: ReaderConfig,
    pub ruler: RulerConfig,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            mode: Mode::All,
            host: "0.0.0.0".to_string(),
            port: 3100,
            log_level: LogLevel::Info,
            auth_user: None,
            auth_password: None,
            admin_user: Some(DEFAULT_ADMIN_USER.to_string()),
            admin_password: Some(Secret::new(DEFAULT_ADMIN_PASSWORD)),
            compat_endpoints: false,
            cors_origin: "*".to_string(),
            query_timeout: HumanDuration(Duration::from_secs(120)),
            slow_query_threshold: Some(HumanDuration(Duration::from_secs(2))),
            memory_limit_bytes: None,
            tls_cert: None,
            tls_key: None,
            storage_policy: None,
            traceql_indexed_attributes: Vec::new(),
            log_rollup_resolution: HumanDuration(Duration::from_secs(5)),
            metrics_dedup_window: 10_000,
            log_dedup_window: 10_000,
            trace_dedup_window: 10_000,
            profile_dedup_window: 10_000,
            cluster: None,
            dist_suffix: "_dist".to_string(),
            skip_unavailable_shards: false,
            availability_zone: None,
            az_detect: AzDetect::default(),
            read_spread: ReadSpread::default(),
            peers: Vec::new(),
            peer_self: None,
            peer_listen: None,
            peer_tls_ca_file: None,
            exp_histogram_mode: ExpHistogramMode::default(),
            otlp_translation_strategy: OtlpTranslationStrategy::default(),
            otlp_promote_scope_metadata: false,
            clickhouse: ClickHouseConfig::default(),
            writer: WriterConfig::default(),
            reader: ReaderConfig::default(),
            ruler: RulerConfig::default(),
        }
    }
}

impl Config {
    /// Serialises the effective configuration as YAML with all secrets
    /// redacted to `"***"`. Redaction is a type-level property of
    /// [`Secret`]/[`ChAuth`], not a runtime scrub — safe to expose via the
    /// `/config` endpoint (issue #6 mounts the route; this is the dump).
    pub fn to_redacted_yaml(&self) -> Result<String, ConfigError> {
        serde_norway::to_string(self).map_err(|source| ConfigError::Yaml {
            path: "<redacted config dump>".to_string(),
            source,
        })
    }
}

/// ClickHouse connection settings (docs/configuration.md §2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClickHouseConfig {
    pub server: String,
    pub port: u16,
    pub http_port: u16,
    pub database: String,
    pub auth: ChAuth,
    pub proto: ChProto,
    pub tls_skip_verify: bool,
    /// `CLICKHOUSE_TLS_CA_FILE`: the CA an `https` server is verified
    /// against (issue #746 part D).
    pub tls_ca_file: Option<String>,
    pub pool_size: u32,
    /// Multi-endpoint connection list (issue #43). **Empty** (the default)
    /// keeps the single-endpoint behavior driven by `server`/`http_port`.
    /// When populated, the connection pool holds one client per entry and
    /// spreads requests across them (availability-zone aware). An entry that
    /// omits `http_port` inherits `clickhouse.http_port`.
    pub servers: Vec<ChServerEntry>,
    /// `CLICKHOUSE_INSERT_QUORUM` (issue #114, default `0` = off): the
    /// number of replicas that must confirm a block before the insert is
    /// acknowledged. `0` = off, `1` = rejected at startup (a silent no-op in
    /// ClickHouse, which disables quorum below 2 — use `0` to disable),
    /// `>= 2` = active quorum. Integer-only — ClickHouse's `auto` (majority)
    /// value is unsupported. Only meaningful on `Replicated*` engines; adds
    /// latency, so it is off by default (strong consistency is opt-in).
    pub insert_quorum: u64,
    /// `CLICKHOUSE_INSERT_QUORUM_PARALLEL` (issue #114, default `true`).
    /// Only emitted when `insert_quorum > 0`.
    pub insert_quorum_parallel: bool,
    /// `CLICKHOUSE_INSERT_QUORUM_TIMEOUT` (issue #114, default `120s` —
    /// reconciled to equal the default `query_timeout`, which bounds the
    /// whole insert). Must be `0 < timeout <= query_timeout` when
    /// `insert_quorum > 0`, else the insert deadline preempts the quorum
    /// wait. Only emitted when `insert_quorum > 0`.
    pub insert_quorum_timeout: HumanDuration,
    /// `CLICKHOUSE_SELECT_SEQUENTIAL_CONSISTENCY` (issue #114, default
    /// `false`): when set, reads see all prior quorum-committed writes
    /// (read-your-writes). Adds latency, so it is off by default.
    pub select_sequential_consistency: bool,
}

impl Default for ClickHouseConfig {
    fn default() -> Self {
        ClickHouseConfig {
            server: "localhost".to_string(),
            port: 9_000,
            http_port: 8_123,
            database: "pulsus".to_string(),
            auth: ChAuth::default(),
            proto: ChProto::default(),
            tls_skip_verify: false,
            tls_ca_file: None,
            pool_size: 8,
            servers: Vec::new(),
            insert_quorum: 0,
            insert_quorum_parallel: true,
            insert_quorum_timeout: HumanDuration(Duration::from_secs(120)),
            select_sequential_consistency: false,
        }
    }
}

/// One entry in `clickhouse.servers` / `CLICKHOUSE_SERVERS` (issue #43): a
/// ClickHouse endpoint the connection pool may dial. `http_port` falls back
/// to `clickhouse.http_port` when omitted; `zone` names the endpoint's
/// availability zone for the pool's zone-preferring selection policy.
///
/// The flat env form parses `host[:port][=zone]` via [`FromStr`] (e.g.
/// `ch1:8123=az-a`); YAML uses object entries. IPv6 literals (which contain
/// `:`) are only expressible via the YAML `servers:` objects, not the flat
/// env string.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChServerEntry {
    pub host: String,
    #[serde(default)]
    pub http_port: Option<u16>,
    #[serde(default)]
    pub zone: Option<String>,
}

impl std::str::FromStr for ChServerEntry {
    type Err = String;

    /// Parses `host[:port][=zone]`. The zone (after `=`) is split off first,
    /// then an optional `:port` from the right of the host (so a bare host,
    /// `host:port`, `host=zone`, and `host:port=zone` all parse). An empty
    /// zone (`host=`) is treated as no zone.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (hostport, zone) = match text.split_once('=') {
            Some((hp, z)) if !z.is_empty() => (hp, Some(z.to_string())),
            Some((hp, _)) => (hp, None),
            None => (text, None),
        };
        let (host, http_port) = match hostport.rsplit_once(':') {
            Some((host, port_text)) => {
                let port = port_text.parse::<u16>().map_err(|refused| {
                    format!("invalid port {port_text:?} in server entry {text:?}: {refused}")
                })?;
                (host.to_string(), Some(port))
            }
            None => (hostport.to_string(), None),
        };
        if host.trim().is_empty() {
            return Err(format!("empty host in server entry {text:?}"));
        }
        Ok(ChServerEntry {
            host,
            http_port,
            zone,
        })
    }
}

/// Writer (ingestion) settings (docs/configuration.md §5).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WriterConfig {
    pub batch_bytes: ByteSize,
    pub batch_ms: u64,
    pub insert_mode: InsertMode,
    pub ingest_queue_bytes: ByteSize,
    /// `PULSUS_LOG_PATTERNS` (M7-C3, issue #171): the ingest-time log-pattern
    /// extraction kill-switch. Default `true` — patterns are M7 product
    /// behavior; setting it `false` disables all extraction/aggregation and
    /// every `log_patterns` append (zero write-path work), while the read
    /// endpoint stays mounted and serves empty data.
    pub log_patterns: bool,
    /// `PULSUS_DISCOVER_LOG_LEVELS` (issue #483): ingest-time log-level
    /// detection. Default `true`, matching the reference's own default —
    /// every log entry gets a `detected_level` structured-metadata pair, and
    /// setting this `false` means entries carry no such pair at all and a
    /// client-supplied one is stored exactly as sent.
    ///
    /// **If a structured-metadata enable/disable switch is ever added to
    /// PulsusDB, this knob must become a conjunction with it.** The
    /// reference gates level discovery on both switches, because it stores
    /// the level AS structured metadata — with structured metadata off there
    /// is nowhere to put it. PulsusDB has no such switch to conjoin with
    /// today, which is why one knob is right now and wrong the moment that
    /// switch exists.
    pub discover_log_levels: bool,
    /// `PULSUS_INGEST_DEDUP` (issue #494): retried-push suppression. Default
    /// `true` — a content-identical push that reaches the same writer inside
    /// [`Self::ingest_dedup_window`] stores nothing and answers with the
    /// original push's outcome. `false` restores the pre-#494 behaviour, in
    /// which a client that retries after a network timeout stores its entries
    /// or samples twice.
    pub ingest_dedup: bool,
    /// `PULSUS_INGEST_DEDUP_WINDOW` (issue #494): how long a writer remembers
    /// an accepted push. A retry that arrives after this has elapsed is a new
    /// push and is stored. Accepted range `1s..=1h`.
    pub ingest_dedup_window: HumanDuration,
    /// `PULSUS_INGEST_DEDUP_MAX_BYTES` (issue #494): the whole per-signal
    /// suppression index's memory bound — the reserved claim table plus every
    /// live waiter registration. Accepted range `1MiB..=1GiB`. The index
    /// reserves its collections once at construction from this figure and
    /// never grows them, so this is a hard bound rather than a target; past
    /// it a push is refused `429` and nothing is stored.
    pub ingest_dedup_max_bytes: ByteSize,
    /// `PULSUS_METRICS_LANDING_RETRIES` (issue #603): how many times the
    /// writer resends a failed metrics landing insert. The wall-clock bound
    /// on the whole loop is the landing budget, not this count — whichever
    /// binds first ends it. Accepted range `0..=10`.
    pub metrics_landing_retries: u32,
    /// `PULSUS_METRICS_LANDING_INSERTERS` (issue #603): how many insert
    /// workers take blocks off the metrics landing queue, so how many
    /// landing inserts can be in flight at once. Accepted range `1..=64`.
    pub metrics_landing_inserters: u32,
    /// `PULSUS_METRICS_LANDING_MAX_ROWS` (issue #603): the per-push landing
    /// row ceiling. A push at or above it is refused whole, never split, so
    /// an admitted push always fits one block; the same figure is pinned as
    /// the insert's own `max_insert_block_size`. Accepted range
    /// `1000..=10000000`.
    pub metrics_landing_max_rows: u64,
    /// `PULSUS_LOG_LANDING_RETRIES` (issue #603): how many times the writer
    /// resends a failed logs landing insert. The wall-clock bound on the
    /// whole loop is the landing budget, not this count — whichever binds
    /// first ends it. Accepted range `0..=10`.
    pub log_landing_retries: u32,
    /// `PULSUS_LOG_LANDING_INSERTERS` (issue #603): how many insert workers
    /// take blocks off the logs landing queue, so how many landing inserts
    /// can be in flight at once. Accepted range `1..=64`.
    pub log_landing_inserters: u32,
    /// `PULSUS_LOG_LANDING_MAX_ROWS` (issue #603): the per-push landing row
    /// ceiling. A push at or above it is refused whole, never split, so an
    /// admitted push always fits one block; the same figure is pinned as the
    /// insert's own `max_insert_block_size`. Accepted range
    /// `1000..=10000000`.
    pub log_landing_max_rows: u64,
    /// `PULSUS_TRACE_LANDING_RETRIES` (issues #584 to #586): how many times
    /// the writer resends a failed traces landing insert. The wall-clock
    /// bound on the whole loop is the landing budget, not this count —
    /// whichever binds first ends it. Accepted range `0..=10`.
    pub trace_landing_retries: u32,
    /// `PULSUS_TRACE_LANDING_INSERTERS` (issues #584 to #586): how many
    /// insert workers take blocks off the traces landing queue, so how many
    /// landing inserts can be in flight at once. Accepted range `1..=64`.
    pub trace_landing_inserters: u32,
    /// `PULSUS_TRACE_LANDING_MAX_ROWS` (issues #584 to #586): the per-push
    /// landing row ceiling, counted over all four landed kinds. A push at or
    /// above it is refused whole, never split, so an admitted push always
    /// fits one block; the same figure is pinned as the insert's own
    /// `max_insert_block_size`. Accepted range `1000..=10000000`.
    pub trace_landing_max_rows: u64,
    /// `PULSUS_PROFILE_LANDING_RETRIES`: how many times the writer resends a
    /// failed profiles landing insert. The wall-clock bound on the whole loop
    /// is the landing budget, not this count — whichever binds first ends
    /// it. Accepted range `0..=10`.
    pub profile_landing_retries: u32,
    /// `PULSUS_PROFILE_LANDING_INSERTERS`: how many insert workers take
    /// blocks off the profiles landing queue, so how many landing inserts
    /// can be in flight at once. Accepted range `1..=64`.
    pub profile_landing_inserters: u32,
    /// `PULSUS_PROFILE_LANDING_MAX_ROWS`: the per-push landing row ceiling,
    /// counted over all five landed kinds. A push at or above it is refused
    /// whole, never split, so an admitted push always fits one block; the
    /// same figure is pinned as the insert's own `max_insert_block_size`.
    /// Accepted range `1000..=10000000`.
    pub profile_landing_max_rows: u64,
    /// `PULSUS_PROFILE_MAX_BODY_BYTES`: the largest request body
    /// `/v1development/profiles` reads, both as sent and once decompressed;
    /// a larger one is refused `413`. `0` turns the cap off.
    pub profile_max_body_bytes: ByteSize,
    /// `PULSUS_DELIVERY_TENANT_PARTS` (issue #1146): how many parts of bills
    /// and emissions one tenant may have under way at a time. Accepted range `1..=3`, so that
    /// one of the four that are read at a time is always another tenant's.
    pub delivery_tenant_parts: u32,
    /// `PULSUS_DELIVERY_SPOOL_BYTES` (issue #1146): the disk space all parts
    /// under way may take. At least one part of the largest size more
    /// than one tenant may have under way.
    pub delivery_spool_bytes: ByteSize,
    /// `PULSUS_LANDING_BATCH_MS` (issue #494 part 2, metrics from issue #913
    /// part 3a): how long a landing worker keeps adding queued blocks to the
    /// insert it is forming, from the moment it takes the batch's first block.
    /// `0` sends every block as its own insert.
    /// Accepted range `0..=10000`.
    pub landing_batch_ms: u64,
}

impl Default for WriterConfig {
    fn default() -> Self {
        WriterConfig {
            batch_bytes: ByteSize(16 * 1024 * 1024),
            batch_ms: 200,
            insert_mode: InsertMode::Sync,
            ingest_queue_bytes: ByteSize(256 * 1024 * 1024),
            log_patterns: true,
            discover_log_levels: true,
            ingest_dedup: true,
            ingest_dedup_window: HumanDuration(Duration::from_secs(300)),
            ingest_dedup_max_bytes: ByteSize(16 * 1024 * 1024),
            metrics_landing_retries: 3,
            metrics_landing_inserters: 4,
            metrics_landing_max_rows: 1_048_576,
            log_landing_retries: 3,
            log_landing_inserters: 4,
            log_landing_max_rows: 1_048_576,
            trace_landing_retries: 3,
            trace_landing_inserters: 4,
            trace_landing_max_rows: 1_048_576,
            profile_landing_retries: 3,
            profile_landing_inserters: 4,
            profile_landing_max_rows: 1_048_576,
            profile_max_body_bytes: ByteSize(256 * 1024 * 1024),
            delivery_tenant_parts: 3,
            delivery_spool_bytes: ByteSize(8 * 1024 * 1024 * 1024),
            landing_batch_ms: 1_000,
        }
    }
}

/// Reader (query) settings (docs/configuration.md §6).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReaderConfig {
    pub cache_ttl: HumanDuration,
    pub cache_max_series: u64,
    pub cache_window: HumanDuration,
    pub promql_max_samples: u64,
    pub promql_lookback: HumanDuration,
    /// Issue #18 part 2c: `PULSUS_PROMQL_MAX_REPLICA_DELAY`, whole seconds
    /// from 1 s to 3600 s: on a cluster a PromQL read skips a replica whose
    /// copy of a Distributed table lags by this or more
    /// (`max_replica_delay_for_distributed_queries`). Default 5 s.
    pub promql_max_replica_delay: HumanDuration,
    /// Mirrors upstream Prometheus's
    /// `--enable-feature=promql-experimental-functions`: when `true`, the
    /// experimental slice of the v3.13 function registry (17 functions;
    /// `limitk`/`limit_ratio` aggregators) is permitted. The planner refuses
    /// an experimental function or modifier unless it is set
    /// (`pulsus-promql`'s `plan.rs` gate tests, e.g.
    /// `every_fill_modifier_spelling_is_gated_behind_experimental_functions`),
    /// and `pulsus-server`'s `metrics_config_from` passes it through. The
    /// coverage authority for what "experimental" covers is
    /// `crates/pulsus-promql/tests/promqltest/coverage/function-coverage.json`.
    pub promql_experimental_functions: bool,
    /// Issue #85 (M6-08c): the cap on how many metric names one
    /// name-less/regex-`__name__` PromQL selector may fan out to before
    /// the query is rejected as too broad (default 1000, the #85
    /// adjudication) — the bound on the flat `PREWHERE metric_name IN
    /// (…)` fetch's `IN`-set width. Operator-scale tuning routes to #25.
    pub promql_max_metric_fanout: u64,
    /// Issue #89 (retroactive re-review): the independent bound on how
    /// many cache entries (metric names plus candidate fingerprints) one
    /// name-less/regex-`__name__` PromQL selector's resolution may
    /// **examine** before it is rejected as too broad (default 200_000 —
    /// above `cache_max_series` so no legitimate warm resolution
    /// false-rejects). Distinct from `promql_max_metric_fanout`, which
    /// bounds only the *matched* result: a selector whose matchers yield
    /// few or no matches can still examine the whole resident cache
    /// without tripping the fan-out or `cache_max_series` guards.
    /// Operator-scale tuning routes to issue #25.
    pub promql_max_cache_scan: u64,
    /// Issue #82 (retroactive re-review): the pathological-cardinality
    /// backstop on a PromQL `info()` node's synthetic `*_info`
    /// metadata-family selector — how many series that family may
    /// resolve to before the query is rejected as too broad (default
    /// 100_000, above realistic scrape-target-count fleets — a backstop,
    /// not the narrowing). Enforced BEFORE any sample fetch is issued.
    /// Distinct from `promql_max_metric_fanout` (bounds distinct metric
    /// *names*, not series) and `promql_max_cache_scan` (bounds
    /// examined, not matched, cache entries). Identifying-label VALUE
    /// narrowing of the fetch (closing the gap this cap merely
    /// backstops) routes to issue #25.
    pub promql_max_info_series: u64,
    pub logql_scan_budget_bytes: ByteSize,
    /// Issue M6-09 / #90 (LogQL pipelines): the **first-page fetch-size
    /// hint** for fetch-until-limit paging, applied when a query pipeline
    /// contains an in-engine dropping stage that cannot push down (a label
    /// filter, or a line filter after `line_format`). The engine
    /// keyset-pages `limit * factor` rows at a time through the pipeline
    /// until the true `limit` fills, the window is exhausted, or the byte
    /// scan budget is spent — so responses fill exactly to `limit` (no
    /// under-return) and never over-return. This is no longer an
    /// oversample-and-truncate ceiling; a larger factor only sizes the
    /// first page (fewer round-trips), it does not change the result.
    /// `logql_scan_budget_bytes` is an approximate best-effort scan guard,
    /// not a hard byte ceiling: if the first page alone exceeds the budget
    /// the query fails `QueryTooBroad`, but once at least one page has
    /// returned a spent budget (or a later page tripping its positive cap)
    /// returns the survivors so far signaled via `stats.pulsus_partial` —
    /// never issuing a zero/unlimited cap. Because ClickHouse enforces the
    /// cap per block per reader (per thread, per shard), actual bytes can
    /// exceed the budget, growing with parallelism and shard count. Must be
    /// `>= 1` (validated at startup); the container `Default` (not a
    /// field-level serde default, which would
    /// resolve a partial YAML object to 0) supplies 10.
    pub logql_pipeline_scan_factor: u32,
    /// `PULSUS_TEMPLATE_TIMEZONE` (issue #311, default `UTC`): the IANA
    /// zone LogQL `line_format`/`label_format` template time functions
    /// render local times in. **Server configuration, not host state** —
    /// the process `$TZ` and `/etc/localtime` are never consulted, so two
    /// nodes carrying the same configuration render the same text for the
    /// same query. Loki resolves this per host; setting it to the zone a
    /// fleet runs in reproduces that behaviour exactly, it just has to be
    /// stated rather than inherited (ledger row
    /// `template-timezone-configured`). An unknown zone name is rejected
    /// at config load.
    pub template_timezone: TemplateTimezone,
    pub traceql_scan_budget_rows: u64,
    /// Issue #593 part 2: the parent links past which the `>>` and `<<`
    /// structural operators refuse a chain (`PULSUS_TRACEQL_MAX_DEPTH`). A
    /// deeper chain answers `422 query_too_broad`, unless a `>>` finds its
    /// match within the bound; a cycle is answered.
    pub traceql_max_depth: u32,
    /// Issue #478: the window a §4.3 tag-value read covers when the
    /// client sends no usable `start`/`end`.
    ///
    /// The Span Name dropdown and every `q`-narrowed value dropdown read
    /// the span tables rather than the catalog, which is bounded by the
    /// retention floor alone, so they need a window; the datasource sends `start`/`end` only when its own
    /// tag time-range setting is non-default. The bound resolves to whole
    /// UTC days on both tables, so 1 h and 24 h touch the same one or two
    /// daily partitions and read the same bytes — the choice is about what
    /// a dropdown shows, not about cost. A one-hour window silently omits
    /// a service last seen ninety minutes ago and gives the user no way to
    /// tell "not there" from "not recent"; a day is the interval people
    /// mean by recent, and it is the unit `cache_window` already uses.
    pub traceql_tag_lookback: HumanDuration,
    /// Issue #182: the safety cap on the number of distinct output series
    /// a TraceQL metrics `by(...)` query may resolve. Enforced with a
    /// `GROUP BY <by-keys> LIMIT cap+1` distinct-by-key probe issued
    /// before the main range/instant query — a breach is a static `422
    /// query_too_broad` (`TooBroadReason::TraceMetricsSeriesCap`), never a
    /// silent subset. Mirrors the service-graph `SERVICE_GRAPH_MAX_EDGES`
    /// bound; ungrouped queries skip the probe. Default 1000; operator
    /// scale-tuning routes to issue #25.
    pub traceql_max_series: u64,
    /// Issue #398: the per-query ClickHouse memory ceiling every **LogQL**
    /// read carries (`max_memory_usage` + `max_bytes_before_external_group_by
    /// = 0`, throw-not-spill). A breach is server code 241
    /// `MEMORY_LIMIT_EXCEEDED` → `422 query_too_broad`
    /// (`TooBroadReason::LogqlReadMemory`), never a 500. Per query **per
    /// server**, not a cluster-wide total. Must be >= 1 (`0` is
    /// ClickHouse's *unlimited* sentinel). Default 8 GiB — the value the
    /// sliding range read already shipped before this knob existed.
    pub logql_read_max_memory_bytes: u64,
    /// Issue #1025: the most log lines one request may ask for — `limit` on
    /// a log query, `line_limit` on the detected-fields routes. A larger
    /// value is a `400`; a request that sends none gets 100, or this if it
    /// is lower. A metric query returns no log lines and is not held to it.
    /// `1..=`[`crate::LOGQL_MAX_ENTRIES_LIMIT_CEILING`], default 5000.
    pub logql_max_entries_limit: u32,
    /// Issue #398: the same per-query memory ceiling on every **PromQL**
    /// read (including the background label-cache refresh sweep, which
    /// keeps its warn-and-serve-the-last-good-snapshot behaviour). Breach
    /// → `422 execution` (`TooBroadReason::PromqlReadMemory`). Per query
    /// per server; must be >= 1. Default 8 GiB.
    pub promql_read_max_memory_bytes: u64,
    /// Issue #398: the same per-query memory ceiling on every **TraceQL**
    /// read — search, catalog discovery and the trace-by-id point read.
    /// Breach → `422 query_too_broad` (`TooBroadReason::TraceReadMemory`).
    /// Per query per server; must
    /// be >= 1. Default 8 GiB.
    pub traceql_read_max_memory_bytes: u64,
    /// Issue #101: process-wide bound on concurrent CPU-bound PromQL
    /// evaluations offloaded onto tokio's blocking pool (the read path's
    /// one `spawn_blocking(evaluate)` site). A query past the limit waits
    /// (bounded by `query_timeout`; a breach is `503`/`timeout` on the
    /// metrics query surface since issue #471), never a hard rejection.
    /// Default
    /// 256 — below tokio's 512 blocking-pool ceiling (so evals cannot
    /// monopolize the pool) yet above realistic heavy-query fan-in (so the
    /// uncontended fast path is the norm). Must be >= 1 (validated at
    /// startup).
    pub query_eval_concurrency: usize,
    /// Issue #74 (M6-11) live tail: how often an idle (caught-up) tail
    /// connection re-polls ClickHouse for new rows. Must be > 0
    /// (validated at startup) — a zero interval would busy-spin the poll
    /// loop.
    pub tail_poll_interval: HumanDuration,
    /// Issue #74: the ceiling on a tail client's `delay_for` request
    /// param (seconds tolerated for late arrivals); values above it are
    /// clamped, never rejected (docs/api.md §2.4).
    pub tail_max_delay: HumanDuration,
    /// Issue #74: process-wide cap on concurrent tail WebSocket
    /// connections; the next connection past it is rejected `429` before
    /// the upgrade. Must be >= 1 (validated at startup).
    pub tail_max_connections: usize,
    /// Issue #74: the bound on the per-frame `dropped_entries`
    /// representative sample a slow tail consumer is sent (the exact
    /// cumulative count always arrives as `dropped_total` — docs/api.md
    /// §2.4).
    pub tail_max_entries_per_frame: usize,
    /// Issue #74: how many undelivered tail frames may queue between the
    /// poll loop and a slow WebSocket writer before the OLDEST frame is
    /// evicted into `dropped_entries`/`dropped_total`. Must be >= 1
    /// (validated at startup — a zero-capacity buffer could never hold
    /// the frame just produced).
    pub tail_channel_depth: usize,
    /// Issue #74: per-send deadline on a tail WebSocket write; a client
    /// that stops reading past this is disconnected rather than pinning
    /// the connection (and its slot) forever.
    pub tail_send_timeout: HumanDuration,
    /// Issue #74: the hard cap on one tail poll's fetched-row `LIMIT`;
    /// a client `limit` above it is clamped BEFORE the query is built
    /// (the row allocation is bounded pre-query). Must be >= 1
    /// (validated at startup).
    pub tail_max_fetch_limit: u32,
    /// Issue #74: the maximum time window one tail poll may scan/sort.
    /// Catch-up over a long backlog proceeds one slice per query (the
    /// loop re-polls immediately until caught up), so no single query
    /// ever sorts an unbounded backlog. Must be > 0 (validated at
    /// startup).
    pub tail_catchup_slice: HumanDuration,
    /// Issue #778: memory for the read cache of `/api/v1/query_range`
    /// answers, every allocation an answer keeps; `0` turns it off.
    pub read_cache_bytes: ByteSize,
    /// Issue #778: the percent of `read_cache_bytes` past which a tenant's answers
    /// are evicted first; an answer larger than it is not kept. `1..=100` (validated).
    pub read_cache_tenant_share: u8,
    /// Issue #917: memory for the metric samples this server committed in
    /// the last 15 minutes; `0` turns the store off.
    pub recent_metrics_bytes: ByteSize,
    /// Issue #917: the bytes one memory-answered request may hold — the
    /// samples it gathered, the series built from them and the result —
    /// before it is logged as a warning; it is still answered. >= 1.
    pub recent_request_warn_bytes: ByteSize,
    /// Issue #917: the most one memory-answered request may hold; past it
    /// the request is refused. >= `recent_request_warn_bytes`.
    pub recent_request_limit_bytes: ByteSize,
    /// Issue #917: memory-answered requests at once. >= 1.
    pub recent_max_concurrent: usize,
    /// Issue #917: answers to other servers' samples calls this server
    /// builds at once. >= 1.
    pub peer_max_concurrent: usize,
    /// Issue #821: the longest window a profiles query may cover. > 0.
    pub profiles_max_query_length: HumanDuration,
    /// Issue #821: how far back a profiles query may reach; a window ending
    /// before it answers empty. > 0.
    pub profiles_max_query_lookback: HumanDuration,
    /// Issue #821: `max_rows_to_read` on every profiles read. >= 1.
    pub profiles_scan_budget_rows: u64,
    /// Issue #821: `max_result_rows` on every profiles read. >= 1.
    pub profiles_max_tree_nodes: u64,
    /// Issue #821: `max_result_bytes` on every profiles read. >= 1.
    pub profiles_max_result_bytes: u64,
    /// Issue #821: `max_memory_usage` on every profiles read. >= 1.
    pub profiles_query_memory_bytes: u64,
    /// Issue #823: the flame graph's node count when a request sends none
    /// or 0. >= 1 and <= `profiles_max_nodes_max`.
    pub profiles_max_nodes_default: u64,
    /// Issue #823: the largest node count a flame graph request may send.
    /// >= 1.
    pub profiles_max_nodes_max: u64,
    /// `PULSUS_COST_MAX_SERIES`: the most series a query of what something
    /// costs may answer with. 1 to [`crate::COST_MAX_SERIES_CEILING`].
    pub cost_max_series: u64,
    /// `PULSUS_COST_MAX_ROWS_READ`: the most rows such a query may read, on
    /// all servers together. >= 1.
    pub cost_max_rows_read: u64,
    /// `PULSUS_CARBON_MAX_SERIES`: the most series a query of emissions may
    /// answer with. 1 to [`crate::CARBON_MAX_SERIES_CEILING`].
    pub carbon_max_series: u64,
}

impl Default for ReaderConfig {
    fn default() -> Self {
        ReaderConfig {
            cache_ttl: HumanDuration(Duration::from_secs(60)),
            cache_max_series: 50_000,
            cache_window: HumanDuration(Duration::from_secs(24 * 3_600)),
            promql_max_samples: 50_000_000,
            promql_lookback: HumanDuration(Duration::from_secs(300)),
            promql_max_replica_delay: HumanDuration(Duration::from_secs(5)),
            promql_experimental_functions: false,
            promql_max_metric_fanout: 1_000,
            promql_max_cache_scan: 200_000,
            promql_max_info_series: 100_000,
            logql_scan_budget_bytes: ByteSize(50u64 * 1024 * 1024 * 1024),
            logql_pipeline_scan_factor: 10,
            template_timezone: TemplateTimezone::UTC,
            traceql_scan_budget_rows: 50_000_000,
            traceql_max_depth: 64,
            traceql_tag_lookback: HumanDuration(Duration::from_secs(20 * 60)),
            traceql_max_series: 1_000,
            // Issue #398: 8 GiB on each of the three read surfaces — the
            // value the LogQL sliding range read's own hard-coded
            // `max_memory_usage` override already shipped (issue #227),
            // so the default is behaviourally unchanged there and merely
            // extended to every other read.
            logql_read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            logql_max_entries_limit: 5_000,
            promql_read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            traceql_read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            query_eval_concurrency: 256,
            tail_poll_interval: HumanDuration(Duration::from_secs(1)),
            tail_max_delay: HumanDuration(Duration::from_secs(5)),
            tail_max_connections: 100,
            tail_max_entries_per_frame: 1_000,
            tail_channel_depth: 4,
            tail_send_timeout: HumanDuration(Duration::from_secs(30)),
            tail_max_fetch_limit: 5_000,
            tail_catchup_slice: HumanDuration(Duration::from_secs(60)),
            read_cache_bytes: ByteSize(256 * 1024 * 1024),
            read_cache_tenant_share: 50,
            recent_metrics_bytes: ByteSize(256 * 1024 * 1024),
            recent_request_warn_bytes: ByteSize(128 * 1024 * 1024),
            recent_request_limit_bytes: ByteSize(1024 * 1024 * 1024),
            recent_max_concurrent: 4,
            peer_max_concurrent: 16,
            profiles_max_query_length: HumanDuration(Duration::from_secs(24 * 3_600)),
            profiles_max_query_lookback: HumanDuration(Duration::from_secs(7 * 86_400)),
            profiles_scan_budget_rows: 50_000_000,
            profiles_max_tree_nodes: 4_194_304,
            profiles_max_result_bytes: 268_435_456,
            profiles_query_memory_bytes: 4_294_967_296,
            profiles_max_nodes_default: 8_192,
            profiles_max_nodes_max: 1_048_576,
            cost_max_series: 10_000,
            cost_max_rows_read: 1_000_000_000,
            carbon_max_series: 10_000,
        }
    }
}

/// Ruler settings (docs/configuration.md §8, M7).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RulerConfig {
    pub enabled: bool,
    pub poll_interval: HumanDuration,
    pub max_result_bytes: ByteSize,
}

impl Default for RulerConfig {
    fn default() -> Self {
        RulerConfig {
            enabled: false,
            poll_interval: HumanDuration(Duration::from_secs(30)),
            max_result_bytes: ByteSize(10 * 1024 * 1024),
        }
    }
}

/// `PULSUS_MODE` / `--mode` (docs/configuration.md §1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    #[default]
    All,
    Writer,
    Reader,
}

impl std::str::FromStr for Mode {
    type Err = String;

    /// On failure, returns just the valid-value list (e.g. `"one of: all,
    /// writer, reader"`) — callers wrap this with the offending
    /// input and their own error context (`ConfigError::Env` /
    /// `ConfigError::Value`), so the "expected" clause is stated once.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "all" => Ok(Mode::All),
            "writer" => Ok(Mode::Writer),
            "reader" => Ok(Mode::Reader),
            _ => Err("one of: all, writer, reader".to_string()),
        }
    }
}

/// `PULSUS_LOG_LEVEL` (docs/configuration.md §1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

impl std::str::FromStr for LogLevel {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "error" => Ok(LogLevel::Error),
            "warn" => Ok(LogLevel::Warn),
            "info" => Ok(LogLevel::Info),
            "debug" => Ok(LogLevel::Debug),
            "trace" => Ok(LogLevel::Trace),
            _ => Err("one of: error, warn, info, debug, trace".to_string()),
        }
    }
}

/// `CLICKHOUSE_PROTO` (docs/configuration.md §2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ChProto {
    Native,
    #[default]
    Http,
    Https,
}

impl std::str::FromStr for ChProto {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "native" => Ok(ChProto::Native),
            "http" => Ok(ChProto::Http),
            "https" => Ok(ChProto::Https),
            _ => Err("one of: native, http, https".to_string()),
        }
    }
}

/// `PULSUS_AZ_DETECT` (docs/configuration.md §4, issue #43): how this node's
/// own availability zone is determined when `availability_zone` is not set
/// explicitly. `off` (default) leaves it unset (spread evenly); the cloud
/// variants read the provider's instance-metadata service at startup; `auto`
/// tries each provider in turn. An explicitly-set `availability_zone` always
/// wins over any detection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum AzDetect {
    #[default]
    Off,
    Aws,
    Gcp,
    Azure,
    Auto,
}

impl std::str::FromStr for AzDetect {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "off" => Ok(AzDetect::Off),
            "aws" => Ok(AzDetect::Aws),
            "gcp" => Ok(AzDetect::Gcp),
            "azure" => Ok(AzDetect::Azure),
            "auto" => Ok(AzDetect::Auto),
            _ => Err("one of: off, aws, gcp, azure, auto".to_string()),
        }
    }
}

/// `PULSUS_READ_SPREAD` (docs/configuration.md §4, issue #803): which
/// endpoint a read request is sent to. `all` (default): any healthy
/// endpoint, whatever its zone, taking turns. `zone`: this node's zone
/// first, as writes always do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ReadSpread {
    #[default]
    All,
    Zone,
}

impl std::str::FromStr for ReadSpread {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "all" => Ok(ReadSpread::All),
            "zone" => Ok(ReadSpread::Zone),
            _ => Err("one of: all, zone".to_string()),
        }
    }
}

/// `PULSUS_INSERT_MODE` (docs/configuration.md §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum InsertMode {
    #[default]
    Sync,
    Async,
}

impl std::str::FromStr for InsertMode {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "sync" => Ok(InsertMode::Sync),
            "async" => Ok(InsertMode::Async),
            _ => Err("one of: sync, async".to_string()),
        }
    }
}

/// `PULSUS_METRICS_EXP_HISTOGRAM_MODE` (docs/configuration.md §5, M7-A4
/// issue #120): how OTLP exponential-histogram data points are stored.
/// `Classic` (default) keeps the current flatten-to-`_bucket`/`_sum`/
/// `_count` behavior byte-unchanged; `Native` stores the sparse native
/// histogram in `metric_hist_samples`; `Dual` emits both (the classic
/// float series under suffixed names AND one base-name native row — their
/// fingerprints are disjoint, so they never collide).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ExpHistogramMode {
    #[default]
    Classic,
    Native,
    Dual,
}

impl std::str::FromStr for ExpHistogramMode {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "classic" => Ok(ExpHistogramMode::Classic),
            "native" => Ok(ExpHistogramMode::Native),
            "dual" => Ok(ExpHistogramMode::Dual),
            _ => Err("one of: classic, native, dual".to_string()),
        }
    }
}

impl std::fmt::Display for ExpHistogramMode {
    /// Canonical lowercase rendering, round-tripping with [`FromStr`]
    /// (`FromStr::from_str(&mode.to_string()) == Ok(mode)`).
    ///
    /// [`FromStr`]: std::str::FromStr
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ExpHistogramMode::Classic => "classic",
            ExpHistogramMode::Native => "native",
            ExpHistogramMode::Dual => "dual",
        })
    }
}

/// `PULSUS_OTLP_TRANSLATION_STRATEGY` (docs/configuration.md §5, issue
/// #461): the OTLP metric/label naming strategy applied by
/// `POST /v1/metrics`. The four values, their spellings and their
/// semantics are Prometheus v3.13.0's
/// (`otlptranslator@v1.0.0/strategy.go:254-289`); the default is the
/// reference's own default, `UnderscoreEscapingWithSuffixes`.
///
/// Note that `job`/`instance` synthesis and `target_info` emission are NOT
/// gated by this setting in the reference — they happen under every
/// strategy, including `NoTranslation`
/// (`metrics_to_prw.go:420-430`, `helper.go:498-605` @ `v3.13.0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum OtlpTranslationStrategy {
    /// Names pass through unescaped; unit/type suffixes are still added.
    #[serde(rename = "NoUTF8EscapingWithSuffixes")]
    NoUtf8EscapingWithSuffixes,
    /// The reference default: escape non-alphanumeric characters to `_`
    /// and append unit/type suffixes.
    #[default]
    #[serde(rename = "UnderscoreEscapingWithSuffixes")]
    UnderscoreEscapingWithSuffixes,
    /// Escape, but append no unit/type suffixes.
    #[serde(rename = "UnderscoreEscapingWithoutSuffixes")]
    UnderscoreEscapingWithoutSuffixes,
    /// Store OTLP names verbatim: no escaping, no suffixes.
    #[serde(rename = "NoTranslation")]
    NoTranslation,
}

impl OtlpTranslationStrategy {
    /// `true` when metric and label names must be escaped
    /// (`strategy.go:293-302` @ `otlptranslator@v1.0.0`).
    pub fn should_escape(self) -> bool {
        matches!(
            self,
            OtlpTranslationStrategy::UnderscoreEscapingWithSuffixes
                | OtlpTranslationStrategy::UnderscoreEscapingWithoutSuffixes
        )
    }

    /// `true` when unit/type suffixes are appended to metric names
    /// (`strategy.go:306-315` @ `otlptranslator@v1.0.0`).
    pub fn should_add_suffixes(self) -> bool {
        matches!(
            self,
            OtlpTranslationStrategy::UnderscoreEscapingWithSuffixes
                | OtlpTranslationStrategy::NoUtf8EscapingWithSuffixes
        )
    }
}

impl std::str::FromStr for OtlpTranslationStrategy {
    type Err = String;

    /// Accepts exactly the four reference spellings, case-sensitive — a
    /// value copied from a Prometheus `otlp:` block must mean the same
    /// thing here.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "NoUTF8EscapingWithSuffixes" => Ok(OtlpTranslationStrategy::NoUtf8EscapingWithSuffixes),
            "UnderscoreEscapingWithSuffixes" => {
                Ok(OtlpTranslationStrategy::UnderscoreEscapingWithSuffixes)
            }
            "UnderscoreEscapingWithoutSuffixes" => {
                Ok(OtlpTranslationStrategy::UnderscoreEscapingWithoutSuffixes)
            }
            "NoTranslation" => Ok(OtlpTranslationStrategy::NoTranslation),
            _ => Err(
                "one of: NoUTF8EscapingWithSuffixes, UnderscoreEscapingWithSuffixes, \
                      UnderscoreEscapingWithoutSuffixes, NoTranslation"
                    .to_string(),
            ),
        }
    }
}

impl std::fmt::Display for OtlpTranslationStrategy {
    /// Renders the reference spelling, round-tripping with [`FromStr`]
    /// (`FromStr::from_str(&s.to_string()) == Ok(s)`).
    ///
    /// [`FromStr`]: std::str::FromStr
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            OtlpTranslationStrategy::NoUtf8EscapingWithSuffixes => "NoUTF8EscapingWithSuffixes",
            OtlpTranslationStrategy::UnderscoreEscapingWithSuffixes => {
                "UnderscoreEscapingWithSuffixes"
            }
            OtlpTranslationStrategy::UnderscoreEscapingWithoutSuffixes => {
                "UnderscoreEscapingWithoutSuffixes"
            }
            OtlpTranslationStrategy::NoTranslation => "NoTranslation",
        })
    }
}

/// `CLICKHOUSE_AUTH` / `clickhouse.auth`: a `user:password` string split on
/// the **first** colon (passwords may themselves contain `:`, e.g.
/// `user:pa:ss` — splitting on the last colon would corrupt such a
/// credential). Serialises as `user:***`; the password is a [`Secret`].
#[derive(Debug, Clone, PartialEq)]
pub struct ChAuth {
    pub user: String,
    pub password: Secret,
}

impl Default for ChAuth {
    fn default() -> Self {
        ChAuth {
            user: "default".to_string(),
            password: Secret::new(String::new()),
        }
    }
}

impl std::str::FromStr for ChAuth {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text.split_once(':') {
            Some((user, password)) => Ok(ChAuth {
                user: user.to_string(),
                password: Secret::new(password.to_string()),
            }),
            None => Err(format!(
                "invalid value {text:?} (expected \"user:password\", missing ':')"
            )),
        }
    }
}

impl Serialize for ChAuth {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&format!("{}:***", self.user))
    }
}

impl<'de> Deserialize<'de> for ChAuth {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// The admin user when `PULSUS_ADMIN_USER` is unset (issue #746).
pub const DEFAULT_ADMIN_USER: &str = "admin";

/// The admin password when `PULSUS_ADMIN_PASSWORD` is unset (issue #746);
/// the server warns at startup while it is in use.
pub const DEFAULT_ADMIN_PASSWORD: &str = "admin";

impl Config {
    /// Issue #746: whether the admin password is still the default
    /// `admin`, which the server warns about at startup.
    pub fn admin_password_is_default(&self) -> bool {
        self.admin_pair().1 == DEFAULT_ADMIN_PASSWORD
    }

    /// Issue #746: the admin pair in force. A half that is absent or empty
    /// is its default, so the admin UI is always mounted.
    pub fn admin_pair(&self) -> (&str, &str) {
        let user = self.admin_user.as_deref().filter(|u| !u.is_empty());
        let password = self
            .admin_password
            .as_ref()
            .map(|p| p.expose())
            .filter(|p| !p.is_empty());
        (
            user.unwrap_or(DEFAULT_ADMIN_USER),
            password.unwrap_or(DEFAULT_ADMIN_PASSWORD),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// **T-P4e-1**: the removed push flag is an unknown key: a file setting
    /// it is refused at load, naming the key.
    #[test]
    fn t_p4e_1_the_push_flag_is_an_unknown_key() {
        let got = serde_norway::from_str::<Config>("reader:\n  promql_grouped_push: false\n");
        match got {
            Err(refused) => assert!(
                refused.to_string().contains("promql_grouped_push"),
                "the refusal names the key: {refused}"
            ),
            Ok(_) => panic!("a file setting `reader.promql_grouped_push` loads"),
        }
    }

    #[test]
    fn config_default_matches_documented_defaults() {
        let cfg = Config::default();
        assert_eq!(cfg.mode, Mode::All);
        assert_eq!(cfg.host, "0.0.0.0");
        assert_eq!(cfg.port, 3100);
        assert_eq!(cfg.log_level, LogLevel::Info);
        assert_eq!(cfg.cors_origin, "*");
        assert_eq!(cfg.dist_suffix, "_dist");
        assert_eq!(cfg.clickhouse.server, "localhost");
        assert_eq!(cfg.clickhouse.auth.user, "default");
        assert!(cfg.clickhouse.auth.password.is_empty());
    }

    #[test]
    fn mode_from_str_rejects_unknown_values_with_the_valid_set() {
        let err = "bogus".parse::<Mode>().unwrap_err();
        assert!(err.contains("all, writer, reader"), "{err}");
    }

    #[test]
    fn ch_auth_splits_on_first_colon_only() {
        let auth: ChAuth = "user:pa:ss".parse().unwrap();
        assert_eq!(auth.user, "user");
        assert_eq!(auth.password.expose(), "pa:ss");
    }

    #[test]
    fn ch_auth_without_colon_is_a_parse_error() {
        assert!("no-colon-here".parse::<ChAuth>().is_err());
    }

    #[test]
    fn ch_server_entry_parses_host_port_and_zone() {
        let entry: ChServerEntry = "ch1:8123=az-a".parse().unwrap();
        assert_eq!(entry.host, "ch1");
        assert_eq!(entry.http_port, Some(8123));
        assert_eq!(entry.zone.as_deref(), Some("az-a"));
    }

    #[test]
    fn ch_server_entry_bare_host_has_no_port_or_zone() {
        let entry: ChServerEntry = "ch2".parse().unwrap();
        assert_eq!(entry.host, "ch2");
        assert_eq!(entry.http_port, None);
        assert_eq!(entry.zone, None);
    }

    #[test]
    fn ch_server_entry_host_with_zone_only() {
        let entry: ChServerEntry = "ch3=az-b".parse().unwrap();
        assert_eq!(entry.host, "ch3");
        assert_eq!(entry.http_port, None);
        assert_eq!(entry.zone.as_deref(), Some("az-b"));
    }

    #[test]
    fn ch_server_entry_host_with_port_only() {
        let entry: ChServerEntry = "ch4:9000".parse().unwrap();
        assert_eq!(entry.host, "ch4");
        assert_eq!(entry.http_port, Some(9000));
        assert_eq!(entry.zone, None);
    }

    #[test]
    fn ch_server_entry_empty_zone_is_none() {
        let entry: ChServerEntry = "ch5:8123=".parse().unwrap();
        assert_eq!(entry.zone, None);
    }

    #[test]
    fn ch_server_entry_rejects_bad_port_and_empty_host() {
        assert!("ch:notaport".parse::<ChServerEntry>().is_err());
        assert!(":8123".parse::<ChServerEntry>().is_err());
    }

    #[test]
    fn az_detect_from_str_rejects_unknown_with_valid_set() {
        assert_eq!("auto".parse::<AzDetect>().unwrap(), AzDetect::Auto);
        assert_eq!("off".parse::<AzDetect>().unwrap(), AzDetect::Off);
        let err = "bogus".parse::<AzDetect>().unwrap_err();
        assert!(err.contains("off, aws, gcp, azure, auto"), "{err}");
    }

    #[test]
    fn exp_histogram_mode_defaults_to_classic_and_parses_each_value() {
        assert_eq!(ExpHistogramMode::default(), ExpHistogramMode::Classic);
        assert_eq!(
            Config::default().exp_histogram_mode,
            ExpHistogramMode::Classic
        );
        assert_eq!(
            "classic".parse::<ExpHistogramMode>().unwrap(),
            ExpHistogramMode::Classic
        );
        assert_eq!(
            "native".parse::<ExpHistogramMode>().unwrap(),
            ExpHistogramMode::Native
        );
        assert_eq!(
            "dual".parse::<ExpHistogramMode>().unwrap(),
            ExpHistogramMode::Dual
        );
        let err = "bogus".parse::<ExpHistogramMode>().unwrap_err();
        assert!(err.contains("classic, native, dual"), "{err}");
    }

    #[test]
    fn ch_auth_serializes_password_as_redacted() {
        let auth = ChAuth {
            user: "admin".to_string(),
            password: Secret::new("s3cret"),
        };
        let yaml = serde_norway::to_string(&auth).unwrap();
        assert!(yaml.contains("admin:***"));
        assert!(!yaml.contains("s3cret"));
    }
}

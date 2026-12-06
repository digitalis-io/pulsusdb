//! Every documented option parses into the expected typed value from a
//! single fixture YAML; duration/byte-size unit tables; overflow and
//! bad-suffix inputs return errors, never panic; `CLICKHOUSE_AUTH` splits
//! on the first colon only.

mod support;

use std::time::Duration;

use pulsus_config::{ByteSize, ChProto, HumanDuration, InsertMode, LogLevel, Mode, parse};

const FIXTURE: &str = r#"
mode: writer
host: 10.0.0.1
port: 4100
log_level: warn
auth_user: alice
auth_password: s3cret
admin_user: root
admin_password: t00r
compat_endpoints: true
cors_origin: https://example.com
query_timeout: 30s
storage_policy: hot_cold
log_rollup_resolution: 10s
cluster: prod
dist_suffix: _replica
skip_unavailable_shards: true

clickhouse:
  server: ch.example.com
  port: 9440
  http_port: 8443
  database: analytics
  auth: "admin:pa:ss"
  proto: https
  tls_skip_verify: true
  pool_size: 16

writer:
  batch_bytes: 32MiB
  batch_ms: 500
  insert_mode: async
  ingest_queue_bytes: 512MiB

reader:
  cache_ttl: 30s
  cache_max_series: 10000
  cache_window: 12h
  promql_max_samples: 1000000
  promql_lookback: 10m
  promql_max_metric_fanout: 123
  logql_scan_budget_bytes: 10GiB
  traceql_max_series: 5000
  traceql_tag_lookback: 3h

ruler:
  enabled: true
  poll_interval: 15s
  max_result_bytes: 5MiB
"#;

#[test]
fn full_fixture_round_trips_into_typed_values() {
    let _guard = support::lock_env();
    support::clear_all();

    let path = support::write_temp_yaml("full-fixture", FIXTURE);
    let cfg = parse(Some(&path), None).expect("parse full fixture");

    assert_eq!(cfg.mode, Mode::Writer);
    assert_eq!(cfg.host, "10.0.0.1");
    assert_eq!(cfg.port, 4100);
    assert_eq!(cfg.log_level, LogLevel::Warn);
    assert_eq!(cfg.auth_user.as_deref(), Some("alice"));
    assert_eq!(
        cfg.auth_password.as_ref().map(|s| s.expose()),
        Some("s3cret")
    );
    assert_eq!(cfg.admin_user.as_deref(), Some("root"));
    assert_eq!(
        cfg.admin_password.as_ref().map(|s| s.expose()),
        Some("t00r")
    );
    assert!(cfg.compat_endpoints);
    assert_eq!(cfg.cors_origin, "https://example.com");
    assert_eq!(cfg.query_timeout.0, Duration::from_secs(30));
    assert_eq!(cfg.storage_policy.as_deref(), Some("hot_cold"));
    assert_eq!(cfg.log_rollup_resolution.0, Duration::from_secs(10));
    assert_eq!(cfg.cluster.as_deref(), Some("prod"));
    assert_eq!(cfg.dist_suffix, "_replica");
    assert!(cfg.skip_unavailable_shards);

    assert_eq!(cfg.clickhouse.server, "ch.example.com");
    assert_eq!(cfg.clickhouse.port, 9440);
    assert_eq!(cfg.clickhouse.http_port, 8443);
    assert_eq!(cfg.clickhouse.database, "analytics");
    assert_eq!(cfg.clickhouse.auth.user, "admin");
    assert_eq!(
        cfg.clickhouse.auth.password.expose(),
        "pa:ss",
        "auth must split on the FIRST colon only"
    );
    assert_eq!(cfg.clickhouse.proto, ChProto::Https);
    assert!(cfg.clickhouse.tls_skip_verify);
    assert_eq!(cfg.clickhouse.pool_size, 16);

    assert_eq!(cfg.writer.batch_bytes, ByteSize(32 * 1024 * 1024));
    assert_eq!(cfg.writer.batch_ms, 500);
    assert_eq!(cfg.writer.insert_mode, InsertMode::Async);
    assert_eq!(cfg.writer.ingest_queue_bytes, ByteSize(512 * 1024 * 1024));

    assert_eq!(cfg.reader.cache_ttl.0, Duration::from_secs(30));
    assert_eq!(cfg.reader.cache_max_series, 10_000);
    assert_eq!(cfg.reader.cache_window.0, Duration::from_secs(12 * 3_600));
    assert_eq!(cfg.reader.promql_max_samples, 1_000_000);
    assert_eq!(cfg.reader.promql_lookback.0, Duration::from_secs(600));
    assert_eq!(cfg.reader.promql_max_metric_fanout, 123);
    assert_eq!(
        cfg.reader.logql_scan_budget_bytes,
        ByteSize(10 * 1024 * 1024 * 1024)
    );
    // AC9(iii), issue M6-09: the fixture's partial `reader:` block omits
    // `logql_pipeline_scan_factor`, so it must resolve from the
    // container-level `Default` (10) — never from `u32::default()` (0),
    // which a field-level `#[serde(default)]` would have produced.
    assert_eq!(cfg.reader.logql_pipeline_scan_factor, 10);
    assert_eq!(cfg.reader.traceql_max_series, 5_000);
    assert_eq!(
        cfg.reader.traceql_tag_lookback.0,
        Duration::from_secs(3 * 3_600)
    );

    assert!(cfg.ruler.enabled);
    assert_eq!(cfg.ruler.poll_interval.0, Duration::from_secs(15));
    assert_eq!(cfg.ruler.max_result_bytes, ByteSize(5 * 1024 * 1024));

    let _ = std::fs::remove_file(&path);
    support::clear_all();
}

/// AC9(iii), issue M6-09: a zero `logql_pipeline_scan_factor` — whether
/// it arrives via YAML or via `PULSUS_LOGQL_PIPELINE_SCAN_FACTOR` — is
/// rejected by the load pipeline as `ConfigError::Value` naming the
/// field; a non-zero YAML value parses through normally.
#[test]
fn zero_logql_pipeline_scan_factor_is_rejected_from_yaml_and_env() {
    let _guard = support::lock_env();
    support::clear_all();

    // YAML: 0 fails `load` (parse + validate) with the named field.
    let path = support::write_temp_yaml(
        "zero-scan-factor",
        "reader:\n  logql_pipeline_scan_factor: 0\n",
    );
    match pulsus_config::load(Some(&path), None) {
        Err(pulsus_config::ConfigError::Value { field, .. }) => {
            assert_eq!(field, "reader.logql_pipeline_scan_factor");
        }
        other => panic!("expected a Value error for YAML factor 0, got {other:?}"),
    }
    let _ = std::fs::remove_file(&path);

    // Env: 0 fails `load` the same way.
    support::set("PULSUS_LOGQL_PIPELINE_SCAN_FACTOR", "0");
    match pulsus_config::load(None, None) {
        Err(pulsus_config::ConfigError::Value { field, .. }) => {
            assert_eq!(field, "reader.logql_pipeline_scan_factor");
        }
        other => panic!("expected a Value error for env factor 0, got {other:?}"),
    }
    support::clear_all();

    // A non-zero YAML value parses and validates through.
    let path = support::write_temp_yaml(
        "nonzero-scan-factor",
        "reader:\n  logql_pipeline_scan_factor: 4\n",
    );
    let cfg = pulsus_config::load(Some(&path), None).expect("factor 4 must load");
    assert_eq!(cfg.reader.logql_pipeline_scan_factor, 4);
    let _ = std::fs::remove_file(&path);
    support::clear_all();
}

/// Issue #602 part 2c-2: the three settings only the deleted search
/// engine read are gone, and `deny_unknown_fields` makes a YAML that still
/// names one fail to load, naming the key.
#[test]
fn the_three_removed_traceql_settings_are_refused_in_yaml() {
    let _guard = support::lock_env();
    support::clear_all();
    for key in [
        "traceql_max_candidates",
        "traceql_event_set_max_values",
        "traceql_generator_max_memory_bytes",
    ] {
        let path =
            support::write_temp_yaml(&format!("removed-{key}"), &format!("reader:\n  {key}: 1\n"));
        let err =
            pulsus_config::load(Some(&path), None).expect_err("a removed reader key must not load");
        assert!(err.to_string().contains(key), "{key}: {err}");
        let _ = std::fs::remove_file(&path);
    }
    support::clear_all();
}

/// Issue #602 part 2c-2b-2: the three settings' environment variables are
/// no longer read. Each is set to `0`, which their range checks refused
/// (`>= 1`), so before the removal every one failed `load`; now the
/// configuration loads and the value goes nowhere.
#[test]
fn the_three_removed_traceql_environment_variables_are_ignored() {
    let _guard = support::lock_env();
    support::clear_all();
    for var in [
        "PULSUS_TRACEQL_MAX_CANDIDATES",
        "PULSUS_TRACEQL_EVENT_SET_MAX_VALUES",
        "PULSUS_TRACEQL_GENERATOR_MAX_MEMORY_BYTES",
    ] {
        support::set(var, "0");
        let loaded = pulsus_config::load(None, None);
        // SAFETY: see `support::clear_all`; the guard is held.
        unsafe { std::env::remove_var(var) };
        loaded.unwrap_or_else(|e| panic!("{var}=0 must be ignored, not refused: {e}"));
    }
    support::clear_all();
}

/// Issue #803: an unknown `read_spread` — from YAML or from
/// `PULSUS_READ_SPREAD` — fails config load naming the offending value and
/// the accepted set. The default is `all`.
#[test]
fn an_unknown_read_spread_is_rejected_from_yaml_and_env() {
    let _guard = support::lock_env();
    support::clear_all();

    assert_eq!(
        pulsus_config::Config::default().read_spread,
        pulsus_config::ReadSpread::All,
        "the documented default is all"
    );

    let path = support::write_temp_yaml("unknown-read-spread", "read_spread: nearest\n");
    match pulsus_config::load(Some(&path), None) {
        Err(err @ pulsus_config::ConfigError::Yaml { .. }) => {
            let msg = err.to_string();
            assert!(
                msg.contains("nearest"),
                "message must name the offending value: {msg}"
            );
        }
        other => panic!("expected a Yaml error for an unknown read_spread, got {other:?}"),
    }
    let _ = std::fs::remove_file(&path);

    support::set("PULSUS_READ_SPREAD", "nearest");
    let loaded = pulsus_config::load(None, None);
    // SAFETY: see `support::clear_all`; the guard is held.
    unsafe { std::env::remove_var("PULSUS_READ_SPREAD") };
    match loaded {
        Err(pulsus_config::ConfigError::Env { var, msg }) => {
            assert_eq!(var, "PULSUS_READ_SPREAD");
            assert!(
                msg.contains("nearest") && msg.contains("one of: all, zone"),
                "message must name the value and the accepted set: {msg}"
            );
        }
        other => panic!("expected an Env error for an unknown read_spread, got {other:?}"),
    }
    support::clear_all();
}

/// Issue #311: an unknown `reader.template_timezone` — from YAML or from
/// `PULSUS_TEMPLATE_TIMEZONE` — fails config load naming the offending
/// value. There is deliberately NO fallback: a server that silently
/// renders in some other zone is the defect this setting removes. A known
/// zone loads through, and the default is UTC.
#[test]
fn an_unknown_template_timezone_is_rejected_from_yaml_and_env() {
    let _guard = support::lock_env();
    support::clear_all();

    assert_eq!(
        pulsus_config::Config::default().reader.template_timezone,
        pulsus_config::TemplateTimezone::UTC,
        "the documented default is UTC"
    );

    // YAML: the deserializer rejects it, so `Config` can never hold it.
    let path = support::write_temp_yaml(
        "unknown-template-timezone",
        "reader:\n  template_timezone: Europe/Lundon\n",
    );
    match pulsus_config::load(Some(&path), None) {
        Err(err @ pulsus_config::ConfigError::Yaml { .. }) => {
            let msg = err.to_string();
            assert!(
                msg.contains("Europe/Lundon") && msg.contains("IANA"),
                "message must name the offending zone: {msg}"
            );
        }
        other => panic!("expected a Yaml error for an unknown zone, got {other:?}"),
    }
    let _ = std::fs::remove_file(&path);

    // Env: the same rejection, naming the variable.
    support::set("PULSUS_TEMPLATE_TIMEZONE", "Europe/Lundon");
    match pulsus_config::load(None, None) {
        Err(pulsus_config::ConfigError::Env { var, msg }) => {
            assert_eq!(var, "PULSUS_TEMPLATE_TIMEZONE");
            assert!(
                msg.contains("Europe/Lundon") && msg.contains("IANA"),
                "message must name the offending zone: {msg}"
            );
        }
        other => panic!("expected an Env error for an unknown zone, got {other:?}"),
    }
    support::clear_all();

    // A known zone loads through and keeps its canonical IANA name.
    let path = support::write_temp_yaml(
        "known-template-timezone",
        "reader:\n  template_timezone: Europe/London\n",
    );
    let cfg = pulsus_config::load(Some(&path), None).expect("a known zone must load");
    assert_eq!(cfg.reader.template_timezone.name(), "Europe/London");
    let _ = std::fs::remove_file(&path);
    support::clear_all();
}

#[test]
fn clickhouse_auth_env_var_splits_on_first_colon() {
    let _guard = support::lock_env();
    support::clear_all();

    support::set("CLICKHOUSE_AUTH", "admin:pa:ss");
    let cfg = parse(None, None).expect("parse with CLICKHOUSE_AUTH env var");
    assert_eq!(cfg.clickhouse.auth.user, "admin");
    assert_eq!(cfg.clickhouse.auth.password.expose(), "pa:ss");

    support::clear_all();
}

#[test]
fn parse_duration_table() {
    let cases: &[(&str, Duration)] = &[
        ("5s", Duration::from_secs(5)),
        ("2m", Duration::from_secs(120)),
        ("1h", Duration::from_secs(3_600)),
        ("40h", Duration::from_secs(40 * 3_600)),
        ("90d", Duration::from_secs(90 * 86_400)),
        ("730d", Duration::from_secs(730 * 86_400)),
        ("1w", Duration::from_secs(7 * 86_400)),
    ];
    for (input, expected) in cases {
        let got: HumanDuration = input.parse().unwrap_or_else(|e| panic!("{input}: {e:?}"));
        assert_eq!(got.0, *expected, "input {input}");
    }
}

#[test]
fn parse_bytes_table() {
    let cases: &[(&str, u64)] = &[
        ("16MiB", 16 * 1024 * 1024),
        ("256MiB", 256 * 1024 * 1024),
        ("50GiB", 50 * 1024 * 1024 * 1024),
        ("10MiB", 10 * 1024 * 1024),
        ("1024", 1024),
        ("1KB", 1_000),
    ];
    for (input, expected) in cases {
        let got: ByteSize = input.parse().unwrap_or_else(|e| panic!("{input}: {e:?}"));
        assert_eq!(got.0, *expected, "input {input}");
    }
}

#[test]
fn overflow_and_bad_suffix_return_errors_not_panics() {
    // u64::MAX days, multiplied by seconds/day, overflows u64.
    assert!("18446744073709551615d".parse::<HumanDuration>().is_err());
    assert!("5xyz".parse::<HumanDuration>().is_err());
    assert!(
        "200".parse::<HumanDuration>().is_err(),
        "duration requires a unit suffix"
    );
    // u64::MAX TiB overflows u64 bytes.
    assert!("18446744073709551615TiB".parse::<ByteSize>().is_err());
    assert!("5xyz".parse::<ByteSize>().is_err());
}

/// Issue #497: retention is the schema's, not the binary's. A YAML file that
/// names one of the removed keys is refused at load, naming the key, rather
/// than accepted and never applied to a table.
#[test]
fn a_removed_retention_key_is_refused_naming_it() {
    let _guard = support::lock_env();
    support::clear_all();
    for (key, yaml) in [
        ("retention_days", "retention_days: 30\n"),
        (
            "metrics_landing_retention_hours",
            "metrics_landing_retention_hours: 12\n",
        ),
        (
            "log_landing_retention_hours",
            "log_landing_retention_hours: 12\n",
        ),
        (
            "trace_landing_retention_hours",
            "trace_landing_retention_hours: 12\n",
        ),
        ("skip_ddl", "skip_ddl: true\n"),
        ("downsampling", "downsampling:\n  raw_retention: 1d\n"),
    ] {
        let path = support::write_temp_yaml(&format!("removed-{key}"), yaml);
        let err = parse(Some(&path), None).expect_err(key).to_string();
        assert!(
            err.contains(&format!("unknown field `{key}`")),
            "{key}: {err}"
        );
    }
}

/// **2-U18 (issue #494 part 2).** `PULSUS_LANDING_BATCH_MS` defaults to
/// 1000, accepts 0 and 10000, and refuses 10001, -1 and `abc`; the YAML key
/// `writer.landing_batch_ms` reads 250 and refuses 20000. The two values
/// that do not parse are refused naming the variable; the two out of range
/// naming the setting, as every range-checked writer key is.
#[test]
fn the_landing_batch_window_is_read_and_bounded_from_env_and_yaml() {
    let _guard = support::lock_env();
    support::clear_all();

    let cfg = pulsus_config::load(None, None).expect("the defaults load");
    assert_eq!(cfg.writer.landing_batch_ms, 1_000, "unset is 1000");

    for (value, want) in [("0", 0u64), ("10000", 10_000)] {
        support::set("PULSUS_LANDING_BATCH_MS", value);
        let cfg = pulsus_config::load(None, None)
            .unwrap_or_else(|e| panic!("PULSUS_LANDING_BATCH_MS={value} is accepted: {e}"));
        assert_eq!(cfg.writer.landing_batch_ms, want);
    }

    support::set("PULSUS_LANDING_BATCH_MS", "10001");
    match pulsus_config::load(None, None) {
        Err(pulsus_config::ConfigError::Value { field, .. }) => {
            assert_eq!(field, "writer.landing_batch_ms");
        }
        other => panic!("PULSUS_LANDING_BATCH_MS=10001 is refused, got {other:?}"),
    }
    for value in ["-1", "abc"] {
        support::set("PULSUS_LANDING_BATCH_MS", value);
        match pulsus_config::load(None, None) {
            Err(pulsus_config::ConfigError::Env { var, .. }) => {
                assert_eq!(var, "PULSUS_LANDING_BATCH_MS");
            }
            other => panic!("PULSUS_LANDING_BATCH_MS={value} is refused, got {other:?}"),
        }
    }
    support::clear_all();

    let path = support::write_temp_yaml("landing-batch-250", "writer:\n  landing_batch_ms: 250\n");
    let cfg = pulsus_config::load(Some(&path), None).expect("a YAML window of 250 loads");
    assert_eq!(cfg.writer.landing_batch_ms, 250);
    let _ = std::fs::remove_file(&path);

    let path = support::write_temp_yaml(
        "landing-batch-20000",
        "writer:\n  landing_batch_ms: 20000\n",
    );
    match pulsus_config::load(Some(&path), None) {
        Err(pulsus_config::ConfigError::Value { field, .. }) => {
            assert_eq!(field, "writer.landing_batch_ms");
        }
        other => panic!("a YAML window of 20000 is refused, got {other:?}"),
    }
    let _ = std::fs::remove_file(&path);
    support::clear_all();
}

/// **U3a (issue #18 part 2c): `reader.promql_max_replica_delay` in YAML**:
/// whole seconds from 1 s to 3600 s, default 5 s. Each load is asserted to
/// succeed or fail before its value is read.
#[test]
fn the_replica_delay_key_takes_whole_seconds_in_range() {
    let _guard = support::lock_env();
    support::clear_all();
    let load = |name: &str, value: Option<&str>| {
        let yaml = match value {
            Some(v) => format!("reader:\n  promql_max_replica_delay: {v}\n"),
            None => "reader: {}\n".to_string(),
        };
        let path = support::write_temp_yaml(name, &yaml);
        let got = pulsus_config::load(Some(&path), None);
        let _ = std::fs::remove_file(&path);
        got.map(|c| c.reader.promql_max_replica_delay.0)
            .map_err(|e| e.to_string())
    };
    for (name, value, want) in [
        ("rd-1s", Some("1s"), 1u64),
        ("rd-3600s", Some("3600s"), 3600),
        ("rd-absent", None, 5),
    ] {
        let got = load(name, value);
        assert!(got.is_ok(), "{value:?}: refused: {got:?}");
        assert_eq!(got, Ok(Duration::from_secs(want)), "{value:?}");
    }
    for refused in ["0s", "3601s", "1500ms"] {
        let got = load(&format!("rd-{refused}"), Some(refused));
        assert!(
            got.as_ref()
                .is_err_and(|e| e.contains("reader.promql_max_replica_delay")),
            "{refused}: {got:?}"
        );
    }
}

/// **C1 (issue #917):** the peer list and the recent store's settings parse
/// from the environment and are refused, naming their key, when they do not
/// make one list with this server in it; the defaults are the documented
/// ones.
#[test]
fn the_peer_list_and_the_recent_store_settings_parse_and_validate() {
    use pulsus_config::ConfigError;
    let _guard = support::lock_env();
    let load = |vars: &[(&str, &str)]| {
        support::clear_all();
        for (k, v) in vars {
            support::set(k, v);
        }
        let got = parse(None, None).and_then(|c| pulsus_config::validate(&c).map(|()| c));
        support::clear_all();
        got
    };
    let field_of = |vars: &[(&str, &str)]| match load(vars) {
        Err(ConfigError::Value { field, .. }) => field,
        Err(ConfigError::Env { var, .. }) => var,
        other => panic!("{vars:?}: expected an error, got {other:?}"),
    };

    let c = load(&[
        ("PULSUS_PEERS", "a=h:1,b=h:2"),
        ("PULSUS_PEER_SELF", "b"),
        ("PULSUS_PEER_SECRET", "0123456789abcdef"),
    ])
    .expect("two peers, this one b");
    assert_eq!(c.peers, ["a=h:1", "b=h:2"]);
    assert_eq!(c.peer_self.as_deref(), Some("b"));

    let peers = ("PULSUS_PEERS", "a=h:1,b=h:2");
    assert_eq!(
        field_of(&[peers, ("PULSUS_PEER_SELF", "c")]),
        "peer_self",
        "a self not in the list"
    );
    assert_eq!(field_of(&[peers]), "peer_self", "a list without a self");
    assert_eq!(
        field_of(&[("PULSUS_PEER_SELF", "a")]),
        "peer_self",
        "a self without a list"
    );
    assert_eq!(
        field_of(&[("PULSUS_PEERS", "a=h:1,a=h:2"), ("PULSUS_PEER_SELF", "a")]),
        "peers",
        "a name twice"
    );
    assert_eq!(
        field_of(&[("PULSUS_PEERS", "a=h"), ("PULSUS_PEER_SELF", "a")]),
        "peers",
        "an entry with no port"
    );
    assert_eq!(
        field_of(&[("PULSUS_RECENT_MAX_CONCURRENT", "0")]),
        "reader.recent_max_concurrent"
    );
    assert_eq!(
        field_of(&[("PULSUS_RECENT_REQUEST_WARN_BYTES", "0")]),
        "reader.recent_request_warn_bytes"
    );
    assert_eq!(
        field_of(&[
            ("PULSUS_RECENT_REQUEST_WARN_BYTES", "2MiB"),
            ("PULSUS_RECENT_REQUEST_LIMIT_BYTES", "1MiB"),
        ]),
        "reader.recent_request_limit_bytes",
        "a limit below the warning threshold"
    );

    let d = load(&[]).expect("the defaults");
    assert!(d.peers.is_empty());
    assert_eq!(d.peer_self, None);
    assert_eq!(d.reader.recent_metrics_bytes, ByteSize(256 * 1024 * 1024));
    assert_eq!(
        d.reader.recent_request_warn_bytes,
        ByteSize(128 * 1024 * 1024)
    );
    assert_eq!(
        d.reader.recent_request_limit_bytes,
        ByteSize(1024 * 1024 * 1024)
    );
    assert_eq!(d.reader.recent_max_concurrent, 4);
    let off = load(&[("PULSUS_RECENT_METRICS_BYTES", "0")]).expect("0 turns the store off");
    assert_eq!(off.reader.recent_metrics_bytes, ByteSize(0));
}

/// **C2 (issue #917):** a list naming another server needs a secret of at
/// least 16 bytes; the listen address and the answer slots are checked;
/// the defaults are the documented ones.
#[test]
fn the_peer_secret_listen_address_and_answer_slots_validate() {
    use pulsus_config::ConfigError;
    let _guard = support::lock_env();
    let load = |vars: &[(&str, &str)]| {
        support::clear_all();
        for (k, v) in vars {
            support::set(k, v);
        }
        let got = parse(None, None).and_then(|c| pulsus_config::validate(&c).map(|()| c));
        support::clear_all();
        got
    };
    let field_of = |vars: &[(&str, &str)]| match load(vars) {
        Err(ConfigError::Value { field, .. }) => field,
        Err(ConfigError::Env { var, .. }) => var,
        other => panic!("{vars:?}: expected an error, got {other:?}"),
    };
    let peers = ("PULSUS_PEERS", "a=h:1,b=h:2");
    let me = ("PULSUS_PEER_SELF", "a");
    let secret = ("PULSUS_PEER_SECRET", "0123456789abcdef");

    assert_eq!(field_of(&[peers, me]), "peer_secret", "no secret");
    assert_eq!(
        field_of(&[peers, me, ("PULSUS_PEER_SECRET", "0123456789abcde")]),
        "peer_secret",
        "15 bytes"
    );
    let c = load(&[peers, me, secret]).expect("16 bytes");
    assert_eq!(
        c.peer_secret.as_ref().map(|s| s.expose()),
        Some("0123456789abcdef")
    );
    assert_eq!(
        field_of(&[peers, me, secret, ("PULSUS_PEER_LISTEN", "h")]),
        "peer_listen",
        "no port"
    );
    let c = load(&[peers, me, secret, ("PULSUS_PEER_LISTEN", "0.0.0.0:9300")])
        .expect("a listen address");
    assert_eq!(c.peer_listen.as_deref(), Some("0.0.0.0:9300"));
    assert_eq!(
        field_of(&[peers, me, secret, ("PULSUS_PEER_MAX_CONCURRENT", "0")]),
        "reader.peer_max_concurrent"
    );
    let c = load(&[peers, me, secret, ("PULSUS_PEER_TLS_CA_FILE", "ca.pem")])
        .expect("a CA file is read at startup");
    assert_eq!(c.peer_tls_ca_file.as_deref(), Some("ca.pem"));
    load(&[("PULSUS_PEERS", "a=h:1"), me]).expect("a list of this server alone needs no secret");

    let d = load(&[]).expect("the defaults");
    assert_eq!(d.peer_secret, None);
    assert_eq!(d.peer_listen, None);
    assert_eq!(d.peer_tls_ca_file, None);
    assert_eq!(d.reader.peer_max_concurrent, 16);
}

//! `compare(<range>, <selection>)` (issue #873).

#[cfg(test)]
mod tests {
    use crate::logql::params::{Direction, PlanCtx, QueryParams, QuerySpec};
    use crate::logql::plan::{Plan, plan};

    const SECOND: i64 = 1_000_000_000;
    /// 2025-12-31T14:30:00Z.
    const NOW: i64 = 1_767_191_400 * SECOND;

    fn planned(query: &str, spec: QuerySpec) -> Result<Plan, String> {
        let expr = pulsus_logql::parse(query).map_err(|error| error.to_string())?;
        let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
        let params = QueryParams {
            spec,
            limit: 100,
            direction: Direction::Backward,
        };
        let ctx = PlanCtx {
            tenant: &tenant,
            db: "pulsus",
            streams_idx: "log_streams_idx",
            streams: "log_streams",
            samples: "log_samples",
            rollup_table: "log_metrics_5s",
            rollup_res_ns: 5_000_000_000,
            scan_budget_bytes: 1024,
            pipeline_scan_factor: 10,
        };
        plan(&expr, &params, &ctx).map_err(|error| error.to_string())
    }

    fn instant() -> QuerySpec {
        QuerySpec::Instant { at_ns: NOW }
    }

    fn refusal(query: &str, spec: QuerySpec) -> String {
        match planned(query, spec) {
            Err(message) => message,
            Ok(_) => panic!("{query}: planned"),
        }
    }

    /// T2: every stage that is no part of `compare` is named, the first one
    /// written before the others.
    #[test]
    fn a_stage_compare_does_not_read_is_named() {
        let rewrites = |name: &str| {
            format!("compare() reads a line as it is stored: \"{name}\" cannot be used in it")
        };
        let parses = |name: &str| {
            format!(
                "compare() does not read the fields of a line yet: \"{name}\" cannot be used in it"
            )
        };
        for (stages, want) in [
            (r#"| line_format "x""#, rewrites("line_format")),
            (r#"| label_format a=b"#, rewrites("label_format")),
            ("| unpack", rewrites("unpack")),
            ("| decolorize", rewrites("decolorize")),
            ("| unwrap n", rewrites("unwrap")),
            ("| json", parses("json")),
            ("| logfmt", parses("logfmt")),
            (r#"| regexp "(?P<a>.)""#, parses("regexp")),
            (r#"| pattern "<a> b""#, parses("pattern")),
            ("| json | unwrap n", parses("json")),
            (r#"| level="error" | unwrap n | n > 1"#, rewrites("unwrap")),
            (r#"| line_format "x" | json"#, rewrites("line_format")),
        ] {
            let query = format!(r#"compare({{service="checkout"}} {stages} [10m], level="error")"#);
            assert_eq!(refusal(&query, instant()), want, "{query}");
        }
    }

    /// T2: inside `variants(…)` it is refused as everything there that is no
    /// range aggregation.
    #[test]
    fn a_variant_cannot_be_a_compare() {
        let query = r#"variants(compare({service="checkout"}[10m], level="error")) of ({service="checkout"}[10m])"#;
        assert_eq!(
            refusal(query, instant()),
            "variant 0 must be a range aggregation, optionally wrapped in one vector \
             aggregation (e.g. variants(count_over_time({app=\"x\"}[5m]), sum by (level) \
             (rate({app=\"x\"}[5m]))) of ({app=\"x\"}[5m]))"
        );
    }

    /// T2: a grid whose arithmetic does not fit 64 bits is refused: at the
    /// ends of the time axis, and at an ordinary time under a step so long
    /// that the point after the last leaves the axis.
    #[test]
    fn a_grid_that_cannot_be_laid_is_refused() {
        let query = r#"compare({service="checkout"}[10m], level="error")"#;
        for (what, start_ns, end_ns, step_ns) in [
            (
                "the end of the axis",
                i64::MAX - 600 * SECOND,
                i64::MAX,
                60 * SECOND,
            ),
            ("a step of 250 years", NOW, NOW, 7_889_400_000 * SECOND),
        ] {
            let spec = QuerySpec::Range {
                start_ns,
                end_ns,
                step_ns: step_ns as u64,
            };
            assert_eq!(
                refusal(query, spec),
                "compare() cannot lay its steps over these times",
                "{what}"
            );
        }
    }

    /// The statement of the first case, whole.
    #[test]
    fn the_statement_counts_every_label_of_every_line() {
        let query = r#"compare({service="checkout"}[10m], level="error")"#;
        let sql = match planned(query, instant()) {
            Ok(Plan::MetricBinary(_)) => String::new(),
            Ok(_) => panic!("{query}: another plan"),
            Err(message) => panic!("{query}: {message}"),
        };
        assert_eq!(
            sql,
            r#"WITH streams AS (
  SELECT fingerprint, any(JSONExtractKeysAndValues(labels, 'String')) AS stream
  FROM log_streams
  WHERE org_id = '' AND fingerprint GLOBAL IN (
    SELECT fingerprint
    FROM log_streams_idx
    WHERE org_id = '' AND month IN ('2025-12-01')
      AND ((key = 'service' AND val = 'checkout'))
    GROUP BY fingerprint
    HAVING uniqExact(key, val) = 1)
  GROUP BY fingerprint)
SELECT place, label, value, gi, sum(cell.3) AS selected, sum(cell.4) AS others
FROM (
  SELECT row_number() OVER (ORDER BY gap DESC, label, value) - 1 AS place, label, value, cells
  FROM (
    SELECT label, value, cells, if(label = '', 2, round(abs(all_ns / sumIf(all_ns, label = '') OVER () - all_no / sumIf(all_no, label = '') OVER ()), 9)) AS gap
    FROM (
      SELECT label, value, groupArray((lo, hi, ns, no)) AS cells, sum(ns * (hi + 1 - lo)) AS all_ns, sum(no * (hi + 1 - lo)) AS all_no
      FROM (
        SELECT lo, hi, told.1 AS label, told.2 AS value, countIf(sel) AS ns, countIf(NOT sel) AS no
        FROM (
          SELECT lo, hi, (labels.2[indexOf(labels.1, 'level')] = 'error') AS sel, arrayPushFront(labels, ('', '')) AS every
          FROM (
            SELECT lo, hi, arrayMap(pair -> (if(has(stream.1, pair.1), pair.1 || '_extracted', pair.1), pair.2), metadata) AS meta,
              arrayConcat(arrayFilter(pair -> NOT has(meta.1, pair.1), stream), arrayFilter((pair, nth) -> nth = 1, meta, arrayReverse(arrayEnumerateUniq(arrayReverse(meta.1))))) AS labels, '' AS err
            FROM (
              SELECT fingerprint, toUInt32(0) AS lo, toUInt32(0) AS hi, JSONExtractKeysAndValues(structured_metadata, 'String') AS metadata
              FROM log_samples
              WHERE org_id = '' AND (service, fingerprint) GLOBAL IN (
                  SELECT service, fingerprint FROM log_streams WHERE org_id = '' AND fingerprint GLOBAL IN (
                    SELECT fingerprint
                    FROM log_streams_idx
                    WHERE org_id = '' AND month IN ('2025-12-01')
                      AND ((key = 'service' AND val = 'checkout'))
                    GROUP BY fingerprint
                    HAVING uniqExact(key, val) = 1))
                AND timestamp_ns > 1767190800000000000 AND timestamp_ns <= 1767191400000000000
            ) AS line GLOBAL INNER JOIN streams USING (fingerprint)
          )
        ) ARRAY JOIN every AS told
        WHERE hi >= lo AND (told.2 != '' OR told.1 = '')
        GROUP BY lo, hi, label, value
      )
      GROUP BY label, value
    )
  )
  WHERE gap >= 0.01
  ORDER BY gap DESC, label, value
  LIMIT 10 BY label
  LIMIT 101
) ARRAY JOIN cells AS cell
ARRAY JOIN range(cell.1, cell.2 + 1) AS gi
GROUP BY place, label, value, gi
ORDER BY place, gi"#
        );
    }
}

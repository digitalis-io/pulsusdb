WITH 1796220000000 AS grid_start, 3600000 AS grid_step, 24 AS grid_n, 3600000 AS range_ms
SELECT gid, gi, agg FROM (
SELECT gid, gi,
  arrayCumSum(arrayPushFront(vs, 0.)) AS t,
  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,
  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),
           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,
  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg
FROM (
  SELECT gid, gi, arraySort((x, r) -> r, groupArray(v), groupArray(rank)) AS vs
  FROM (
    SELECT gid, rank, toUInt32(st.4) AS gi,
        st.1.2 AS i_f, st.1.1 AS t_f, st.1.3 AS y_f, st.2.2 AS i_l, st.2.1 AS t_l, st.2.3 AS y_l, st.3 AS result,
        i_l - i_f + 1 AS n,
        toFloat64(t_f - (grid_start + gi * grid_step - range_ms)) / 1000. AS d_start_raw,
        toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,
        toFloat64(t_l - t_f) / 1000. AS sampled,
        sampled / toFloat64(n - 1) AS avg_dur,
        avg_dur * 1.1 AS threshold,
        if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,
        if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,
        if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,
        if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,
        ((sampled + d_start + d_end) / sampled) / (toFloat64(range_ms) / 1000.) AS factor,
        result * factor AS v
    FROM (
      SELECT m.gkey AS gid, m.rank AS rank, arrayJoin(s.sts) AS st
      FROM (
        SELECT fingerprint,
          arrayFilter(x -> x.1.2 > 0 AND x.2.2 > x.1.2, arrayZip(firsts, lasts,
            if(empty(rs),
               arrayMap((f, l) -> if(f.3 < 0., (l.3 - f.3) + 0., l.3 - f.3), firsts, lasts),
               arrayMap((f, l) -> arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > f.2 AND x.1 <= l.2, rs)),
                                                            if(f.3 < 0., (l.3 - f.3) + 0., l.3 - f.3)))[-1], firsts, lasts)),
            range(grid_n))) AS sts
        FROM (
          SELECT fingerprint, rs,
            arrayFilter((x, b) -> b, arrayFill((x, b) -> NOT b, m_l, arrayMap(x -> x.2 = 0, m_l)), arrayMap(x -> x.2 = 0, m_l)) AS lasts,
            arrayFilter((x, b) -> b, arrayReverseFill((x, b) -> NOT b, m_f, arrayMap(x -> x.2 = 0, m_f)), arrayMap(x -> x.2 = 0, m_f)) AS firsts
          FROM (
            SELECT fingerprint, rs,
              arraySort((x, k) -> k, arrayConcat(pts_l, arrayMap(e -> (e, toUInt32(0), 0.), ends)),
                        arrayConcat(arrayMap(x -> x.1 * 2, pts), arrayMap(e -> e * 2 + 1, ends))) AS m_l,
              arraySort((x, k) -> k, arrayConcat(pts_f, arrayMap(e -> (e - range_ms, toUInt32(0), 0.), ends)),
                        arrayConcat(arrayMap(x -> x.1 * 2, pts), arrayMap(e -> (e - range_ms) * 2 + 1, ends))) AS m_f
            FROM (
              SELECT fingerprint, pts, rs,
                arrayMap(g -> grid_start + toInt64(g) * grid_step, range(grid_n)) AS ends,
                arrayReverseFill((x, b) -> b, pts, arrayMap((x, n) -> x.1 != n.1, pts, arrayPushBack(arrayPopFront(pts), (toInt64(-9223372036854775808), toUInt32(0), 0.)))) AS pts_l,
                arrayFill((x, b) -> b, pts, arrayMap((x, p) -> x.1 != p.1, pts, arrayPushFront(arrayPopBack(pts), (toInt64(-9223372036854775808), toUInt32(0), 0.)))) AS pts_f
              FROM (
                SELECT fingerprint,
                  arrayMap((t, j, y) -> (t, toUInt32(j), y), ts, arrayEnumerate(ts), ys) AS pts,
                  arrayFilter(x -> x.1 > 0, arrayMap((y, yp, j) -> if(j > 1 AND y < yp, (toUInt32(j), yp), (toUInt32(0), 0.)),
                                                      ys, arrayPushFront(arrayPopBack(ys), 0.), arrayEnumerate(ys))) AS rs
                FROM (
                  SELECT fingerprint,
                    arrayFilter((t, k) -> k, arrayMap(x -> x.1, raw), keep) AS ts,
                    arrayMap(b -> reinterpretAsFloat64(b), arrayFilter((b, k) -> k, arrayMap(x -> x.2, raw), keep)) AS ys
                  FROM (
                    SELECT fingerprint, raw,
                      arrayMap((x, p) -> x.1 != p.1 OR x.2 != p.2, raw, arrayPushFront(arrayPopBack(raw), (toInt64(-9223372036854775808), toUInt64(0)))) AS keep
                    FROM (
                      SELECT fingerprint, arraySort(arrayZip(groupArray(unix_milli), arrayMap(v -> reinterpretAsUInt64(v), groupArray(value)))) AS raw
                      FROM metric_samples_dist
                      WHERE org_id = '' AND unix_milli > 1796216400000 AND unix_milli <= 1796302800000 AND fingerprint IN (
SELECT fingerprint
FROM metric_series_dist
WHERE org_id = ''
  AND day BETWEEN '2026-12-02' AND '2026-12-03'
  AND bitAnd(hours, multiIf(day = '2026-12-02' AND day = '2026-12-03', 0, day = '2026-12-02', 16773120, day = '2026-12-03', 16383, 16777215)) != 0
  AND fingerprint IN (
    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (
      SELECT fingerprint
      FROM metric_labels_dist
      WHERE org_id = ''
        AND metric_name = 'container_cpu_usage_seconds_total'
        AND JSONExtractString(labels, 'container') != ''
    ))) AS fingerprint
  )
)
                        AND reinterpretAsUInt64(value) != 9218868437227405314
                      GROUP BY fingerprint
                    )
                  )
                )
              )
            )
          )
        )
      ) AS s
      INNER JOIN (
        SELECT fingerprint, row_number() OVER (ORDER BY name, fingerprint) AS rank, arrayFilter(kv -> kv.1 IN ('node'), JSONExtractKeysAndValues(l, 'String')) AS gkey
        FROM (
          SELECT fingerprint, any(metric_name) AS name, any(labels) AS l
          FROM metric_labels_dist
          WHERE org_id = '' AND metric_name = 'container_cpu_usage_seconds_total'
            AND fingerprint IN (
SELECT fingerprint
FROM metric_series_dist
WHERE org_id = ''
  AND day BETWEEN '2026-12-02' AND '2026-12-03'
  AND bitAnd(hours, multiIf(day = '2026-12-02' AND day = '2026-12-03', 0, day = '2026-12-02', 16773120, day = '2026-12-03', 16383, 16777215)) != 0
  AND fingerprint IN (
    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (
      SELECT fingerprint
      FROM metric_labels_dist
      WHERE org_id = ''
        AND metric_name = 'container_cpu_usage_seconds_total'
        AND JSONExtractString(labels, 'container') != ''
    ))) AS fingerprint
  )
            )
          GROUP BY fingerprint
        )
      ) AS m USING (fingerprint)
    )
  )
  GROUP BY gid, gi
)
)
UNION ALL
SELECT CAST([('', '')], 'Array(Tuple(String, String))') AS gid, toUInt32(0) AS gi,
  toFloat64((SELECT count() FROM metric_hist_samples_dist
             WHERE org_id = '' AND unix_milli > 1796216400000 AND unix_milli <= 1796302800000 AND fingerprint IN (
SELECT fingerprint
FROM metric_series_dist
WHERE org_id = ''
  AND day BETWEEN '2026-12-02' AND '2026-12-03'
  AND bitAnd(hours, multiIf(day = '2026-12-02' AND day = '2026-12-03', 0, day = '2026-12-02', 16773120, day = '2026-12-03', 16383, 16777215)) != 0
  AND fingerprint IN (
    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (
      SELECT fingerprint
      FROM metric_labels_dist
      WHERE org_id = ''
        AND metric_name = 'container_cpu_usage_seconds_total'
        AND JSONExtractString(labels, 'container') != ''
    ))) AS fingerprint
  )
))) AS agg
ORDER BY gid, gi

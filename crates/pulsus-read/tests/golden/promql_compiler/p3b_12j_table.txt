WITH 1797474240000 AS grid_start, 720000 AS grid_step, 241 AS grid_n,
     ifNull((SELECT count() FROM metric_hist_samples_dist WHERE org_id = 't2' AND ((fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1797473220000 AND unix_milli <= 1797647040000) OR (fingerprint IN (SELECT fp FROM ids_rhs) AND unix_milli > 1797473220000 AND unix_milli <= 1797647040000))), 0) AS hist_n
SELECT gid, gi, agg FROM (
SELECT gid, gi,
  arrayCumSum(arrayPushFront(vs, 0.)) AS t,
  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,
  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),
           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,
  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg0,
  [agg0, arrayMin(vs)][(gi = grid_n) + 1] AS agg
FROM (
  SELECT gid, gi, arraySort((x, r) -> r, groupArray(v), groupArray(rank)) AS vs
  FROM (
    SELECT if((l.gi = grid_n OR r.gi = grid_n), CAST([('', 'built')], 'Array(Tuple(String, String))'), p.gkey) AS gid, p.rank AS rank, if((l.gi = grid_n OR r.gi = grid_n), grid_n, l.gi) AS gi, [l.v / r.v, least(if(l.gi = grid_n, l.v, toFloat64(1797473220000)), if(r.gi = grid_n, r.v, toFloat64(1797473220000)))][((l.gi = grid_n OR r.gi = grid_n)) + 1] AS v
    FROM (
SELECT fingerprint, gi,
  avg_dur * 1.1 AS threshold,
  if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,
  if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,
  if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,
  if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,
  ((sampled + d_start + d_end) / sampled) / (toFloat64(720000) / 1000.) AS factor,
  [result * factor, toFloat64(built)][(gi = grid_n) + 1] AS v
FROM (
  SELECT fingerprint, built, gi, i_f, t_f, y_f, i_l, t_l, y_l,
    if(y_f < 0., (y_l - y_f) + 0., y_l - y_f) AS base,
    if(empty(rs), base, arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > i_f AND x.1 <= i_l, rs)), base))[-1]) AS result,
  i_l - i_f + 1 AS n,
  toFloat64(t_f - (grid_start + gi * grid_step - 720000)) / 1000. AS d_start_raw,
  toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,
  toFloat64(t_l - t_f) / 1000. AS sampled,
  sampled / toFloat64(n - 1) AS avg_dur
  FROM (
    SELECT fingerprint, built, rs, toUInt32(st.3) AS gi,
      st.1.1 AS i_f, st.1.2 AS t_f, st.1.3 AS y_f, st.2.1 AS i_l, st.2.2 AS t_l, st.2.3 AS y_l
    FROM (
      SELECT fingerprint, built,
      arrayMap((y, l, t, p, x) -> toUInt32(if(isNaN(y) OR l = t - 720000 + 1 AND reinterpretAsUInt64(p) = reinterpretAsUInt64(x), 1, 2)),
               e.3, e.2, e.1, P, c) AS np,
      arrayCumSum(np) AS N,
      arrayZip(N, e.2, cv) AS lt,
      arrayZip(arrayCumSum(arrayPushFront(arrayPopBack(np), toUInt32(1))), arrayMap((y, l, t) -> if(isNaN(y), l, t - 720000 + 1), e.3, e.2, e.1), P) AS ft,
      arrayFilter(x -> x.1 > 0, arrayMap((p, x, k) -> if(x < p, (k, p), (toUInt32(0), 0.)), P, cv, N)) AS rs,
      arrayJoin(if(fingerprint = 0, [((toUInt32(0), toInt64(0), 0.), (toUInt32(0), toInt64(0), 0.), grid_n)], arrayFilter(x -> x.1.1 > 0 AND x.2.1 > x.1.1, arrayZip(
        arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), ft, arrayPushFront(arrayPopBack(e.6), toUInt32(0)), e.6)),
                    arrayWithConstant(grid_n - e.6[-1], (toUInt32(0), toInt64(0), 0.))),
        arrayConcat(arrayWithConstant(e.5[1], (toUInt32(0), toInt64(0), 0.)),
                    arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), lt, e.5, arrayPushBack(arrayPopFront(e.5), toUInt32(grid_n))))),
        range(grid_n))))) AS st
      FROM (
      SELECT fingerprint, built, e,
      arrayFirstIndex(y -> NOT isNaN(y), e.3) AS s,
      arrayCumSum(arrayMap((y, x, i) -> if(i < s, 0., if(i = s, y, x)), e.3, e.4, arrayEnumerate(e.3))) AS c,
      arrayMap((y, x) -> if(isNaN(y), y, x), e.3, c) AS cv,
      arrayMap((y, x, i, p, inc) -> if(isNaN(y), x, if(i = s, y - inc, p)), e.3, cv, arrayEnumerate(cv), arrayPushFront(arrayPopBack(c), 0.), e.4) AS P
      FROM (
SELECT fingerprint, e, built FROM (
SELECT fingerprint, e, ifNull(max(b0) OVER (), toInt64(1797473220000)) AS built FROM (
SELECT fingerprint, arraySort(groupArrayIf((t_end, t_last, last, inc,
    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),
    toUInt32(if(t_end <= grid_start - 720000, 0, least(intDiv(t_end - (grid_start - 720000) + grid_step - 1, grid_step), grid_n)))), t_last > 0)) AS e,
  if(length(maxMapIf([shard], [t_end], fingerprint = 0).1) < 2, toInt64(1797473220000), arrayMin(maxMapIf([shard], [t_end], fingerprint = 0).2)) AS b0
FROM (
  SELECT fingerprint, t_end, t_last, last, inc, toUInt32(_shard_num) AS shard
  FROM metric_samples_720s_dist
  WHERE kind = 0 AND org_id = 't2' AND t_end > 1797473220000 AND t_end <= 1797647040000 AND fingerprint IN (SELECT fp FROM ids_lhs) AND hist_n = 0
     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1797473220000 AND t_last < 1797647040000 AND hist_n = 0
)
GROUP BY fingerprint
)
)
WHERE fingerprint = 0 OR notEmpty(e)
      )
      )
    )
  )
  WHERE gi = grid_n OR grid_start + gi * grid_step <= built
)
    ) AS l
    LEFT JOIN (
      SELECT lm.fingerprint AS lfp, rm.fingerprint AS rfp, lm.rank AS rank, CAST([], 'Array(Tuple(String, String))') AS gkey
      FROM (
SELECT fp AS fingerprint, rank, JSONExtractKeysAndValues(labels, 'String') AS kv
FROM ids_lhs
      ) AS lm
      INNER JOIN (
SELECT fp AS fingerprint, rank, JSONExtractKeysAndValues(labels, 'String') AS kv
FROM ids_rhs
      ) AS rm ON lm.kv = rm.kv
    ) AS p ON l.fingerprint = p.lfp
    LEFT JOIN (
SELECT fingerprint, gi,
  avg_dur * 1.1 AS threshold,
  if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,
  if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,
  if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,
  if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,
  ((sampled + d_start + d_end) / sampled) / (toFloat64(720000) / 1000.) AS factor,
  [result * factor, toFloat64(built)][(gi = grid_n) + 1] AS v
FROM (
  SELECT fingerprint, built, gi, i_f, t_f, y_f, i_l, t_l, y_l,
    if(y_f < 0., (y_l - y_f) + 0., y_l - y_f) AS base,
    if(empty(rs), base, arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > i_f AND x.1 <= i_l, rs)), base))[-1]) AS result,
  i_l - i_f + 1 AS n,
  toFloat64(t_f - (grid_start + gi * grid_step - 720000)) / 1000. AS d_start_raw,
  toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,
  toFloat64(t_l - t_f) / 1000. AS sampled,
  sampled / toFloat64(n - 1) AS avg_dur
  FROM (
    SELECT fingerprint, built, rs, toUInt32(st.3) AS gi,
      st.1.1 AS i_f, st.1.2 AS t_f, st.1.3 AS y_f, st.2.1 AS i_l, st.2.2 AS t_l, st.2.3 AS y_l
    FROM (
      SELECT fingerprint, built,
      arrayMap((y, l, t, p, x) -> toUInt32(if(isNaN(y) OR l = t - 720000 + 1 AND reinterpretAsUInt64(p) = reinterpretAsUInt64(x), 1, 2)),
               e.3, e.2, e.1, P, c) AS np,
      arrayCumSum(np) AS N,
      arrayZip(N, e.2, cv) AS lt,
      arrayZip(arrayCumSum(arrayPushFront(arrayPopBack(np), toUInt32(1))), arrayMap((y, l, t) -> if(isNaN(y), l, t - 720000 + 1), e.3, e.2, e.1), P) AS ft,
      arrayFilter(x -> x.1 > 0, arrayMap((p, x, k) -> if(x < p, (k, p), (toUInt32(0), 0.)), P, cv, N)) AS rs,
      arrayJoin(if(fingerprint = 0, [((toUInt32(0), toInt64(0), 0.), (toUInt32(0), toInt64(0), 0.), grid_n)], arrayFilter(x -> x.1.1 > 0 AND x.2.1 > x.1.1, arrayZip(
        arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), ft, arrayPushFront(arrayPopBack(e.6), toUInt32(0)), e.6)),
                    arrayWithConstant(grid_n - e.6[-1], (toUInt32(0), toInt64(0), 0.))),
        arrayConcat(arrayWithConstant(e.5[1], (toUInt32(0), toInt64(0), 0.)),
                    arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), lt, e.5, arrayPushBack(arrayPopFront(e.5), toUInt32(grid_n))))),
        range(grid_n))))) AS st
      FROM (
      SELECT fingerprint, built, e,
      arrayFirstIndex(y -> NOT isNaN(y), e.3) AS s,
      arrayCumSum(arrayMap((y, x, i) -> if(i < s, 0., if(i = s, y, x)), e.3, e.4, arrayEnumerate(e.3))) AS c,
      arrayMap((y, x) -> if(isNaN(y), y, x), e.3, c) AS cv,
      arrayMap((y, x, i, p, inc) -> if(isNaN(y), x, if(i = s, y - inc, p)), e.3, cv, arrayEnumerate(cv), arrayPushFront(arrayPopBack(c), 0.), e.4) AS P
      FROM (
SELECT fingerprint, e, built FROM (
SELECT fingerprint, e, ifNull(max(b0) OVER (), toInt64(1797473220000)) AS built FROM (
SELECT fingerprint, arraySort(groupArrayIf((t_end, t_last, last, inc,
    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),
    toUInt32(if(t_end <= grid_start - 720000, 0, least(intDiv(t_end - (grid_start - 720000) + grid_step - 1, grid_step), grid_n)))), t_last > 0)) AS e,
  if(length(maxMapIf([shard], [t_end], fingerprint = 0).1) < 2, toInt64(1797473220000), arrayMin(maxMapIf([shard], [t_end], fingerprint = 0).2)) AS b0
FROM (
  SELECT fingerprint, t_end, t_last, last, inc, toUInt32(_shard_num) AS shard
  FROM metric_samples_720s_dist
  WHERE kind = 0 AND org_id = 't2' AND t_end > 1797473220000 AND t_end <= 1797647040000 AND fingerprint IN (SELECT fp FROM ids_rhs) AND hist_n = 0
     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1797473220000 AND t_last < 1797647040000 AND hist_n = 0
)
GROUP BY fingerprint
)
)
WHERE fingerprint = 0 OR notEmpty(e)
      )
      )
    )
  )
  WHERE gi = grid_n OR grid_start + gi * grid_step <= built
)
    ) AS r ON r.fingerprint = p.rfp AND r.gi = l.gi
    WHERE (l.gi = grid_n OR r.gi = grid_n) OR p.rank != 0 AND r.fingerprint = p.rfp
  )
  GROUP BY gid, gi
)
)
UNION ALL
SELECT CAST([('', '')], 'Array(Tuple(String, String))') AS gid, toUInt32(0) AS gi,
  toFloat64((SELECT count() FROM metric_hist_samples_dist WHERE org_id = 't2' AND ((unix_milli > 1797473220000 AND unix_milli <= 1797647040000 AND fingerprint IN (SELECT fp FROM ids_lhs)) OR (unix_milli > 1797473220000 AND unix_milli <= 1797647040000 AND fingerprint IN (SELECT fp FROM ids_rhs))))) AS agg
UNION ALL
SELECT CAST([('', 'hist_n')], 'Array(Tuple(String, String))') AS gid, toUInt32(0) AS gi, toFloat64(hist_n) AS agg
ORDER BY gid, gi
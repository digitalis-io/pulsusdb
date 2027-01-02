(SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h
FROM metric_samples
WHERE org_id = '' AND unix_milli > 1699999760000 AND unix_milli <= 1700000060000
  AND fingerprint IN ('77')
ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value))
UNION ALL
(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')]
FROM metric_hist_samples AS hs
WHERE hs.org_id = '' AND hs.unix_milli > 1699999760000 AND hs.unix_milli <= 1700000060000
  AND hs.fingerprint IN ('77')
ORDER BY hs.fingerprint, hs.unix_milli);

(SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h
FROM metric_samples
WHERE org_id = '' AND unix_milli > 1699999700000 AND unix_milli <= 1700000060000
  AND fingerprint IN ('77')
ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value))
UNION ALL
(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')]
FROM metric_hist_samples AS hs
WHERE hs.org_id = '' AND hs.unix_milli > 1699999700000 AND hs.unix_milli <= 1700000060000
  AND hs.fingerprint IN ('77')
ORDER BY hs.fingerprint, hs.unix_milli);

WITH 1700000060000 AS grid_start, 1 AS grid_step, 1 AS grid_n,
  (SELECT arraySort(groupArray((rank, fp, toUInt32(labels)))) FROM ids_lhs) AS series,
  series.2 AS series_ids,
  series.3 AS grouped
SELECT g AS sn, arraySort(groupArray((gi, agg))) AS points
FROM (
SELECT g, gi,
  arrayCumSum(arrayPushFront(vs, 0.)) AS t,
  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,
  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),
           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,
  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS own,
  if(gi >= grid_n, 1., own) AS agg
FROM (
  SELECT grouped[num] AS g, step AS gi, arraySort((x, r) -> r, groupArray(v), groupArray(ord)) AS vs
  FROM (
SELECT if(is_hist, 0, sn) AS num, y AS v,
  arrayJoin(if(is_hist, [toUInt32(grid_n + 1)], range(from_step, to_step))) AS step,
  toUInt64(sn) AS ord
FROM (
SELECT *, toUInt32(least(grid_n, intDiv(greatest(ts, grid_start) - grid_start + grid_step - 1, grid_step))) AS from_step, toUInt32(least(grid_n, intDiv(greatest(cover_end, grid_start) - grid_start + grid_step - 1, grid_step))) AS to_step
FROM (
SELECT transform(fingerprint, series_ids, arrayEnumerate(series_ids), toUInt32(0)) AS sn, last.1 AS ts, last.2 AS y, last.3 AS stale, last.4 AS is_hist, ts + 300000 AS cover_end
FROM (
SELECT fingerprint, argMax((ts, y, stale, is_hist), bitShiftLeft(toUInt128(ts), 65) + bitShiftLeft(toUInt128(is_hist), 64) + toUInt128(reinterpretAsUInt64(y))) AS last
FROM (
SELECT fingerprint, unix_milli AS ts, value AS y, toUInt8(0) AS is_hist, reinterpretAsUInt64(value) = 9218868437227405314 AS stale
FROM metric_samples
WHERE org_id = '' AND unix_milli > 1699999760000 AND unix_milli <= 1700000060000 AND fingerprint IN (SELECT fp FROM ids_lhs)
UNION ALL
SELECT fingerprint, unix_milli AS ts, 0. AS y, toUInt8(1) AS is_hist, reinterpretAsUInt64(sum) = 9218868437227405314 AS stale
FROM metric_hist_samples
WHERE org_id = '' AND unix_milli > 1699999760000 AND unix_milli <= 1700000060000 AND fingerprint IN (SELECT fp FROM ids_lhs)
)
GROUP BY fingerprint
)
)
WHERE NOT stale AND from_step < to_step
)
  )
  GROUP BY g, gi
)
)
GROUP BY g

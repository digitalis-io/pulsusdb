(SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h
FROM metric_samples_dist
WHERE org_id = '' AND unix_milli > 1796216100000 AND unix_milli <= 1796302800000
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
        AND metric_name = 'http_requests_total'
        AND JSONExtractString(labels, 'pod') = 'checkout-web-0'
    ))) AS fingerprint
  )
  )
ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value))
UNION ALL
(SELECT toUInt8(1), hs.fingerprint AS fingerprint, hs.unix_milli AS t, 0., [CAST((hs.schema, hs.zero_threshold, hs.zero_count, hs.count, hs.sum, hs.pos_span_offsets, hs.pos_span_lengths, hs.pos_bucket_deltas, hs.neg_span_offsets, hs.neg_span_lengths, hs.neg_bucket_deltas, hs.custom_values, hs.counter_reset_hint), 'Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)')]
FROM metric_hist_samples_dist AS hs
WHERE hs.org_id = '' AND hs.unix_milli > 1796216100000 AND hs.unix_milli <= 1796302800000
  AND hs.fingerprint IN (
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
        AND metric_name = 'http_requests_total'
        AND JSONExtractString(labels, 'pod') = 'checkout-web-0'
    ))) AS fingerprint
  )
  )
ORDER BY hs.fingerprint, hs.unix_milli)

SELECT by, arraySort(groupArray((step, origins, passed_on))) AS steps
FROM (
WITH cityHash64(trace_id, span_id) IN (
SELECT arrayJoin(arrayConcat(if(parent_span_id != toFixedString('', 8) AND parent_span_id != span_id, [cityHash64(trace_id, parent_span_id)], []),
       if(kind = 2, [cityHash64(trace_id, span_id, 'server')], [])))
FROM error_spans_dist
WHERE org_id = '' AND start_ns >= 1699999980000000000 AND start_ns < 1700011140000000000
  AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1699999980000000000, 300000000000) AND intDiv(1700011139999999999, 300000000000)
  AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2023-11-14') AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2023-11-15')
) OR (kind = 3 AND cityHash64(trace_id, span_id, 'server') IN (
SELECT arrayJoin(arrayConcat(if(parent_span_id != toFixedString('', 8) AND parent_span_id != span_id, [cityHash64(trace_id, parent_span_id)], []),
       if(kind = 2, [cityHash64(trace_id, span_id, 'server')], [])))
FROM error_spans_dist
WHERE org_id = '' AND start_ns >= 1699999980000000000 AND start_ns < 1700011140000000000
  AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1699999980000000000, 300000000000) AND intDiv(1700011139999999999, 300000000000)
  AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2023-11-14') AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2023-11-15')
)) AS passed
SELECT [['unspecified', 'internal', 'server', 'client', 'producer', 'consumer'][kind + 1], service, name] AS by, intDiv(start_ns, 420000000000) * 420000 AS step, countIf(NOT passed) AS origins, countIf(passed) AS passed_on
FROM error_spans_dist FINAL
WHERE org_id = '' AND start_ns >= 1699999980000000000 AND start_ns < 1700010840000000000
  AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1699999980000000000, 300000000000) AND intDiv(1700010839999999999, 300000000000)
  AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2023-11-14') AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2023-11-15')
GROUP BY by, step
)
GROUP BY by
ORDER BY sum(origins) DESC, sum(passed_on) DESC, by ASC
LIMIT 1001

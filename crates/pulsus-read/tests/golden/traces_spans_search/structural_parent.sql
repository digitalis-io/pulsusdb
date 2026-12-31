-- case: structural_parent
-- q: { status = error } < { status = error } limit=20 spss=3
WITH (SELECT (groupArray(trace_id), groupArray(keys))
      FROM (SELECT trace_id, maxIf(start_ns, s0) AS last, groupUniqArray(intDiv(start_ns, 300000000000)) AS keys
FROM (SELECT *, (true) AS s0 FROM spans
WHERE org_id = '' AND start_ns >= 1790084801000000000 AND start_ns < 1790095601000000000
  AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1790084801000000000, 300000000000) AND intDiv(1790095600999999999, 300000000000)
  AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2026-09-22') AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2026-09-22')
  AND (((status_code = 2) AND ((trace_id, span_id) IN (SELECT trace_id, parent_span_id FROM spans WHERE org_id = '' AND start_ns >= 1790084801000000000 AND start_ns < 1790095601000000000 AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1790084801000000000, 300000000000) AND intDiv(1790095600999999999, 300000000000) AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2026-09-22') AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2026-09-22') AND ((status_code = 2)) AND parent_span_id != toFixedString('', 8) AND parent_span_id != span_id))))
LIMIT 1 BY trace_id, start_ns, span_id, kind)
GROUP BY trace_id
HAVING countIf(s0) > 0
ORDER BY last DESC, trace_id ASC
LIMIT 20)) AS top
SELECT m.trace_id AS trace_id, t.root_service AS root_service, t.root_name AS root_name,
       t.start_ns AS start_ns, t.end_ns - t.start_ns AS duration_ns,
       m.last AS last, m.matched AS matched, m.spans AS spans
FROM (SELECT trace_id, maxIf(start_ns, s0) AS last, countIf(s0) AS matched,
arraySlice(arraySort(x -> (x.2, x.1), groupArrayIf((span_id, start_ns, duration_ns, service, proj), s0)), 1, 3) AS spans
FROM (SELECT *, (arrayFilter(x -> x.1 != 0, [multiIf(status_code = 2, (1, if(length(multiIf(status_code = 1, 'ok', status_code = 2, 'error', 'unset')) <= 8192, multiIf(status_code = 1, 'ok', status_code = 2, 'error', 'unset'), substringUTF8(multiIf(status_code = 1, 'ok', status_code = 2, 'error', 'unset'), 1, 2048)), 'String'), status_code = 2, (1, if(length(multiIf(status_code = 1, 'ok', status_code = 2, 'error', 'unset')) <= 8192, multiIf(status_code = 1, 'ok', status_code = 2, 'error', 'unset'), substringUTF8(multiIf(status_code = 1, 'ok', status_code = 2, 'error', 'unset'), 1, 2048)), 'String'), (0, '', ''))])) AS proj, (true) AS s0 FROM spans
WHERE org_id = '' AND (intDiv(start_ns, 300000000000), trace_id) IN
(SELECT arrayJoin(arrayFlatten(arrayMap((t, ks) -> arrayMap(k -> (k, t), ks), top.1, top.2))))
  AND start_ns >= 1790084801000000000 AND start_ns < 1790095601000000000
  AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1790084801000000000, 300000000000) AND intDiv(1790095600999999999, 300000000000)
  AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2026-09-22') AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2026-09-22')
  AND (((status_code = 2) AND ((trace_id, span_id) IN (SELECT trace_id, parent_span_id FROM spans WHERE org_id = '' AND trace_id IN (SELECT arrayJoin(top.1)) AND start_ns >= 1790084801000000000 AND start_ns < 1790095601000000000 AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1790084801000000000, 300000000000) AND intDiv(1790095600999999999, 300000000000) AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2026-09-22') AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2026-09-22') AND ((status_code = 2)) AND parent_span_id != toFixedString('', 8) AND parent_span_id != span_id))))
LIMIT 1 BY trace_id, start_ns, span_id, kind)
GROUP BY trace_id) AS m
LEFT JOIN (SELECT trace_id, min(start_ns) AS start_ns, max(end_ns) AS end_ns,
                  min(root) AS r, if(r.1 = 0, if(length(r.4) <= 8192, r.4, substringUTF8(r.4, 1, 2048)), '') AS root_service, if(r.1 = 0, if(length(r.5) <= 8192, r.5, substringUTF8(r.5, 1, 2048)), '') AS root_name
           FROM traces
           WHERE org_id = '' AND trace_id IN (SELECT arrayJoin(top.1))
           GROUP BY trace_id) AS t USING trace_id
ORDER BY last DESC, trace_id ASC

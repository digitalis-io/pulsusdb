-- case: clustered_step_7m
-- target: cluster c1, database pulsus

SELECT client, server, conn_type,
       arraySort(x -> x.1, groupArray((step, calls, failed, quantiles_ns))) AS steps
FROM (
SELECT client, server, conn_type, step, sum(calls) AS calls, sum(failed) AS failed,
       CAST(quantilesTDigestMerge(0.5, 0.95, 0.99)(q) AS Array(Float64)) AS quantiles_ns
FROM cluster('c1', view(
WITH (SELECT groupArray((s, h, m)) FROM (SELECT s, h, arraySort(groupArray(minute)) AS m
      FROM cluster('c1', view(SELECT shardNum() AS s, hostName() AS h, minute
                               FROM pulsus.service_edges FINAL WHERE org_id = '' AND conn_type = ''))
      GROUP BY s, h)) AS mall,
     arrayFirst(x -> x.1 = shardNum() AND x.2 = hostName(), mall).3 AS ms,
     ms[1] AS first,
     ms[arrayFirstIndex(i -> i = length(ms) OR ms[i + 1] - ms[i] != 300, arrayEnumerate(ms))] AS last,
     greatest(1699999980000000000, toInt64(toUnixTimestamp(first)) * 1000000000 - 240000000000) AS A,
     least(1700010840000000000, toInt64(toUnixTimestamp(last)) * 1000000000 + 60000000000) AS B,
     if(A < B, if(A > 1699999980000000000, A + 60000000000, 1699999980000000000), 1700010840000000000) AS h1,
     if(A < B, if(B < 1700010840000000000, B - 60000000000, 1700010840000000000), 1700010840000000000) AS t0
SELECT client, server, conn_type, calls, failed, q, intDiv(toInt64(toUnixTimestamp(minute)) * 1000000000, 420000000000) * 420000 AS step
FROM pulsus.service_edges FINAL
WHERE org_id = '' AND conn_type IN ('rpc', 'messaging')
  AND minute >= toDateTime(intDiv(A, 1000000000), 'UTC') AND minute < toDateTime(intDiv(B, 1000000000), 'UTC')
  AND client_minute >= toDateTime(intDiv(A, 1000000000), 'UTC') AND client_minute < toDateTime(intDiv(B, 1000000000), 'UTC')
UNION ALL
SELECT c.1 AS client, s.2 AS server, if(c.3 = 3, 'rpc', 'messaging') AS conn_type,
       count() AS calls, countIf(s.3 = 2 OR c.2 = 2) AS failed,
       quantilesTDigestState(0.5, 0.95, 0.99)(s.4) AS q, intDiv(s.6, 420000000000) * 420000 AS step
FROM (SELECT trace_id,
             if(kind IN (3, 4) OR attrs.`zipkin%2Eshared`.:String = 'true', span_id, parent_span_id) AS k,
             anyIf((service, status_code, kind, start_ns), kind IN (3, 4)) AS c,
             countIf(kind IN (3, 4)) AS nc,
             groupArrayIf((span_id, service, status_code, duration_ns, kind, start_ns), kind IN (2, 5)) AS ss
      FROM pulsus.spans
      WHERE org_id = '' AND ((start_ns >= 1699999980000000000 AND start_ns < h1
              AND intDiv(start_ns, 300000000000) >= 5666666 AND intDiv(start_ns, 300000000000) <= intDiv(h1 - 1, 300000000000))
          OR (start_ns >= t0 AND start_ns < 1700010840000000000
              AND intDiv(start_ns, 300000000000) >= intDiv(t0, 300000000000) AND intDiv(start_ns, 300000000000) <= 5666702))
        AND kind IN (2, 3, 4, 5)
      GROUP BY trace_id, k
      HAVING nc > 0)
ARRAY JOIN arrayDistinct(ss) AS s
WHERE ((c.3 = 3 AND s.5 = 2) OR (c.3 = 4 AND s.5 = 5))
  AND NOT (s.6 >= A AND s.6 < B AND c.4 >= A AND c.4 < B)
GROUP BY client, server, conn_type, step
))
GROUP BY client, server, conn_type, step
)
GROUP BY client, server, conn_type
ORDER BY sum(calls) DESC, client ASC, server ASC, conn_type ASC
LIMIT 1001

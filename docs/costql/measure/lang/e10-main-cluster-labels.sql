SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels
FROM (
  SELECT fingerprint, metric_name AS name, labels AS label_text
  FROM metric_labels_dist
  WHERE org_id = ''
    AND metric_name IN ('http_requests_total')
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
)
GROUP BY fingerprint
ORDER BY metric_name, fingerprint

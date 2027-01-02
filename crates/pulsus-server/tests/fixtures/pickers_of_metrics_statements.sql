SELECT DISTINCT key
FROM metric_label_index
WHERE org_id = 't0'
  AND fingerprint IN (
    SELECT fingerprint
    FROM metric_series
    WHERE org_id = 't0'
      AND day BETWEEN '0-0-0' AND '0-0-0'
      AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
  )
ORDER BY key;

SELECT DISTINCT metric_name
FROM metric_series
WHERE org_id = 't0'
  AND day BETWEEN '0-0-0' AND '0-0-0'
  AND 0 * match('', '(?-s)^(?:(?i).*cost.*)$') = 0
  AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
  AND fingerprint IN (
    SELECT fingerprint
    FROM metric_labels
    WHERE org_id = 't0'
      AND match(metric_name, '(?-s)^(?:(?i).*cost.*)$')
  )
ORDER BY metric_name
LIMIT 0;

SELECT DISTINCT metric_name
FROM metric_series
WHERE org_id = 't0'
  AND day BETWEEN '0-0-0' AND '0-0-0'
  AND 0 * match('', '(?-s)^(?:.*cost.*)$') = 0
  AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
  AND fingerprint IN (
    SELECT fingerprint
    FROM metric_labels
    WHERE org_id = 't0'
      AND match(metric_name, '(?-s)^(?:.*cost.*)$')
  )
ORDER BY metric_name
LIMIT 0;

SELECT DISTINCT metric_name
FROM metric_series
WHERE org_id = 't0'
  AND day BETWEEN '0-0-0' AND '0-0-0'
  AND 0 * match('', '(?-s)^(?:.*cost.*.*)$') = 0
  AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
  AND fingerprint IN (
    SELECT fingerprint
    FROM metric_labels
    WHERE org_id = 't0'
      AND match(metric_name, '(?-s)^(?:.*cost.*.*)$')
  )
ORDER BY metric_name
LIMIT 0;

SELECT DISTINCT metric_name
FROM metric_series
WHERE org_id = 't0'
  AND day BETWEEN '0-0-0' AND '0-0-0'
  AND 0 * match('', '(?-s)^(?:.*costql:effective.*)$') = 0
  AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
  AND fingerprint IN (
    SELECT fingerprint
    FROM metric_labels
    WHERE org_id = 't0'
      AND match(metric_name, '(?-s)^(?:.*costql:effective.*)$')
  )
ORDER BY metric_name
LIMIT 0;

SELECT DISTINCT metric_name
FROM metric_series
WHERE org_id = 't0'
  AND day BETWEEN '0-0-0' AND '0-0-0'
  AND 0 * match('', '(?-s)^(?:costql:effective|costql:billed)$') = 0
  AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
  AND fingerprint IN (
    SELECT fingerprint
    FROM metric_labels
    WHERE org_id = 't0'
      AND match(metric_name, '(?-s)^(?:costql:effective|costql:billed)$')
  )
ORDER BY metric_name
LIMIT 0;

SELECT DISTINCT metric_name
FROM metric_series
WHERE org_id = 't0'
  AND day BETWEEN '0-0-0' AND '0-0-0'
  AND 0 * match('', '(?-s)^(?:costql:effective|up)$') = 0
  AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
  AND fingerprint IN (
    SELECT fingerprint
    FROM metric_labels
    WHERE org_id = 't0'
      AND match(metric_name, '(?-s)^(?:costql:effective|up)$')
  )
ORDER BY metric_name
LIMIT 0;

SELECT DISTINCT metric_name
FROM metric_series
WHERE org_id = 't0'
  AND day BETWEEN '0-0-0' AND '0-0-0'
  AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
ORDER BY metric_name;

SELECT DISTINCT value
FROM metric_label_index
WHERE org_id = 't0'
  AND key = 'job'
  AND fingerprint IN (
    SELECT fingerprint
    FROM metric_series
    WHERE org_id = 't0'
      AND day BETWEEN '0-0-0' AND '0-0-0'
      AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
  )
ORDER BY value;

SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels
FROM (
  SELECT fingerprint, metric_name AS name, labels AS label_text
  FROM metric_labels
  WHERE org_id = 't0'
    AND metric_name = 'up'
    AND fingerprint IN (
      SELECT fingerprint
      FROM metric_series
      WHERE org_id = 't0'
        AND day BETWEEN '0-0-0' AND '0-0-0'
        AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
        AND fingerprint IN (
          SELECT fingerprint
          FROM metric_labels
          WHERE org_id = 't0'
            AND metric_name = 'up'
        )
    )
)
GROUP BY fingerprint
ORDER BY metric_name, fingerprint;

SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels
FROM (
  SELECT fingerprint, metric_name AS name, labels AS label_text
  FROM metric_labels
  WHERE org_id = 't0'
    AND metric_name IN ('up')
    AND fingerprint IN (
      SELECT fingerprint
      FROM metric_series
      WHERE org_id = 't0'
        AND day BETWEEN '0-0-0' AND '0-0-0'
        AND bitAnd(hours, multiIf(day = '0-0-0' AND day = '0-0-0', 0, day = '0-0-0', 0, day = '0-0-0', 0, 0)) != 0
        AND fingerprint IN (
          SELECT fingerprint
          FROM metric_labels
          WHERE org_id = 't0'
            AND metric_name IN ('up')
        )
    )
)
GROUP BY fingerprint
ORDER BY metric_name, fingerprint;

SELECT metric_name, metric_type, help, unit
FROM metric_metadata
WHERE org_id = 't0'
  AND metric_name IN (SELECT metric_name FROM metric_metadata WHERE org_id = 't0' GROUP BY metric_name ORDER BY metric_name LIMIT 0)
GROUP BY metric_name, metric_type, help, unit
ORDER BY metric_name, metric_type, help, unit;

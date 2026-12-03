"""langsql.py: the reference rendering of tid-language.md's statements. statements() returns {label: text};
the document shows these texts, and run_language.py runs them as the document writes them."""
import re
DDL = open(__import__('os').path.dirname(__file__) + '/../../tid-ingest.md').read()
cols = re.findall(r'^    ([A-Z][A-Za-z]+) (LowCardinality\((?:Nullable\()?String\)?\)|(?:Nullable\()?String\)?)', DDL, re.M)
JSONCOLS = {'AllocatedMethodDetails', 'CommitmentProgramEligibilityDetails', 'ContractApplied', 'SkuPriceDetails'}
STRLABELS = sorted({c for c, _ in cols if c not in JSONCOLS and c != 'ServiceProviderName'})
SHARE = ("c.{amt} * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)"
         "\n             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0)")
PERIOD = "c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))"
OPEN = "groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W})"
MAP = ("SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule\n"
       "             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId")
TEL = "if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)"
def lab(n):
    if n in STRLABELS: return f"ifNull(toString(c.{n}), '')"
    if n == 'ServiceProviderName': return "toString(c.service_provider_name)"
    if n in ('BillingPeriodStart', 'BillingPeriodEnd'): return f"formatDateTime(c.{n}, '%Y-%m-%dT%H:%i:%SZ', 'UTC')"
    if n == 'cost_source': return "toString(c.cost_source)"
    if n == 'map_rule': return "ifNull(m.chosen_rule, '')"
    return f"multiIf(mapContains({TEL}, '{n}'), {TEL}['{n}'], mapContains(c.x_columns, '{n}'), c.x_columns['{n}'], c.Tags['{n}'])"
def gid(names):
    return "arraySort(arrayFilter(x -> x.2 != '', [" + ', '.join(f"('{n}', {lab(n)})" for n in sorted(names)) + "]))"
def fullset():
    focus = ', '.join(f"'{n}', {lab(n)}" for n in STRLABELS + ['ServiceProviderName', 'BillingPeriodStart', 'BillingPeriodEnd', 'cost_source', 'map_rule'])
    return ("arraySort(arrayFilter(x -> x.2 != '', arrayZip(mapKeys(lset), mapValues(lset))))", f"mapUpdate(mapUpdate(mapUpdate(c.Tags, c.x_columns), {TEL}), map({focus}))")
def leaf(i, amt, sources, where, grouping, kind='sum', join=False, period='calendar'):
    """One leaf part over a period ({S}, {E}). grouping: label names (sum, group); kind series: the whole label set."""
    share = SHARE.replace('{amt}', amt) if period == 'calendar' else f'c.{amt}'
    pw = PERIOD if period == 'calendar' else "c.BillingPeriodStart >= {S} AND c.BillingPeriodStart < {E}"
    src = ', '.join(f"'{x}'" for x in sources)
    if kind == 'series':
        g, lset = fullset()
        return (f"SELECT toUInt16({i}) AS leaf,\n       {g} AS gid,\n       toUInt32(0) AS gi,\n       toFloat64(sum(part)) AS agg,\n       groupUniqArrayIf(op.1, op.2) AS open\n"
                f"FROM (\n  SELECT {lset} AS lset,\n         {share} AS part,\n         ((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {{W}}) AS op\n"
                f"  FROM {{{{db}}}}.cost_usage AS c\n  LEFT JOIN ({MAP}) AS m ON c.ResourceId = m.ResourceId\n"
                f"  WHERE c.org_id = {{t}} AND c.cost_source IN ({src}){where}\n    AND {pw}\n)\nGROUP BY gid, gi")
    agg = "toFloat64(1)" if kind == 'group' else f"toFloat64(sum({share}))"
    frm = "{{db}}.cost_usage AS c" + (f"\nLEFT JOIN ({MAP}) AS m ON c.ResourceId = m.ResourceId" if join else '')
    return (f"SELECT toUInt16({i}) AS leaf,\n       {gid(grouping)} AS gid,\n       toUInt32(0) AS gi,\n       {agg} AS agg,\n       {OPEN} AS open\n"
            f"FROM {frm}\nWHERE c.org_id = {{t}} AND c.cost_source IN ({src}){where}\n  AND {pw}\nGROUP BY gid, gi")
def estimate(i, grouping, kind='sum', where=''):
    agg = "toFloat64(1)" if kind == 'group' else "toFloat64(sum(part))"
    return f"""SELECT toUInt16({i}) AS leaf, gid, gi, {agg} AS agg, groupUniqArray(op) AS open
FROM (
  SELECT {gid(grouping).replace("toString(c.cost_source)", "'estimated'").replace('c.', 'r.')} AS gid, toUInt32(0) AS gi,
         r.EffectiveCost * toDecimal64(least(h + 3600, {{E}}) - greatest(h, {{S}}), 0) / toDecimal64(dateDiff('second', r.ChargePeriodStart, r.ChargePeriodEnd), 0) AS part,
         (toString(r.source_provider), toYYYYMM(r.BillingPeriodStart)) AS op
  FROM (
    SELECT c.*, a.active AS active
    FROM {{{{db}}}}.cost_usage AS c
    INNER JOIN (SELECT ResourceId, max(ChargePeriodEnd) AS last_end FROM {{{{db}}}}.cost_usage
                WHERE org_id = {{t}} AND cost_source = 'billed' AND BillingPeriodEnd > {{W}}
                GROUP BY ResourceId) AS e ON c.ResourceId = e.ResourceId
    INNER JOIN (SELECT p.ResourceId AS ResourceId, groupUniqArray(toDateTime(s.day, 'UTC') + toIntervalHour(bit)) AS active
                FROM (SELECT fingerprint, day, hours FROM {{{{db}}}}.metric_series{{dist}}
                      WHERE org_id = {{t}} AND day >= toDate({{S}})
                        AND fingerprint IN (SELECT arrayJoin(map_fps) FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{{{db}}}}.cost_resource_map FINAL WHERE org_id = {{t}} AND deleted = 0 GROUP BY ResourceId))) AS s
                INNER JOIN (SELECT ResourceId, arrayJoin(map_fps) AS fp FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{{{db}}}}.cost_resource_map FINAL WHERE org_id = {{t}} AND deleted = 0 GROUP BY ResourceId)) AS p ON s.fingerprint = p.fp
                ARRAY JOIN range(24) AS bit
                WHERE bitTest(s.hours, bit)
                GROUP BY ResourceId) AS a ON c.ResourceId = a.ResourceId
    WHERE c.org_id = {{t}} AND c.cost_source = 'billed' AND c.BillingPeriodEnd > {{W}}
      AND c.ChargePeriodEnd = e.last_end AND c.ChargePeriodEnd > c.ChargePeriodStart{where}
  ) AS r
  ARRAY JOIN arrayFilter(x -> x >= r.ChargePeriodEnd AND x + 3600 <= least(r.BillingPeriodEnd, {{W}}) AND x < {{E}} AND x + 3600 > {{S}}, r.active) AS h
)
GROUP BY gid, gi"""
def rng(i, amt, sources, where, grouping, join=False):
    return f"""SELECT toUInt16({i}) AS leaf, gid, gi, toFloat64(sum(part)) AS agg, groupUniqArrayIf(op.1, op.2) AS open
FROM (
  SELECT {gid(grouping)} AS gid,
         toInt64(toUnixTimestamp(c.ChargePeriodStart)) AS cs, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) AS ce,
         arrayJoin(range(toUInt32(greatest(0, toInt64(floor((cs - {{gs}}) / {{step}})))),
                         toUInt32(least({{n}}, greatest(0, toInt64(ceil((ce + {{r}} - {{gs}}) / {{step}}))))))) AS gi,
         {{gs}} + gi * {{step}} AS t,
         if(ce = cs, toInt64(cs > t - {{r}} AND cs <= t), least(ce, t) - greatest(cs, t - {{r}})) AS overlap,
         c.{amt} * toDecimal64(overlap, 0) / toDecimal64(if(ce = cs, 1, ce - cs), 0) AS part,
         ((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {{W}}) AS op
  FROM {{{{db}}}}.cost_usage AS c{(chr(10) + '  LEFT JOIN (' + MAP + ') AS m ON c.ResourceId = m.ResourceId') if join else ''}
  WHERE c.org_id = {{t}} AND c.cost_source IN ({', '.join(repr(s) for s in sources)}){where}
    AND c.ChargePeriodStart <= toDateTime({{gs}} + ({{n}} - 1) * {{step}}, 'UTC') AND c.ChargePeriodEnd >= toDateTime({{gs}} - {{r}}, 'UTC')
)
WHERE overlap > 0
GROUP BY gid, gi"""

EMPTY_OPEN = "CAST([], 'Array(Tuple(String, UInt32))')"
def union(cost, metric_placeholder):
    return (f"SELECT toUInt8(0) AS part, leaf, gid, gi, agg, open FROM (\n{cost}\n)\nUNION ALL\n"
            f"SELECT toUInt8(1) AS part, toUInt16(0) AS leaf, gid, gi, agg, {EMPTY_OPEN} AS open FROM (\n{metric_placeholder}\n)")
H = "Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))"
def padded(cost, samples_ph, labels_ph):
    none = "CAST(NULL, 'Nullable(Float64)')"; eg = "CAST([], 'Array(Tuple(String, String))')"
    return (f"SELECT toUInt8(0) AS part, leaf, gid, gi, agg, open, toUInt8(0) AS arm, toUInt128(0) AS fingerprint, toInt64(0) AS t, toFloat64(0) AS v, CAST([], '{H}') AS h, '' AS metric_name, '' AS labels\nFROM (\n{cost}\n)\n"
            f"UNION ALL\nSELECT toUInt8(1), toUInt16(0), {eg}, toUInt32(0), {none}, {EMPTY_OPEN}, arm, fingerprint, t, v, h, '', ''\nFROM (\n{samples_ph}\n)\n"
            f"UNION ALL\nSELECT toUInt8(2), toUInt16(0), {eg}, toUInt32(0), {none}, {EMPTY_OPEN}, toUInt8(0), fingerprint, toInt64(0), toFloat64(0), CAST([], '{H}'), metric_name, labels\nFROM (\n{labels_ph}\n)")
def metric_only(samples_ph, labels_ph):
    return (f"SELECT toUInt8(1) AS part, arm, fingerprint, t, v, h, '' AS metric_name, '' AS labels\nFROM (\n{samples_ph}\n)\n"
            f"UNION ALL\nSELECT toUInt8(2), toUInt8(0), fingerprint, toInt64(0), toFloat64(0), CAST([], '{H}'), metric_name, labels\nFROM (\n{labels_ph}\n)")
def statements():
    S = {}
    S['L1'] = leaf(0, 'EffectiveCost', ['billed'], "\n  AND c.ServiceName = 'Virtual Machines'", ['BillingCurrency', 'RegionId', 'cost_source'])
    S['L2'] = leaf(0, 'BilledCost', ['billed'], '', ['BillingAccountId', 'BillingCurrency', 'cost_source'], period='billing')
    S['L3'] = leaf(0, 'ListCost', ['billed'], '', ['BillingCurrency', 'cost_source']) + '\nUNION ALL\n' + leaf(1, 'EffectiveCost', ['billed'], '', ['BillingCurrency', 'cost_source'])
    S['L4'] = rng(0, 'EffectiveCost', ['billed'], '', ['BillingCurrency', 'ServiceName', 'cost_source'])
    S['L5'] = leaf(0, 'EffectiveCost', ['billed'], '', ['BillingCurrency', 'cost_source']) + '\nUNION ALL\n' + estimate(0, ['BillingCurrency', 'cost_source'])
    S['L6'] = leaf(0, 'EffectiveCost', ['allocated'], '', ['BillingCurrency', 'cost_source', 'namespace', 'workload'], join=True)
    S['L9'] = leaf(0, 'EffectiveCost', ['billed'], "\n  AND ifNull(m.chosen_rule, '') = ''", ['BillingCurrency', 'ResourceId', 'ServiceName', 'cost_source'], join=True)
    S['L10'] = leaf(0, 'EffectiveCost', ['allocated'], f"\n  AND {lab('namespace')} = 'checkout'", None, kind='series')
    S['L11'] = leaf(0, 'EffectiveCost', ['allocated'], f"\n  AND {lab('namespace')} = 'checkout' AND {lab('workload')} = 'checkout-api' AND {lab('node')} = 'n1'", ['BillingCurrency', 'cost_source', 'pod'], kind='group', join=True)
    S['L12'] = estimate(0, ['BillingCurrency', 'cost_source'], kind='group')
    S['L7'] = union(leaf(0, 'EffectiveCost', ['allocated'], f"\n  AND {lab('namespace')} = 'checkout'", ['BillingCurrency', 'cost_source'], join=True), '{metric part}')
    S['L8'] = union(rng(0, 'EffectiveCost', ['billed'], '', ['BillingCurrency', 'cost_source', 'node'], join=True), '{metric part}')
    S['L13'] = padded(leaf(0, 'EffectiveCost', ['allocated'], f"\n  AND {lab('namespace')} = 'checkout'", ['BillingCurrency', 'cost_source'], join=True), '{main samples}', '{main labels}')
    S['L14'] = leaf(0, 'EffectiveCost', ['allocated'], f"\n  AND {lab('namespace')} = 'checkout'", ['BillingCurrency', 'cost_source'], join=True)
    S['L15'] = rng(0, 'EffectiveCost', ['billed'], '', ['BillingCurrency', 'cost_source', 'node'], join=True)
    S['L16'] = metric_only('{main samples}', '{main labels}')
    return S

"""parsegen.py: the reference rendering of the design's parse statement (tid-ingest.md section 4), used to
write the statement the document shows and to parse the sample files. render(header, version, ...) returns
the statement for a file whose header is `header`."""
import os
here = os.path.dirname(os.path.abspath(__file__))
NULLABLE = {l.split()[0] for l in open(f'{here}/nullability.txt') if l.strip().endswith(' nullable')}
FOCUS = [l.strip() for l in open(f'{here}/focus-columns.txt') if l.strip()]
RULES = {}
for l in open(f'{here}/rules.txt'):
    v, col, m, nulls = l.split()
    RULES.setdefault(v, {})[col] = (m, nulls)
TIMES = {'BillingPeriodStart', 'BillingPeriodEnd', 'ChargePeriodStart', 'ChargePeriodEnd'}
COSTS = {'BilledCost', 'EffectiveCost', 'ListCost', 'ContractedCost'}
DECIMALS = COSTS | {'CommitmentDiscountQuantity', 'ConsumedQuantity', 'ContractedUnitPrice', 'ListUnitPrice', 'PricingCurrencyContractedUnitPrice', 'PricingCurrencyEffectiveCost', 'PricingCurrencyListUnitPrice', 'PricingQuantity'}
MAPS = {'Tags', 'AllocatedTags'}
def q(s): return "'" + s.replace('\\', '\\\\').replace("'", "\\'") + "'"
def c(col): return f"nullIf(nullIf(toString(`{col}`), ''), 'NULL')"
def expr(col):
    if col in TIMES: return f"assumeNotNull(parseDateTimeBestEffortOrNull({c(col)}, 'UTC'))"
    if col in DECIMALS: return f"toDecimal128OrNull({c(col)}, 12)"
    if col in MAPS: return (f"CAST(arrayMap(kv -> (kv.1, multiIf(startsWith(kv.2, '\"'), JSONExtractString(concat('[', kv.2, ']'), 1), kv.2 = 'null', '', kv.2)), "
                            f"JSONExtractKeysAndValuesRaw(ifNull({c(col)}, '{{}}'))), 'Map(String, String)')")
    if col in NULLABLE: return c(col)
    return f"ifNull({c(col)}, '')"
def checks(header, version):
    """The refusals: what the table cannot hold or a read cannot place."""
    out = []
    for col in ['BillingAccountId', 'BillingCurrency']:
        out.append(f"throwIf(isNull({c(col)}), {q(col + ' is missing')})")
    for col in sorted(TIMES):
        out.append(f"throwIf(isNull(parseDateTimeBestEffortOrNull({c(col)}, 'UTC')), {q(col + ' is missing or is not a date and time')})")
    for col in sorted(DECIMALS):
        if col in header:
            out.append(f"throwIf(isNotNull({c(col)}) AND isNull(toDecimal128OrNull({c(col)}, 12)), {q(col + ' is not a number')})")
    out.append("throwIf(parseDateTimeBestEffortOrNull(" + c('ChargePeriodEnd') + ", 'UTC') < parseDateTimeBestEffortOrNull(" + c('ChargePeriodStart') + ", 'UTC'), 'ChargePeriodEnd ends before it starts')")
    out.append("throwIf(parseDateTimeBestEffortOrNull(" + c('BillingPeriodEnd') + ", 'UTC') <= parseDateTimeBestEffortOrNull(" + c('BillingPeriodStart') + ", 'UTC'), 'BillingPeriodEnd ends before it starts')")
    return out
def version_rules(header, version):
    """(column, kind) the declared version makes non-null: 'missing' when Mandatory and absent, 'null' when supplied."""
    out = []
    for col, (m, nulls) in sorted(RULES.get(version, {}).items()):
        if nulls != 'False': continue
        if col in header: out.append((col, 'null'))
        elif m == 'M': out.append((col, 'missing'))
    return out
def violations(header, version, table, attempt):
    """The statement reporting, per column, how the attempt's rows break the declared version's non-null rules:
    the count of null rows, or 'missing' for a Mandatory column the file lacks."""
    pairs = []
    for col, kind in version_rules(header, version):
        if col in TIMES or col in ('BillingAccountId', 'BillingCurrency'): continue
        if kind == 'missing': pairs.append(f"{q(col)}, 'missing'")
        else:
            isnull = f"isNull({col})" if (col in NULLABLE or col in DECIMALS) else f"{col} = ''"
            pairs.append(f"{q(col)}, toString(countIf({isnull}))")
    if not pairs: return None
    return (f"SELECT org_id, source_provider, BillingAccountId, BillingPeriodStart,\n       mapFilter((k, v) -> v != '0', map(" + ', '.join(pairs) + "))\n"
            f"FROM {table}\nWHERE delivery_id = {q(attempt)}\nGROUP BY org_id, source_provider, BillingAccountId, BillingPeriodStart")
def render(header, version, table, attempt, provider, org_expr, source, scope_filter=None):
    missing = [col for col in ['BillingAccountId', 'BillingCurrency'] + sorted(TIMES) if col not in header]
    if missing: raise ValueError('absent: ' + ', '.join(missing))
    chk = checks(header, version)
    cols, vals = ['org_id', 'source_provider', 'focus_version', 'delivery_id', 'cost_source', 'received_at'], [org_expr, q(provider), q(version), q(attempt), "'billed'", 'now64(3)']
    for col in header:
        if col in FOCUS: cols.append(col); vals.append(expr(col))
    extra = [h for h in header if h not in FOCUS]
    cols.append('x_columns'); vals.append("mapFilter((k, v) -> v != '', map(" + ', '.join(f"{q(h)}, ifNull({c(h)}, '')" for h in extra) + "))" if extra else "map()")
    where = [f"{k} = 0" for k in chk]
    if scope_filter: where.append(scope_filter)
    return (f"INSERT INTO {table} ({', '.join(cols)})\nSELECT\n    " + ',\n    '.join(vals) +
            f"\nFROM {source}\nWHERE " + '\n  AND '.join(where) + ("\nFORMAT CSVWithNames" if source.startswith('input(') else ''))

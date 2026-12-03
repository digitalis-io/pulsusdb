"""run_alloc.py <tid-allocation.md> <out dir> single|cluster <ClickHouse endpoint> <PulsusDB endpoint>: runs every
labelled statement [An] and PromQL query [Pn] of the document as it writes them, placeholders filled, in database
ctidp, whose allocation metrics were pushed through the PulsusDB endpoint's /v1/metrics (node n1, pods a and b).
Allocates one billed hour from the PromQL answers and checks each answer against the hand-worked one. Writes
<out>/statements-<layout>.txt and <out>/answers-<layout>.txt, and removes its fixture rows at the end."""
import sys, re, json, time, urllib.request, urllib.parse
doc, out, layout, ep, pep = sys.argv[1:6]; CL = layout == 'cluster'; DB = 'ctidp'
text = open(doc).read(); STMT = {}
for blk in re.findall(r'```sql\n(.*?)```', text, re.S):
    m = re.match(r'-- \[(A\d+)\][^\n]*\n(.*)', blk, re.S)
    if m: STMT[m.group(1)] = m.group(2).strip().rstrip(';')
PQ = {m.group(1): m.group(2).replace('\\|', '|') for m in re.finditer(r'^\| (P\d+) \| `(.*)` \|$', text, re.M)}
LOG = open(f'{out}/statements-{layout}.txt', 'w'); ANS = open(f'{out}/answers-{layout}.txt', 'w'); RUN = set()
S = {'async_insert': '0', 'insert_deduplicate': '0', 'distributed_product_mode': 'local'}
import uuid
def http(sql, db=DB):
    try: return True, urllib.request.urlopen(ep + '/?' + urllib.parse.urlencode(dict(S, database=db, insert_deduplication_token=uuid.uuid4().hex) if sql.lstrip().startswith('INSERT') else dict(S, database=db)), sql.encode(), timeout=300).read().decode()
    except urllib.error.HTTPError as x: return False, x.read().decode()
def q(sql):
    ok, r = http(sql); assert ok, r[:400]; return r.strip()
def run(label, sub):
    s = STMT[label]
    for k, v in sub.items(): s = s.replace('{' + k + '}', v)
    s = s.replace('{{db}}', DB).replace('{dist}', '_dist' if CL else '')
    assert not re.findall(r'\{[a-z ]+\}', s), (label, re.findall(r'\{[a-z ]+\}', s))
    ok, r = http(s); RUN.add(label)
    LOG.write(f'== [{label}] on {layout} ({"ok" if ok else "error"})\n{s}\n-- result:\n{r.strip()[:2000]}\n'); LOG.flush()
    assert ok, (label, r[:400]); return r.rstrip('\n')
def promql(label, sub, at):
    s = PQ[label]
    for k, v in sub.items(): s = s.replace('{' + k + '}', v)
    url = pep + '/api/v1/query_range?' + urllib.parse.urlencode({'query': s, 'start': at, 'end': at, 'step': '3600'})
    r = json.loads(urllib.request.urlopen(url, timeout=120).read()); RUN.add(label)
    LOG.write(f'== [{label}] on {layout} through PulsusDB, at {at}\n{s}\n-- result:\n{json.dumps(r)[:2000]}\n'); LOG.flush()
    assert r['status'] == 'success', r
    return [(x['metric'], float(x['values'][0][1])) for x in r['data']['result']]
def ans(what, got, want):
    ANS.write(f'{what}\n  answer:   {got}\n  expected: {want}\n  {"EQUAL" if got == want else "DIFFERENT"}\n'); ANS.flush()
GiB = 1024 ** 3; HOUR = '2026-12-03 12:00:00'; AT = 1796302800  # the hour 12:00 to 13:00 UTC, its end
SCOPE = "('', 'P', 'ALLOC', '2026-12-01 00:00:00')"
def cleanup():
    for t in ('cost_usage', 'cost_usage_stage'): q(f"ALTER TABLE {t} DROP PARTITION {SCOPE}")
    for t, w in (('cost_resource_map', "org_id IN ('', 'ta') AND ResourceId IN ('vm-n1', 'vm-m')"), ('cost_scope_owners', "BillingAccountId = 'ALLOC'")):
        if q(f"SELECT count() FROM {t} WHERE {w}") != '0': q(f"ALTER TABLE {t} DELETE WHERE {w} SETTINGS mutations_sync = 2")
cleanup()
# ---------------------------------------------------------------- [A1] in a database of its own
http(f"DROP DATABASE IF EXISTS ctida{' ON CLUSTER ctid' if CL else ''} SYNC", db='default'); http(f"CREATE DATABASE ctida{' ON CLUSTER ctid' if CL else ''}", db='default')
a1 = STMT['A1']; lines = []
for l in a1.split('\n'):
    if l.startswith('--@single'):
        if CL: continue
        l = l[len('--@single'):].lstrip()
    elif l.startswith('--@cluster'):
        if not CL: continue
        l = l[len('--@cluster'):].lstrip()
    lines.append(l)
a1 = '\n'.join(lines).replace('{{db}}', 'ctida').replace('{{on_cluster}}', ' ON CLUSTER ctid' if CL else '').replace('{{cost_retention_months}}', '120').replace('{{storage_policy_local}}', '')
ok, r = http(a1, db='ctida'); RUN.add('A1'); LOG.write(f'== [A1] on {layout} ({"ok" if ok else "error"})\n{a1}\n-- result: {r.strip()}\n'); assert ok, r
ans('[A1] the table exists in a new database', q("SELECT count() FROM system.tables WHERE database = 'ctida' AND name = 'cost_resource_map'"), '1')
# ---------------------------------------------------------------- the map builder
r = promql('P1', {'w': '32d'}, AT)
ans('[P1] kube_node_info series', sorted((m['node'], m['scraper_replica']) for m, v in r), [('n1', '0'), ('n1', '1')])
promql('P2', {'w': '32d'}, AT)
since_map = q("SELECT toUnixTimestamp64Milli(now64(3))")
fpl = q("SELECT arrayStringConcat(arrayMap(x -> toString(x), arraySort(groupUniqArray(fingerprint))), ',') FROM metric_labels" + ('_dist' if CL else '') + " WHERE org_id = '' AND metric_name = 'kube_node_info' AND JSONExtractString(labels, 'node') = 'n1'")
fps = ', '.join(f"toUInt128('{x}')" for x in fpl.split(','))
run('A3', {'t': "''", 'resource': "'vm-n1'", 'rule': "'node'", 'labels': "map('node', 'n1')", 'presence metric': "'kube_node_info'", 'fingerprints': f'[{fps}]', 'first seen': "toDateTime('2026-12-01 13:00:00', 'UTC')", 'last seen': "toDateTime('2026-12-03 13:00:00', 'UTC')"})
run('A3', {'t': "'ta'", 'resource': "'vm-m'", 'rule': "'node'", 'labels': "map('node', 'n1')", 'presence metric': "'kube_node_info'", 'fingerprints': '[]', 'first seen': 'now()', 'last seen': 'now()'})
A2 = lambda t: run('A2', {'t': t})
ans("[A2] tenant '': the row of vm-n1", [l for l in A2("''").split('\n') if l.startswith('vm-n1\t')][0], "vm-n1\t{'node':'n1'}\tnode\tauto\t[" + fpl + ']')
run('A4', {'t': "'ta'", 'resource': "'vm-m'", 'labels': "map('node', 'n9')"})
ans('[A2] tenant ta after a manual entry: the manual row wins', A2("'ta'"), "vm-m\t{'node':'n9'}\tmanual\tmanual\t[]")
time.sleep(0.01); run('A5', {'t': "'ta'", 'resource': "'vm-m'"})
ans('[A2] tenant ta after the manual entry is deleted: the automatic row again', A2("'ta'"), "vm-m\t{'node':'n1'}\tnode\tauto\t[]")
# ---------------------------------------------------------------- the allocator's reads and rows
def by_pod(r): return sorted((m['pod'], v) for m, v in r)
N = {'nodes': 'n1'}
ans('[P3] cpu requests by pod', by_pod(promql('P3', N, AT)), [('a', 2.0), ('b', 1.0)])
ans('[P4] memory requests by pod', by_pod(promql('P4', N, AT)), [('a', 4.0 * GiB), ('b', 2.0 * GiB)])
use = by_pod(promql('P5', N, AT)); ans('[P5] cpu use by pod, rounded to 6 places', [(p, round(v, 6)) for p, v in use], [('a', 1.0), ('b', 0.5)])
ans('[P6] memory use by pod', by_pod(promql('P6', N, AT)), [('a', 2.0 * GiB), ('b', 1.0 * GiB)])
cap = {m['resource']: v for m, v in promql('P7', N, AT)}; ans('[P7] capacity', cap, {'cpu': 4.0, 'memory': 8.0 * GiB})
own = {m['pod']: (m['owner_kind'], m['owner_name']) for m, v in promql('P8', {}, AT)}; ans('[P8] pod owners', own, {'a': ('ReplicaSet', 'checkout-api-rs'), 'b': ('ReplicaSet', 'checkout-worker-rs')})
rs = {m['replicaset']: (m['owner_kind'], m['owner_name']) for m, v in promql('P9', {}, AT)}; ans('[P9] replica set owners', rs, {'checkout-api-rs': ('Deployment', 'checkout-api'), 'checkout-worker-rs': ('Deployment', 'checkout-worker')})
# the arithmetic of section 3, c = 0.5, from the answers above
rq = dict(by_pod(promql('P3', N, AT))); rm = dict(by_pod(promql('P4', N, AT))); uc = dict(use); um = dict(by_pod(promql('P6', N, AT)))
w = {p: 0.5 * max(rq[p], uc[p]) / cap['cpu'] + 0.5 * max(rm[p], um[p]) / cap['memory'] for p in rq}
tot = sum(w.values())
if tot > 1: w = {p: x / tot for p, x in w.items()}
AMT = 24 * 10 ** 12; parts = {p: int(AMT * x) for p, x in w.items()}; parts['idle'] = AMT - sum(parts.values())
wl = {p: rs[own[p][1]][1] if own[p][0] == 'ReplicaSet' else own[p][1] for p in rq}
def lab(p): return "map('node', 'n1', 'workload', 'idle')" if p == 'idle' else f"map('node', 'n1', 'namespace', 'checkout', 'pod', '{p}', 'workload', '{wl[p]}', 'workload_kind', 'Deployment')"
# ---------------------------------------------------------------- the billed hour, its record, and the timer's statements
q("INSERT INTO cost_usage (org_id, source_provider, delivery_id, cost_source, BillingAccountId, BillingCurrency, BillingPeriodStart, BillingPeriodEnd, ChargePeriodStart, ChargePeriodEnd, ResourceId, ResourceName, RegionId, Tags, ConsumedQuantity, ServiceName, ServiceCategory, ChargeCategory, InvoiceIssuerName, ProviderName, PublisherName, BilledCost, EffectiveCost, ListCost, ContractedCost) "
  f"VALUES ('', 'P', 'bill', 'billed', 'ALLOC', 'USD', '2026-12-01 00:00:00', '2027-01-01 00:00:00', '{HOUR}', '2026-12-03 13:00:00', 'vm-n1', 'n1', 'r1', map('team', 'x'), 1, 'Compute', 'Compute', 'Usage', 'P', 'P', 'P', 24, 24, 24, 24), "
  "('', 'P', 'bill', 'billed', 'ALLOC', 'USD', '2026-12-01 00:00:00', '2027-01-01 00:00:00', '2026-12-01 13:00:00', '2026-12-02 13:00:00', 'vm-n1', 'n1', 'r1', map('team', 'x'), 1, 'Compute', 'Compute', 'Usage', 'P', 'P', 'P', 24, 24, 24, 24), "
  "('', 'P', 'bill', 'billed', 'ALLOC', 'USD', '2026-12-01 00:00:00', '2027-01-01 00:00:00', '2026-12-01 00:00:00', '2026-12-01 07:00:00', 'vm-n1', 'n1', 'r1', map('team', 'x'), 1, 'Compute', 'Compute', 'Usage', 'P', 'P', 'P', 10, 10, 10, 10)")
q("INSERT INTO cost_scope_owners (org_id, source_provider, BillingAccountId, BillingPeriodStart, version, owner_source, owner_since, lease_holder, lease_until, published_at, weights_hash, changed_by) "
  "VALUES ('', 'P', 'ALLOC', '2026-12-01 00:00:00', 1, 'push:x', now64(3), '', toDateTime64(0, 3), toDateTime64('2026-12-03 00:00:00', 3, 'UTC'), 0, 'fixture')")
rec = run('A7', {}); ans('[A7] the fixture scope has its record', [l.split('\t')[:6] for l in rec.split('\n') if '\tALLOC\t' in l], [['', 'P', 'ALLOC', '2026-12-01 00:00:00', 'push:x', '']])
since = str(AT * 1000 - 6 * 3600 * 1000)
late = run('A8', {'since': since}); lrows = [l.split('\t') for l in late.split('\n') if l]
ANS.write(f'[A8] every (key, value) found late: {sorted({(x[1], x[2]) for x in lrows})}\n')
ans('[A8] late allocation samples: n1 and checkout among them, each at the hour 12:00', [any(x[1:4] == ['node', 'n1', HOUR] for x in lrows), any(x[1:4] == ['namespace', 'checkout', HOUR] for x in lrows)], [True, True])
vals = ', '.join(f"('{x[0]}', '{x[1]}', '{x[2]}', '{x[3]}', {x[4]})" for x in lrows)
sc = run('A9', {'late': vals, 'oldest': "toDateTime('2026-11-01 00:00:00', 'UTC')"})
ans('[A9] the scopes the late samples touch include the fixture scope', any(l.split('\t')[:4] == ['', 'P', 'ALLOC', '2026-12-01 00:00:00'] for l in sc.split('\n')), True)
sc = run('A10', {'since': since_map}); ans('[A10] the scopes of resources whose map changed, with a change time after the cursor', [[l.split('\t')[:4], int(l.split('\t')[4]) > int(since_map)] for l in sc.split('\n') if l], [[['', 'P', 'ALLOC', '2026-12-01 00:00:00'], True]])
q(f"ALTER TABLE cost_usage_stage DROP PARTITION {SCOPE}")
run('A11', {'scope': SCOPE[1:-1]})
import datetime as DT
def split(cs, ce):
    """{splits} for one billed resource and charge period: the pods' series are constant, so every hour's weights are the measured hour's."""
    t0 = DT.datetime.fromisoformat(cs); n = int((DT.datetime.fromisoformat(ce) - t0).total_seconds() // 3600)
    hours = [(t0 + DT.timedelta(hours=i)).strftime('%Y-%m-%d %H:%M:%S') for i in range(n)]
    hl = ', '.join(f"(toDateTime('{h}', 'UTC'), toUInt32(3600))" for h in hours); sh = []
    for i, h in enumerate(hours):
        last = 'true' if i == n - 1 else 'false'
        for p_ in sorted(w): sh.append(f"(toDateTime('{h}', 'UTC'), toUInt32(3600), {last}, {lab(p_)}, toDecimal128('{w[p_]:.12f}', 12), false)")
        sh.append(f"(toDateTime('{h}', 'UTC'), toUInt32(3600), {last}, {lab('idle')}, toDecimal128('0', 12), true)")
    return f"('vm-n1', toDateTime('{cs}', 'UTC'), toDateTime('{ce}', 'UTC'), toUInt32({n * 3600}), [{hl}], [{', '.join(sh)}])"
splits = ', '.join([split(HOUR, '2026-12-03 13:00:00'), split('2026-12-01 13:00:00', '2026-12-02 13:00:00'), split('2026-12-01 00:00:00', '2026-12-01 07:00:00')])
run('A6', {'attempt': 'alloc-attempt', 'splits': splits, 'scope': SCOPE[1:-1]})
got = q(f"SELECT groupArray((toString(cost_source), ifNull(alloc_labels['workload'], ''), toString(EffectiveCost), toString(ConsumedQuantity), ResourceName, RegionId, toString(Tags), toString(ChargePeriodStart))) FROM (SELECT * FROM cost_usage_stage WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = {SCOPE} AND ChargePeriodStart = toDateTime('{HOUR}', 'UTC') ORDER BY toString(cost_source), alloc_labels['workload'])")
ans('[A11] then [A6]: the stage holds the bill and its allocation, the bill columns carried and the quantity split', got,
    "[('allocated','checkout-api','12','0.5','n1','r1','{\\'team\\':\\'x\\'}','2026-12-03 12:00:00'),('allocated','checkout-worker','6','0.25','n1','r1','{\\'team\\':\\'x\\'}','2026-12-03 12:00:00'),('allocated','idle','6','0.25','n1','r1','{\\'team\\':\\'x\\'}','2026-12-03 12:00:00'),('billed','','24','1','n1','r1','{\\'team\\':\\'x\\'}','2026-12-03 12:00:00')]")
def units(x): return int(round(x * 10 ** 12))
def fmt(u): return (f"{u // 10 ** 12}.{u % 10 ** 12:012d}".rstrip('0').rstrip('.'))
def expected(cs, ce, amount):
    """(start, end, workload, EffectiveCost, BilledCost) of every allocated row (the bill has both equal to amount), worked in integers of 1e-12 as section 3 states:
    the hours of the period by time, the last hour the remainder; each hour to the pods, the idle row the remainder."""
    t0 = DT.datetime.fromisoformat(cs); n = int((DT.datetime.fromisoformat(ce) - t0).total_seconds() // 3600); secs = n * 3600
    X = units(amount); out = []; hours = [X * 3600 // secs] * (n - 1); hours.append(X - sum(hours))
    for i, H in enumerate(hours):
        h0 = (t0 + DT.timedelta(hours=i)).strftime('%Y-%m-%d %H:%M:%S'); h1 = (t0 + DT.timedelta(hours=i + 1)).strftime('%Y-%m-%d %H:%M:%S')
        pods = {wl[p_]: H * units(w[p_]) // 10 ** 12 for p_ in w}
        pods['idle'] = H - sum(pods.values())
        out += [(h0, h1, k, fmt(v), fmt(v)) for k, v in pods.items()]
    return sorted(out)
def actual(cs, ce):
    r = q(f"SELECT toString(ChargePeriodStart), toString(ChargePeriodEnd), alloc_labels['workload'], toString(EffectiveCost), toString(BilledCost) FROM cost_usage_stage WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = {SCOPE} AND cost_source = 'allocated' AND ChargePeriodStart >= toDateTime('{cs}', 'UTC') AND ChargePeriodStart < toDateTime('{ce}', 'UTC')")
    return sorted(tuple(l.split('\t')) for l in r.split('\n') if l)
for cs, ce, amt, what in [('2026-12-01 13:00:00', '2026-12-02 13:00:00', 24, 'a daily bill of 24'), ('2026-12-01 00:00:00', '2026-12-01 07:00:00', 10, 'a bill of 10 over seven hours')]:
    e_ = expected(cs, ce, amt); a_ = actual(cs, ce)
    ANS.write(f'[A6] {what}: {len(e_)} rows expected; the last hour {[x for x in e_ if x[0] == e_[-1][0]]}\n')
    ans(f'[A6] {what}: every allocated row (start, end, workload, EffectiveCost, BilledCost), exactly', a_, e_)
    for col, ix in (('EffectiveCost', 3), ('BilledCost', 4)):
        tot = {}
        for x in a_: tot[x[2]] = tot.get(x[2], 0) + int(__import__('decimal').Decimal(x[ix]) * 10 ** 12)
        if amt == 24: ans(f'[A6] {what}: {col} sums by workload, exactly', {k: fmt(v) for k, v in sorted(tot.items())}, {'checkout-api': '12', 'checkout-worker': '6', 'idle': '6'})
        ans(f'[A6] {what}: {col} total, exactly', fmt(sum(tot.values())), str(amt))
cleanup()
missing = sorted((set(STMT) | set(PQ)) - RUN)
LOG.write(f'\nlabelled: {sorted(STMT, key=lambda x: int(x[1:]))} {sorted(PQ, key=lambda x: int(x[1:]))}\nnot run: {missing}\n'); LOG.close(); ANS.close()
print('not run', missing)
assert not missing and 'DIFFERENT' not in open(f'{out}/answers-{layout}.txt').read(), 'a statement was not run or an answer differs'

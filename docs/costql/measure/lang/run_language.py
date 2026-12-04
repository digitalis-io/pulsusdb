"""run_language.py <tid-language.md> <out dir> single|cluster <endpoint> <PulsusDB endpoint>: runs every labelled statement of the
document, as it writes it, with its placeholders filled, in database ctidp (which holds the D19 bills and the
pushed metric data), after writing the read-path fixtures with plain INSERTs. Writes
<out>/statements-<layout>.txt (label, statement, result) and <out>/answers-<layout>.txt (each answer against
the hand-worked one). Through PulsusDB's /v1/metrics it first pushes, once, a second series of
http_requests_total with pod checkout-web-0 in namespace other: 24 points, one an hour, in E10's window."""
import sys, re, os, urllib.request, urllib.parse
doc, out, layout, ep, pep = sys.argv[1:6]; CL = layout == 'cluster'; DB = 'ctidp'
here = os.path.dirname(os.path.abspath(__file__)); M = os.path.join(here, '..', 'sql')
text = open(doc).read(); STMT = {}
for blk in re.findall(r'```sql\n(.*?)```', text, re.S):
    m = re.match(r'-- \[(L\d+)\][^\n]*\n(.*)', blk, re.S)
    if m: STMT[m.group(1)] = m.group(2).strip().rstrip(';')
# [L14] and [L15], the cluster's cost statements, are [L7]'s and [L8]'s part 0 as the document writes them
for lab_, src_ in (('L14', 'L7'), ('L15', 'L8')):
    STMT[lab_] = STMT[src_].split('FROM (\n', 1)[1].split('\n)\nUNION ALL', 1)[0]
LOG = open(f'{out}/statements-{layout}.txt', 'w'); ANS = open(f'{out}/answers-{layout}.txt', 'w')
EXTRA = {'distributed_product_mode': 'local', 'join_algorithm': 'hash', 'max_parallel_replicas': '1', 'max_query_size': '8388608', 'async_insert': '0', 'insert_deduplicate': '0'}
def http(sql):
    if sql.lstrip().upper().startswith('INSERT'):  # a fixture insert: never deduplicated away
        sql = sql.replace(' VALUES ', f" SETTINGS insert_deduplicate = 0, insert_deduplication_token = '{__import__('uuid').uuid4().hex}' VALUES ", 1) if ' VALUES ' in sql else sql + f" SETTINGS insert_deduplicate = 0, insert_deduplication_token = '{__import__('uuid').uuid4().hex}'"
    url = ep + '/?' + urllib.parse.urlencode(dict(EXTRA, database=DB))
    try: return True, urllib.request.urlopen(url, sql.encode(), timeout=300).read().decode()
    except urllib.error.HTTPError as x: return False, x.read().decode()
def q(sql):
    ok, r = http(sql); assert ok, r[:300]; return r.strip()
import datetime as DT_, decimal as DEC
def T(s):
    """An instant, 'YYYY-MM-DD HH:MM:SS[.fff]' UTC, as the integer milliseconds the planner holds."""
    return str(int(round(DT_.datetime.fromisoformat(s).replace(tzinfo=DT_.timezone.utc).timestamp() * 1000)))
def run(label, sub):
    s = STMT[label]
    for k, v in sub.items(): s = s.replace('{' + k + '}', v)
    s = s.replace('{{db}}', DB).replace('{dist}', '_dist' if CL else '')
    assert not re.findall(r'\{[a-zA-Z _]+\}', s), (label, re.findall(r'\{[a-zA-Z _]+\}', s))
    ok, res = http(s)
    LOG.write(f'== [{label}] on {layout} ({"ok" if ok else "error"})\n{s}\n-- result:\n{res.strip()[:1500]}\n'); LOG.flush()
    assert ok, (label, res[:400])
    return res.strip()
def ans(label, what, got, want):
    ANS.write(f'[{label}] {what}\n  answer:   {got}\n  expected: {want}\n  {"EQUAL" if got == want else "DIFFERENT"}\n'); ANS.flush()
# ------------------------------------------------------------------ fixtures (plain inserts, as read-path tests write them)
for pid in q("SELECT DISTINCT partition_id FROM system.parts WHERE database = 'ctidp' AND table = 'cost_usage' AND active AND partition LIKE '(\\'t1\\',%' OR (database = 'ctidp' AND table = 'cost_usage' AND active AND (partition LIKE '(\\'tN\\',%' OR partition LIKE '(\\'tm\\',%' OR partition LIKE '(\\'est\\',%' OR partition LIKE '(\\'tp\\',%'))").split():
    q(f"ALTER TABLE cost_usage DROP PARTITION ID '{pid}'")
if q("SELECT count() FROM cost_resource_map WHERE org_id IN ('t1', 'tN', 'tm', 'est', '')") != '0':
    q("ALTER TABLE cost_resource_map DELETE WHERE org_id IN ('t1', 'tN', 'tm', 'est', '') SETTINGS mutations_sync = 2")
if q("SELECT count() FROM metric_series WHERE org_id = 'est'") != '0':
    q("ALTER TABLE metric_series DELETE WHERE org_id = 'est' SETTINGS mutations_sync = 2")
COLS = "(org_id, source_provider, delivery_id, cost_source, BillingAccountId, BillingCurrency, BillingPeriodStart, BillingPeriodEnd, ChargePeriodStart, ChargePeriodEnd, ResourceId, ServiceName, ServiceCategory, ChargeCategory, InvoiceIssuerName, ProviderName, PublisherName, BilledCost, EffectiveCost, ListCost, ContractedCost, alloc_labels)"
def rows(t, vals):
    return f"INSERT INTO cost_usage {COLS} VALUES " + ', '.join(
        f"('{t}', 'P', 'fx', '{src}', 'A', '{cur}', '{bp}', '{bpe}', '{cs}', '{ce}', '{res}', '{svc}', 'Compute', 'Usage', 'Prövider Ltd. ', 'Prövider Ltd. ', 'Prövider Ltd. ', {a}, {a}, {a}, {a}, {al})"
        for src, cur, bp, bpe, cs, ce, res, svc, a, al in vals)
N1, N2, D1, D2 = '2026-11-01 00:00:00', '2026-12-01 00:00:00', '2026-11-10 00:00:00', '2026-11-11 00:00:00'
J1 = '2027-01-01 00:00:00'
q(rows('t1', [('billed', 'USD', N1, N2, D1, D2, 'n1', 'Virtual Machines', 100, 'map()'), ('billed', 'USD', N1, N2, D1, D2, 'n2', 'Virtual Machines', 110, 'map()'),
              ('billed', 'USD', N1, N2, '2026-11-30 12:00:00', '2026-12-01 12:00:00', 'n4', 'Virtual Machines', 40, 'map()'), ('billed', 'EUR', N1, N2, D1, D2, 'n1', 'Virtual Machines', 10, 'map()'),
              ('billed', 'USD', N2, J1, D1, D2, 'n2', 'Virtual Machines', -30, 'map()')]))
AL = lambda wl, pod: f"map('node', 'n1', 'namespace', '{'checkout' if pod else ''}', 'workload', '{wl}', 'pod', '{pod}')"
q(rows('tN', [('billed', 'USD', N1, N2, D1, D2, 'vm-n1', 'Compute', 24, 'map()'), ('allocated', 'USD', N1, N2, D1, D2, 'vm-n1', 'Compute', 12, AL('checkout-api', 'a')),
              ('allocated', 'USD', N1, N2, D1, D2, 'vm-n1', 'Compute', 6, AL('checkout-worker', 'b')), ('allocated', 'USD', N1, N2, D1, D2, 'vm-n1', 'Compute', 6, AL('idle', ''))]))
q(rows('tm', [('billed', 'USD', N1, N2, D1, D2, f'vm-{i}', 'Compute', 1, 'map()') for i in (1, 2, 3)]))
q(rows('est', [('billed', 'USD', N2, J1, f'2026-12-03 {h:02d}:00:00', f'2026-12-03 {h + 1:02d}:00:00', 'vmE', 'Compute', 2, 'map()') for h in range(10)]))
q(rows('tp', [('billed', 'USD', N1, N2, '2026-11-01 00:00:00', '2026-11-01 00:00:00', 'p1', 'Virtual Machines', 1, 'map()'), ('billed', 'USD', N1, N2, '2026-12-01 00:00:00', '2026-12-01 00:00:00', 'p2', 'Virtual Machines', 2, 'map()')]))
MAPCOLS = "(org_id, ResourceId, origin, map_rule, labels, presence_metric, presence_fingerprints, first_seen, last_seen, deleted, updated_at)"
q(f"INSERT INTO cost_resource_map {MAPCOLS} VALUES ('tN', 'vm-n1', 'auto', 'node', map('node', 'n1', 'cluster', 'c1'), 'kube_node_info', [], now(), now(), 0, now64(3)), "
  "('tm', 'vm-1', 'auto', 'node', map('node', 'n-1'), 'kube_node_info', [], now(), now(), 0, now64(3)), ('tm', 'vm-2', 'auto', 'node', map('node', 'n-2'), 'kube_node_info', [], now(), now(), 0, now64(3)), "
  "('est', 'vmE', 'auto', 'node', map('node', 'nE'), 'kube_node_info', [toUInt128(12345)], now(), now(), 0, now64(3))")
q("INSERT INTO cost_resource_map " + MAPCOLS + " SELECT '', concat('vm-node-', toString(number)), 'auto', 'node', map('node', concat('node-', toString(number))), 'kube_node_info', [], now(), now(), 0, now64(3) FROM numbers(6)")
q(f"INSERT INTO cost_resource_map {MAPCOLS} VALUES ('', 'vm-kn1', 'auto', 'node', map('node', 'n1'), 'kube_node_info', [], now(), now(), 0, now64(3))")

q("INSERT INTO metric_series (org_id, day, fingerprint, metric_name, hours) VALUES ('est', '2026-12-03', 12345, 'kube_node_info', 16383)")
END = 1796302800
tenant0 = open(os.path.join(M, 'tenant0.sql')).read().replace('INSERT INTO cost_usage', 'INSERT INTO cost_usage')
if q("SELECT count() FROM cost_usage WHERE org_id = ''") == '0': q(tenant0)
if q("SELECT count() FROM cost_usage WHERE org_id = '' AND ResourceId = 'vm-kn1'") == '0':
    q(rows('', [('billed', 'USD', N2, J1, '2026-12-02 13:00:00', '2026-12-03 13:00:00', 'vm-kn1', 'Compute', 24, 'map()')]))
# ------------------------------------------------------------------ the statements
def rowsof(r): return sorted(l for l in r.split('\n') if l)
def pick(r): return sorted('\t'.join([x.split('\t')[1], x.split('\t')[3]]) for x in r.split('\n') if x)
NOV = {'t': "'t1'", 'S': T(N1), 'E': T(N2), 'W': T('2026-12-03 13:00:00')}
r = run('L1', NOV); ans('L1', 'E1 over fixture F, calendar November', pick(r), ["[('BillingCurrency','EUR'),('cost_source','billed')]\t10", "[('BillingCurrency','USD'),('cost_source','billed')]\t200"])
r = run('L2', dict(NOV, S=T('2026-10-01 00:00:00'), E=T('2027-01-01 00:00:00'))); ans('L2', 'E2 over fixture F: BillingPeriodStart November, the window the three months around it', pick(r), ["[('BillingAccountId','A'),('BillingCurrency','EUR'),('cost_source','billed')]\t10", "[('BillingAccountId','A'),('BillingCurrency','USD'),('cost_source','billed')]\t250"])
r = run('L2', NOV); ans('L2', 'the billing-period matcher over calendar November only: the window still applies', pick(r), ["[('BillingAccountId','A'),('BillingCurrency','EUR'),('cost_source','billed')]\t10", "[('BillingAccountId','A'),('BillingCurrency','USD'),('cost_source','billed')]\t230"])
r = run('L3', NOV); ans('L3', 'E3: list and effective leaves', sorted(x.split('\t')[0] + ' ' + x.split('\t')[3] for x in r.split('\n')), ['0 10', '0 200', '1 10', '1 200'])
r = run('L4', dict(NOV, gs=T('2026-11-10 00:00:00'), step='86400000', n='3', r='86400000')); ans('L4', 'E4 over F, one-day steps from 2026-11-10', sorted(x.split('\t')[1] + ' ' + x.split('\t')[2] + ' ' + x.split('\t')[3] for x in r.split('\n')), sorted(["[('BillingCurrency','EUR'),('ServiceName','Virtual Machines'),('cost_source','billed')] 1 10", "[('BillingCurrency','USD'),('ServiceName','Virtual Machines'),('cost_source','billed')] 1 180"]))
# fixture F's billed rows (currency, amount, charge start, charge end), for the checks worked here in integers
FROWS = [('USD', 100, D1, D2), ('USD', 110, D1, D2), ('USD', 40, '2026-11-30 12:00:00', '2026-12-01 12:00:00'), ('EUR', 10, D1, D2), ('USD', -30, D1, D2)]
def worked(S_, E_):
    """Each currency's sum over (S, E], each row's share cut to 12 decimals toward zero, as the statement's decimals do."""
    out = {}
    for cur, amt, cs, ce in FROWS:
        cs_, ce_ = int(T(cs)), int(T(ce)); ov = min(ce_, E_) - max(cs_, S_)
        if ov <= 0: continue
        sh = (DEC.Decimal(amt) * ov / (ce_ - cs_)).quantize(DEC.Decimal('1e-12'), rounding=DEC.ROUND_DOWN)
        out[cur] = out.get(cur, 0) + sh
    return {k: float(v) for k, v in sorted(out.items())}
def bycur(r, gi=None): return {dict(eval(x.split('\t')[1]))['BillingCurrency']: float(x.split('\t')[3]) for x in r.split('\n') if x and (gi is None or x.split('\t')[2] == str(gi))}
S_, E_ = T('2026-11-09 12:00:00.500'), T('2026-11-10 12:00:00.500')
r = run('L1', dict(NOV, S=S_, E=E_)); ans('L1', 'a window ending at a fractional time, 2026-11-10 12:00:00.500: each currency against the sum worked in integers', bycur(r), worked(int(S_), int(E_)))
gs_ = T('2026-11-10 00:00:00.500')
r = run('L4', dict(NOV, gs=gs_, step='86400000', n='3', r='86400000'))
ans('L4', 'a range query starting at 2026-11-10 00:00:00.500, 1 d steps: every point against the sum worked in integers', [bycur(r, k) for k in range(3)], [worked(int(gs_) + k * 86400000 - 86400000, int(gs_) + k * 86400000) for k in range(3)])
DAILY = dict(NOV, gs=T('2026-11-02 00:00:00'), step='86400000', n='30', r='86400000')
def totals(r):
    out = {}
    for x in r.split('\n'):
        if x:
            c_ = dict(eval(x.split('\t')[1]))['BillingCurrency']; out[c_] = round(out.get(c_, 0) + float(x.split('\t')[3]), 9)
    return out
r = run('L4', DAILY); ans('L4', "November's daily chart, first point 2026-11-02, last 2026-12-01, 1 d step: the points' sum is calendar November", totals(r), {'EUR': 10.0, 'USD': 200.0})
r = run('L4', dict(DAILY, t="'tp'")); ans('L4', "the same chart over the point charges: 2026-11-01 00:00 is outside it, 2026-12-01 00:00 at its last point", sorted((x.split('\t')[2], x.split('\t')[3]) for x in r.split('\n') if x), [('29', '2')])
r = run('L1', dict(NOV, t="'tp'")); ans('L1', 'point charges at 2026-11-01 00:00 (1) and 2026-12-01 00:00 (2): calendar November, (S, E], counts the second only', pick(r), ["[('BillingCurrency','USD'),('cost_source','billed')]\t2"])
EST = {'t': "'est'", 'S': T(N2), 'E': T('2026-12-03 14:30:00'), 'W': T('2026-12-03 14:30:00')}
r = run('L5', EST); ans('L5', 'E5: billed and estimated, December to 14:30', pick(r), ["[('BillingCurrency','USD'),('cost_source','billed')]\t20", "[('BillingCurrency','USD'),('cost_source','estimated')]\t8"])
NN = dict(NOV, t="'tN'")
r = run('L6', NN); ans('L6', 'E6 inner sum over fixture N', pick(r), sorted(["[('BillingCurrency','USD'),('cost_source','allocated'),('namespace','checkout'),('workload','checkout-api')]\t12", "[('BillingCurrency','USD'),('cost_source','allocated'),('namespace','checkout'),('workload','checkout-worker')]\t6", "[('BillingCurrency','USD'),('cost_source','allocated'),('workload','idle')]\t6"]))
D9 = {'t': "''", 'S': T('2026-12-02 13:00:00'), 'E': T('2026-12-03 13:00:00'), 'W': T('2026-12-03 13:00:00')}
mp = lambda f: open(os.path.join(M, f)).read().strip()
r = r7 = run('L7', dict(D9, **{'metric part': mp(f'metric-e7-{layout}.sql')})); m7 = q(mp(f'metric-e7-{layout}.sql')); ANS.write(f'[L7] the metric part sent alone: {m7!r}\n')
ans('L7', 'E7 one statement: the cost part and the metric part', sorted(x.split('\t')[0] + ' ' + x.split('\t')[2] + ' ' + x.split('\t')[4] for x in r.split('\n')), sorted(["0 [('BillingCurrency','USD'),('cost_source','allocated')] 17.28", "1 [] 19094400", "1 [('','')] 0"]))
r = r8 = run('L8', dict(D9, gs=str((END - 86400 + 3600) * 1000), step='3600000', n='24', r='3600000', **{'metric part': mp(f'metric-e8-{layout}.sql')}))
m8 = q(mp(f'metric-e8-{layout}.sql'))
ans('L8', 'E8 one statement: cost rows; metric rows against the metric part sent alone; node-0 at step 0', [str(sum(1 for x in r.split('\n') if x.startswith('0\t'))), sorted('\t'.join(x.split('\t')[2:5]) for x in r.split('\n') if x.startswith('1\t')) == sorted('\t'.join(x.split('\t')[:3]) for x in m8.split('\n') if x), sorted(x.split('\t')[4] for x in r.split('\n') if x.startswith('0\t') and "'node-0'" in x and x.split('\t')[3] == '0')[0]], ['168', True, '0.5'])
r = run('L9', dict(NOV, t="'tm'")); ans('L9', 'E9 over three billed nodes, two mapped', pick(r), ["[('BillingCurrency','USD'),('ResourceId','vm-3'),('ServiceName','Compute'),('cost_source','billed')]\t1"])
r = run('L10', NN); ans('L10', "a series leaf: each pod's value, carrying the map-only label cluster", sorted(x.split('\t')[3] + (' cluster c1' if "('cluster','c1')" in x else ' no cluster') for x in r.split('\n') if "'pod'," in x), ['12 cluster c1', '6 cluster c1'])
r = run('L11', NN); ans('L11', 'a group leaf: the pods of checkout-api on n1', pick(r), ["[('BillingCurrency','USD'),('cost_source','allocated'),('pod','a')]\t1"])
r = run('L12', EST); ans('L12', 'an estimated group leaf, value 1', pick(r), ["[('BillingCurrency','USD'),('cost_source','estimated')]\t1"])
import json
END_ = 1796302800
if q("SELECT count() FROM metric_labels" + ('_dist' if CL else '') + " WHERE metric_name = 'http_requests_total' AND JSONExtractString(labels, 'namespace') = 'other'") == '0':
    pts = [{"attributes": [{"key": "namespace", "value": {"stringValue": "other"}}, {"key": "pod", "value": {"stringValue": "checkout-web-0"}}],
            "startTimeUnixNano": str((END_ - 86400) * 10**9), "timeUnixNano": str((END_ - 86400 + 3600 * k) * 10**9), "asDouble": float(500 * k / 24)} for k in range(1, 25)]
    body = {"resourceMetrics": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "other"}}]}, "scopeMetrics": [{"metrics": [
        {"name": "http_requests_total", "sum": {"dataPoints": pts, "aggregationTemporality": 2, "isMonotonic": True}}]}]}]}
    urllib.request.urlopen(urllib.request.Request(pep + '/v1/metrics', json.dumps(body).encode(), {'Content-Type': 'application/json'}), timeout=60).read()
    __import__('time').sleep(3)
sub13 = dict(D9, **{'main samples': mp(f'../lang/e10-main-{layout}-samples.sql'), 'main labels': mp(f'../lang/e10-main-{layout}-labels.sql')})
r = run('L13', sub13)
U = [x.split('\t') for x in r.split('\n') if x]
sep_s = q(mp(f'../lang/e10-main-{layout}-samples.sql')); sep_l = q(mp(f'../lang/e10-main-{layout}-labels.sql'))
got = [str(sum(u[0] == '0' for u in U)), sorted('\t'.join(u[6:11]) for u in U if u[0] == '1'), sorted('\t'.join([u[7], u[11], u[12]]) for u in U if u[0] == '2')]
want = ['1', sorted(x for x in sep_s.split('\n') if x), sorted(x for x in sep_l.split('\n') if x)]
ans('L13', 'E10 one statement: one cost row; the sample rows and label rows, whole, against the two statements sent alone', got, want)
ANS.write(f'  sample rows {len(want[1])}, label rows {len(want[2])}\n')
other = [u[7] for u in U if u[0] == '2' and json.loads(u[12]).get('namespace') == 'other']
ans('L13', "E10's selector names only the pod: the series of namespace other is read, with its 24 samples", [len(other), sum(1 for u in U if u[0] == '1' and u[7] in other), sorted(json.loads(u[12]).get('namespace') for u in U if u[0] == '2')], [1, 24, ['checkout', 'other']])
cost13 = sorted('\t'.join(u[1:6]) for u in U if u[0] == '0')
# the cluster form (owner's revision of Q8): the cost statement and the metric statement apart, the same rows
def costrows(rr, union): return sorted('\t'.join(x.split('\t')[1:] if union else x.split('\t')) for x in rr.split('\n') if x and (not union or x.startswith('0\t')))
r14 = run('L14', D9); ans('L14', 'E7 and E10 on a cluster: the cost statement alone gives the cost rows of [L7] and of [L13], exactly, and the cost 17.28', [costrows(r14, False), costrows(r14, False), [x.split('\t')[3] for x in costrows(r14, False)]], [costrows(r7, True), cost13, ['17.28']])
r15 = run('L15', dict(D9, gs=str((END - 86400 + 3600) * 1000), step='3600000', n='24', r='3600000')); ans('L15', 'E8 on a cluster: the cost statement alone gives the cost rows of [L8]', costrows(r15, False), costrows(r8, True))
# E8's quotient on node n1, whose pods' CPU counters two scraper replicas send: the cost part and the published
# metric part of [L8] (measure/sql/metric-e8-<layout>.sql), cost over core-hours used, at 1 h and, with the
# statement's grid header set to 30 min, at 30 min. The metric part has one row per container (the max over
# the replicas); the engine sums by node.
def e8_quotient(rr):
    cost, used = {}, {}
    for x in rr.split('\n'):
        f_ = x.split('\t')
        if not x or "('node','n1')" not in f_[2]: continue
        if f_[0] == '0': cost[int(f_[3])] = float(f_[4])
        else: used[int(f_[3])] = used.get(int(f_[3]), 0) + float(f_[4])
    return [sorted({round(cost[g] / (used[g] / 3600), 6) for g in cost if g in used}), len(cost), len(used)]
ans('L8', 'E8 for n1 at 1 h steps through [L8] and the published metric part: the quotient at every step; cost and metric points', e8_quotient(r8), [[0.666667], 24, 24])
M8 = mp(f'metric-e8-{layout}.sql'); H1 = M8.split('\n', 1)[0]
assert H1 == f'WITH {(END - 86400 + 3600) * 1000} AS grid_start, 3600000 AS grid_step, 24 AS grid_n, 3600000 AS range_ms', H1
M8h = f'WITH {(END - 86400 + 1800) * 1000} AS grid_start, 1800000 AS grid_step, 48 AS grid_n, 1800000 AS range_ms\n' + M8.split('\n', 1)[1]
r8h = run('L8', dict(D9, gs=str((END - 86400 + 1800) * 1000), step='1800000', n='48', r='1800000', **{'metric part': M8h}))
ans('L8', 'E8 for n1 at 30 min steps, the same statements with the grid set to 30 min', e8_quotient(r8h), [[0.666667], 48, 48])
r16 = [x.split('\t') for x in run('L16', sub13).split('\n') if x]
ans('L16', 'E10 on a cluster: the metric statement alone gives the sample and label rows of [L13]', [sorted('\t'.join(u[1:6]) for u in r16 if u[0] == '1'), sorted('\t'.join([u[2], u[6], u[7]]) for u in r16 if u[0] == '2')], want[1:])
missing = sorted(set(STMT) - {l for l in re.findall(r'== \[(L\d+)\]', open(f'{out}/statements-{layout}.txt').read())})
LOG.write(f'\nlabelled statements: {sorted(STMT, key=lambda x: int(x[1:]))}\nnot run: {missing}\n'); LOG.close(); ANS.close()
print('not run', missing)
assert not missing and 'DIFFERENT' not in open(f'{out}/answers-{layout}.txt').read(), 'a statement was not run or an answer differs'

"""run_ingest.py <doc> <out dir> <layout> <endpoint> [<second endpoint>]
Runs every labelled statement of tid-ingest.md, as the document writes it with its placeholders filled,
through the scenarios of its sections 5, 6 and 11, on one layout (single or cluster) in database ctidi.
Writes <out>/statements-<layout>.txt (label, statement sent, result) and the scenario files. The content
key here is a SHA-256 stand-in for compose128: only its equality matters to the checks."""
import sys, re, json, uuid, hashlib, threading, time, urllib.request, urllib.parse, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import parsegen
doc, out, layout, ep = sys.argv[1:5]; ep2 = sys.argv[5] if len(sys.argv) > 5 else ep
DB = 'ctidi'; CL = layout == 'cluster'
LOG = open(f'{out}/statements-{layout}.txt', 'w'); RUN = set()
text = open(doc).read()
STMT = {}
for blk in re.findall(r'```sql\n(.*?)```', text, re.S):
    cur = None; buf = []
    for line in blk.split('\n'):
        m = re.match(r'-- \[(I\d+)\]', line)
        if m:
            if cur: STMT[cur] = '\n'.join(buf).strip().rstrip(';')
            cur, buf = m.group(1), []
        else: buf.append(line)
    if cur: STMT[cur] = '\n'.join(buf).strip().rstrip(';')
CUR = [ep]  # the endpoint an attempt is pinned to
def http(sql, body=None, e=None, settings=None, db=None):
    e = e or CUR[0]; qs = {'database': db or DB, 'async_insert': '0'}  # as the client's insert settings (client.rs:231)
    if settings: qs.update(settings)
    if body is None: url, data = e + '/?' + urllib.parse.urlencode(qs), sql.encode()
    else: qs['query'] = sql; url, data = e + '/?' + urllib.parse.urlencode(qs), body.encode()
    try: return True, urllib.request.urlopen(url, data, timeout=120).read().decode()
    except urllib.error.HTTPError as x: return False, x.read().decode()
def fill(label, sub):
    s = STMT[label]
    for k, v in sub.items(): s = s.replace('{' + k + '}', str(v))
    s = s.replace('{{db}}', DB)
    left = re.findall(r'\{[a-z_ +A-Z-]+\}', s)
    assert not left, (label, left)
    return s
def run(label, sub={}, body=None, e=None, expect_ok=True, settings=None):
    s = fill(label, sub); ok, res = http(s, body, e, settings)
    RUN.add(label)
    LOG.write(f'== [{label}] on {layout} ({"ok" if ok else "error"})\n{s}\n-- result: {res.strip()[:2000]}\n')
    if expect_ok and not ok: raise RuntimeError(f'{label}: {res[:400]}')
    return ok, res
def q(sql, e=None):
    ok, res = http(sql, e=e); assert ok, res; return res.strip()
# ---------------------------------------------------------------- DDL
def ddl(label):
    s = STMT[label]; lines = []
    for l in s.split('\n'):
        if l.startswith('--@single'):
            if CL: continue
            l = l[len('--@single'):].lstrip()
        elif l.startswith('--@cluster'):
            if not CL: continue
            l = l[len('--@cluster'):].lstrip()
        lines.append(l)
    s = '\n'.join(lines).replace('{{db}}', DB).replace('{{on_cluster}}', ' ON CLUSTER ctid' if CL else '')
    s = s.replace('{{cost_retention_months}}', '120').replace('{{storage_policy_local}}', '')
    for st in [x.strip().rstrip(';') for x in s.split(';\n') if x.strip()]:
        ok, res = http(st); RUN.add(label)
        LOG.write(f'== [{label}] on {layout} ({"ok" if ok else "error"})\n{st}\n-- result: {res.strip()[:300]}\n')
        assert ok, res
http(f"DROP DATABASE IF EXISTS {DB}{' ON CLUSTER ctid' if CL else ''} SYNC", db='default')
assert http(f"CREATE DATABASE {DB}{' ON CLUSTER ctid' if CL else ''}", db='default')[0]
for l in ['I1', 'I2', 'I3', 'I4', 'I5']: ddl(l)
# ---------------------------------------------------------------- the scope record
CONS = '1' if CL else '0'; QUORUM = ", insert_quorum = 'auto', insert_quorum_parallel = 0" if CL else ''
def scope_lit(t, prov, acct, per): return f"'{t}', '{prov}', '{acct}', toDateTime('{per}', 'UTC')"
def record(scopes, e=None):
    ok, res = run('I7', {'scopes': ', '.join(f'({scope_lit(*s)})' for s in scopes), 'consistency': CONS}, e=e)
    rows = [r.split('\t') for r in res.strip().split('\n') if r]
    return {(r[0], r[1], r[2], r[3]): r for r in rows}
def T64(x): return f"toDateTime64('{x}', 3, 'UTC')"
def write(scope, v1, owner, holder, attempt, lease_s=3600, e=None, owner_since='now64(3)', published_at='toDateTime64(0, 3)', weights_hash=0):
    tok = 'cost-scope/' + hashlib.sha256('\x1f'.join(scope).encode()).hexdigest()[:32] + f'/{v1}'
    sub = {'token': tok, 'quorum': QUORUM, 'scope': scope_lit(*scope), 'v + 1': v1, 'owner': owner,
           'owner_since': owner_since, 'holder': holder, 'lease_until': f'now64(3) + toIntervalSecond({lease_s})' if holder else 'toDateTime64(0, 3)',
           'published_at': published_at, 'weights_hash': weights_hash, 'attempt': attempt}
    ok, _ = run('I8', sub, e=e, expect_ok=False)
    for _ in range(150):
        ok2, res = run('I9', {'scope': scope_lit(*scope), 'v + 1': v1, 'consistency': CONS}, e=e, expect_ok=False)
        got = [x for x in res.split('\n') if x] if ok2 else []
        if got: return all(g == attempt for g in got)
        time.sleep(0.2)
    return False
def key(scope): return (scope[0], scope[1], scope[2], scope[3] + ' 00:00:00' if len(scope[3]) == 10 else scope[3])
def take(scope, source, attempt, e=None):
    r = record([scope], e).get(key(scope))
    v = int(r[4]) if r else 0; owner = r[5] if r else ''
    if owner not in ('', source): return 'refused:' + owner
    if r and r[6] != '' and r[7] > q("SELECT toString(now64(3, 'UTC'))", e=e): return 'busy: lease held'
    keep = dict(owner_since=T64(r[8]), published_at=T64(r[9]), weights_hash=r[10]) if r else {}
    if r and owner == '': keep['owner_since'] = 'now64(3)'
    return 'won' if write(scope, v + 1, source, attempt, attempt, e=e, **keep) else 'lost'
WEIGHTS = 867  # the fixture tenant's weights hash, written when a scope is published
def release(scope, source, attempt, e=None, published=False):
    r = record([scope], e)[key(scope)]; v = int(r[4])
    assert r[6] == attempt, r
    return write(scope, v + 1, source, '', attempt, e=e, owner_since=T64(r[8]), published_at='now64(3)' if published else T64(r[9]), weights_hash=WEIGHTS if published else r[10])
# ---------------------------------------------------------------- publishing
H12 = ('BillingAccountId,BillingCurrency,BillingPeriodStart,BillingPeriodEnd,ChargePeriodStart,ChargePeriodEnd,ChargeCategory,ChargeClass,'
       'ResourceId,PricingCurrency,InvoiceIssuerName,ProviderName,PublisherName,ServiceCategory,ServiceName,BilledCost,EffectiveCost,ListCost,ContractedCost,x_Note').split(',')
def row(acct, cur, bp, cs, ce, res, cls, pc, amt, note=''):
    bpe = {'2026-11-01': '2026-12-01', '2026-12-01': '2027-01-01'}[bp]
    return [acct, cur, bp + 'T00:00:00Z', bpe + 'T00:00:00Z', cs, ce, 'Usage', cls, res, pc, 'Prövider Ltd. ', 'Prövider Ltd. ', 'Prövider Ltd. ', 'Compute', 'Virtual Machines', amt, amt, amt, amt, note]
def csv(rows, header=H12): return ','.join(header) + '\n' + '\n'.join(','.join(r) for r in rows) + '\n'
DAY = ('2026-11-10T00:00:00Z', '2026-11-11T00:00:00Z')
S1 = [row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '100'), row('A', 'USD', '2026-11-01', *DAY, 'n2', '', 'USD', '120'), row('A', 'USD', '2026-11-01', *DAY, 'n3', '', 'NULL', '80', 'first')]
S2 = [row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '100'), row('A', 'USD', '2026-11-01', *DAY, 'n2', '', '', '110'),
      row('A', 'USD', '2026-11-01', '2026-11-30T12:00:00Z', '2026-12-01T12:00:00Z', 'n4', '', '', '40'), row('A', 'EUR', '2026-11-01', *DAY, 'n1', '', '', '10')]
S3 = [row('A', 'USD', '2026-12-01', *DAY, 'n2', 'Correction', '', '-30')]
EXTRA = [row('A', 'USD', '2026-11-01', *DAY, 'n5', '', '', '5')]
NOV, DEC = ('t1', 'P', 'A', '2026-11-01'), ('t1', 'P', 'A', '2026-12-01')
def s_tuple(s): return f"('{s[0]}', '{s[1]}', '{s[2]}', '{s[3]} 00:00:00')"
def SF(scopes):
    return ("(ifNull(nullIf(nullIf(toString(BillingAccountId), ''), 'NULL'), ''), parseDateTimeBestEffortOrNull(nullIf(nullIf(toString(BillingPeriodStart), ''), 'NULL'), 'UTC'))"
            " IN (" + ', '.join(f"('{sc[2]}', toDateTime('{sc[3]}', 'UTC'))" for sc in scopes) + ")")
def parse_into(attempt, body, scopes, version='1.2', header=H12):
    scope = scopes[0]
    src = "input('" + ', '.join(f'`{h}` Nullable(String)' for h in header) + "')"
    if header == H12 and version == '1.2':
        sql = fill('I13', {'attempt': attempt, 'tenant': scope[0], 'scope filter': SF(scopes)})
        RUN.add('I13')
    else:
        sql = parsegen.render(header, version, f'{DB}.cost_usage_stage', attempt, scope[1], f"'{scope[0]}'", src, SF(scopes))
    ok, res = http(sql, body=body, settings={'input_format_with_names_use_header': '1', 'format_csv_allow_single_quotes': '0', 'input_format_csv_trim_whitespaces': '0'})
    LOG.write(f'== [{"I13" if header == H12 and version == "1.2" else "parse"}] on {layout} ({"ok" if ok else "error"})\n{sql}\n-- result: {res.strip()[:600]}\n')
    return ok, res
def deliv_sub(scope, attempt, ck, mech, files, state, viol='map()', rows=0, extra=''):
    return {'tenant': f"'{scope[0]}'", 'attempt': attempt, 'content_key': ck, 'source': 'push:x', 'mechanism': mech, 'version': '1.2',
            'provider': f"'{scope[1]}'", 'account': f"'{scope[2]}'", 'period': f"toDateTime('{scope[3]}', 'UTC')", 'files': json.dumps(files).replace('"', "'"),
            'rows': rows, 'applied or emptied': state, 'violations': viol, 'quorum': QUORUM + extra if CL else ''}
def attempt(scopes, mech, files, bodies, stop_after_parse=False, fill_copy=False, e=None, extra=''):
    """One attempt through sections 2 and 6 over its covered scopes (one, or a list). files: the revisions; bodies:
    {revision: csv}. Every file is parsed once, into every scope taking something new from it, before any swap."""
    scopes = scopes if isinstance(scopes, list) else [scopes]
    CUR[0] = e or ep; a = uuid.uuid4().hex; ck = hashlib.sha256(json.dumps(sorted(files)).encode()).hexdigest()[:32]
    taken = []; done_scopes = set()
    try:
        for sc_ in scopes:
            t = take(sc_, 'push:x', a)
            if t != 'won': return 'not admitted: ' + t
            taken.append(sc_)
        todo = {}
        for sc_ in scopes:
            sc = scope_lit(*sc_)
            if fill_copy: todo[sc_] = files
            elif mech == 'overwrite':
                _, cur = run('I10', {'scope': sc, 'consistency': CONS}); todo[sc_] = [] if cur.strip() == ck else files
            else:
                _, done = run('I11', {'scope': sc, 'consistency': CONS}); done = set(x for x in done.split('\n') if x); todo[sc_] = [f for f in files if f not in done]
        new = [sc_ for sc_ in scopes if todo[sc_]]
        if not new: return 'nothing new'
        for sc_ in new: run('I12', {'s': s_tuple(sc_)})
        if fill_copy:
            for sc_ in new:
                q(f"INSERT INTO cost_usage_stage SELECT * FROM cost_usage WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({scope_lit(*sc_)}) AND cost_source = 'billed'")
        else:
            for f in sorted({f for sc_ in new for f in todo[sc_]}):
                into = [sc_ for sc_ in new if f in todo[sc_]]
                ok, res = parse_into(a, bodies[f], into)
                if not ok:
                    for sc_ in new: run('I12', {'s': s_tuple(sc_)})
                    return 'refused: ' + (re.search(r"Value passed to 'throwIf' function is non-zero: ([^.(]*)", res) or re.search(r'(.{0,80})', res)).group(1).strip()
        viol = {}
        if not fill_copy:
            _, v = run('I19', {'attempt': a})
            for line in v.strip().split('\n'):
                if line:
                    f_ = line.split('\t'); viol[(f_[0], f_[1], f_[2], f_[3][:10])] = f_[4] if f_[4] != '{}' else 'map()'
        if stop_after_parse: return 'stopped after the parse'
        for sc_ in new:
            sc = scope_lit(*sc_); s = s_tuple(sc_)
            n = q(f"SELECT count() FROM cost_usage_stage WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({sc})")
            fl = todo[sc_] if mech == 'append' else files
            vs = viol.get((sc_[0], sc_[1], sc_[2], sc_[3][:10]), 'map()')
            run('I14', deliv_sub(sc_, a, ck, mech, fl, 'publishing', vs, n, extra))
            assert record([sc_])[key(sc_)][6] == a
            if mech == 'append': run('I16', {'s': s})
            elif n == '0': run('I17', {'s': s})
            else: run('I15', {'s': s})
            run('I18', deliv_sub(sc_, a, ck, mech, fl, 'emptied' if (mech == 'overwrite' and n == '0') else 'applied', vs, n, extra))
            run('I12', {'s': s}); done_scopes.add(sc_)
        return 'published'
    except RuntimeError as x:
        return 'failed: ' + str(x)[:160]
    finally:
        for sc_ in taken: release(sc_, 'push:x', a, published=sc_ in done_scopes)
        CUR[0] = ep
def totals():
    share = ("toDecimal64(if(ChargePeriodEnd = ChargePeriodStart, 1, dateDiff('second', greatest(ChargePeriodStart, toDateTime('2026-11-01', 'UTC')), least(ChargePeriodEnd, toDateTime('2026-12-01', 'UTC')))), 0)"
             " / toDecimal64(if(ChargePeriodEnd = ChargePeriodStart, 1, dateDiff('second', ChargePeriodStart, ChargePeriodEnd)), 0)")
    bp = q("SELECT arrayStringConcat(groupArray(concat(BillingCurrency, ' ', toString(s))), ', ') FROM (SELECT BillingCurrency, sum(EffectiveCost) s FROM cost_usage_focus WHERE org_id = 't1' AND BillingPeriodStart = toDateTime('2026-11-01', 'UTC') GROUP BY 1 ORDER BY 1)")
    cal = q(f"SELECT arrayStringConcat(groupArray(concat(BillingCurrency, ' ', toString(s))), ', ') FROM (SELECT BillingCurrency, sum(EffectiveCost * {share}) s FROM cost_usage WHERE org_id = 't1' AND cost_source = 'billed' AND ChargePeriodStart < toDateTime('2026-12-01', 'UTC') AND (ChargePeriodEnd > toDateTime('2026-11-01', 'UTC') OR (ChargePeriodEnd = ChargePeriodStart AND ChargePeriodStart >= toDateTime('2026-11-01', 'UTC'))) GROUP BY 1 ORDER BY 1)")
    return f'billing period 2026-11 = {bp}; calendar November = {cal}'
P = open(f'{out}/publish-{layout}.txt', 'w')
def step(label, result): P.write(f'{label}: {result}; {totals()}\n'); P.flush()
F = {'s1': csv(S1), 's2': csv(S2), 's3': csv(S3), 'x': csv(EXTRA)}
step('delivery 1, overwrite (snapshot 1)', attempt(NOV, 'overwrite', ['s1'], F))
NQ = "SELECT groupArray((ResourceId, isNull(PricingCurrency))) FROM (SELECT ResourceId, PricingCurrency FROM cost_usage_focus WHERE org_id = 't1' ORDER BY ResourceId)"
P.write('  nulls of PricingCurrency by resource: ' + q(NQ) + '\n')
PUBQ = lambda: record([NOV])[key(NOV)][8:11]
before = PUBQ()
step('delivery 1 again, a whole new attempt', attempt(NOV, 'overwrite', ['s1'], F))
after = PUBQ(); P.write(f'  the record (owner_since, published_at, weights_hash) before and after the unchanged delivery: {before} {after}\n')
assert before == after and before[2] == str(WEIGHTS), (before, after)
step('an attempt of snapshot 2 stopped after its parse', attempt(NOV, 'overwrite', ['s2'], F, stop_after_parse=True))
step('delivery 2, a new attempt (snapshot 2)', attempt(NOV, 'overwrite', ['s2'], F))
step('delivery 3, append in December', attempt(DEC, 'append', ['s3'], F))
step('delivery 3 again, a whole new attempt', attempt(DEC, 'append', ['s3'], F))
step('snapshot 1 again', attempt(NOV, 'overwrite', ['s1'], F))
step('snapshot 2 again', attempt(NOV, 'overwrite', ['s2'], F))
step('November closed: the same group, mechanism append', attempt(NOV, 'append', ['s2'], F))
step('the group with one more file of USD 5, mechanism append', attempt(NOV, 'append', ['s2', 'x'], F))
step('a timer-style copy of November', attempt(NOV, 'overwrite', ['timer'], F, fill_copy=True))
step('a second timer-style copy', attempt(NOV, 'overwrite', ['timer2'], F, fill_copy=True))
step('snapshot 2 overwritten after the append', attempt(NOV, 'overwrite', ['s2'], F))
step('snapshot 2 again', attempt(NOV, 'overwrite', ['s2'], F))
T4A, T4B = ('t4', 'P', 'A', '2026-11-01'), ('t4', 'P', 'B', '2026-11-01')
pubB = row('B', 'USD', '2026-11-01', *DAY, 'n2', '', '', '7'); pubB[12] = ''
F['t4'] = csv([row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '3'), pubB])
r = attempt([T4A, T4B], 'overwrite', ['t4'], F)
V4 = q("SELECT groupArray((BillingAccountId, toString(violations))) FROM (SELECT BillingAccountId, violations FROM cost_deliveries WHERE org_id = 't4' AND state = 'applied' ORDER BY BillingAccountId)")
P.write(f"tenant t4, one file for accounts A and B, B's PublisherName empty: {r}; violations by scope {V4}\n")
assert V4 == "[('A','{}'),('B','{\\'PublisherName\\':\\'1\\'}')]", V4
T3A, T3B = ('t3', 'P', 'A', '2026-11-01'), ('t3', 'P', 'B', '2026-11-01')
F['t3a'] = csv([row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '100')]); F['t3b'] = csv([row('B', 'USD', '2026-11-01', *DAY, 'n1', '', '', 'ten')])
T3Q = "SELECT count() FROM cost_usage WHERE org_id = 't3'"
r = attempt([T3A, T3B], 'overwrite', ['t3a', 't3b'], F); P.write(f"tenant t3, two files, the second with a bad amount: {r}; t3's rows {q(T3Q)}\n")
T2 = ('t2', 'P', 'A', '2026-11-01'); F['t2'] = csv([row('A', 'USD', '2026-11-01', *DAY, 'n9', '', '', '70')]); F['t2empty'] = csv([row('B', 'USD', '2026-11-01', *DAY, 'n9', '', '', '1')])
T2Q = "SELECT sum(EffectiveCost) FROM cost_usage_focus WHERE org_id = 't2'"; T2C = "SELECT count() FROM cost_usage WHERE org_id = 't2'"
r = attempt(T2, 'overwrite', ['t2'], F); P.write('tenant t2, overwrite: ' + r + "; t2's November " + q(T2Q) + '\n')
r = attempt(T2, 'overwrite', ['t2empty'], F); P.write('tenant t2, an overwrite whose file has no rows for the scope: ' + r + "; t2's rows " + q(T2C) + '\n')
r = attempt(T2, 'overwrite', ['t2empty'], F); P.write('the same emptying overwrite again: ' + r + "; t2's rows " + q(T2C) + '\n')
P.write("delivery history rows of t1 (state, rows): " + q("SELECT groupArray((toString(state), rows)) FROM (SELECT state, rows FROM cost_deliveries WHERE org_id = 't1' ORDER BY applied_at)") + '\n')
if CL:
    LG = ('lag', 'P', 'A', '2026-11-01'); F['lag'] = csv([row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '100')])
    LQ = "SELECT toString(sum(EffectiveCost)) FROM cost_usage WHERE org_id = 'lag' SETTINGS select_sequential_consistency = 1"
    P.write('lag: first delivery: ' + attempt(LG, 'append', ['lag'], F) + '; ' + q(LQ) + '\n')
    q("SYSTEM STOP FETCHES cost_deliveries", e=ep2)
    try:
        r1 = attempt(LG, 'append', ['lag', 'x'], F, extra=', insert_quorum_timeout = 5000'); b1 = q(LQ)
        P.write('lag: an append of USD 5 on node 1, node 2 fetching no delivery history: ' + r1 + '; ' + b1 + '\n')
        assert r1.startswith('failed: I14: Code: 319.') and b1 == '100', (r1, b1)
    finally:
        q("SYSTEM START FETCHES cost_deliveries", e=ep2)
    time.sleep(5)
    r2 = attempt(LG, 'append', ['lag', 'x'], F, e=ep2); b2 = q(LQ)
    P.write('lag: the retry on node 2: ' + r2 + '; ' + b2 + '\n'); assert r2 == 'published' and b2 == '105', (r2, b2)
    AQ = "SELECT count() FROM cost_deliveries WHERE org_id = 'lag' AND state = 'applied' AND has(files, 'x') SETTINGS select_sequential_consistency = 1"
    P.write('lag: applied publications of the USD 5 file: ' + q(AQ) + '\n'); assert q(AQ) == '1'
    P.write('lag: the retry again on node 1: ' + attempt(LG, 'append', ['lag', 'x'], F) + '; ' + q(LQ) + '\n')
EQ = "SELECT groupUniqArray((partition, toString(delete_ttl_info_max))) FROM system.parts WHERE database = currentDatabase() AND table = 'cost_usage' AND active"
P.write("published parts' expiry: " + q(EQ) + '\n')
OQ = "SELECT groupArray((BillingCurrency, s)) FROM (SELECT BillingCurrency, sum(EffectiveCost) s FROM cost_usage_focus WHERE BillingPeriodStart = toDateTime('2026-11-01', 'UTC') GROUP BY 1 ORDER BY 1)"
if CL: P.write('the other node, billing period 2026-11: ' + q(OQ, e=ep2) + '\n')
P.close()
# ---------------------------------------------------------------- validation by version
V = open(f'{out}/validation-{layout}.txt', 'w')
H14 = [h for h in H12 if h not in ('ProviderName', 'PublisherName')] + ['ServiceProviderName']
r14 = row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '1'); r14 = r14[:11] + r14[13:] + ['Prövider Ltd. ']
for name, hdr, ver, rows in [('1.4 with an empty PricingCurrency', H14, '1.4', [r14]),
                             ('1.4 with PricingCurrency USD', H14, '1.4', [r14[:9] + ['USD'] + r14[10:]]),
                             ('1.2 with an empty PricingCurrency', H12, '1.2', [row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '1')]),
                             ('1.2 with an empty PublisherName', H12, '1.2', [row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '1')[:12] + [''] + row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '1')[13:]]),
                             ('1.2 without a PublisherName column', [h for h in H12 if h != 'PublisherName'], '1.2', [row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '1')[:12] + row('A', 'USD', '2026-11-01', *DAY, 'n1', '', '', '1')[13:]]),
                             ('1.2 with a bad date', H12, '1.2', [row('A', 'USD', '2026-11-01', 'not-a-date', DAY[1], 'n1', '', '', '1')])]:
    q("TRUNCATE TABLE cost_usage_stage"); a = 'v' + uuid.uuid4().hex[:8]
    ok, res = parse_into(a, csv(rows, hdr), [('tv', 'P', 'A', '2026-11-01')], ver, hdr)
    m = re.search(r"non-zero: ([^.(]*)", res)
    if ok:
        vq = parsegen.violations(hdr, ver, 'cost_usage_stage', a); vio = q(vq)
        stored = q("SELECT toString(tuple(PricingCurrency, PublisherName)) FROM cost_usage_stage WHERE delivery_id = '" + a + "'")
        V.write(f"{name}: accepted; (PricingCurrency, PublisherName) stored {stored}; violations {vio}\n")
    else: V.write(f"{name}: refused: {m.group(1).strip() if m else res[:160]}\n")
V.close()
# ---------------------------------------------------------------- the record read with keys (O5)
write(('t9', 'P', 'A', '2026-11-01'), 1, 'push:y', '', 'o5a'); write(('t9', 'P', 'B', '2026-11-01'), 1, 'push:y', '', 'o5b')
ok, res = run('I7', {'scopes': ', '.join(f'({scope_lit(*s)})' for s in [('t9', 'P', 'A', '2026-11-01'), ('t9', 'P', 'B', '2026-11-01'), ('t9', 'P', 'C', '2026-11-01')]), 'consistency': CONS})
open(f'{out}/record-read-{layout}.txt', 'w').write('three scopes asked, one free:\n' + res)
# ---------------------------------------------------------------- races
C = open(f'{out}/cas-{layout}.txt', 'w'); one = 0
for i in range(20):
    sc = (f'race{i}', 'P', 'A', '2026-11-01'); res = {}
    def go(src, e): res[src] = take(sc, src, uuid.uuid4().hex, e=e)
    th = [threading.Thread(target=go, args=('push:a', ep)), threading.Thread(target=go, args=('push:b', ep2))]
    [t.start() for t in th]; [t.join() for t in th]
    won = [k for k, v in res.items() if v == 'won']; one += len(won) == 1
    rec = record([sc])[key(sc)][5]
    C.write(f'race {i}: {res} record owner {rec}\n')
for i in range(10):
    sc = (f'same{i}', 'P', 'A', '2026-11-01'); res = {}
    def go2(n, e): res[n] = take(sc, 'collect:s', uuid.uuid4().hex, e=e)
    th = [threading.Thread(target=go2, args=('process 1', ep)), threading.Thread(target=go2, args=('process 2', ep2))]
    [t.start() for t in th]; [t.join() for t in th]
    one += sum(v == 'won' for v in res.values()) == 1
    C.write(f'same source race {i}: {res}\n')
sc = ('succ', 'P', 'A', '2026-11-01'); first = take(sc, 'collect:s', 'p1'); second = take(sc, 'collect:s', 'p2', e=ep2)
C.write(f'two successive takes by one source, the first lease live: {first}, {second}\n')
C.write(f'races with exactly one winner: {one} of 30\n'); C.close()
assert one == 30 and first == 'won' and second.startswith('busy'), (one, first, second)
# ---------------------------------------------------------------- the eviction case (single node)
if not CL:
    q("CREATE TABLE cso_evict AS cost_scope_owners ENGINE = MergeTree ORDER BY (org_id, source_provider, BillingAccountId, BillingPeriodStart, version) SETTINGS enable_block_number_column = 1, non_replicated_deduplication_window = 1")
    STMT['I8e'] = STMT['I8'].replace('.cost_scope_owners', '.cso_evict'); STMT['I9e'] = STMT['I9'].replace('.cost_scope_owners', '.cso_evict'); STMT['I7e'] = STMT['I7'].replace('.cost_scope_owners', '.cso_evict')
    E = open(f'{out}/cas-evicted.txt', 'w'); sc = ('ev', 'P', 'A', '2026-11-01')
    def ins(lbl, attempt, token):
        run(lbl, {'token': token, 'quorum': '', 'scope': scope_lit(*sc), 'v + 1': 1, 'owner': attempt, 'owner_since': 'now64(3)', 'holder': attempt,
                  'lease_until': 'now64(3)', 'published_at': 'now64(3)', 'weights_hash': 0, 'attempt': attempt})
    def rb(attempt):
        _, res = run('I9e', {'scope': scope_lit(*sc), 'v + 1': 1, 'consistency': '0'}); got = [x for x in res.split('\n') if x]
        return 'won' if got and all(g == attempt for g in got) else f'lost, read back {got}'
    ins('I8e', 'A', 'tok'); E.write(f'A: {rb("A")}\n')
    run('I8e', {'token': 'other1', 'quorum': '', 'scope': scope_lit('x', 'P', 'A', '2026-11-01'), 'v + 1': 1, 'owner': 'X', 'owner_since': 'now64(3)', 'holder': 'X', 'lease_until': 'now64(3)', 'published_at': 'now64(3)', 'weights_hash': 0, 'attempt': 'X'})
    run('I8e', {'token': 'other2', 'quorum': '', 'scope': scope_lit('y', 'P', 'A', '2026-11-01'), 'v + 1': 1, 'owner': 'Y', 'owner_since': 'now64(3)', 'holder': 'Y', 'lease_until': 'now64(3)', 'published_at': 'now64(3)', 'weights_hash': 0, 'attempt': 'Y'})
    ins('I8e', 'B', 'tok'); E.write(f'B: {rb("B")}\n')
    _, res = run('I7e', {'scopes': f'({scope_lit(*sc)})', 'consistency': '0'}); E.write(f'record: {res.strip()}\n'); E.close()
    q("DROP TABLE cso_evict")
# ---------------------------------------------------------------- the published files: scope read [I6] and parse
SM = open(f'{out}/samples-{layout}.txt', 'w')
STR = {'input_format_csv_use_best_effort_in_schema_inference': '0', 'input_format_with_names_use_header': '1', 'format_csv_allow_single_quotes': '0', 'input_format_csv_trim_whitespaces': '0'}
for fname, ver in [('focus_sample.csv', '1.0'), ('provider_b.csv', '1.0')]:
    src = f"file('{fname}', 'CSVWithNames')"
    ok, res = run('I21', {'source': src}); header = res.split('\n')[0].split('\t')
    ok, res = run('I6', {'org_id expression': "'ts'", 'source': src})
    scopes = sorted({tuple(r.split('\t')[2:4]) for r in res.strip().split('\n')})
    q("TRUNCATE TABLE cost_usage_stage")
    sf = SF([('ts', 'S', a_, p_) for a_, p_ in scopes])
    sql = parsegen.render(header, ver, f'{DB}.cost_usage_stage', 'sample', 'S', "'ts'", src, sf)
    ok, res = http(sql, settings=STR)
    LOG.write(f'== [parse of {fname}] on {layout} ({"ok" if ok else "error"})\n{sql}\n-- result: {res.strip()[:600]}\n')
    nullable = [h for h in header if h in parsegen.NULLABLE and h not in parsegen.MAPS]
    in_file = q("SELECT " + ', '.join(f"countIf(nullIf(nullIf(toString(`{h}`), ''), 'NULL') IS NULL)" for h in nullable) + f" FROM {src} SETTINGS input_format_csv_use_best_effort_in_schema_inference = 0").split('\t')
    stored = q("SELECT " + ', '.join(f"countIf(`{h}` IS NULL)" for h in nullable) + " FROM cost_usage_stage").split('\t')
    xcols = [h for h in header if h.startswith('x_')]
    exact = 0
    for h in xcols:
        f_ = q(f"SELECT cityHash64(arraySort(groupArray(ifNull(nullIf(nullIf(`{h}`, ''), 'NULL'), '')))) FROM {src} SETTINGS input_format_csv_use_best_effort_in_schema_inference = 0")
        s_ = q(f"SELECT cityHash64(arraySort(groupArray(x_columns['{h}']))) FROM cost_usage_stage")
        exact += f_ == s_
    xs = q("SELECT arrayStringConcat(arraySort(groupUniqArrayArray(mapKeys(x_columns))), ' ') FROM cost_usage_stage")
    SM.write(f"{fname}: scopes {len(scopes)}; one parse into them all {'ok' if ok else 'refused: ' + res[:200]}; rows staged {q('SELECT count() FROM cost_usage_stage')}; "
             f"nullable columns with equal null counts in file and stage {sum(a_ == b_ for a_, b_ in zip(in_file, stored))} of {len(nullable)}; "
             f"x_ columns whose stored values equal the file's strings {exact} of {len(xcols)}; x_columns keys: {xs[:300]}\n")
    if fname == 'provider_b.csv':
        SM.write('  x_BillingExchangeRateDate, file and stored, first row: ' + q(f"SELECT `x_BillingExchangeRateDate` FROM {src} LIMIT 1 SETTINGS input_format_csv_use_best_effort_in_schema_inference = 0") + ' / ' + q("SELECT x_columns['x_BillingExchangeRateDate'] FROM cost_usage_stage WHERE x_columns['x_BillingExchangeRateDate'] != '' LIMIT 1") + '\n')
SM.close()
# ---------------------------------------------------------------- the listing [I20]
ok, res = run('I20', {'listing': "file('*.csv', 'One')"}); open(f'{out}/listing-{layout}.txt', 'w').write(res)
# ---------------------------------------------------------------- TTL from a stage without it
q("CREATE TABLE stage_without_ttl AS cost_usage ENGINE = MergeTree PARTITION BY (org_id, source_provider, BillingAccountId, BillingPeriodStart) ORDER BY (org_id, BillingPeriodStart, ServiceName, ResourceId, ChargePeriodStart) SETTINGS allow_nullable_key = 1, auto_statistics_types = ''")
T = open(f'{out}/ttl-{layout}.txt', 'w')
for st, o in [('stage_without_ttl', 'ttla'), ('cost_usage_stage', 'ttlb')]:
    q(f"INSERT INTO {st} (org_id, source_provider, BillingAccountId, BillingCurrency, BillingPeriodStart, BillingPeriodEnd, ChargePeriodStart, ChargePeriodEnd, cost_source, EffectiveCost) VALUES ('{o}', 'P', 'A', 'USD', '2026-11-01 00:00:00', '2026-12-01 00:00:00', '2026-11-10 00:00:00', '2026-11-11 00:00:00', 'billed', 1)")
    q(f"ALTER TABLE cost_usage REPLACE PARTITION ('{o}', 'P', 'A', '2026-11-01 00:00:00') FROM {st}")
    TQ = "SELECT toString(delete_ttl_info_max) FROM system.parts WHERE database = currentDatabase() AND table = 'cost_usage' AND active AND partition LIKE '%" + o + "%'"
    T.write('published from ' + st + ': ' + q(TQ) + '\n')
q("DROP TABLE stage_without_ttl"); T.close()
DOC = [k for k in STMT if re.fullmatch(r'I\d+', k)]; missing = sorted(set(DOC) - RUN)
LOG.write(f'\nlabelled statements in the document: {sorted(DOC, key=lambda x: int(x[1:]))}\nnot run: {missing}\n'); LOG.close()
print('not run:', missing)

"""build.py <layout> <out dir>: writes the D9 forms' statements, filled as run_language.py fills them.
e7-cost.sql and e8-cost.sql: the cost part sent alone; e7-union.sql and e8-union.sql: [L7] and [L8]."""
import sys, os
here = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(here, '..'))
import langsql as L
layout, out = sys.argv[1:3]; M = os.path.join(here, '..', '..', 'sql')
import datetime as DT_
T = lambda s: str(int(DT_.datetime.fromisoformat(s).replace(tzinfo=DT_.timezone.utc).timestamp() * 1000)); END = 1796302800
D9 = {'t': "''", 'S': T('2026-12-02 13:00:00'), 'E': T('2026-12-03 13:00:00'), 'W': T('2026-12-03 13:00:00')}
R8 = dict(D9, gs=str((END - 86400 + 3600) * 1000), step='3600000', n='24', r='3600000')
def fill(s, sub):
    for k, v in sub.items(): s = s.replace('{' + k + '}', v)
    return s.replace('{{db}}', 'ctidp').replace('{dist}', '_dist' if layout == 'cluster' else '')
c7 = L.leaf(0, 'EffectiveCost', ['allocated'], f"\n  AND {L.lab('namespace')} = 'checkout'", ['BillingCurrency', 'cost_source'], join=True)
c8 = L.rng(0, 'EffectiveCost', ['billed'], '', ['BillingCurrency', 'cost_source', 'node'], join=True)
S = L.statements()
for name, cost, union, sub, metric in [('e7', c7, S['L7'], D9, f'metric-e7-{layout}.sql'), ('e8', c8, S['L8'], R8, f'metric-e8-rate-{layout}.sql')]:
    m = open(os.path.join(M, metric)).read().strip()
    open(f'{out}/{name}-cost.sql', 'w').write(fill(cost, sub))
    open(f'{out}/{name}-metric.sql', 'w').write(m)
    open(f'{out}/{name}-union.sql', 'w').write(fill(union, dict(sub, **{'metric part': m})))

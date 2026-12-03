"""d9sum.py <tag> <pclient output> <endpoint>...: per form, sums over every node's query_log the finished
queries whose initial query id is <tag>-<form>-r<round>-s<n> (warm-up rounds left out), per round:
disk (ReadBufferFromFileDescriptorReadBytes, OSReadBytes), ClickHouse CPU (UserTimeMicroseconds +
SystemTimeMicroseconds), NetworkSendBytes; adds PulsusDB's CPU and the statement bytes from pclient's
output; prints p25, median, p75 over the rounds."""
import sys, urllib.request, urllib.parse, collections, re
tag, pout, eps = sys.argv[1], sys.argv[2], sys.argv[3:]
def q(ep, sql): return urllib.request.urlopen(ep + '/?' + urllib.parse.urlencode({'database': 'default'}), sql.encode(), timeout=120).read().decode()
per = collections.defaultdict(lambda: [0, 0, 0, 0, 0])
for ep in eps:
    q(ep, 'SYSTEM FLUSH LOGS')
    for line in q(ep, f"""SELECT extract(initial_query_id, '^{tag}-([a-z]+)-r') AS form, toUInt32(extract(initial_query_id, '-r([0-9]+)-s')) AS round,
        sum(ProfileEvents['ReadBufferFromFileDescriptorReadBytes']), sum(ProfileEvents['OSReadBytes']),
        sum(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']), sum(ProfileEvents['NetworkSendBytes']), count()
        FROM system.query_log WHERE type = 'QueryFinish' AND initial_query_id LIKE '{tag}-%' AND initial_query_id NOT LIKE '{tag}-warm-%'
        GROUP BY form, round FORMAT TSV""").strip().split('\n'):
        if not line: continue
        f, r, *v = line.split('\t')
        for i, x in enumerate(v): per[(f, int(r))][i] += int(x)
pc = {m.group(1): (int(m.group(2)), int(m.group(3))) for m in re.finditer(r'^(\w+) rounds=\d+ pulsusdb_cpu_us p25=\d+ median=(\d+) p75=\d+ statement_bytes=(\d+)', open(pout).read(), re.M)}
def pct(v, p): v = sorted(v); return v[round((len(v) - 1) * p)]
print('form\trounds\tqueries a round\tdisk ReadBufferFromFileDescriptorReadBytes p25/median/p75\tOSReadBytes median\tClickHouse CPU us p25/median/p75\tPulsusDB CPU us median\tCPU both median\tNetworkSendBytes p25/median/p75\tstatement bytes\tnetwork both median')
for f in sorted({k[0] for k in per}):
    rows = [v for (ff, r), v in per.items() if ff == f]
    col = lambda i: [x[i] for x in rows]
    cpu, sb = pc[f]
    print(f"{f}\t{len(rows)}\t{pct(col(4), .5)}\t{pct(col(0), .25)}/{pct(col(0), .5)}/{pct(col(0), .75)}\t{pct(col(1), .5)}\t{pct(col(2), .25)}/{pct(col(2), .5)}/{pct(col(2), .75)}\t{cpu}\t{pct(col(2), .5) + cpu}\t{pct(col(3), .25)}/{pct(col(3), .5)}/{pct(col(3), .75)}\t{sb}\t{pct(col(3), .5) + sb}")

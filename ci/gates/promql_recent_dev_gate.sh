#!/usr/bin/env bash
# Issue #917 stage 1 part 2, the dev gate (plan §14): runs from a
# workstation over ssh, after the pull request's build is deployed to all
# three dev servers and `promql_recent_record.sh` has recorded the workload
# on each.
#
#   ci/gates/promql_recent_dev_gate.sh prepare    # the drop-in and peers.env, once
#   ci/gates/promql_recent_dev_gate.sh run        # four phases, then the verdict
#   ci/gates/promql_recent_dev_gate.sh rollback   # §14.6 steps 1, 2 and 4
#
# Inputs (environment):
#   GATE_HOSTS         three ssh targets, in PULSUS_PEERS order, space separated
#   GATE_REVISION      the revision every server's /buildinfo must report
#   GATE_OUT           a local directory for the report and the raw records
#   GATE_PEER_IPS      the three servers' private addresses, same order
#   GATE_PEER_PORT     one free port, the same on every server
#   GATE_API_PORT      the API's port (default 3100)
#   GATE_UNIT          the server's unit (default pulsusdb)
#   GATE_CONFIG_DIR    the directory of the server's environment files
#   GATE_PULSUS_ENV    the server's environment file there, read for the
#                      API's credentials (never printed)
#   GATE_WORKLOAD_DIR  the root-only directory the recording wrote to
#   GATE_CH_ENV        a file on each server to source for ClickHouse's
#                      CLICKHOUSE_USER and CLICKHOUSE_PASSWORD (never printed)
#   GATE_CH_PORT       ClickHouse's HTTP port on each server (default 8123)
#
# Every remote command runs as root through `sudo -n`. ClickHouse is only
# read: one statement at a time, `readonly=2`, at most 3 GiB each.
set -euo pipefail

cmd="${1:?usage: promql_recent_dev_gate.sh prepare|run|rollback}"
: "${GATE_HOSTS:?}" "${GATE_OUT:?}"
mkdir -p "$GATE_OUT"
exec python3 -I - "$cmd" <<'PY'
"""The dev gate of issue #917 stage 1 part 2 (plan §14)."""
import base64
import concurrent.futures
import json
import math
import os
import shlex
import subprocess
import sys
import time

E = os.environ
HOSTS = E["GATE_HOSTS"].split()
OUT = E["GATE_OUT"]
API = int(E.get("GATE_API_PORT", "3100"))
UNIT = E.get("GATE_UNIT", "pulsusdb")
CH_PORT = int(E.get("GATE_CH_PORT", "8123"))
CFG = E.get("GATE_CONFIG_DIR", "")
PULSUS_ENV = E.get("GATE_PULSUS_ENV", "")
WORK = E.get("GATE_WORKLOAD_DIR", "")
CH_ENV = E.get("GATE_CH_ENV", "")
MEM_MAX = 2_415_919_104
WARMUP_S, M_S, RESEND_S = 15 * 60, 25 * 60, 120
TERMINAL = ("QueryFinish", "ExceptionBeforeStart", "ExceptionWhileProcessing")
assert len(HOSTS) == 3, "GATE_HOSTS names three servers"


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def ssh(host, script, stdin=None, check=True):
    """Runs `script` with bash as root on `host`; its standard output."""
    r = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", host, "sudo", "-n", "bash", "-c", shlex.quote(script)],
        input=stdin, capture_output=True, text=True,
    )
    if check and r.returncode != 0:
        raise SystemExit(f"{host}: exit {r.returncode}: {r.stderr.strip()[-400:]}")
    return r.stdout


def each(fn, *args):
    with concurrent.futures.ThreadPoolExecutor(3) as ex:
        return list(ex.map(lambda h: fn(h, *args), HOSTS))


def save(name, obj):
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, indent=1, sort_keys=True)


def creds():
    # The API's pair, read from the server's own environment file on the
    # host and handed to curl through a file descriptor: never printed.
    return (f'set -a; . {shlex.quote(os.path.join(CFG, PULSUS_ENV))}; set +a; '
            'AUTH=(); if [ -n "${PULSUS_AUTH_USER:-}" ]; then '
            'AUTH=(--config <(printf \'user = "%s:%s"\\n\' "$PULSUS_AUTH_USER" "$PULSUS_AUTH_PASSWORD")); fi; ')


def api(host, path):
    return ssh(host, creds() + f'curl -sS --fail-with-body --max-time 10 "${{AUTH[@]}}" http://127.0.0.1:{API}{path}')


# -- switching (§14.1) ------------------------------------------------------

def peers_env(i):
    ips = E["GATE_PEER_IPS"].split()
    port = E["GATE_PEER_PORT"]
    lst = ",".join(f"p{j}={ip}:{port}" for j, ip in enumerate(ips))
    return lst, f"p{i}"


def prepare():
    secret = os.urandom(16).hex()
    for i, h in enumerate(HOSTS):
        lst, me = peers_env(i)
        env = os.path.join(CFG, "peers.env")
        ssh(h, f"""set -e
umask 077
mkdir -p /etc/systemd/system/{UNIT}.service.d
printf '[Service]\\nEnvironmentFile=-{env}\\n' > /etc/systemd/system/{UNIT}.service.d/917-gate.conf
cat > {env}.off
chmod 0600 {env}.off
systemctl daemon-reload""", stdin=f"PULSUS_PEERS={lst}\nPULSUS_PEER_SELF={me}\nPULSUS_PEER_SECRET={secret}\n")
    log("prepared: peers.env.off on every server, the drop-in loaded")


def switch(state):
    env = os.path.join(CFG, "peers.env")
    for h in HOSTS:
        if state == "on":
            ssh(h, f"[ -f {env} ] || mv {env}.off {env}")
        else:
            ssh(h, f"[ -f {env}.off ] || mv {env} {env}.off")
    for h in HOSTS:
        ssh(h, f"systemctl restart {UNIT}")
        ssh(h, f"for i in $(seq 1 120); do curl -sf -o /dev/null http://127.0.0.1:{API}/ready && exit 0; sleep 1; done; exit 1")
    log("switched", state)


def rollback():
    env = os.path.join(CFG, "peers.env")
    for h in HOSTS:
        ssh(h, "systemctl stop 'gate917-*' 2>/dev/null || true", check=False)
    switch("off")
    for h in HOSTS:
        ssh(h, f"rm -f /etc/systemd/system/{UNIT}.service.d/917-gate.conf {env} {env}.off; systemctl daemon-reload")
    log("rolled back; step 3 (reinstalling the previous release) is by hand if the build is at fault")


# -- process figures ----------------------------------------------------------

PROC = r"""
for name in pulsusdb clickhouse-server; do
  pid=$(pgrep -o -x "$name" || pgrep -o -f "/$name" || true)
  [ -n "$pid" ] || { echo "$name none"; continue; }
  read -r -a st < /proc/$pid/stat
  rb=$(awk '/^read_bytes/ {print $2}' /proc/$pid/io)
  rss=$(awk '/^VmRSS/ {print $2}' /proc/$pid/status)
  hwm=$(awk '/^VmHWM/ {print $2}' /proc/$pid/status)
  echo "$name $pid ${st[13]} ${st[14]} ${st[21]} $rb $rss $hwm"
done
echo tck $(getconf CLK_TCK)
"""


def proc(host):
    out = {}
    tck = 100
    for line in ssh(host, PROC).splitlines():
        f = line.split()
        if f[0] == "tck":
            tck = int(f[1])
        elif len(f) == 8:
            out[f[0]] = {"pid": int(f[1]), "cpu_ticks": int(f[2]) + int(f[3]), "start": int(f[4]),
                         "read_bytes": int(f[5]), "rss_kb": int(f[6]), "hwm_kb": int(f[7])}
    out["tck"] = tck
    return out


def metric_sum(text, name, labels=()):
    n = 0.0
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        series, _, v = line.rpartition(" ")
        base = series.split("{", 1)[0]
        if base == name and all(f'{k}="{val}"' in series for k, val in labels):
            n += float(v)
    return n


# -- the replay and the pairs (§14.2, §14.3), run on each server -------------

HELPER = r'''
import concurrent.futures, hashlib, json, os, sys, threading, time, urllib.parse, urllib.request, urllib.error
mode, work, out, port, auth = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5]
KEEP = ("query", "lookback_delta", "limit", "stats", "timeout", "time")
def dec(v): return urllib.parse.unquote(v)
rows = []
for line in open(os.path.join(work, "workload.tsv")):
    f = line.rstrip("\n").split("\t")
    rows.append({"offset": int(f[1]), **{k: dec(v) for k, v in zip(KEEP, f[2:8])}, "tenant": dec(f[8]), "explain": dec(f[9])})
def send(r, extra=()):
    params = [(k, r[k]) for k in KEEP if r.get(k) and k != "time"] + list(extra)
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/v1/query", data=urllib.parse.urlencode(params).encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"})
    if auth: req.add_header("Authorization", "Basic " + auth)
    if r["tenant"]: req.add_header("X-Scope-OrgID", r["tenant"])
    if r["explain"]: req.add_header("X-Pulsus-Explain", r["explain"])
    t0 = time.time()
    try:
        resp = urllib.request.urlopen(req, timeout=180)
        status, body, hdr = resp.status, resp.read(), resp.headers
    except urllib.error.HTTPError as e:
        status, body, hdr = e.code, e.read(), e.headers
    except Exception:
        return {"status": 0, "wall_ms": int((time.time() - t0) * 1000), "query_id": "", "recent": "", "body": b""}
    return {"status": status, "wall_ms": int((time.time() - t0) * 1000), "query_id": hdr.get("x-pulsus-query-id", ""),
            "recent": hdr.get("x-pulsus-recent", ""), "body": body}
def series(body):
    try: return len(json.loads(body)["data"]["result"])
    except Exception: return -1
def norm(body):
    try:
        d = json.loads(body)
    except Exception:
        return hashlib.sha256(body).hexdigest()
    w = [x for x in d.get("warnings", []) if "stats" not in x.lower()]
    if w: d["warnings"] = w
    else: d.pop("warnings", None)
    return hashlib.sha256(json.dumps(d, sort_keys=True).encode()).hexdigest()
res, lock = [], threading.Lock()
if mode == "replay":
    start = time.time()
    def one(i, r):
        time.sleep(max(0, start + r["offset"] / 1000 - time.time()))
        sent = int(time.time() * 1000)
        x = send(r)
        with lock:
            res.append({"index": i, "send_ms": sent, "status": x["status"], "wall_ms": x["wall_ms"],
                        "query_id": x["query_id"], "recent": x["recent"], "series": series(x["body"])})
    todo = [(i, r) for i, r in enumerate(rows) if r["offset"] < 25 * 60_000]
    with concurrent.futures.ThreadPoolExecutor(64) as ex:
        list(ex.map(lambda a: one(*a), todo))
else:
    # P: every distinct request, three pairs each, at most four at once.
    cands, seen, members = [], {}, {}
    for i, r in enumerate(rows):
        key = tuple(r[k] for k in KEEP if k != "time") + (r["tenant"], r["explain"])
        if key not in seen:
            seen[key] = len(cands); cands.append((len(cands), r))
        members.setdefault(seen[key], []).append(i)
    def pair(c, rep):
        ci, r = c
        T = (int(time.time()) - 60) // 15 * 15
        tries = []
        for wait in (0, 60, 120):
            if wait: time.sleep(max(0, T + 60 + wait - time.time()))
            a = send(r, [("time", str(T))]); b = send(r, [("time", str(T)), ("stats", "all")])
            same = a["status"] == 200 and b["status"] == 200 and norm(a["body"]) == norm(b["body"])
            tries.append({"recent": a["recent"], "qid": a["query_id"], "stats_qid": b["query_id"], "status": a["status"],
                          "stats_status": b["status"], "digest": norm(a["body"]), "same": same})
            if same: break
        with lock:
            res.append({"candidate": ci, "rep": rep, "T": T, "tries": tries})
    with concurrent.futures.ThreadPoolExecutor(4) as ex:
        list(ex.map(lambda a: pair(*a), [(c, k) for c in cands for k in range(3)]))
with open(out, "w") as f:
    json.dump(res if mode == "replay" else {"pairs": res, "members": members}, f)
'''


def run_helper(host, mode, tag):
    path = os.path.join(WORK, f"gate-{tag}.json")
    helper = os.path.join(WORK, "gate_helper.py")
    b64 = base64.b64encode(HELPER.encode()).decode()
    ssh(host, f"""set -e
umask 077
echo {b64} | base64 -d > {helper}
{creds()}A=""; [ -n "${{PULSUS_AUTH_USER:-}}" ] && A=$(printf '%s:%s' "$PULSUS_AUTH_USER" "$PULSUS_AUTH_PASSWORD" | base64 -w0)
systemd-run --unit=gate917-{mode}-{tag} --wait --collect -q python3 -I {helper} {mode} {WORK} {path} {API} "$A" """)
    return json.loads(ssh(host, f"cat {path}"))


# -- one phase (§14.3) --------------------------------------------------------

def phase(name, state):
    switch(state)
    t0 = time.time()
    starts = each(lambda h: {k: v["start"] for k, v in proc(h).items() if k != "tck"})
    log(name, "warm-up")
    time.sleep(max(0, t0 + WARMUP_S - time.time()))
    rec = {"name": name, "state": state, "starts": starts}
    rec["m_start"] = each(proc)
    rec["m_start_metrics"] = each(api, "/metrics")
    samples = {"rss": [[] for _ in HOSTS], "recent_bytes": [[] for _ in HOSTS], "load": [[] for _ in HOSTS]}
    stop = [False]

    def sampler():
        n = 0
        while not stop[0]:
            for i, h in enumerate(HOSTS):
                samples["load"][i].append(ssh(h, "cut -d' ' -f1 /proc/loadavg", check=False).strip())
                if n % 6 == 0:
                    p = proc(h).get("pulsusdb", {})
                    samples["rss"][i].append(p.get("rss_kb", 0) * 1024)
                    samples["recent_bytes"][i].append(metric_sum(api(h, "/metrics"), "pulsus_recent_bytes"))
            n += 1
            time.sleep(10)

    with concurrent.futures.ThreadPoolExecutor(1) as ex:
        fut = ex.submit(sampler)
        log(name, "window M: the replay")
        rec["replay"] = each(run_helper, "replay", name)
        stop[0] = True
        fut.result()
    rec["m_end"] = each(proc)
    rec["m_end_metrics"] = each(api, "/metrics")
    rec["samples"] = samples
    log(name, "window P and the re-sends")
    rec["pairs"] = each(run_helper, "pairs", name)
    rec["e_proc"] = each(proc)
    rec["e_metrics"] = each(api, "/metrics")
    log(name, "E read; the query log in 60 s")
    time.sleep(60)
    ids = set()
    for srv in rec["replay"]:
        ids.update(x["query_id"] for x in srv if x["query_id"])
    for srv in rec["pairs"]:
        for p in srv["pairs"]:
            for t in p["tries"]:
                ids.update(x for x in (t["qid"], t["stats_qid"]) if x)
    rec["query_log"] = [query_log(h, sorted(ids), t0) for h in HOSTS]  # one server at a time
    save(f"phase-{name}.json", rec)
    return rec


QL = """SELECT query_id, query_start_time_microseconds, type, is_initial_query, log_comment,
 ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us,
 ProfileEvents['OSReadBytes'] AS os_read, ProfileEvents['NetworkSendBytes'] AS net_send,
 read_rows, read_bytes, result_bytes
FROM system.query_log
WHERE event_time >= toDateTime({since}) AND log_comment IN (SELECT id FROM ids)
FORMAT JSONEachRow"""


def query_log(host, ids, since):
    q = QL.format(since=int(since) - 60)
    body = "\n".join(ids) + "\n"
    out = ssh(host, f"""set -e
set -a; . {shlex.quote(CH_ENV)}; set +a
f=$(mktemp -p {WORK}); trap 'rm -f "$f"' EXIT; cat > "$f"
curl -sS --fail-with-body --max-time 600 \\
  --config <(printf 'user = "%s:%s"\\n' "$CLICKHOUSE_USER" "$CLICKHOUSE_PASSWORD") \\
  -F "ids=@$f" \\
  --data-urlencode {shlex.quote('query=' + q)} -G \\
  'http://127.0.0.1:{CH_PORT}/?readonly=2&max_memory_usage=3221225472&ids_structure=id+String&ids_format=TSV'
""", stdin=body)
    return [json.loads(l) for l in out.splitlines() if l.strip()]


# -- the figures and the verdict (§14.4, §14.5) ------------------------------

def statements(rec):
    """Per log_comment: the initial statements in any terminal state, the
    sums over terminal rows, and the starts with no end. A statement is
    paired by (query_id, query_start_time_microseconds) on its own server."""
    per = {}
    open_starts = []
    for server, rows in enumerate(rec["query_log"]):
        started, ended = {}, {}
        for r in rows:
            key = (r["query_id"], r["query_start_time_microseconds"])
            if r["type"] == "QueryStart":
                started[key] = r
            elif r["type"] in TERMINAL:
                ended[key] = r
        open_starts += [(server,) + k for k in started if k not in ended]
        for r in ended.values():
            p = per.setdefault(r["log_comment"], {"n": 0, "exceptions": 0, "cpu_us": 0, "os_read": 0,
                                                   "net_send": 0, "read_rows": 0, "read_bytes": 0, "result_bytes": 0})
            if r["type"] != "QueryFinish":
                p["exceptions"] += 1
            for k in ("cpu_us", "os_read", "net_send"):
                p[k] += int(r[k])
            if int(r["is_initial_query"]):
                p["n"] += 1
                for k in ("read_rows", "read_bytes", "result_bytes"):
                    p[k] += int(r[k])
    return per, open_starts


def judge(phases):
    report = {"conditions": {}, "reported": {}, "void": []}
    off = [p for p in phases if p["state"] == "off"]
    on = [p for p in phases if p["state"] == "on"]
    st = {p["name"]: statements(p) for p in phases}
    withheld = []
    for p in phases:
        if st[p["name"]][1]:
            withheld.append(f"{p['name']}: {len(st[p['name']][1])} statements started with no end")
        for i, h in enumerate(HOSTS):
            for name in ("pulsusdb", "clickhouse-server"):
                a = p["starts"][i].get(name)
                b = p["e_proc"][i].get(name, {}).get("start")
                if a != b:
                    report["void"].append(f"{p['name']} {h}: {name} restarted during the phase")
        if p["state"] == "off":
            bad = sum(1 for srv in p["replay"] for x in srv if x["status"] != 200)
            if bad:
                report["void"].append(f"{p['name']}: {bad} replayed requests failed in an off phase")

    def counts(p):
        return {(i, x["index"]): (st[p["name"]][0].get(x["query_id"], {}).get("n", 0), x["series"])
                for i, srv in enumerate(p["replay"]) for x in srv}

    off_counts = [counts(p) for p in off]
    # J1
    j1, exceptions = [], []
    for p in on:
        per = st[p["name"]][0]
        served_ids = [x["query_id"] for srv in p["replay"] for x in srv if x["recent"] == "served"]
        for srv in p["pairs"]:
            for pr in srv["pairs"]:
                served_ids += [t["qid"] for t in pr["tries"] if t["recent"] == "served"]
        for q in served_ids:
            if per.get(q, {}).get("n", 0) or per.get(q, {}).get("exceptions", 0):
                j1.append(f"{p['name']}: served {q} logged statements")
        for (i, idx), (n, nser) in counts(p).items():
            x = next(x for x in p["replay"][i] if x["index"] == idx)
            if x["recent"] == "served":
                continue
            offs = [oc.get((i, idx)) for oc in off_counts]
            if any(o is not None and o[0] == n for o in offs):
                continue
            changed = len({o for o in offs if o is not None}) > 1
            entry = f"{p['name']} server {i} request {idx}: {n} statements, off phases {offs}"
            (exceptions if changed else j1).append(entry)
    report["conditions"]["J1"] = not j1
    report["reported"]["J1_failures"] = j1[:200]
    report["reported"]["J1_exceptions_changed_off_answer"] = exceptions
    # J2
    j2, missing = [], []
    for p in on:
        per = st[p["name"]][0]
        for i, h in enumerate(HOSTS):
            served_rows = {x["index"] for x in p["replay"][i] if x["recent"] == "served"}
            pairs = p["pairs"][i]["pairs"]
            # Eligible: a candidate one of whose M requests answered served.
            eligible = {int(c) for c, rows in p["pairs"][i]["members"].items()
                        if served_rows.intersection(rows)}
            if not eligible:
                j2.append(f"{p['name']} {h}: no eligible candidate")
            for c in eligible:
                good = 0
                for pr in (x for x in pairs if x["candidate"] == c):
                    last = pr["tries"][-1]
                    first = pr["tries"][0]
                    if not last["same"] or last["recent"] != "served":
                        if first["recent"] == "served":
                            j2.append(f"{p['name']} {h} candidate {c}: a pair differs after its last re-send")
                        continue
                    if (first["recent"] == "served" and per.get(first["qid"], {}).get("n", 0) == 0
                            and per.get(first["stats_qid"], {}).get("n", 0) >= 1):
                        good += 1
                if good < 3:
                    missing.append(f"{p['name']} {h} candidate {c}: {good} qualifying pairs")
    report["conditions"]["J2"] = not j2
    report["reported"]["J2_failures"] = j2[:200]
    report["reported"]["J2_missing_coverage"] = missing
    if missing:
        withheld.append(f"{len(missing)} eligible candidates short of 3 qualifying pairs")

    def ch(p, key):
        ids = {x["query_id"] for srv in p["replay"] for x in srv if x["query_id"]}
        return sum(v[key] for k, v in st[p["name"]][0].items() if k in ids)

    def spread_ok(key, lower_is_better=True):
        o = [ch(p, key) for p in off]
        n = [ch(p, key) for p in on]
        spread = abs(o[0] - o[1])
        return sum(o) / 2 - sum(n) / 2 > spread, {"off": o, "on": n, "spread": spread}

    report["conditions"]["J3"], report["reported"]["clickhouse_cpu_us"] = spread_ok("cpu_us")
    report["conditions"]["J4"], report["reported"]["clickhouse_os_read_bytes"] = spread_ok("os_read")
    report["reported"]["clickhouse_network_send_bytes"] = {p["name"]: ch(p, "net_send") for p in phases}
    for k in ("read_rows", "read_bytes", "result_bytes"):
        report["reported"][f"replay_{k}"] = {p["name"]: ch(p, k) for p in phases}
    # J5
    j5 = []
    for i, h in enumerate(HOSTS):
        for p in on:
            hwm = p["e_proc"][i]["pulsusdb"]["hwm_kb"] * 1024
            ev = metric_sum(p["e_metrics"][i], "pulsus_recent_evictions_total")
            if hwm > 0.9 * MEM_MAX:
                j5.append(f"{p['name']} {h}: VmHWM {hwm}")
            if ev:
                j5.append(f"{p['name']} {h}: {ev} evictions")
        mean = lambda xs: sum(xs) / len(xs) if xs else 0.0
        rss_on = mean([x for p in on for x in p["samples"]["rss"][i]])
        rss_off = mean([x for p in off for x in p["samples"]["rss"][i]])
        rb_on = mean([x for p in on for x in p["samples"]["recent_bytes"][i]])
        if rss_on - rss_off > 1.5 * rb_on:
            j5.append(f"{h}: RSS on {rss_on:.0f} - off {rss_off:.0f} > 1.5 x {rb_on:.0f}")
    report["conditions"]["J5"] = not j5
    report["reported"]["J5_failures"] = j5
    # J6
    calls = bad = 0
    buckets = {}
    for p in on:
        for text in p["e_metrics"]:
            calls += metric_sum(text, "pulsus_peer_calls_total", [("call", "samples")])
            bad += metric_sum(text, "pulsus_peer_calls_total", [("call", "samples"), ("result", "timeout")])
            bad += metric_sum(text, "pulsus_peer_calls_total", [("call", "samples"), ("result", "error")])
            for line in text.splitlines():
                if line.startswith("pulsus_peer_call_seconds_bucket{"):
                    le = line.split('le="', 1)[1].split('"', 1)[0]
                    buckets[le] = buckets.get(le, 0) + float(line.rsplit(" ", 1)[1])
    total = buckets.get("+Inf", 0)
    p99 = next((float(le) for le, n in sorted(((k, v) for k, v in buckets.items() if k != "+Inf"),
                                               key=lambda kv: float(kv[0])) if total and n >= 0.99 * total), math.inf)
    report["conditions"]["J6"] = calls > 0 and bad <= 0.01 * calls and p99 <= 0.1
    report["reported"]["peer_samples_calls"] = {"calls": calls, "timeout_or_error": bad, "p99_bucket_s": p99}
    # J7
    j7 = sum(1 for p in on for srv in p["replay"] for x in srv if x["status"] != 200)
    report["conditions"]["J7"] = j7 == 0
    # J8
    def pcpu(p):
        return sum((p["m_end"][i]["pulsusdb"]["cpu_ticks"] - p["m_start"][i]["pulsusdb"]["cpu_ticks"])
                   / p["m_start"][i]["tck"] for i in range(3))
    o = [pcpu(p) for p in off]
    n = [pcpu(p) for p in on]
    spread = abs(o[0] - o[1])
    report["conditions"]["J8"] = sum(n) / 2 - sum(o) / 2 <= spread + 0.10 * sum(o) / 2
    report["reported"]["pulsusdb_cpu_s"] = {"off": o, "on": n, "spread": spread}
    report["reported"]["peer_bytes"] = {p["name"]: metric_sum("\n".join(p["e_metrics"]), "pulsus_peer_bytes_total") for p in phases}
    report["reported"]["served_share"] = {p["name"]: sum(1 for srv in p["replay"] for x in srv if x["recent"] == "served")
                                          / max(1, sum(len(srv) for srv in p["replay"])) for p in phases}
    report["withheld"] = withheld
    passed = all(report["conditions"].values()) and not withheld and not report["void"]
    report["verdict"] = "void" if report["void"] else ("pass" if passed else "fail")
    return report


def run():
    rev = E["GATE_REVISION"]
    for h in HOSTS:
        got = json.loads(api(h, "/buildinfo")).get("revision")
        if got != rev:
            raise SystemExit(f"{h}: /buildinfo revision {got}, not {rev}")
    sums = each(lambda h: ssh(h, f"sha256sum {os.path.join(WORK, 'workload.tsv')}").split()[0])
    save("workload-sha256.json", dict(zip(HOSTS, sums)))
    phases = [phase(n, s) for n, s in (("off1", "off"), ("on1", "on"), ("on2", "on"), ("off2", "off"))]
    report = judge(phases)
    save("report.json", report)
    log("verdict:", report["verdict"], json.dumps(report["conditions"]))


{"prepare": prepare, "run": run, "rollback": rollback}[sys.argv[1]]()
PY

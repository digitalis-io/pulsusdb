#!/usr/bin/env bash
# Issue #917 stage 1 part 2, the dev gate's workload (plan §14.2): records
# 30 minutes of this server's own instant-query traffic, once, before the
# gate's first phase. Run as root on each dev server.
#
#   ci/gates/promql_recent_record.sh <server-index> <api-port> <out-dir>
#
# The capture reads the TCP traffic to <api-port> on the loopback interface,
# where the local dashboard and collector clients send their queries in
# plain HTTP/1.1. It is read as a stream and parsed in memory: raw packets
# and headers are never written to disk. Of each `/api/v1/query` request it
# keeps only the parameters `query`, `lookback_delta`, `limit`, `stats`,
# `timeout` and `time` (from the query string of a GET or the form body of a
# POST), the tenant header (`X-Scope-OrgID`) and the explain header
# (`X-Pulsus-Explain`). Every other header, `Authorization` and `Cookie`
# included, is dropped unread.
#
# A request with an explicit `time`, or whose query holds an `@` with a
# number, reads a fixed instant and is left out of the replay; the number
# left out is counted.
#
# RECORD_PCAP=<file> reads a capture file instead of the live interface,
# for a synthetic capture in a local test; only then may it run without
# root. RECORD_WINDOW_S is the validity window (default 1500, 25 minutes).
#
# Output, only in <out-dir>, which is created owned by root with mode 0700:
#   workload.tsv   server, offset_ms, query, lookback_delta, limit, stats,
#                  timeout, time, tenant, explain (each field percent-encoded
#                  where it holds a tab, a newline or a percent sign)
#   record.txt     the counts and the validity check
#   metrics.0.txt  `/metrics` at the capture's start
#   metrics.25.txt `/metrics` at minute 25
#
# Valid when the parsed `/api/v1/query` requests of minutes 0 to 25 number
# at least 95 % of the change in `pulsus_http_requests_total{route=
# "/api/v1/query"}` (every status) over the same 25 minutes; otherwise the
# script exits 2 and the recording is made again.
set -euo pipefail

server="${1:?usage: promql_recent_record.sh <server-index> <api-port> <out-dir>}"
port="${2:?usage: promql_recent_record.sh <server-index> <api-port> <out-dir>}"
out="${3:?usage: promql_recent_record.sh <server-index> <api-port> <out-dir>}"
minutes="${RECORD_MINUTES:-30}"
window_s="${RECORD_WINDOW_S:-1500}"
pcap="${RECORD_PCAP:-}"

umask 077
mkdir -p "$out"
if [ -z "$pcap" ]; then
  [ "$(id -u)" -eq 0 ] || { echo "run as root" >&2; exit 1; }
  chown root:root "$out"
else
  pcap="$(cd "$(dirname "$pcap")" && pwd)/$(basename "$pcap")"
fi
chmod 0700 "$out"
cd "$out"

metrics() {
  curl -sS --fail-with-body --max-time 10 "http://127.0.0.1:${port}/metrics"
}

metrics >metrics.0.txt
(
  sleep "$window_s"
  metrics >metrics.25.txt
) &
metrics_pid=$!

# The parser is given as an argument: its standard input is the capture.
parser=$(cat <<'PY'
import struct
import sys
import urllib.parse

server = sys.argv[1]
window_ms = int(sys.argv[2]) * 1000
KEEP = ("query", "lookback_delta", "limit", "stats", "timeout", "time")

def enc(v):
    return v.replace("%", "%25").replace("\t", "%09").replace("\n", "%0A").replace("\r", "%0D")

def read_exact(f, n):
    b = f.read(n)
    if len(b) < n:
        raise EOFError
    return b

stdin = sys.stdin.buffer
try:
    gh = read_exact(stdin, 24)
except EOFError:
    sys.exit("no capture")
magic = struct.unpack("<I", gh[:4])[0]
if magic in (0xA1B2C3D4, 0xA1B23C4D):
    order = "<"
elif magic in (0xD4C3B2A1, 0x4D3CB2A1):
    order = ">"
else:
    sys.exit("not a capture stream")
nano = magic in (0xA1B23C4D, 0x4D3CB2A1)
linktype = struct.unpack(order + "I", gh[20:24])[0]

streams = {}   # (src, sport) -> [next_seq, bytearray, first_ts_of_pending]
start_ms = None
counts = {"parsed": 0, "parsed_in_window": 0, "kept": 0, "fixed_instant": 0, "other_route": 0}
rows = []

def at_number(q):
    # `@ <number>` (not `@ start()` / `@ end()`).
    i = q.find("@")
    while i >= 0:
        rest = q[i + 1:].lstrip()
        if rest[:1].isdigit() or rest[:1] in "+-.":
            return True
        i = q.find("@", i + 1)
    return False

def handle(head, body, ts_ms):
    lines = head.split(b"\r\n")
    try:
        method, target, _ = lines[0].decode("latin-1").split(" ", 2)
    except ValueError:
        return
    path, _, qs = target.partition("?")
    if path != "/api/v1/query":
        counts["other_route"] += 1
        return
    tenant = explain = ""
    ctype = ""
    for line in lines[1:]:
        name, _, value = line.partition(b":")
        n = name.strip().lower()
        # Only these three are read; every other header is skipped unread.
        if n == b"x-scope-orgid":
            tenant = value.strip().decode("latin-1")
        elif n == b"x-pulsus-explain":
            explain = value.strip().decode("latin-1")
        elif n == b"content-type":
            ctype = value.strip().decode("latin-1").lower()
    pairs = urllib.parse.parse_qsl(qs, keep_blank_values=True)
    if method == "POST" and ctype.startswith("application/x-www-form-urlencoded"):
        pairs += urllib.parse.parse_qsl(body.decode("utf-8", "replace"), keep_blank_values=True)
    kept = {}
    for k, v in pairs:
        if k in KEEP and k not in kept:
            kept[k] = v
    offset = ts_ms - start_ms
    counts["parsed"] += 1
    if offset < window_ms:
        counts["parsed_in_window"] += 1
    if kept.get("time", "") != "" or at_number(kept.get("query", "")):
        counts["fixed_instant"] += 1
        return
    counts["kept"] += 1
    rows.append([server, str(offset)] + [enc(kept.get(k, "")) for k in KEEP] + [enc(tenant), enc(explain)])

def feed(key, ts_ms):
    buf = streams[key][1]
    while True:
        end = buf.find(b"\r\n\r\n")
        if end < 0:
            return
        head = bytes(buf[:end])
        length = 0
        for line in head.split(b"\r\n")[1:]:
            name, _, value = line.partition(b":")
            if name.strip().lower() == b"content-length":
                try:
                    length = int(value.strip())
                except ValueError:
                    length = 0
        if len(buf) < end + 4 + length:
            return
        body = bytes(buf[end + 4:end + 4 + length])
        del buf[:end + 4 + length]
        handle(head, body, streams[key][2] or ts_ms)
        streams[key][2] = None

while True:
    try:
        ph = read_exact(stdin, 16)
    except EOFError:
        break
    sec, frac, incl, _orig = struct.unpack(order + "IIII", ph)
    try:
        pkt = read_exact(stdin, incl)
    except EOFError:
        break
    ts_ms = sec * 1000 + (frac // 1_000_000 if nano else frac // 1000)
    if start_ms is None:
        start_ms = ts_ms
    if linktype == 1:          # Ethernet (the loopback device's own framing)
        if len(pkt) < 14:
            continue
        etype = struct.unpack("!H", pkt[12:14])[0]
        ip = pkt[14:]
    elif linktype == 113:      # Linux cooked capture
        etype = struct.unpack("!H", pkt[14:16])[0]
        ip = pkt[16:]
    else:
        continue
    if etype == 0x0800:
        ihl = (ip[0] & 0x0F) * 4
        if ip[9] != 6:
            continue
        src = ip[12:16]
        total = struct.unpack("!H", ip[2:4])[0]
        tcp = ip[ihl:total]
    elif etype == 0x86DD:
        if ip[6] != 6:
            continue
        src = ip[8:24]
        plen = struct.unpack("!H", ip[4:6])[0]
        tcp = ip[40:40 + plen]
    else:
        continue
    if len(tcp) < 20:
        continue
    sport = struct.unpack("!H", tcp[0:2])[0]
    seq = struct.unpack("!I", tcp[4:8])[0]
    off = (tcp[12] >> 4) * 4
    flags = tcp[13]
    payload = tcp[off:]
    key = (src, sport)
    if flags & 0x02:           # SYN: a new connection
        streams[key] = [(seq + 1) & 0xFFFFFFFF, bytearray(), None]
        continue
    st = streams.get(key)
    if st is None:
        # A connection open before the capture started: read from here.
        st = streams[key] = [seq, bytearray(), None]
    if payload:
        if seq == st[0]:
            if not st[1]:
                st[2] = ts_ms
            st[1] += payload
            st[0] = (seq + len(payload)) & 0xFFFFFFFF
            feed(key, ts_ms)
        # A retransmission or a segment out of order is skipped; the
        # validity check below counts what that loses.
    if flags & 0x05:           # FIN or RST
        streams.pop(key, None)

with open("workload.tsv", "w") as f:
    for r in rows:
        f.write("\t".join(r) + "\n")
with open("parse.txt", "w") as f:
    for k, v in counts.items():
        f.write(f"{k}\t{v}\n")
PY
)

# The capture writes to its standard output only; the parser reads it as a
# stream. Nothing of it reaches the disk.
if [ -n "$pcap" ]; then
  python3 -I -c "$parser" "$server" "$window_s" <"$pcap"
else
  { timeout "$((minutes * 60))" /usr/sbin/tcpdump -i lo -s 0 -U -w - -n \
    "tcp dst port ${port}" 2>/dev/null || true; } |
    python3 -I -c "$parser" "$server" "$window_s"
fi

wait "$metrics_pid" || true

python3 -I - "$window_s" <<'PY'
import re
import sys

def total(path):
    n = 0.0
    for line in open(path):
        if line.startswith("pulsus_http_requests_total{") and 'route="/api/v1/query"' in line:
            n += float(line.rsplit(" ", 1)[1])
    return n

parsed = dict(l.rstrip("\n").split("\t") for l in open("parse.txt"))
delta = total("metrics.25.txt") - total("metrics.0.txt")
inw = int(parsed["parsed_in_window"])
share = inw / delta if delta > 0 else 0.0
valid = delta > 0 and share >= 0.95
with open("record.txt", "w") as f:
    for k, v in parsed.items():
        f.write(f"{k}\t{v}\n")
    f.write(f"metrics_delta_{sys.argv[1]}s\t{delta:.0f}\n")
    f.write(f"parsed_share\t{share:.4f}\n")
    f.write(f"valid\t{'yes' if valid else 'no'}\n")
print(open("record.txt").read(), end="")
sys.exit(0 if valid else 2)
PY
rm -f parse.txt
sha256sum workload.tsv >workload.tsv.sha256

"""Write OTLP JSON metric batches for the D9 measurement: container CPU counters on 6 nodes and
request counters of namespace checkout, one point a minute over the last HOURS hours.
usage: python3 -I otlp_metrics.py <out_dir> <end_unix_s> <hours>"""
import json, os, sys
out, end, hours = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
start = end - hours * 3600
nodes = [f"node-{i}" for i in range(6)]
namespaces = ["checkout", "search", "payments", "catalog", "auth"]
cpu_series = []  # (attrs, rate cores)
for n in range(6):
    for p in range(10):
        ns = namespaces[(n * 10 + p) % 5]
        for c in ["app", "sidecar"]:
            attrs = {"namespace": ns, "pod": f"{ns}-{n}-{p}", "container": c, "node": nodes[n]}
            cpu_series.append((attrs, 0.01 + ((n * 31 + p * 7 + len(c)) % 50) / 100.0))
req_series = []
for p in range(17):
    req_series.append(({"namespace": "checkout", "pod": f"checkout-web-{p}", "service": "checkout"}, 5.0 + p))
def kv(d):
    return [{"key": k, "value": {"stringValue": v}} for k, v in sorted(d.items())]
def metric(name, series, ts_list):
    pts = []
    for attrs, rate in series:
        for ts in ts_list:
            pts.append({"attributes": kv(attrs), "startTimeUnixNano": str(start * 10**9),
                        "timeUnixNano": str(ts * 10**9), "asDouble": rate * (ts - start)})
    return {"name": name, "sum": {"dataPoints": pts, "aggregationTemporality": 2, "isMonotonic": True}}
os.makedirs(out, exist_ok=True)
step, per_batch = 60, 60
all_ts = list(range(start + step, end + 1, step))
for b in range(0, len(all_ts), per_batch):
    ts_list = all_ts[b:b + per_batch]
    body = {"resourceMetrics": [{"resource": {"attributes": kv({"service.name": "kubelet"})},
             "scopeMetrics": [{"metrics": [metric("container_cpu_usage_seconds_total", cpu_series, ts_list),
                                           metric("http_requests_total", req_series, ts_list)]}]}]}
    with open(os.path.join(out, f"batch-{b // per_batch:05d}.json"), "w") as f:
        json.dump(body, f)
print(len(cpu_series), len(req_series), len(all_ts))

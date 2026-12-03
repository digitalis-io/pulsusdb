"""otlp_kube.py <out dir> <end unix s> <hours>: OTLP JSON batches of the allocation inputs for one node n1
(4 cores, 8 GiB) and two pods in namespace checkout: a (workload checkout-api, requests 2 cores and 4 GiB,
uses 1 core and 2 GiB) and b (checkout-worker, 1 core and 2 GiB, uses 0.5 core and 1 GiB), a point a minute,
every series sent twice with scraper_replica 0 and 1."""
import json, os, sys
out, end, hours = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]); start = end - hours * 3600
GiB = 1024 ** 3
pods = {'a': ('checkout-api', 2, 4 * GiB, 1.0, 2 * GiB), 'b': ('checkout-worker', 1, 2 * GiB, 0.5, 1 * GiB)}
def kv(d): return [{"key": k, "value": {"stringValue": v}} for k, v in sorted(d.items())]
def series():
    g, c = [], []
    for rep in ('0', '1'):
        base = {'scraper_replica': rep}
        g.append(('kube_node_info', dict(base, node='n1', internal_ip='10.0.0.1', system_uuid='uuid-n1', provider_id=''), 1))
        g.append(('kube_node_status_capacity', dict(base, node='n1', resource='cpu', unit='core'), 4))
        g.append(('kube_node_status_capacity', dict(base, node='n1', resource='memory', unit='byte'), 8 * GiB))
        for p, (wl, rc, rm, uc, um) in pods.items():
            rs = wl + '-rs'
            lbl = dict(base, namespace='checkout', pod=p, node='n1')
            g.append(('kube_pod_container_resource_requests', dict(lbl, container='app', resource='cpu', unit='core'), rc))
            g.append(('kube_pod_container_resource_requests', dict(lbl, container='app', resource='memory', unit='byte'), rm))
            g.append(('container_memory_working_set_bytes', dict(lbl, container='app'), um))
            g.append(('kube_pod_info', dict(lbl), 1))
            g.append(('kube_pod_owner', dict(base, namespace='checkout', pod=p, owner_kind='ReplicaSet', owner_name=rs, owner_is_controller='true'), 1))
            g.append(('kube_replicaset_owner', dict(base, namespace='checkout', replicaset=rs, owner_kind='Deployment', owner_name=wl, owner_is_controller='true'), 1))
            c.append(('container_cpu_usage_seconds_total', dict(lbl, container='app'), uc))
    return g, c
G, C = series(); os.makedirs(out, exist_ok=True)
ts_all = list(range(start + 60, end + 1, 60))
for b in range(0, len(ts_all), 120):
    tsl = ts_all[b:b + 120]; metrics = {}
    for name, l, v in G:
        metrics.setdefault(name, {"name": name, "gauge": {"dataPoints": []}})["gauge"]["dataPoints"] += [
            {"attributes": kv(l), "timeUnixNano": str(t * 10**9), "asDouble": float(v)} for t in tsl]
    for name, l, rate in C:
        metrics.setdefault(name, {"name": name, "sum": {"dataPoints": [], "aggregationTemporality": 2, "isMonotonic": True}})["sum"]["dataPoints"] += [
            {"attributes": kv(l), "startTimeUnixNano": str(start * 10**9), "timeUnixNano": str(t * 10**9), "asDouble": rate * (t - start)} for t in tsl]
    body = {"resourceMetrics": [{"resource": {"attributes": kv({"service.name": "kube"})}, "scopeMetrics": [{"metrics": list(metrics.values())}]}]}
    json.dump(body, open(os.path.join(out, f"kube-{b // 120:04d}.json"), "w"))
print(len(G), len(C))

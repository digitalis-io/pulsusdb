# Reproducing the numbers in docs/costql/

The statements of `tid-ingest.md` and their runs are in [`ingest/`](ingest/), those of `tid-language.md`
and D9 in [`lang/`](lang/) (with [`pclient/`](pclient/), the client D9 runs through), and those of
`tid-allocation.md` in [`alloc/`](alloc/). The files below back `technical-design.md` §4 (D19,
statistics, storage), and `sql/metric-*.sql`, `sql/tenant0.sql` and `otlp_metrics.py` the D9 data.

Measured on 2026-12-03 against the official ClickHouse server image 26.8.21.10: one single node, and a
cluster of two shards with one replica each and one ClickHouse Keeper, both nodes holding the cost tables
as one replica set. Every script reads its endpoint from the environment: `CH` (and `CH2`, the second
node), `DB` (the database), `EXTRA` (extra URL parameters: the read settings PulsusDB sends, in
`sql/metric-cluster-settings.txt`), `STOP` and `START` (the commands that stop and start the measured
server; the run stopped and started its container, and on the cluster the second node's), `CLUSTER`
(the cluster's name), `LOGCH` (every node, for the query logs).

The bills are synthetic: `sql/gen.sql` writes 7,200 scopes (100 tenants × 1 provider × 3 billing
accounts × 24 months) of 2,190 rows each (3 resources × 730 hours), 15,768,000 rows (15,840,000 after
`append.sh` adds 10 rows to every scope), into
`sql/cost_usage.sql`'s table, which is `tid-ingest.md` §1's `cost_usage` without `received_at` and with no `Nullable` column; the
columns the measured statements read have the same types in both.

| file | what it is | backs |
|---|---|---|
| `q.sh`, `load.sh`, `append.sh`, `deliver.sh`, `restart.sh`, `e1run.sh`, `run_d19.sh` | the D19 run: per-scope partitions (A) against per-month partitions with a current-delivery table (B). `deliver.sh` creates a stage table per delivery | index §4.1 |
| `results/d19-single-stats-*.txt` | A with the server's default automatic statistics: load, then the E1 statement 5 times (`statistics_us` is `LoadedStatisticsMicroseconds`) | T3, index §4.1 |
| `results/d19-single-a-*.txt`, `results/d19-single-b-*.txt` | load and append; parts, partitions and bytes; the E1 statement (`sql/e1_outline.sql`, `sql/e1_pointer.sql`); deliveries (A); merges two minutes after the last insert; three restarts and resident memory. `d19-single-b-restart-alone.txt`, taken with no other copy of the bills on the server, is the one the index uses | index §4.1, §4.2 |
| `results/d19-cluster-a-*.txt` | A on the cluster: load, deliveries with the time until the other node has the rows, restarts of the second node | index §4.1 |
| `otlp_metrics.py` | the metric data of D9: 120 container CPU counters on 6 nodes and 17 request counters, a point a minute for 48 hours, pushed to the built binary's `/v1/metrics` with rollup levels off | language §11 |
| `sql/metric-e7-*.sql`, `sql/metric-e8-rate-*.sql`, `sql/metric-cluster-settings.txt` | the statements the binary built from `9ec030c5` sent for `sum(increase(http_requests_total{namespace="checkout"}[24h]))` and the range query `sum by (node) (rate(container_cpu_usage_seconds_total{container!=""}[1h]))` (24 hourly steps), read back from `system.query_log`, and the settings they carried; D9 measured these | language §11 |
| `sql/metric-e8-single.sql`, `sql/metric-e8-cluster.sql` | the statement the binary built from `a47e5d81` sent for E8's metric half as revised, the range query `sum by (node) (max by (node, namespace, pod, container) (increase(container_cpu_usage_seconds_total{container!=""}[1h])))` (24 hourly steps) | language §7, §10 |
| `sql/tenant0.sql` | tenant `''`'s cost rows for D9: 6 nodes billed hourly, 3,168 allocated rows | language §11 |

`d19-single-stats-e1.txt` and `d19-single-a-e1.txt` begin with the five rows of an earlier, interrupted
attempt under the same query ids; the index uses the last five rows of each. The cluster's load file had the
`ON CLUSTER` statement's host lines removed. The query ids of a run are its tag followed by the run, for
example `d19-single-a-e1-3`. The
databases and containers used were dropped afterwards.

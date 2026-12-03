#!/bin/bash
# run_d19.sh single|cluster : the D19 measurement. Single: $CH names the server. Cluster:
# $CH is the first node, $CH2 the second, $CLUSTER the cluster name. $STOP and $START stop and start the restarted server.
# Writes results/d19-<mode>-*.txt. Uses database $DB, which it creates.
here=$(cd "$(dirname "$0")" && pwd); cd "$here"; mode=$1; R=results
echo "CREATE DATABASE IF NOT EXISTS $DB${CLUSTER:+ ON CLUSTER $CLUSTER}" | DB=default ./q.sh >/dev/null
PART="(org_id, source_provider, BillingAccountId, BillingPeriodStart)"
if [ "$mode" = single ]; then
  # A with the server's default statistics: the E1 statement only
  sed -i.bak "s/, auto_statistics_types = ''//" sql/cost_usage.sql
  ./load.sh "$PART" MergeTree "" d19-single-stats > $R/d19-single-stats-load.txt; mv sql/cost_usage.sql.bak sql/cost_usage.sql
  ./e1run.sh sql/e1_outline.sql d19-single-stats-e1 > $R/d19-single-stats-e1.txt
  echo "DROP TABLE cost_usage SYNC" | ./q.sh
  # A
  { ./load.sh "$PART" MergeTree "" d19-single-a; ./append.sh d19-single-a; } > $R/d19-single-a-load.txt
  echo "SELECT count() AS parts, uniqExact(partition_id) AS partitions, sum(rows) AS total_rows, sum(data_compressed_bytes) AS compressed_bytes, round(sum(data_compressed_bytes) / sum(rows), 2) AS bytes_per_row FROM system.parts WHERE database = currentDatabase() AND table = 'cost_usage' AND active" | ./q.sh >> $R/d19-single-a-load.txt
  ./e1run.sh sql/e1_outline.sql d19-single-a-e1 > $R/d19-single-a-e1.txt
  for i in $(seq 1 10); do ./deliver.sh $((i*577)) d19-single-a-deliver-$i; done > $R/d19-single-a-deliver.txt
  sleep 120; { date -u +%FT%TZ; echo "SELECT event_type, count() FROM system.part_log WHERE database = currentDatabase() AND table = 'cost_usage' GROUP BY event_type ORDER BY event_type" | ./q.sh; echo "SELECT count() AS active_parts FROM system.parts WHERE database = currentDatabase() AND table = 'cost_usage' AND active" | ./q.sh; } > $R/d19-single-a-merges.txt
  for i in 1 2 3; do ./restart.sh d19-single-a-restart-$i; done > $R/d19-single-a-restart.txt
  echo "SELECT metric, value FROM system.asynchronous_metrics WHERE metric = 'MemoryResident'" | ./q.sh >> $R/d19-single-a-restart.txt
  if [ -n "${KEEP_A_INTO:-}" ]; then echo "INSERT INTO $KEEP_A_INTO SELECT * FROM cost_usage SETTINGS max_partitions_per_insert_block = 0, max_insert_block_size = 2190000, min_insert_block_size_rows = 2190000" | ./q.sh; fi
  echo "DROP TABLE cost_usage SYNC" | ./q.sh
  # B: one partition per month, a table of current deliveries
  { ./load.sh "toYYYYMM(BillingPeriodStart)" MergeTree "" d19-single-b; ./append.sh d19-single-b; } > $R/d19-single-b-load.txt
  echo "SELECT count() AS parts, uniqExact(partition_id) AS partitions, sum(rows) AS total_rows, sum(data_compressed_bytes) AS compressed_bytes, round(sum(data_compressed_bytes) / sum(rows), 2) AS bytes_per_row FROM system.parts WHERE database = currentDatabase() AND table = 'cost_usage' AND active" | ./q.sh >> $R/d19-single-b-load.txt
  echo "CREATE TABLE cost_current (org_id LowCardinality(String), source_provider LowCardinality(String), BillingAccountId LowCardinality(String), BillingPeriodStart DateTime('UTC'), delivery_id LowCardinality(String), current UInt8, version UInt64) ENGINE = ReplacingMergeTree(version) ORDER BY (org_id, source_provider, BillingAccountId, BillingPeriodStart, delivery_id)" | ./q.sh
  echo "INSERT INTO cost_current SELECT DISTINCT org_id, source_provider, BillingAccountId, BillingPeriodStart, delivery_id, 1, 1 FROM cost_usage" | ./q.sh
  ./e1run.sh sql/e1_pointer.sql d19-single-b-e1 > $R/d19-single-b-e1.txt
  sleep 120; { date -u +%FT%TZ; echo "SELECT event_type, count() FROM system.part_log WHERE database = currentDatabase() AND table = 'cost_usage' GROUP BY event_type ORDER BY event_type" | ./q.sh; } > $R/d19-single-b-merges.txt
  for i in 1 2 3; do ./restart.sh d19-single-b-restart-$i; done > $R/d19-single-b-restart.txt
  echo "SELECT metric, value FROM system.asynchronous_metrics WHERE metric = 'MemoryResident'" | ./q.sh >> $R/d19-single-b-restart.txt
else
  { ./load.sh "$PART" "ReplicatedMergeTree('/clickhouse/tables/all/$DB.cost_usage', '{replica}')" " ON CLUSTER $CLUSTER" d19-cluster-a; ./append.sh d19-cluster-a; } > $R/d19-cluster-a-load.txt
  sleep 30
  for u in "$CH" "$CH2"; do echo "SELECT count() AS parts, uniqExact(partition_id) AS partitions, sum(rows) AS total_rows FROM system.parts WHERE database = currentDatabase() AND table = 'cost_usage' AND active" | CH=$u ./q.sh; done >> $R/d19-cluster-a-load.txt
  for i in $(seq 1 10); do
    s=$((i*577)); out=$(./deliver.sh $s d19-cluster-a-deliver-$i); t0=$(date +%s%N)
    until [ "$(echo "SELECT count() FROM cost_usage WHERE delivery_id = 'r$s'" | CH=$CH2 ./q.sh)" = "2190" ]; do sleep 0.05; done
    echo "$out other_node_has_it_after_ms=$(( ($(date +%s%N)-t0)/1000000 ))"
  done > $R/d19-cluster-a-deliver.txt
  for i in 1 2 3; do CH=$CH2 ./restart.sh d19-cluster-a-restart-$i; done > $R/d19-cluster-a-restart.txt
  if [ -n "${KEEP_A_INTO:-}" ]; then echo "INSERT INTO $KEEP_A_INTO SELECT * FROM cost_usage SETTINGS max_partitions_per_insert_block = 0, max_insert_block_size = 2190000, min_insert_block_size_rows = 2190000" | ./q.sh; fi
fi
echo done

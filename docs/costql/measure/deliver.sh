#!/bin/bash
# deliver.sh <scope number> <tag>: one overwrite of one scope (2,190 rows): stage table, insert, REPLACE
# PARTITION, drop; prints each step's milliseconds. The design uses a standing stage table (section 3.2);
# creating one per delivery here makes this an upper bound on its cost.
here=$(dirname "$0"); s=$1; tag=$2; st="stage_${tag//-/_}"; ts() { date +%s%N; }
a=$(ts)
echo "CREATE TABLE $st AS cost_usage ENGINE = MergeTree PARTITION BY (org_id, source_provider, BillingAccountId, BillingPeriodStart) ORDER BY (org_id, BillingPeriodStart, ServiceName, ResourceId, ChargePeriodStart) SETTINGS auto_statistics_types = ''" | "$here/q.sh" || exit 1
b=$(ts)
sed -e "s|@R@|2190|g" -e "s|@SCOPE0@|$s|" -e "s|@N@|2190|" -e "s|INSERT INTO cost_usage|INSERT INTO $st|" -e "s|concat('d', toString(scope))|concat('r', toString(scope))|" "$here/sql/gen.sql" | "$here/q.sh" "$tag-stage" || exit 1
c=$(ts)
pid=$(echo "SELECT partition_id FROM system.parts WHERE database = currentDatabase() AND table = '$st' AND active LIMIT 1" | "$here/q.sh")
echo "ALTER TABLE cost_usage REPLACE PARTITION ID '$pid' FROM $st" | "$here/q.sh" "$tag-replace" || exit 1
d=$(ts)
echo "DROP TABLE $st SYNC" | "$here/q.sh" || exit 1
e=$(ts)
echo "$tag create_ms=$(( (b-a)/1000000 )) insert_ms=$(( (c-b)/1000000 )) replace_ms=$(( (d-c)/1000000 )) drop_ms=$(( (e-d)/1000000 )) total_ms=$(( (e-a)/1000000 ))"

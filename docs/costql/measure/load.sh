#!/bin/bash
# load.sh <partition expression> <engine> <on-cluster clause> <tag>: creates cost_usage in $DB and loads
# 7,200 scopes of 2,190 rows (sql/gen.sql), one insert per month of scopes; prints the seconds taken
here=$(dirname "$0"); part=$1; engine=$2; onc=$3; tag=$4
sed -e "s|@ONC@|$onc|" -e "s|@ENGINE@|$engine|" -e "s|@PART@|$part|" "$here/sql/cost_usage.sql" | "$here/q.sh" || exit 1
t0=$(date +%s.%N)
for m in $(seq 0 23); do
  sed -e "s|@R@|2190|g" -e "s|@SCOPE0@|$((m*300))|" -e "s|@N@|$((300*2190))|" "$here/sql/gen.sql" | "$here/q.sh" "$tag-load-$m" || exit 1
done
echo "load_seconds $(echo "$(date +%s.%N) - $t0" | bc)"

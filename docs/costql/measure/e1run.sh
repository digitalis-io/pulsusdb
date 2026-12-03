#!/bin/bash
# e1run.sh <file.sql> <tag>: runs a statement 5 times as <tag>-1 to -5 and prints its query_log figures
here=$(dirname "$0"); f=$1; tag=$2
for i in 1 2 3 4 5; do "$here/q.sh" "$tag-$i" < "$f" > /dev/null || exit 1; done
echo "SYSTEM FLUSH LOGS" | "$here/q.sh"
echo "SELECT query_id, query_duration_ms, read_rows, read_bytes, ProfileEvents['UserTimeMicroseconds'] AS user_us, ProfileEvents['SystemTimeMicroseconds'] AS sys_us, ProfileEvents['LoadedStatisticsMicroseconds'] AS statistics_us FROM system.query_log WHERE query_id LIKE '$tag-%' AND type = 'QueryFinish' ORDER BY event_time" | "$here/q.sh"

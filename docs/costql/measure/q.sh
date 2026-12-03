#!/bin/sh
# q.sh [query_id] < sql : one statement to the ClickHouse HTTP endpoint $CH, database $DB, extra URL
# parameters $EXTRA (for example the read settings PulsusDB sends)
qid=${1:-}; url="$CH/?database=${DB:-default}${EXTRA:-}"
[ -n "$qid" ] && url="$url&query_id=$qid"
curl -sS --fail-with-body "$url" --data-binary @-

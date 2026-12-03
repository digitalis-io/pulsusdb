#!/bin/bash
# restart.sh <tag>: stops the server with $STOP (untimed), starts it with $START, and prints the milliseconds from the
# start to /ping answering and to the first answered count() on cost_usage in $DB
here=$(dirname "$0"); tag=$1
$STOP >/dev/null 2>&1
t0=$(date +%s%N); $START >/dev/null
until curl -s --fail "$CH/ping" >/dev/null 2>&1; do sleep 0.05; done; t1=$(date +%s%N)
until echo "SELECT count() FROM cost_usage" | "$here/q.sh" >/dev/null 2>&1; do sleep 0.05; done; t2=$(date +%s%N)
echo "$tag ping_ms=$(( (t1-t0)/1000000 )) first_query_ms=$(( (t2-t0)/1000000 ))"

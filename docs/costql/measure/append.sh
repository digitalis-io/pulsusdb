#!/bin/bash
# append.sh <tag>: 10 more rows in every one of the 7,200 scopes, one insert per month of scopes
here=$(dirname "$0"); tag=$1; t0=$(date +%s.%N)
for m in $(seq 0 23); do
  sed -e "s|@R@|10|g" -e "s|@SCOPE0@|$((m*300))|" -e "s|@N@|$((300*10))|" -e "s|concat('d', toString(scope))|concat('a', toString(scope))|" "$here/sql/gen.sql" | "$here/q.sh" "$tag-append-$m" || exit 1
done
echo "append_seconds $(echo "$(date +%s.%N) - $t0" | bc)"

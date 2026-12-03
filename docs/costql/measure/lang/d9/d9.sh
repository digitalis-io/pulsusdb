#!/bin/bash
# d9.sh <layout> <statement dir> <out dir> <endpoint> <log endpoint>...: E7 and E8, 31 rounds each after 3
# warm-up rounds, forms "several" (the cost statement, then the metric statement) and "union" (one).
here=$(dirname "$0"); l=$1; d=$2; o=$3; ep=$4; shift 4
S="distributed_product_mode=local,join_algorithm=hash,max_parallel_replicas=1,max_query_size=8388608,max_execution_time=120"
for e in e7 e8; do
  tag=d9r3-$e-$l
  "$PCLIENT" "$ep" ctidp "$S" $tag 31 several=$d/$e-cost.sql+$d/$e-metric.sql union=$d/$e-union.sql > $o/$tag-pclient.txt || exit 1
  python3 -I $here/d9sum.py $tag $o/$tag-pclient.txt "$@" > $o/$tag.tsv || exit 1
done

#!/bin/bash
# Runs each tests/sql/*.sql through the snow CLI and prints PASS/FAIL per file
cd "$(dirname "$0")/sql"; p=0; t=0
for f in *.sql; do t=$((t+1)); r=$(snow sql -f "$f" --format csv --warehouse "${SNOWFLAKE_WAREHOUSE:-COCO_DEMOS_WH}" --enable-templating NONE 2>&1 | tail -1); echo "$f: $r"; [ "$r" = "PASS" ] && p=$((p+1)); done
echo "SQL tests: $p/$t"

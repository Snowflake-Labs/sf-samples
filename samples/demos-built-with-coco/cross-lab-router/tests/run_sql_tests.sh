#!/bin/bash
# Runs each tests/sql/*.sql and prints PASS/FAIL per file.
cd "$(dirname "$0")/sql"; p=0; t=0
for f in *.sql; do t=$((t+1)); r=$(snow sql -f "$f" --format json --warehouse "${SNOWFLAKE_WAREHOUSE:-COCO_DEMOS_WH}" 2>&1 | grep -o '"PASS"\|"FAIL"\|error' | head -1)
  [ "$r" = '"PASS"' ] && p=$((p+1)); echo "$f ${r:-ERROR}"; done; echo "SQL tests: $p/$t"

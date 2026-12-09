#!/bin/bash
# Runs every tests/sql/*.sql and counts PASS results
cd "$(dirname "$0")/sql"; pass=0; total=0
for f in *.sql; do total=$((total+1)); out=$(snow sql --warehouse "${SNOWFLAKE_WAREHOUSE:-COCO_DEMOS_WH}" -f "$f" --format JSON 2>&1)
 if echo "$out" | grep -q '"PASS"'; then pass=$((pass+1)); echo "PASS $f"; else echo "FAIL $f: $(echo "$out" | tr '\n' ' ' | head -c 200)"; fi; done
echo "SQL tests: $pass/$total"

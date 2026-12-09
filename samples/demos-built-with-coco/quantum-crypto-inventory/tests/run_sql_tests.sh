#!/bin/bash
# Runs every tests/sql/*.sql and prints PASS/FAIL per file.
cd "$(dirname "$0")/sql"; p=0; t=0
for f in *.sql; do t=$((t+1)); r=$(snow sql --warehouse "${SNOWFLAKE_WAREHOUSE:-COCO_DEMOS_WH}" -q "$(cat $f)" --format JSON 2>&1 | python3 -c "import sys,json
try: d=json.load(sys.stdin); print(list(d[0].values())[0])
except Exception: print('FAIL(error)')"); echo "$f $r"; [ "$r" = PASS ] && p=$((p+1)); done
echo "SQL tests: $p/$t passed"

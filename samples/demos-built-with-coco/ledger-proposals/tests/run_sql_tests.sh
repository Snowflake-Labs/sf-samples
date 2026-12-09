#!/bin/bash
# Runs each tests/sql/*.sql via the snowflake connection in python; prints PASS/FAIL
cd "$(dirname "$0")/.."; python3 tests/python/run_sql.py tests/sql/*.sql

#!/usr/bin/env bash
# Runs every SQL assertion; each prints PASS or FAIL.
cd "$(dirname "$0")/.." && python3 tests/run_sql.py tests/sql/*.sql

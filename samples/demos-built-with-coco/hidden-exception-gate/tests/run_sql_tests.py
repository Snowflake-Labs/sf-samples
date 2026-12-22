# Runs every tests/sql/*.sql with `snow sql --format json` and counts tests whose single value is PASS.
import json, pathlib, subprocess, sys
root = pathlib.Path(__file__).resolve().parent / "sql"
files = sorted(root.glob("*.sql")); passed = 0
for f in files:
    out = subprocess.run(["snow", "sql", "-f", str(f), "--format", "json"], capture_output=True, text=True).stdout
    try: rows = json.loads(out); rows = rows[-1] if rows and isinstance(rows[0], list) else rows; ok = list(rows[0].values())[0] == "PASS"
    except Exception: ok = False
    passed += ok; print(("PASS " if ok else "FAIL ") + f.name)
print(f"{passed}/{len(files)} passed"); sys.exit(0 if passed == len(files) else 1)

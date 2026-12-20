"""Run tests/sql/*.sql via the cortex/snow connection; print PASS/FAIL per file."""
import glob, os, subprocess, sys, json
here = os.path.dirname(os.path.abspath(__file__))
ok = 0; files = sorted(glob.glob(os.path.join(here, "sql", "*.sql")))
for f in files:
    sql = open(f).read()
    r = subprocess.run(["snow", "sql", "-q", sql, "--format", "json"], capture_output=True, text=True)
    res = "FAIL"
    try: res = json.loads(r.stdout)[-1][0]["RESULT"] if isinstance(json.loads(r.stdout)[0], list) else json.loads(r.stdout)[0]["RESULT"]
    except Exception: res = "ERROR " + (r.stderr or r.stdout)[-200:].replace("\n", " ")
    ok += res == "PASS"; print(os.path.basename(f), res)
print(f"{ok}/{len(files)} passed"); sys.exit(0 if ok == len(files) else 1)

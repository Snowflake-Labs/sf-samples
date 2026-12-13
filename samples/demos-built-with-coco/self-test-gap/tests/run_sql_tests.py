"""Runs every tests/sql/*.sql with the snow CLI; each prints PASS or FAIL. Exit 1 on any FAIL."""
import pathlib, re, subprocess, sys
bad = 0
for f in sorted((pathlib.Path(__file__).parent / "sql").glob("*.sql")):
    out = subprocess.run(["snow", "sql", "-f", str(f)], capture_output=True, text=True).stdout
    m = re.findall(r"\b(PASS|FAIL)\b", out)
    res = m[-1] if m else "ERROR"
    bad += res != "PASS"
    print(f"{f.name}: {res}")
sys.exit(1 if bad else 0)

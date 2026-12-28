"""Run every tests/sql/*.sql file; each returns one RESULT row, PASS or FAIL. Uses the `snow` CLI or prints the SQL."""
import glob, os, subprocess, sys
here = os.path.dirname(__file__)
fails = 0
for f in sorted(glob.glob(os.path.join(here, 'sql', '*.sql'))):
    out = subprocess.run(['snow', 'sql', '-f', f, '--format', 'csv'], capture_output=True, text=True)
    ok = 'PASS' in out.stdout
    fails += not ok
    print(('PASS ' if ok else 'FAIL ') + os.path.basename(f))
sys.exit(1 if fails else 0)

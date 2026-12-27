"""Runs every tests/sql/*.sql with the snow CLI and prints PASS or FAIL per file. Used by the README."""
import glob, os, subprocess, sys
fails = 0
for f in sorted(glob.glob(os.path.join(os.path.dirname(__file__), 'sql', '*.sql'))):
    sql = open(f).read()
    out = subprocess.run(['snow', 'sql', '-q', sql, '--format', 'csv'], capture_output=True, text=True)
    ok = 'PASS' in out.stdout
    fails += not ok
    print(('PASS ' if ok else 'FAIL ') + os.path.basename(f), '' if ok else (out.stdout + out.stderr)[-300:])
sys.exit(1 if fails else 0)

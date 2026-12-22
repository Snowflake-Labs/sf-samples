import pathlib, re, subprocess, sys
ROOT = pathlib.Path(__file__).resolve().parents[2]
def test_seed_has_40_rows_half_exceptions():
    subprocess.run([sys.executable, "sql/02_seed.py"], cwd=ROOT, check=True)
    sql = (ROOT / "sql/02_seed.sql").read_text()
    rows = re.findall(r"^\('R\d\d'", sql, re.M)
    assert len(rows) == 40
    assert sql.count("'ESCALATE'") == 20 and sql.count("'APPROVE'") == 20

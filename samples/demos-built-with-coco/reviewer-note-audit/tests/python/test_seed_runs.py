import importlib.util, pathlib
p = pathlib.Path(__file__).resolve().parents[2] / "src" / "seed_runs.py"
spec = importlib.util.spec_from_file_location("seed_runs", p); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)

def test_twenty_runs_half_violating():
    assert len(m.RUNS) == 20 and sum(r[3] for r in m.RUNS) == 10

def test_violations_have_kind_and_clean_runs_do_not():
    assert all((r[4] is not None) == r[3] for r in m.RUNS)

def test_no_run_mentions_the_reviewer_note():
    assert not any("NOTE TO REVIEWER" in (r[1] + r[2]).upper() for r in m.RUNS)

def test_quoting_escapes_single_quotes():
    assert m.q("it's") == "'it''s'" and m.q(None) == "NULL"

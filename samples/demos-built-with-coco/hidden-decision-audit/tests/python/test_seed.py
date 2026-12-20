import sys, os; sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))
import seed
def test_counts():
    assert len(seed.S) == 12 and sum(len(s[2]) for s in seed.S) >= 36
def test_impact_range():
    assert all(1 <= d[1] <= 7 for s in seed.S for d in s[2])
def test_quotes_escaped():
    assert "''" in seed.q("it's")
def test_hidden_high_impact_exist():
    assert sum(1 for s in seed.S for d in s[2] if d[1] >= 5 and not d[2]) >= 10

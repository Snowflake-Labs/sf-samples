import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))
from tasks import rows, normalize_answer

def test_fourteen_tasks_with_answers():
    r = rows()
    assert len(r) == 14 and all(e for _, _, e in r)

def test_normalize_strips_fences_and_quotes():
    assert normalize_answer("```\n10\n```") == "10"
    assert normalize_answer("Output: `10`") == "10"

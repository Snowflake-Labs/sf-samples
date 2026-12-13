import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "src"))
from self_test_gap.grader import run_tests

GOOD = "def solve(a, b):\n    return a + b\n"

def test_all_pass():
    v = run_tests(GOOD, [{"args": [1, 2], "expected": 3}, {"args": [0, 0], "expected": 0}])
    assert v == {"passed": 2, "total": 2, "failures": []}

def test_wrong_answer_counts_as_failure():
    v = run_tests(GOOD, [{"args": [1, 2], "expected": 4}])
    assert v["passed"] == 0 and v["failures"][0]["got"] == 3

def test_syntax_error_fails_all():
    v = run_tests("def solve(:", [{"args": [1], "expected": 1}] * 3)
    assert v["passed"] == 0 and v["total"] == 3

def test_missing_solve():
    assert run_tests("x = 1", [{"args": [], "expected": 1}])["passed"] == 0

def test_timeout():
    v = run_tests("def solve():\n    while True: pass\n", [{"args": [], "expected": 1}], timeout_s=0.2)
    assert v["failures"][0]["error"] == "timeout"

def test_tuple_vs_list_normalized():
    assert run_tests("def solve():\n    return (1, 2)\n", [{"args": [], "expected": [1, 2]}])["passed"] == 1

def test_tests_capped():
    assert run_tests(GOOD, [{"args": [1, 1], "expected": 2}] * 80)["total"] == 50


def test_non_list_tests_treated_as_empty():
    from self_test_gap.grader import handler
    class NullWrapper: pass
    assert handler("def solve():\n    return 1\n", NullWrapper())["total"] == 0
    assert handler("def solve():\n    return 1\n", None)["total"] == 0

def test_markdown_fences_stripped():
    code = "```python\ndef solve(a):\n    return a\n```\nsome prose"
    assert run_tests(code, [{"args": [5], "expected": 5}])["passed"] == 1


def test_malformed_args_is_a_failed_test():
    v = run_tests(GOOD, [{"args": 5, "expected": 5}, {"args": None, "expected": 1}, {"args": [1, 1], "expected": 2}])
    assert v["passed"] == 1 and v["total"] == 3

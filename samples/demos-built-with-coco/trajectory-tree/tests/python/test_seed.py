import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "src"))
from seed import build, CAUSES


def test_deterministic():
    assert build() == build()


def test_tree_parents_exist_and_precede():
    _, steps = build()
    ids = {(s["run_id"], s["step_id"]) for s in steps}
    for s in steps:
        if s["parent_step_id"] is not None:
            assert (s["run_id"], s["parent_step_id"]) in ids
            assert s["parent_step_id"] < s["step_id"]


def test_non_retryable_retries_never_succeed():
    _, steps = build()
    first = {(s["run_id"], s["step_id"]): s for s in steps if s["gold_cause"] and s["step"]["kind"] == "tool_call"}
    for s in steps:
        if s["step"]["kind"] == "retry" and s["step"]["status"] == "ok":
            assert CAUSES[first[(s["run_id"], s["step"]["retry_of"])]["gold_cause"]][0]


def test_every_cause_and_fork_kind_present():
    _, steps = build()
    assert {s["gold_cause"] for s in steps if s["gold_cause"]} == set(CAUSES)
    used = {s["step"].get("used_by_parent") for s in steps if s["step"]["kind"] == "fork"}
    assert used == {True, False}

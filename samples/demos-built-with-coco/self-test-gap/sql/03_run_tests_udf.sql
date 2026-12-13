-- 03: grader UDF (body = src/self_test_gap/grader.py)
USE SCHEMA COCO_DEMOS.SELF_TEST_GAP;
CREATE FUNCTION IF NOT EXISTS RUN_TESTS(code STRING, tests VARIANT)
RETURNS OBJECT LANGUAGE PYTHON RUNTIME_VERSION = '3.11' HANDLER = 'handler'
COMMENT = 'Runs model-written solve() against a test list; returns {passed,total,failures}'
AS $$
"""RUN_TESTS handler: run a model-written solve() against a list of tests, return a Verdict."""
import copy
import json
import re
import threading

MAX_CODE_CHARS = 20000
MAX_TESTS = 50


def _normalize(v):
    return json.loads(json.dumps(v, default=str))


def _call(fn, args, out):
    try:
        out["value"] = fn(*args)
    except Exception as e:  # noqa: BLE001 - any bug is a failed test
        out["error"] = f"{type(e).__name__}: {e}"[:200]


def strip_fences(code):
    """Models often wrap code in ```python fences; keep only the fenced body."""
    if code and "```" in code:
        m = re.search(r"```(?:python|py)?\s*\n(.*?)```", code, re.S)
        if m:
            return m.group(1)
    return code


def run_tests(code, tests, timeout_s=2.0):
    code = strip_fences(code)
    tests = list(tests or [])[:MAX_TESTS]
    total = len(tests)

    def all_fail(msg):
        return {"passed": 0, "total": total, "failures": [{"test": i, "error": msg} for i in range(total)][:5]}

    if not code or len(code) > MAX_CODE_CHARS:
        return all_fail("code missing or too long")
    ns = {}
    try:
        exec(compile(code, "<attempt>", "exec"), ns)  # noqa: S102 - sandboxed UDF grader
    except Exception as e:  # noqa: BLE001
        return all_fail(f"{type(e).__name__}: {e}"[:200])
    fn = ns.get("solve")
    if not callable(fn):
        return all_fail("no function named solve")
    passed, failures = 0, []
    for i, t in enumerate(tests):
        args = t.get("args") if isinstance(t, dict) else None
        if not isinstance(args, list):
            failures.append({"test": i, "args": args, "error": "malformed test: args is not a list"})
            continue
        out = {}
        th = threading.Thread(target=_call, args=(fn, copy.deepcopy(list(args)), out), daemon=True)
        th.start()
        th.join(timeout_s)
        if th.is_alive():
            failures.append({"test": i, "args": args, "error": "timeout"})
            break
        if "error" in out:
            failures.append({"test": i, "args": args, "error": out["error"]})
            continue
        try:
            got = _normalize(out.get("value"))
        except Exception:  # noqa: BLE001
            got = repr(out.get("value"))
        if got == _normalize(t.get("expected")):
            passed += 1
        else:
            failures.append({"test": i, "args": args, "expected": t.get("expected"), "got": got})
    return {"passed": passed, "total": total, "failures": failures[:5]}


def handler(code, tests):
    if isinstance(tests, str):
        tests = json.loads(tests)
    if not isinstance(tests, list):  # SQL/JSON null arrives as a wrapper object
        tests = []
    return run_tests(code, tests)

$$;

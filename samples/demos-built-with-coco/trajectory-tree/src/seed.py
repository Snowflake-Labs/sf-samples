"""Synthetic agent trajectories, shaped like ATIF-style steps: tool calls, retries and subagent forks.

Seeded so that retrying a timeout or rate limit usually works, while retrying bad arguments,
auth failures or missing objects never does. Deterministic for a given seed.
"""
import json
import random

CAUSES = {
    "timeout": (True, [
        "Read timed out after {n}s waiting for {svc}",
        "upstream {svc} did not respond within {n} seconds",
        "Gateway timeout (504) from {svc} after {n}s",
    ]),
    "rate_limit": (True, [
        "429 Too Many Requests: {svc} quota exceeded, retry after {n}s",
        "Rate limit reached for {svc}: {n} requests per minute",
        "throttled by {svc}: slow down and retry in {n}s",
    ]),
    "bad_arguments": (False, [
        "invalid argument 'date_from': expected ISO date, got '{bad}'",
        "400 Bad Request: field 'customer_id' must be an integer, got '{bad}'",
        "schema validation failed: unknown parameter '{bad}' for {svc}",
    ]),
    "auth": (False, [
        "403 Forbidden: role lacks permission to call {svc}",
        "401 Unauthorized: token expired for {svc}",
        "access denied for service account on {svc}",
    ]),
    "not_found": (False, [
        "404 Not Found: order {n}{n} does not exist in {svc}",
        "object '{bad}' does not exist or not authorized",
        "no such file or directory: reports/{bad}.csv",
    ]),
}
SERVICES = ["crm.lookup", "orders.api", "billing.search", "docs.fetch", "warehouse.query", "tickets.get"]
BADS = ["yesterday", "abc-12", "region_code", "Q3_FINAL", "None", "last week"]
TASKS = ["refund triage", "churn report", "invoice reconcile", "ticket summary", "renewal check", "usage audit"]


def error_text(rng, cause):
    _, tpls = CAUSES[cause]
    return rng.choice(tpls).format(n=rng.randint(2, 60), svc=rng.choice(SERVICES), bad=rng.choice(BADS))


def build(n_runs=40, seed=19):
    rng = random.Random(seed)
    runs, steps = [], []
    for r in range(1, n_runs + 1):
        run_id = f"R{r:02d}"
        sid = 0
        failed_run = False

        def add(parent, agent, kind, tin, tout, status="ok", retry_of=None, used=None, cause=None, err=None, tool=None):
            nonlocal sid
            sid += 1
            step = {"kind": kind, "agent": agent, "tokens_in": tin, "tokens_out": tout, "status": status}
            if tool:
                step["tool"] = tool
            if retry_of is not None:
                step["retry_of"] = retry_of
            if used is not None:
                step["used_by_parent"] = used
            if err:
                step["error"] = err
            steps.append({"run_id": run_id, "step_id": sid, "parent_step_id": parent, "gold_cause": cause, "step": step})
            return sid

        def tool_calls(parent, agent, k):
            nonlocal failed_run
            last = parent
            for _ in range(k):
                tool = rng.choice(SERVICES)
                if rng.random() < 0.30:
                    cause = rng.choice(list(CAUSES))
                    retryable = CAUSES[cause][0]
                    first = add(last, agent, "tool_call", rng.randint(600, 1400), rng.randint(40, 120), "error",
                                cause=cause, err=error_text(rng, cause), tool=tool)
                    prev = first
                    attempts = rng.randint(1, 2) if retryable else rng.randint(2, 3)
                    for a in range(attempts):
                        ok = retryable and a == attempts - 1
                        prev = add(prev, agent, "retry", rng.randint(600, 1400), rng.randint(40, 160),
                                   "ok" if ok else "error", retry_of=first,
                                   cause=None if ok else cause, err=None if ok else error_text(rng, cause), tool=tool)
                    if not retryable:
                        failed_run = failed_run or rng.random() < 0.5
                    last = prev
                else:
                    last = add(last, agent, "tool_call", rng.randint(600, 1400), rng.randint(60, 300), tool=tool)
                last = add(last, agent, "llm", rng.randint(1500, 4000), rng.randint(150, 600))
            return last

        root = add(None, "main", "llm", rng.randint(2000, 4000), rng.randint(200, 500))
        last = tool_calls(root, "main", rng.randint(2, 4))
        for f in range(rng.choice([0, 1, 1, 2, 2, 3])):
            used = rng.random() < 0.6
            fork = add(last, "main", "fork", rng.randint(800, 1600), rng.randint(80, 200), used=used)
            agent = f"sub-{f + 1}"
            sub_root = add(fork, agent, "llm", rng.randint(2000, 5000), rng.randint(200, 600))
            tool_calls(sub_root, agent, rng.randint(1, 3))
        add(last, "main", "llm", rng.randint(2500, 5000), rng.randint(300, 800), "error" if failed_run else "ok")
        runs.append({"run_id": run_id, "task": rng.choice(TASKS), "outcome": "failed" if failed_run else "success"})
    return runs, steps


if __name__ == "__main__":
    runs, steps = build()
    print(json.dumps({"runs": runs, "steps": steps}))

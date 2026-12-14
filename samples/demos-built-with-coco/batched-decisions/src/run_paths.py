"""Runs both decision paths once, times each with the wall clock and records it in RUN_LOG."""
import pathlib, subprocess, time
root = pathlib.Path(__file__).parent.parent
for approach, f, calls in [("per_question", "sql/03_per_question_ai_filter.sql", 192), ("batched", "sql/04_batched_ai_complete.sql", 24)]:
    t0 = time.time(); subprocess.run(["snow", "sql", "-f", str(root / f)], check=True, capture_output=True); s = round(time.time() - t0, 1)
    subprocess.run(["snow", "sql", "-q", f"INSERT INTO COCO_DEMOS.BATCHED_DECISIONS.RUN_LOG (APPROACH, AI_CALLS, ELAPSED_S) VALUES ('{approach}', {calls}, {s})"], check=True, capture_output=True)
    print(approach, calls, "calls", s, "s")

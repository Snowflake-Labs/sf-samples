-- The "blame the last step" baseline is graded in plain SQL: right only when the root cause is the final step (6/30)
SELECT IFF(EXACT_HITS = 6 AND RUNS = 30, 'PASS', 'FAIL') AS RESULT
FROM COCO_DEMOS.FAILURE_STEP_FINDER.JUDGE_SCOREBOARD WHERE JUDGE = 'LAST_STEP';

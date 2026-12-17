-- The small judge finds the root-cause step far more often than blaming the last step (at least 20/30)
SELECT IFF(EXACT_HITS >= 20, 'PASS', 'FAIL') AS RESULT
FROM COCO_DEMOS.FAILURE_STEP_FINDER.JUDGE_SCOREBOARD WHERE JUDGE = 'claude-haiku-4-5';

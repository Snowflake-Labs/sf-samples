-- per-question path: one AI_FILTER answer for every ticket x question, none NULL
SELECT IFF(COUNT(*) = 192 AND COUNT_IF(ANSWER IS NULL) = 0, 'PASS', 'FAIL') FROM COCO_DEMOS.BATCHED_DECISIONS.SINGLE_DECISIONS;

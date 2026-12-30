-- PASS when the scoreboard has the 3 approaches, rates in [0,1], and blocked AI calls < naive pairs.
SELECT IFF(COUNT(*) = 3 AND COUNT_IF(PRECISION NOT BETWEEN 0 AND 1 OR RECALL NOT BETWEEN 0 AND 1) = 0
       AND MAX(IFF(APPROACH = 'blocked_ai_filter', AI_CALLS, NULL)) < MAX(IFF(APPROACH = 'naive_all_pairs', AI_CALLS, NULL)), 'PASS', 'FAIL') AS RESULT
FROM COCO_DEMOS.BLOCKED_ENTITY_MATCH.MATCH_SCOREBOARD;

-- PASS when the AI-verified approach has higher precision than embedding-threshold-only (lookalikes fool similarity).
SELECT IFF(MAX(IFF(APPROACH = 'blocked_ai_filter', PRECISION, NULL)) > MAX(IFF(APPROACH = 'embedding_threshold', PRECISION, NULL)), 'PASS', 'FAIL') AS RESULT
FROM COCO_DEMOS.BLOCKED_ENTITY_MATCH.MATCH_SCOREBOARD;

-- 04: settings + the scoreboard as a dynamic table (recomputes when decisions or the threshold change).
USE SCHEMA COCO_DEMOS.BLOCKED_ENTITY_MATCH;
CREATE TABLE IF NOT EXISTS DEMO_SETTING (NAME STRING PRIMARY KEY, VALUE FLOAT);
INSERT INTO DEMO_SETTING SELECT 'similarity_threshold', 0.65 WHERE NOT EXISTS (SELECT 1 FROM DEMO_SETTING);
-- 0.65 is the best-F1 cutoff for similarity alone, picked with the gold answers in hand (the kindest baseline).
-- REFRESH_MODE set explicitly (docs best practice): the scalar subqueries need FULL; it is 3 rows over 1,770 pairs.
CREATE OR REPLACE DYNAMIC TABLE MATCH_SCOREBOARD TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH REFRESH_MODE = FULL AS
WITH g AS (SELECT A_ID, B_ID FROM GOLD_PAIR), n AS (SELECT COUNT(*) AS GOLD FROM GOLD_PAIR),
th AS (SELECT VALUE FROM DEMO_SETTING WHERE NAME = 'similarity_threshold'),
emb AS (SELECT COUNT(*) AS CALLED, COUNT(g.A_ID) AS TP FROM PAIR_SIMILARITY p LEFT JOIN g USING (A_ID, B_ID)
        WHERE p.SIMILARITY >= (SELECT VALUE FROM th)),
ai AS (SELECT COUNT(*) AS CALLED, COUNT(g.A_ID) AS TP FROM MATCH_DECISION d LEFT JOIN g USING (A_ID, B_ID) WHERE d.IS_MATCH),
calls AS (SELECT SUM(IFF(STEP = 'embed', AI_CALLS, 0)) AS EMBED, SUM(IFF(STEP = 'decide', AI_CALLS, 0)) AS DECIDE FROM RUN_LOG)
SELECT 'naive_all_pairs' AS APPROACH, 'AI_FILTER on every pair (not run)' AS LABEL,
       (SELECT COUNT(*) FROM PAIR_SIMILARITY) AS AI_CALLS, NULL::NUMBER AS CALLED_SAME, NULL::NUMBER AS FALSE_MERGES,
       NULL::NUMBER AS MISSED, NULL::FLOAT AS PRECISION, NULL::FLOAT AS RECALL, n.GOLD FROM n
UNION ALL
SELECT 'embedding_threshold', 'Similarity >= ' || TO_CHAR((SELECT VALUE FROM th)), calls.EMBED, emb.CALLED, emb.CALLED - emb.TP,
       n.GOLD - emb.TP, emb.TP / NULLIF(emb.CALLED, 0), emb.TP / n.GOLD, n.GOLD FROM emb, n, calls
UNION ALL
SELECT 'blocked_ai_filter', 'Top-3 neighbours + AI_FILTER', calls.EMBED + calls.DECIDE, ai.CALLED, ai.CALLED - ai.TP,
       n.GOLD - ai.TP, ai.TP / NULLIF(ai.CALLED, 0), ai.TP / n.GOLD, n.GOLD FROM ai, n, calls;

USE SCHEMA COCO_DEMOS.CONJECTURE_MINING;
-- Verified in SQL, refreshed whenever new conjectures land: sign must match and abs(r) >= 0.3
CREATE DYNAMIC TABLE IF NOT EXISTS CONJECTURE_VERDICTS
  TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH AS
SELECT c.CALL_ID, c.MODEL, c.LENS_ID, c.GENE, c.DIRECTION, c.RATIONALE, g.R, g.N, n.TRUE_EFFECT,
  (SIGN(g.R) = IFF(c.DIRECTION = 'up', 1, -1) AND ABS(g.R) >= 0.3) AS CONFIRMED
FROM CONJECTURES c JOIN GENE_CORRELATION g USING (GENE) JOIN GENE_NOTES n USING (GENE);

CREATE VIEW IF NOT EXISTS LEAD_SCOREBOARD AS
SELECT v.MODEL, COUNT(DISTINCT v.CALL_ID) AS CALLS, COUNT(*) AS CONJECTURES, COUNT_IF(v.CONFIRMED) AS CONFIRMED,
  COUNT(DISTINCT IFF(v.CONFIRMED, v.GENE, NULL)) AS LEADS,
  COUNT(DISTINCT IFF(NOT v.CONFIRMED, v.GENE, NULL)) AS DEAD_ENDS,
  MAX(t.TOKENS) AS TOKENS,
  ROUND(COUNT(DISTINCT IFF(v.CONFIRMED, v.GENE, NULL)) / MAX(t.TOKENS) * 1e6, 1) AS LEADS_PER_M_TOKENS
FROM CONJECTURE_VERDICTS v
JOIN (SELECT MODEL, SUM(PROMPT_TOKENS + COMPLETION_TOKENS) AS TOKENS FROM MINING_CALLS GROUP BY MODEL) t USING (MODEL)
GROUP BY v.MODEL;

-- The agent team: 4 lenses x 2 models = 8 AI_COMPLETE calls, then flatten to conjectures
CREATE PROCEDURE IF NOT EXISTS MINE_CONJECTURES()
RETURNS STRING LANGUAGE SQL AS
$$
BEGIN
  -- model must be a constant per AI_COMPLETE statement, so one INSERT per model; the prompt template is built once
  INSERT INTO MINING_CALLS (CALL_ID, MODEL, LENS_ID, LENS, RESULT, PROMPT_TOKENS, COMPLETION_TOKENS)
  SELECT 'claude-haiku-4-5/' || LENS_ID, 'claude-haiku-4-5', LENS_ID, LENS, v, v:usage:prompt_tokens::int, v:usage:completion_tokens::int
  FROM (SELECT LENS_ID, LENS, OBJECT_INSERT(r:structured_output[0]:raw_message, 'usage', r:usage) AS v
    FROM (SELECT l.LENS_ID, l.LENS, AI_COMPLETE(model => 'claude-haiku-4-5', prompt => REPLACE(p.TPL, '{LENS}', l.LENS),
            model_parameters => {'temperature': 0, 'max_tokens': 400},
            response_format => TYPE OBJECT(conjectures ARRAY(OBJECT(gene STRING, direction STRING, rationale STRING))),
            show_details => TRUE) AS r
          FROM LENSES l CROSS JOIN (SELECT MINING_PROMPT('{LENS}') AS TPL) p));
  INSERT INTO MINING_CALLS (CALL_ID, MODEL, LENS_ID, LENS, RESULT, PROMPT_TOKENS, COMPLETION_TOKENS)
  SELECT 'claude-sonnet-4-5/' || LENS_ID, 'claude-sonnet-4-5', LENS_ID, LENS, v, v:usage:prompt_tokens::int, v:usage:completion_tokens::int
  FROM (SELECT LENS_ID, LENS, OBJECT_INSERT(r:structured_output[0]:raw_message, 'usage', r:usage) AS v
    FROM (SELECT l.LENS_ID, l.LENS, AI_COMPLETE(model => 'claude-sonnet-4-5', prompt => REPLACE(p.TPL, '{LENS}', l.LENS),
            model_parameters => {'temperature': 0, 'max_tokens': 400},
            response_format => TYPE OBJECT(conjectures ARRAY(OBJECT(gene STRING, direction STRING, rationale STRING))),
            show_details => TRUE) AS r
          FROM LENSES l CROSS JOIN (SELECT MINING_PROMPT('{LENS}') AS TPL) p));
  INSERT INTO CONJECTURES (CALL_ID, MODEL, LENS_ID, GENE, DIRECTION, RATIONALE)
  SELECT c.CALL_ID, c.MODEL, c.LENS_ID, UPPER(f.value:gene::string), LOWER(f.value:direction::string), f.value:rationale::string
  FROM MINING_CALLS c, LATERAL FLATTEN(c.RESULT:conjectures) f
  WHERE UPPER(f.value:gene::string) IN (SELECT GENE FROM GENE_NOTES) AND LOWER(f.value:direction::string) IN ('up', 'down');
  ALTER DYNAMIC TABLE CONJECTURE_VERDICTS REFRESH;
  RETURN (SELECT COUNT(*) || ' conjectures from ' || (SELECT COUNT(*) FROM MINING_CALLS) || ' calls' FROM CONJECTURES);
END;
$$;

-- 03: one AI_FILTER per candidate pair (116 calls). The prompt template is the whole matching policy.
USE SCHEMA COCO_DEMOS.BLOCKED_ENTITY_MATCH;
CREATE TABLE IF NOT EXISTS MATCH_DECISION (A_ID STRING, B_ID STRING, SIMILARITY FLOAT, BEST_RANK NUMBER, IS_MATCH BOOLEAN,
  DECIDED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(), PRIMARY KEY (A_ID, B_ID));
SET T0 = CURRENT_TIMESTAMP();
INSERT INTO MATCH_DECISION (A_ID, B_ID, SIMILARITY, BEST_RANK, IS_MATCH)
SELECT c.A_ID, c.B_ID, c.SIMILARITY, c.BEST_RANK,
  AI_FILTER(PROMPT('Do these two business records refer to the same real company (the same legal business, possibly a different site or account of it)? Abbreviations, typos, upper case and a different contact email can still be the same company. A different line of business means a different company even if the names look alike.\nRecord A: {0}\nRecord B: {1}', a.RECORD_TEXT, b.RECORD_TEXT))
FROM CANDIDATE_PAIR c JOIN PARTY_RECORD a ON a.RECORD_ID = c.A_ID JOIN PARTY_RECORD b ON b.RECORD_ID = c.B_ID
WHERE NOT EXISTS (SELECT 1 FROM MATCH_DECISION d WHERE d.A_ID = c.A_ID AND d.B_ID = c.B_ID);
INSERT INTO RUN_LOG (STEP, AI_CALLS, ROWS_OUT, ELAPSED_MS)
SELECT 'decide', (SELECT COUNT(*) FROM MATCH_DECISION), (SELECT COUNT(*) FROM MATCH_DECISION), DATEDIFF('millisecond', $T0, CURRENT_TIMESTAMP());

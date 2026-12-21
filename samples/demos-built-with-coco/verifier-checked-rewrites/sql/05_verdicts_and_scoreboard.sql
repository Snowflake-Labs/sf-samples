USE SCHEMA COCO_DEMOS.VERIFIER_CHECKED_REWRITES;
CREATE TABLE IF NOT EXISTS VERDICTS (proposal_id STRING, status STRING, orig_rows INT, rewrite_rows INT, diff_rows INT, note STRING, verify_ms INT, verified_at TIMESTAMP_LTZ, detail VARIANT);

-- Verifies every proposal that has no verdict yet; returns how many it verified.
CREATE PROCEDURE IF NOT EXISTS VERIFY_PENDING()
RETURNS INT LANGUAGE SQL EXECUTE AS OWNER AS
$$
DECLARE n INT DEFAULT 0; v VARIANT;
  c CURSOR FOR SELECT p.proposal_id, q.original_sql, p.rewrite_sql FROM REWRITE_PROPOSALS p JOIN ORIGINAL_QUERIES q USING (query_id)
               WHERE p.proposal_id NOT IN (SELECT proposal_id FROM VERDICTS) ORDER BY 1;
BEGIN
  FOR r IN c DO
    LET pid STRING := r.proposal_id; LET o STRING := r.original_sql; LET w STRING := r.rewrite_sql;
    CALL CHECK_PAIR(:o, :w) INTO :v;
    INSERT INTO VERDICTS SELECT :pid, :v:status::STRING, :v:orig_rows::INT, :v:rewrite_rows::INT, :v:diff_rows::INT, :v:note::STRING, :v:ms::INT, CURRENT_TIMESTAMP(), :v;
    n := n + 1;
  END FOR;
  RETURN n;
END;
$$;
CALL VERIFY_PENDING();

-- Scoreboard per model: claims vs what the verifier proved. Kept current by a dynamic table.
CREATE DYNAMIC TABLE IF NOT EXISTS REVIEW_SCOREBOARD TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH AS
SELECT p.model,
       COUNT(*) AS proposals,
       COUNT_IF(p.claims_equivalent) AS claimed_same,
       COUNT_IF(v.status = 'SAME') AS verified_same,
       COUNT_IF(p.claims_equivalent AND v.status <> 'SAME') AS false_claims,
       COUNT_IF(v.status = 'REJECTED') AS rejected
FROM REWRITE_PROPOSALS p JOIN VERDICTS v USING (proposal_id)
GROUP BY p.model;

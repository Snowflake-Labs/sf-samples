-- 02 agents: one sequential agent (measures real per-call latency) and one set-based team run
USE SCHEMA COCO_DEMOS.AGENT_TEAM_SCALING;
CREATE PROCEDURE IF NOT EXISTS RECORD_SEQUENTIAL_ATTEMPTS() RETURNS INT LANGUAGE SQL AS
$$
DECLARE
  rid INT; t0 TIMESTAMP_LTZ; ans STRING; txt STRING; iid INT;
  c CURSOR FOR SELECT item_id, invoice_text FROM WORK_ITEM ORDER BY item_id;
BEGIN
  SELECT COALESCE(MAX(run_id),0)+1 INTO :rid FROM AGENT_ATTEMPT;
  FOR r IN c DO
    iid := r.item_id; txt := r.invoice_text; t0 := SYSTIMESTAMP();
    SELECT AI_EXTRACT(text => :txt, responseFormat => {'total': 'What is the total amount due? Answer with the number only.'}):response:total::STRING INTO :ans;
    INSERT INTO AGENT_ATTEMPT (run_id, item_id, answer, answer_total, latency_ms, passed)
      SELECT :rid, :iid, :ans, TRY_TO_NUMBER(REGEXP_REPLACE(:ans, '[^0-9.]', ''), 12, 2),
             GREATEST(DATEDIFF('millisecond', :t0, SYSTIMESTAMP()), 1),
             COALESCE(TRY_TO_NUMBER(REGEXP_REPLACE(:ans, '[^0-9.]', ''), 12, 2) = w.expected_total, FALSE)
      FROM WORK_ITEM w WHERE w.item_id = :iid;
  END FOR;
  RETURN rid;
END;
$$;

CREATE PROCEDURE IF NOT EXISTS RUN_SET_BASED() RETURNS VARIANT LANGUAGE SQL AS
$$
DECLARE t0 TIMESTAMP_LTZ; res RESULTSET; solved INT; items INT; ms INT; q STRING;
BEGIN
  t0 := SYSTIMESTAMP();
  -- nonce comment keeps the result cache from answering instead of the model
  q := '/* run ' || UUID_STRING() || ' */ SELECT COUNT(*) AS items, COUNT_IF(TRY_TO_NUMBER(REGEXP_REPLACE(AI_EXTRACT(text => invoice_text, responseFormat => {''total'': ''What is the total amount due? Answer with the number only.''}):response:total::STRING, ''[^0-9.]'', ''''), 12, 2) = expected_total) AS solved FROM WORK_ITEM';
  res := (EXECUTE IMMEDIATE :q);
  LET cur CURSOR FOR res;
  FOR r IN cur DO items := r.ITEMS; solved := r.SOLVED; END FOR;
  ms := DATEDIFF('millisecond', :t0, SYSTIMESTAMP());
  INSERT INTO SET_BASED_RUN SELECT CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, :items, :solved, :ms;
  RETURN OBJECT_CONSTRUCT('items', items, 'solved', solved, 'wall_ms', ms);
END;
$$;

-- each agent in a team of N takes every Nth item; finish time = cumulative real latency in its lane
CREATE VIEW IF NOT EXISTS TEAM_TIMELINE AS
SELECT t.team_size, MOD(a.item_id - 1, t.team_size) AS lane, a.item_id, a.latency_ms, a.passed,
       SUM(a.latency_ms) OVER (PARTITION BY t.team_size, MOD(a.item_id - 1, t.team_size) ORDER BY a.item_id) AS finish_ms
FROM AGENT_ATTEMPT a CROSS JOIN TEAM_SIZE t
WHERE a.run_id = (SELECT MAX(run_id) FROM AGENT_ATTEMPT);

CREATE DYNAMIC TABLE IF NOT EXISTS TEAM_SCOREBOARD TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH AS
WITH f AS (SELECT team_size, COUNT_IF(passed) AS final_solved, MAX(finish_ms) AS wall_ms FROM TEAM_TIMELINE GROUP BY team_size),
c AS (SELECT team_size, finish_ms, SUM(IFF(passed, 1, 0)) OVER (PARTITION BY team_size ORDER BY finish_ms, item_id) AS cum FROM TEAM_TIMELINE)
SELECT f.team_size, f.final_solved, f.wall_ms,
       MIN(IFF(c.cum >= CEIL(0.95 * f.final_solved), c.finish_ms, NULL)) AS ms_to_95pct
FROM f JOIN c ON c.team_size = f.team_size
GROUP BY f.team_size, f.final_solved, f.wall_ms;

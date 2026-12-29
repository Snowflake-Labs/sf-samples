-- RUN_STRATEGY: one set-based INSERT...SELECT per vertical, timed. GENERAL = one AI_COMPLETE per item with
-- the generic instruction; BESPOKE = the purpose-built step for the vertical.
USE SCHEMA COCO_DEMOS.GENERAL_AGENT_FIRST;

CREATE PROCEDURE IF NOT EXISTS RUN_STRATEGY(P_RUN_ID STRING, P_STRATEGY STRING)
RETURNS VARIANT
LANGUAGE SQL
AS
$$
DECLARE
  t0 TIMESTAMP_LTZ;
  ms INT;
  vname STRING;
  out VARIANT DEFAULT OBJECT_CONSTRUCT();
BEGIN
  IF (P_STRATEGY NOT IN ('GENERAL','BESPOKE')) THEN
    RETURN OBJECT_CONSTRUCT('error', 'strategy must be GENERAL or BESPOKE');
  END IF;
  DELETE FROM ATTEMPT WHERE run_id = :P_RUN_ID AND strategy = :P_STRATEGY;

  IF (P_STRATEGY = 'GENERAL') THEN
    -- One generic call per item for every vertical, MATH included.
    FOR i IN 0 TO 3 DO
      vname := ARRAY_CONSTRUCT('EXTRACT','MATH','POLICY','TRIAGE')[i]::STRING;
      t0 := CURRENT_TIMESTAMP();
      INSERT INTO ATTEMPT (run_id, item_id, strategy, answer, model_calls)
      SELECT :P_RUN_ID, w.item_id, 'GENERAL',
             AI_COMPLETE(model => 'claude-haiku-4-5',
                         prompt => 'You are a general-purpose assistant. ' || x.instruction || '\n\nInput:\n' || w.input_text,
                         model_parameters => {'temperature': 0, 'max_tokens': 400},
                         response_format => {'type': 'json', 'schema': {'type': 'object',
                           'properties': {'answer': {'type': 'string'}}, 'required': ['answer']}}):answer::STRING,
             1
      FROM WORK_ITEM w JOIN VERTICAL x USING (vertical) WHERE w.vertical = :vname;
      ms := DATEDIFF('millisecond', t0, CURRENT_TIMESTAMP());
      UPDATE ATTEMPT SET batch_ms = :ms WHERE run_id = :P_RUN_ID AND strategy = 'GENERAL'
        AND item_id IN (SELECT item_id FROM WORK_ITEM WHERE vertical = :vname);
      out := OBJECT_INSERT(out, vname, ms);
    END FOR;
  ELSE
    t0 := CURRENT_TIMESTAMP();
    INSERT INTO ATTEMPT (run_id, item_id, strategy, answer, model_calls)
    SELECT :P_RUN_ID, item_id, 'BESPOKE',
           AI_CLASSIFY(input_text, ['billing','shipping','technical','account']):labels[0]::STRING, 1
    FROM WORK_ITEM WHERE vertical = 'TRIAGE';
    ms := DATEDIFF('millisecond', t0, CURRENT_TIMESTAMP());
    UPDATE ATTEMPT SET batch_ms = :ms WHERE run_id = :P_RUN_ID AND strategy = 'BESPOKE' AND item_id LIKE 'T%';
    out := OBJECT_INSERT(out, 'TRIAGE', ms);

    t0 := CURRENT_TIMESTAMP();
    INSERT INTO ATTEMPT (run_id, item_id, strategy, answer, model_calls)
    SELECT :P_RUN_ID, item_id, 'BESPOKE',
           AI_EXTRACT(text => input_text,
                      responseFormat => {'total_due': 'What final amount is due or payable now, as a number?'}):response:total_due::STRING, 1
    FROM WORK_ITEM WHERE vertical = 'EXTRACT';
    ms := DATEDIFF('millisecond', t0, CURRENT_TIMESTAMP());
    UPDATE ATTEMPT SET batch_ms = :ms WHERE run_id = :P_RUN_ID AND strategy = 'BESPOKE' AND item_id LIKE 'E%';
    out := OBJECT_INSERT(out, 'EXTRACT', ms);

    t0 := CURRENT_TIMESTAMP();
    INSERT INTO ATTEMPT (run_id, item_id, strategy, answer, model_calls)
    SELECT :P_RUN_ID, w.item_id, 'BESPOKE',
           IFF(AI_FILTER(x.instruction || ' Request: ' || w.input_text), 'yes', 'no'), 1
    FROM WORK_ITEM w JOIN VERTICAL x USING (vertical) WHERE w.vertical = 'POLICY';
    ms := DATEDIFF('millisecond', t0, CURRENT_TIMESTAMP());
    UPDATE ATTEMPT SET batch_ms = :ms WHERE run_id = :P_RUN_ID AND strategy = 'BESPOKE' AND item_id LIKE 'P%';
    out := OBJECT_INSERT(out, 'POLICY', ms);

    t0 := CURRENT_TIMESTAMP();
    INSERT INTO ATTEMPT (run_id, item_id, strategy, answer, model_calls)
    SELECT :P_RUN_ID, item_id, 'BESPOKE', TO_VARCHAR(ORDER_TOTAL(input_json)), 0
    FROM WORK_ITEM WHERE vertical = 'MATH';
    ms := DATEDIFF('millisecond', t0, CURRENT_TIMESTAMP());
    UPDATE ATTEMPT SET batch_ms = :ms WHERE run_id = :P_RUN_ID AND strategy = 'BESPOKE' AND item_id LIKE 'M%';
    out := OBJECT_INSERT(out, 'MATH', ms);
  END IF;
  RETURN out;
END;
$$;

-- Scoreboard kept current by a dynamic table (supporting cast: the verdict always reflects the latest stored run).
CREATE DYNAMIC TABLE IF NOT EXISTS VERTICAL_SCOREBOARD
  TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH
AS
SELECT vertical,
       COUNT_IF(strategy = 'GENERAL' AND is_correct) AS general_correct,
       COUNT_IF(strategy = 'BESPOKE' AND is_correct) AS bespoke_correct,
       COUNT_IF(strategy = 'GENERAL') AS general_items,
       COUNT_IF(strategy = 'BESPOKE') AS bespoke_items,
       SUM(IFF(strategy = 'GENERAL', model_calls, 0)) AS general_model_calls,
       SUM(IFF(strategy = 'BESPOKE', model_calls, 0)) AS bespoke_model_calls,
       MAX(IFF(strategy = 'GENERAL', batch_ms, NULL)) AS general_batch_ms,
       MAX(IFF(strategy = 'BESPOKE', batch_ms, NULL)) AS bespoke_batch_ms
FROM GRADED_ATTEMPT WHERE run_id = 'stored'
GROUP BY vertical;

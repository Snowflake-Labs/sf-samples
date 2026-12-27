USE WAREHOUSE COCO_DEMOS_WH;
USE SCHEMA COCO_DEMOS.RESUMABLE_AGENT_RUNS;
-- One playbook step = one transaction: STARTED, the real effect, then COMPLETED (unless P_COMPLETE is FALSE,
-- which models a timed-out call: the effect happened but no completion came back).
CREATE PROCEDURE IF NOT EXISTS EXECUTE_STEP(P_RUN STRING, P_LANE STRING, P_STEP INT, P_COMPLETE BOOLEAN)
RETURNS STRING LANGUAGE SQL AS
$$
DECLARE
  v_tool STRING; v_kind STRING; v_detail STRING; v_msg STRING; v_ctx STRING; v_amt NUMBER(10,2);
BEGIN
  SELECT TOOL, KIND INTO :v_tool, :v_kind FROM PLAYBOOK_STEP WHERE STEP_NO = :P_STEP;
  SELECT t.MESSAGE, t.AGENT_CONTEXT, t.AMOUNT_USD INTO :v_msg, :v_ctx, :v_amt
    FROM AGENT_RUN r JOIN REFUND_TICKET t ON t.TICKET_ID = r.TICKET_ID WHERE r.RUN_ID = :P_RUN;
  BEGIN TRANSACTION;
  INSERT INTO RUN_JOURNAL (RUN_ID, LANE, STEP_NO, TOOL, STATUS, ARGS)
    SELECT :P_RUN, :P_LANE, :P_STEP, :v_tool, 'STARTED', REDACT_SECRETS(:v_tool || '(' || :v_ctx || ')');
  IF (v_kind = 'model') THEN
    SELECT AI_CLASSIFY(:v_msg, ARRAY_CONSTRUCT('standard refund', 'needs manager review', 'possible fraud')):labels[0]::STRING INTO :v_detail;
  ELSEIF (v_kind = 'approval') THEN
    v_detail := 'approved by ops-lead';
  ELSEIF (v_tool = 'issue_refund') THEN
    v_detail := 'refunded $' || v_amt::STRING;
  ELSEIF (v_tool = 'notify_customer') THEN
    v_detail := 'email sent, idempotency key ' || P_RUN || '-5';
  ELSE
    v_detail := 'ticket loaded';
  END IF;
  INSERT INTO TOOL_EFFECT (RUN_ID, LANE, STEP_NO, TOOL, KIND, DETAIL) VALUES (:P_RUN, :P_LANE, :P_STEP, :v_tool, :v_kind, :v_detail);
  IF (P_COMPLETE) THEN
    INSERT INTO RUN_JOURNAL (RUN_ID, LANE, STEP_NO, TOOL, STATUS, ARGS, RESULT)
      SELECT :P_RUN, :P_LANE, :P_STEP, :v_tool, 'COMPLETED', REDACT_SECRETS(:v_tool || '(' || :v_ctx || ')'), :v_detail;
  END IF;
  COMMIT;
  RETURN v_detail;
END;
$$;

-- Attempt 1 of a run: complete steps 1..P_CRASH_AFTER, then die. With P_TIMEOUT (only after step 3) the refund
-- really goes out but its completion never arrives.
CREATE PROCEDURE IF NOT EXISTS START_RUN(P_RUN STRING, P_TICKET STRING, P_CRASH_AFTER INT, P_TIMEOUT BOOLEAN, P_SOURCE STRING)
RETURNS STRING LANGUAGE SQL AS
$$
BEGIN
  INSERT INTO AGENT_RUN (RUN_ID, TICKET_ID, CRASH_AFTER_STEP, REFUND_TIMED_OUT, SOURCE)
    VALUES (:P_RUN, :P_TICKET, :P_CRASH_AFTER, :P_TIMEOUT AND :P_CRASH_AFTER = 3, :P_SOURCE);
  FOR i IN 1 TO P_CRASH_AFTER DO
    CALL EXECUTE_STEP(:P_RUN, 'ATTEMPT1', :i, TRUE);
  END FOR;
  IF (P_TIMEOUT AND P_CRASH_AFTER = 3) THEN
    CALL EXECUTE_STEP(:P_RUN, 'ATTEMPT1', 4, FALSE);
    RETURN 'crashed: issue_refund timed out';
  END IF;
  RETURN 'crashed after step ' || P_CRASH_AFTER;
END;
$$;

-- Recovery. RESTART runs the playbook again from step 1. JOURNAL reads attempt 1's journal: COMPLETED steps are
-- reused (no effect), a STARTED step that is not replay-safe is HELD for a human, anything else runs.
CREATE PROCEDURE IF NOT EXISTS RESUME_RUN(P_RUN STRING, P_STRATEGY STRING)
RETURNS STRING LANGUAGE SQL AS
$$
DECLARE
  v_status STRING; v_safe BOOLEAN;
BEGIN
  IF (P_STRATEGY NOT IN ('RESTART', 'JOURNAL')) THEN
    RETURN 'unknown strategy';
  END IF;
  FOR i IN 1 TO 5 DO
    IF (P_STRATEGY = 'RESTART') THEN
      CALL EXECUTE_STEP(:P_RUN, 'RESTART', :i, TRUE);
    ELSE
      SELECT MAX_BY(STATUS, EVENT_ID) INTO :v_status FROM RUN_JOURNAL WHERE RUN_ID = :P_RUN AND LANE = 'ATTEMPT1' AND STEP_NO = :i;
      SELECT REPLAY_SAFE INTO :v_safe FROM PLAYBOOK_STEP WHERE STEP_NO = :i;
      IF (v_status = 'COMPLETED') THEN
        INSERT INTO RUN_JOURNAL (RUN_ID, LANE, STEP_NO, TOOL, STATUS, ARGS, RESULT)
          SELECT RUN_ID, 'JOURNAL', STEP_NO, TOOL, 'REUSED', ARGS, RESULT FROM RUN_JOURNAL
          WHERE RUN_ID = :P_RUN AND LANE = 'ATTEMPT1' AND STEP_NO = :i AND STATUS = 'COMPLETED';
      ELSEIF (v_status = 'STARTED' AND NOT v_safe) THEN
        INSERT INTO RUN_JOURNAL (RUN_ID, LANE, STEP_NO, TOOL, STATUS, ARGS, RESULT)
          SELECT :P_RUN, 'JOURNAL', STEP_NO, TOOL, 'HELD', NULL, 'outcome unknown: not replay-safe, sent to a human' FROM PLAYBOOK_STEP WHERE STEP_NO = :i;
        RETURN 'held for human at step ' || i;
      ELSE
        CALL EXECUTE_STEP(:P_RUN, 'JOURNAL', :i, TRUE);
      END IF;
    END IF;
  END FOR;
  RETURN 'completed';
END;
$$;

-- Current state of every run and lane, folded from the append-only journal.
CREATE DYNAMIC TABLE IF NOT EXISTS RUN_STATE TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH AS
SELECT RUN_ID, LANE,
  COUNT_IF(STATUS IN ('COMPLETED', 'REUSED')) AS STEPS_DONE,
  COUNT_IF(STATUS = 'REUSED') AS STEPS_REUSED,
  COUNT_IF(STATUS = 'HELD') AS STEPS_HELD,
  CASE WHEN COUNT_IF(STATUS = 'HELD') > 0 THEN 'HELD_FOR_HUMAN'
       WHEN COUNT_IF(STATUS IN ('COMPLETED', 'REUSED') AND STEP_NO = 5) > 0 THEN 'COMPLETED'
       ELSE 'CRASHED' END AS RUN_STATUS,
  MAX(RECORDED_AT) AS LAST_EVENT_AT
FROM RUN_JOURNAL GROUP BY RUN_ID, LANE;

-- What each recovery strategy did to the world, for the 24 stored runs.
CREATE VIEW IF NOT EXISTS RECOVERY_SCOREBOARD AS
WITH a1 AS (
  SELECT RUN_ID, COUNT_IF(TOOL = 'issue_refund') AS R, COUNT_IF(KIND = 'approval') AS A, COUNT_IF(KIND = 'model') AS M
  FROM TOOL_EFFECT WHERE LANE = 'ATTEMPT1' GROUP BY RUN_ID),
lanes AS (
  SELECT LANE, RUN_ID, COUNT_IF(TOOL = 'issue_refund') AS R, COUNT_IF(KIND = 'approval') AS A, COUNT_IF(KIND = 'model') AS M
  FROM TOOL_EFFECT WHERE LANE IN ('RESTART', 'JOURNAL') GROUP BY LANE, RUN_ID)
SELECT st.LANE AS STRATEGY,
  COUNT(*) AS RUNS,
  SUM(IFF(COALESCE(a1.R, 0) > 0 AND COALESCE(l.R, 0) > 0, 1, 0)) AS DUPLICATE_REFUNDS,
  SUM(IFF(COALESCE(a1.A, 0) > 0, COALESCE(l.A, 0), 0)) AS REASKED_APPROVALS,
  SUM(IFF(COALESCE(a1.M, 0) > 0, COALESCE(l.M, 0), 0)) AS REPEATED_MODEL_CALLS,
  SUM(COALESCE(l.M, 0)) AS MODEL_CALLS,
  COUNT_IF(st.RUN_STATUS = 'COMPLETED') AS COMPLETED,
  COUNT_IF(st.RUN_STATUS = 'HELD_FOR_HUMAN') AS HELD_FOR_HUMAN,
  SUM(st.STEPS_REUSED) AS STEPS_REUSED
FROM RUN_STATE st
JOIN AGENT_RUN r ON r.RUN_ID = st.RUN_ID AND r.SOURCE = 'stored'
LEFT JOIN a1 ON a1.RUN_ID = st.RUN_ID
LEFT JOIN lanes l ON l.RUN_ID = st.RUN_ID AND l.LANE = st.LANE
WHERE st.LANE IN ('RESTART', 'JOURNAL')
GROUP BY st.LANE;

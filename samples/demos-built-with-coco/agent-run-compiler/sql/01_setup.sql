USE WAREHOUSE COCO_DEMOS_WH;
CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.AGENT_RUN_COMPILER;
USE SCHEMA COCO_DEMOS.AGENT_RUN_COMPILER;

CREATE TABLE IF NOT EXISTS WORKFLOW_POLICIES (policy_id STRING, policy_text STRING);
INSERT INTO WORKFLOW_POLICIES SELECT 'refund_v1',
'Refund policy. A request is outside the refund window if days_since_delivery is greater than 30 days (gold-tier customers get 45 days); outside the window, DENY. Inside the window: if the amount is greater than 200 dollars, or the item condition is damaged, ESCALATE to a human. Otherwise APPROVE.'
WHERE NOT EXISTS (SELECT 1 FROM WORKFLOW_POLICIES);

CREATE TABLE IF NOT EXISTS REFUND_REQUESTS (request_id NUMBER, amount NUMBER(10,2), days_since_delivery NUMBER, item_condition STRING, customer_tier STRING, is_seed BOOLEAN DEFAULT TRUE);
INSERT INTO REFUND_REQUESTS (request_id, amount, days_since_delivery, item_condition, customer_tier)
SELECT s, 20 + MOD(s*37, 480), MOD(s*13, 60),
       CASE WHEN MOD(s,5)=0 THEN 'damaged' WHEN MOD(s,2)=0 THEN 'opened' ELSE 'new' END,
       IFF(MOD(s,3)=0,'gold','standard')
FROM (SELECT SEQ4()+1 s FROM TABLE(GENERATOR(ROWCOUNT=>40)))
WHERE NOT EXISTS (SELECT 1 FROM REFUND_REQUESTS);

CREATE TABLE IF NOT EXISTS AGENT_RUNS (request_id NUMBER, decision STRING, reason STRING, latency_ms NUMBER, model STRING, run_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS COMPILED_WORKFLOWS (version NUMBER, spec VARIANT, compile_ms NUMBER, source_runs NUMBER, compiled_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS COMPILED_RUNS (request_id NUMBER, version NUMBER, decision STRING, latency_ms NUMBER(10,3), batch_ms NUMBER, run_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());

-- Ground truth from the policy, plain SQL (no model)
CREATE FUNCTION IF NOT EXISTS EXPECTED_DECISION(amount NUMBER, days NUMBER, cond STRING, tier STRING)
RETURNS STRING AS $$
  CASE WHEN days > IFF(tier='gold',45,30) THEN 'DENY'
       WHEN amount > 200 OR cond='damaged' THEN 'ESCALATE' ELSE 'APPROVE' END
$$;

-- The compiled workflow: a typed spec applied by deterministic SQL
CREATE FUNCTION IF NOT EXISTS APPLY_COMPILED_WORKFLOW(spec VARIANT, amount NUMBER, days NUMBER, cond STRING, tier STRING)
RETURNS STRING AS $$
  CASE WHEN days > IFF(tier='gold', spec:gold_refund_window_days::NUMBER, spec:refund_window_days::NUMBER) THEN 'DENY'
       WHEN amount > spec:auto_approve_max_amount::NUMBER
         OR (spec:escalate_damaged::BOOLEAN AND cond='damaged') THEN 'ESCALATE'
       ELSE 'APPROVE' END
$$;

-- One agent run: the model reads the policy and decides
CREATE PROCEDURE IF NOT EXISTS RUN_AGENT(p_request_id NUMBER)
RETURNS VARIANT LANGUAGE SQL AS $$
DECLARE t0 TIMESTAMP_LTZ; ms NUMBER; d STRING; r STRING; res VARIANT;
BEGIN
  t0 := CURRENT_TIMESTAMP();
  SELECT PARSE_JSON(AI_COMPLETE(model=>'claude-sonnet-4-5',
      prompt=>'You are a support agent. Read the policy, reason step by step, then decide.\nPOLICY: '||p.policy_text||
              '\nREQUEST: amount=$'||q.amount||', days_since_delivery='||q.days_since_delivery||', item_condition='||q.item_condition||', customer_tier='||q.customer_tier,
      response_format=>TYPE OBJECT(reasoning STRING, decision STRING)))
    INTO :res
    FROM REFUND_REQUESTS q, WORKFLOW_POLICIES p WHERE q.request_id = :p_request_id AND p.policy_id='refund_v1';
  ms := DATEDIFF('millisecond', :t0, CURRENT_TIMESTAMP());
  d := UPPER(TRIM(res:decision::STRING)); r := res:reasoning::STRING;
  INSERT INTO AGENT_RUNS (request_id, decision, reason, latency_ms, model) VALUES (:p_request_id, :d, :r, :ms, 'claude-sonnet-4-5');
  RETURN OBJECT_CONSTRUCT('decision', :d, 'reason', :r, 'latency_ms', :ms);
END $$;

CREATE PROCEDURE IF NOT EXISTS RUN_AGENT_BATCH(p_limit NUMBER)
RETURNS NUMBER LANGUAGE SQL AS $$
DECLARE n NUMBER DEFAULT 0; rid NUMBER; c CURSOR FOR SELECT request_id FROM REFUND_REQUESTS ORDER BY request_id;
BEGIN
  FOR rec IN c DO
    IF (n >= LEAST(:p_limit, 50)) THEN BREAK; END IF;
    rid := rec.request_id; CALL RUN_AGENT(:rid); n := n + 1;
  END FOR;
  RETURN n;
END $$;

-- Compile once: read policy + sample agent runs, emit a typed workflow spec
CREATE PROCEDURE IF NOT EXISTS COMPILE_WORKFLOW()
RETURNS VARIANT LANGUAGE SQL AS $$
DECLARE t0 TIMESTAMP_LTZ; ms NUMBER; spec VARIANT; v NUMBER; n NUMBER; runs STRING; pol STRING;
BEGIN
  t0 := CURRENT_TIMESTAMP();
  SELECT COUNT(*) INTO :n FROM AGENT_RUNS;
  SELECT policy_text INTO :pol FROM WORKFLOW_POLICIES WHERE policy_id='refund_v1';
  SELECT LISTAGG('amount='||q.amount||' days='||q.days_since_delivery||' cond='||q.item_condition||' tier='||q.customer_tier||' -> '||a.decision, '; ') INTO :runs
    FROM (SELECT * FROM AGENT_RUNS QUALIFY ROW_NUMBER() OVER (PARTITION BY request_id ORDER BY run_at DESC)=1 ORDER BY request_id LIMIT 20) a JOIN REFUND_REQUESTS q USING (request_id);
  SELECT PARSE_JSON(AI_COMPLETE(model=>'claude-sonnet-4-5',
     prompt=>'Compile this refund policy and these past agent decisions into a typed workflow spec of thresholds and flags. POLICY: '||:pol||'\nPAST RUNS: '||COALESCE(:runs,'none'),
     response_format=>TYPE OBJECT(refund_window_days NUMBER, gold_refund_window_days NUMBER, auto_approve_max_amount NUMBER, escalate_damaged BOOLEAN))) INTO :spec;
  ms := DATEDIFF('millisecond', :t0, CURRENT_TIMESTAMP());
  SELECT COALESCE(MAX(version),0)+1 INTO :v FROM COMPILED_WORKFLOWS;
  INSERT INTO COMPILED_WORKFLOWS (version, spec, compile_ms, source_runs) SELECT :v, :spec, :ms, :n;
  RETURN OBJECT_CONSTRUCT('version', :v, 'spec', :spec, 'compile_ms', :ms);
END $$;

-- Run the compiled workflow over every request in one statement
CREATE PROCEDURE IF NOT EXISTS RUN_COMPILED_BATCH()
RETURNS VARIANT LANGUAGE SQL AS $$
DECLARE t0 TIMESTAMP_LTZ; ms NUMBER; v NUMBER; n NUMBER;
BEGIN
  SELECT MAX(version) INTO :v FROM COMPILED_WORKFLOWS;
  t0 := CURRENT_TIMESTAMP();
  CREATE OR REPLACE TEMPORARY TABLE _BATCH AS
    SELECT q.request_id, APPLY_COMPILED_WORKFLOW(w.spec, q.amount, q.days_since_delivery, q.item_condition, q.customer_tier) decision
    FROM REFUND_REQUESTS q, COMPILED_WORKFLOWS w WHERE w.version = :v;
  ms := DATEDIFF('millisecond', :t0, CURRENT_TIMESTAMP());
  SELECT COUNT(*) INTO :n FROM _BATCH;
  INSERT INTO COMPILED_RUNS (request_id, version, decision, latency_ms, batch_ms) SELECT request_id, :v, decision, :ms / :n, :ms FROM _BATCH;
  ALTER DYNAMIC TABLE PARITY_SCOREBOARD REFRESH;
  RETURN OBJECT_CONSTRUCT('version', :v, 'rows', :n, 'batch_ms', :ms);
END $$;

-- Supporting cast: the scoreboard stays current as runs land
CREATE DYNAMIC TABLE IF NOT EXISTS PARITY_SCOREBOARD TARGET_LAG = '5 minutes' WAREHOUSE = COCO_DEMOS_WH AS
WITH a AS (SELECT * FROM AGENT_RUNS QUALIFY ROW_NUMBER() OVER (PARTITION BY request_id ORDER BY run_at DESC)=1),
     c AS (SELECT * FROM COMPILED_RUNS QUALIFY ROW_NUMBER() OVER (PARTITION BY request_id ORDER BY run_at DESC, version DESC)=1),
     w AS (SELECT * FROM COMPILED_WORKFLOWS QUALIFY ROW_NUMBER() OVER (ORDER BY version DESC)=1),
     j AS (SELECT q.*, EXPECTED_DECISION(q.amount,q.days_since_delivery,q.item_condition,q.customer_tier) expected,
                  a.decision agent_decision, a.latency_ms agent_ms, c.decision compiled_decision, c.latency_ms compiled_ms
           FROM REFUND_REQUESTS q LEFT JOIN a USING (request_id) LEFT JOIN c USING (request_id))
SELECT COUNT(*) total_requests,
       COUNT_IF(agent_decision = expected) agent_correct,
       COUNT_IF(compiled_decision = expected) compiled_correct,
       COUNT_IF(compiled_decision = agent_decision) parity,
       ROUND(AVG(agent_ms)) agent_ms_per_run,
       ROUND(AVG(compiled_ms), 2) compiled_ms_per_run,
       ANY_VALUE(w.compile_ms) compile_ms,
       ANY_VALUE(w.version) workflow_version,
       CEIL(ANY_VALUE(w.compile_ms) / NULLIF(AVG(agent_ms) - AVG(compiled_ms), 0)) break_even_runs
FROM j, w;

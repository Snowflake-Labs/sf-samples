USE WAREHOUSE COCO_DEMOS_WH; USE SCHEMA COCO_DEMOS.PORTABLE_AGENT_CONTEXT;

-- One agent turn: retrieve from the shared pack (row access policy applies), read the governed metric, answer.
CREATE OR REPLACE PROCEDURE ASK_AGENT(P_AGENT STRING, P_QUESTION STRING, P_RUN_ID INT, P_PHASE STRING)
RETURNS VARIANT LANGUAGE SQL EXECUTE AS CALLER AS
$$
DECLARE
  v_model STRING; v_persona STRING; v_ctx STRING; v_retrieved ARRAY; v_metric NUMBER(14,2); v_regions STRING;
  v_resp VARIANT; v_t0 TIMESTAMP_LTZ; v_ms INT; v_prompt STRING;
BEGIN
  SELECT MODEL, PERSONA INTO :v_model, :v_persona FROM COCO_DEMOS.PORTABLE_AGENT_CONTEXT.AGENT_PROFILE WHERE AGENT_ID = :P_AGENT;
  IF (v_model IS NULL) THEN RETURN OBJECT_CONSTRUCT('error','unknown agent'); END IF;
  WITH q AS (SELECT AI_EMBED('snowflake-arctic-embed-l-v2.0', :P_QUESTION) v),
       top AS (SELECT ITEM_ID, KIND, TITLE, BODY, VECTOR_COSINE_SIMILARITY(EMBEDDING, q.v) s FROM COCO_DEMOS.PORTABLE_AGENT_CONTEXT.CONTEXT_ITEM, q ORDER BY s DESC LIMIT 4)
  SELECT ARRAY_AGG(ITEM_ID) WITHIN GROUP (ORDER BY s DESC),
         LISTAGG('[' || ITEM_ID || '] (' || KIND || ') ' || TITLE || ': ' || BODY, '\n') WITHIN GROUP (ORDER BY s DESC)
    INTO :v_retrieved, :v_ctx FROM top;
  SELECT NET_REVENUE INTO :v_metric FROM SEMANTIC_VIEW(COCO_DEMOS.PORTABLE_AGENT_CONTEXT.REVENUE_METRICS METRICS sales_order.net_revenue);
  SELECT LISTAGG(REGION || ' ' || NET_REVENUE, ', ') INTO :v_regions FROM SEMANTIC_VIEW(COCO_DEMOS.PORTABLE_AGENT_CONTEXT.REVENUE_METRICS DIMENSIONS sales_order.region METRICS sales_order.net_revenue);
  v_prompt := v_persona || '\nAnswer in at most 2 sentences using only the shared context below. Cite the item ids you relied on.' ||
    '\nShared context:\n' || v_ctx || '\nGoverned metric NET_REVENUE (this quarter): ' || v_metric || ' (by region: ' || v_regions || ')' ||
    '\nQuestion: ' || P_QUESTION;
  v_t0 := CURRENT_TIMESTAMP();
  SELECT TRY_PARSE_JSON(AI_COMPLETE(model => :v_model, prompt => :v_prompt,
           model_parameters => {'temperature': 0, 'max_tokens': 2000},
           response_format => {'type':'json','schema':{'type':'object','properties':{
              'answer':{'type':'string'},'cited_item_ids':{'type':'array','items':{'type':'string'}}},
              'required':['answer','cited_item_ids']}})::STRING) INTO :v_resp;
  v_ms := DATEDIFF('millisecond', v_t0, CURRENT_TIMESTAMP());
  INSERT INTO COCO_DEMOS.PORTABLE_AGENT_CONTEXT.AGENT_ANSWER (RUN_ID, PHASE, AGENT_ID, MODEL, QUESTION, RETRIEVED, CITED, CITED_REVOKED, METRIC_VALUE, ANSWER, LATENCY_MS)
    SELECT :P_RUN_ID, :P_PHASE, :P_AGENT, :v_model, :P_QUESTION, :v_retrieved, :v_resp:cited_item_ids::ARRAY, FALSE, :v_metric, :v_resp:answer::STRING, :v_ms;
  RETURN OBJECT_CONSTRUCT('agent', P_AGENT, 'model', v_model, 'answer', v_resp:answer, 'cited', v_resp:cited_item_ids,
                          'retrieved', v_retrieved, 'metric_value', v_metric, 'latency_ms', v_ms);
END;
$$;

-- Eval: 6 questions x 2 agents, before and after revoking the stale refund rule (24 model calls)
CREATE OR REPLACE PROCEDURE RUN_EVAL()
RETURNS VARIANT LANGUAGE SQL EXECUTE AS CALLER AS
$$
DECLARE v_run INT; v_a STRING; v_q STRING; c CURSOR FOR SELECT q.QUESTION, a.AGENT_ID FROM COCO_DEMOS.PORTABLE_AGENT_CONTEXT.EVAL_QUESTION q CROSS JOIN COCO_DEMOS.PORTABLE_AGENT_CONTEXT.AGENT_PROFILE a ORDER BY q.Q_ID, a.AGENT_ID;
  c2 CURSOR FOR SELECT q.QUESTION, a.AGENT_ID FROM COCO_DEMOS.PORTABLE_AGENT_CONTEXT.EVAL_QUESTION q CROSS JOIN COCO_DEMOS.PORTABLE_AGENT_CONTEXT.AGENT_PROFILE a ORDER BY q.Q_ID, a.AGENT_ID;
BEGIN
  SELECT COALESCE(MAX(RUN_ID),0)+1 INTO :v_run FROM COCO_DEMOS.PORTABLE_AGENT_CONTEXT.AGENT_ANSWER;
  DELETE FROM COCO_DEMOS.PORTABLE_AGENT_CONTEXT.CONTEXT_REVOCATION WHERE ITEM_ID = 'K-REFUND-OLD';
  FOR r IN c DO v_a := r.AGENT_ID; v_q := r.QUESTION; CALL COCO_DEMOS.PORTABLE_AGENT_CONTEXT.ASK_AGENT(:v_a, :v_q, :v_run, 'before_revoke'); END FOR;
  INSERT INTO COCO_DEMOS.PORTABLE_AGENT_CONTEXT.CONTEXT_REVOCATION (ITEM_ID, REASON) VALUES ('K-REFUND-OLD', 'superseded by K-REFUND-NEW');
  FOR r IN c2 DO v_a := r.AGENT_ID; v_q := r.QUESTION; CALL COCO_DEMOS.PORTABLE_AGENT_CONTEXT.ASK_AGENT(:v_a, :v_q, :v_run, 'after_revoke'); END FOR;
  UPDATE COCO_DEMOS.PORTABLE_AGENT_CONTEXT.AGENT_ANSWER SET CITED_REVOKED = ARRAY_CONTAINS('K-REFUND-OLD'::VARIANT, CITED) WHERE RUN_ID = :v_run;
  RETURN (SELECT OBJECT_AGG(PHASE, n) FROM (SELECT PHASE, COUNT_IF(CITED_REVOKED) n FROM COCO_DEMOS.PORTABLE_AGENT_CONTEXT.AGENT_ANSWER WHERE RUN_ID=:v_run GROUP BY PHASE));
END;
$$;

CREATE VIEW IF NOT EXISTS PORTABILITY_SCORECARD AS
SELECT RUN_ID, PHASE, AGENT_ID, MODEL, COUNT(*) AS ANSWERS,
       COUNT_IF(CITED_REVOKED) AS CITED_STALE_RULE,
       COUNT_IF(ARRAY_CONTAINS('K-REFUND-OLD'::VARIANT, RETRIEVED)) AS RETRIEVED_STALE_RULE,
       MIN(METRIC_VALUE) AS METRIC_MIN, MAX(METRIC_VALUE) AS METRIC_MAX, ROUND(AVG(LATENCY_MS)) AS AVG_LATENCY_MS
FROM COCO_DEMOS.PORTABLE_AGENT_CONTEXT.AGENT_ANSWER WHERE PHASE IN ('before_revoke','after_revoke') GROUP BY ALL;

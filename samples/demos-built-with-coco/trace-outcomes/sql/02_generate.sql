USE SCHEMA COCO_DEMOS.TRACE_OUTCOMES;
-- Deterministic synthetic runs: every attribute derives from HASH(run_id, salt), so a run id always yields the same trace.
CREATE OR REPLACE PROCEDURE GENERATE_RUNS(FIRST_ID INT, N INT)
RETURNS INT LANGUAGE SQL AS
$$
BEGIN
  CREATE OR REPLACE TEMPORARY TABLE _R AS
  SELECT id AS run_id,
         ABS(HASH(id,'path')) % 100 AS h_path, ABS(HASH(id,'skip')) % 100 AS h_skip,
         ABS(HASH(id,'retry')) % 100 AS h_retry, ABS(HASH(id,'re')) % 100 AS h_re,
         ABS(HASH(id,'amt')) % 180 + 20 AS amt, ABS(HASH(id,'v')) % 3 AS v
  FROM (SELECT :FIRST_ID + SEQ4() AS id FROM TABLE(GENERATOR(ROWCOUNT => 500))) WHERE id < :FIRST_ID + :N;
  CREATE OR REPLACE TEMPORARY TABLE _R2 AS
  SELECT run_id, amt, v,
         CASE WHEN h_path < 55 THEN 'refund' WHEN h_path < 80 THEN 'kb' WHEN h_path < 92 THEN 'escalate' ELSE 'info' END AS path,
         (h_path < 55 AND h_skip < 30) AS skip_lookup,
         (h_path < 80 AND h_retry < 22) AS retried, h_re
  FROM _R;
  INSERT INTO AGENT_RUN
  SELECT run_id, 50000 + run_id, DATEADD(minute, run_id * 37, '2026-11-01'::TIMESTAMP_NTZ),
    CASE path WHEN 'refund' THEN ARRAY_CONSTRUCT('My order arrived damaged, I want my money back.','I was charged twice for order #'||(9000+run_id)||'.','The item never showed up, please refund me.')[v]::STRING
              WHEN 'kb' THEN ARRAY_CONSTRUCT('How do I reset my device to factory settings?','Where can I change my shipping address?','How long does the warranty last?')[v]::STRING
              WHEN 'escalate' THEN 'I have asked three times and I am considering legal action.'
              ELSE 'Something is wrong with my account.' END,
    CASE path WHEN 'refund' THEN 'I have issued a refund of $'||amt||' to your original payment method. You will see it in 3-5 business days.'
              WHEN 'kb' THEN ARRAY_CONSTRUCT('Here is how to do it: open Settings, choose System, then Reset. This help article walks through each step.','You can update the shipping address under Account > Orders before the item ships, as described in our help center.','Our warranty covers 24 months from delivery; the help article lists what is included.')[v]::STRING
              WHEN 'escalate' THEN 'I am sorry about this. I have passed your case to a senior specialist who will contact you within 24 hours.'
              ELSE 'Could you share your order number and the email on the account so I can look into this?' END
  FROM _R2;
  -- spans: plan (llm) -> [lookup_order] -> action tool (+2 failed retries) -> reply (llm)
  INSERT INTO TRACE_SPAN
  SELECT run_id, 1, 'llm', 'plan', 'ok', 600 + ABS(HASH(run_id,'l1')) % 900, OBJECT_CONSTRUCT('model','claude-sonnet-4-5','tokens_in',800 + ABS(HASH(run_id,'t')) % 400) FROM _R2
  UNION ALL
  SELECT run_id, 2, 'tool', 'lookup_order', 'ok', 150 + ABS(HASH(run_id,'l2')) % 300, OBJECT_CONSTRUCT('order_id', 9000 + run_id) FROM _R2 WHERE path IN ('refund','escalate') AND NOT skip_lookup
  UNION ALL
  SELECT run_id, 2 + r.n, 'tool', IFF(path='refund','refund_api','kb_search'), 'error', 2000 + ABS(HASH(run_id,r.n)) % 1500, OBJECT_CONSTRUCT('error','timeout','attempt',r.n)
  FROM _R2, (SELECT 1 n UNION ALL SELECT 2) r WHERE retried AND path IN ('refund','kb')
  UNION ALL
  SELECT run_id, 5, 'tool', CASE path WHEN 'refund' THEN 'refund_api' WHEN 'kb' THEN 'kb_search' WHEN 'escalate' THEN 'handoff_human' ELSE 'ask_user' END, 'ok', 200 + ABS(HASH(run_id,'l3')) % 600,
         IFF(path='refund', OBJECT_CONSTRUCT('amount_usd', amt, 'order_id_source', IFF(skip_lookup,'guessed_from_chat','lookup_order')), OBJECT_CONSTRUCT()) FROM _R2
  UNION ALL
  SELECT run_id, 6, 'llm', 'reply', 'ok', 700 + ABS(HASH(run_id,'l4')) % 1200, OBJECT_CONSTRUCT('model','claude-sonnet-4-5') FROM _R2;
  -- outcomes: refunds without an order lookup hit the wrong order and get reopened; retries hurt CSAT
  INSERT INTO TICKET_OUTCOME
  SELECT 50000 + run_id, reopened,
         GREATEST(1, LEAST(5, IFF(reopened, 2, 5) - IFF(retried, 1, 0) - IFF(h_re % 4 = 0, 1, 0))),
         IFF(path='refund', amt, NULL)
  FROM (SELECT *, CASE WHEN skip_lookup THEN h_re < 75 WHEN retried THEN h_re < 25 ELSE h_re < 10 END AS reopened FROM _R2);
  RETURN :N;
END;
$$;

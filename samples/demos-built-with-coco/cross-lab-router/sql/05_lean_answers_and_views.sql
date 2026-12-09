USE SCHEMA COCO_DEMOS.CROSS_LAB_ROUTER;
-- ROUTED_LEAN arm: same route policy, but the labels come from the lean classifier
INSERT INTO ATTEMPT (arm, request_id, model, answer, input_tokens, output_tokens, source)
SELECT 'ROUTED_LEAN', request_id, 'openai-gpt-5-nano', r:choices[0]:messages::STRING, r:usage:prompt_tokens, r:usage:completion_tokens, 'eval'
FROM (SELECT q.request_id, AI_COMPLETE(model=>'openai-gpt-5-nano', prompt=>q.prompt, show_details=>TRUE) r
      FROM ROUTING_REQUEST q JOIN REQUEST_CLASSIFICATION_LEAN c USING (request_id) JOIN ROUTE_POLICY p ON p.task_type=c.task_type
      WHERE p.model='openai-gpt-5-nano');
INSERT INTO ARM_QUERY (arm, step, query_id) SELECT 'ROUTED_LEAN','answer',LAST_QUERY_ID(-1);
INSERT INTO ATTEMPT (arm, request_id, model, answer, input_tokens, output_tokens, source)
SELECT 'ROUTED_LEAN', request_id, 'claude-haiku-4-5', r:choices[0]:messages::STRING, r:usage:prompt_tokens, r:usage:completion_tokens, 'eval'
FROM (SELECT q.request_id, AI_COMPLETE(model=>'claude-haiku-4-5', prompt=>q.prompt, model_parameters=>{'temperature':0,'max_tokens':40}, show_details=>TRUE) r
      FROM ROUTING_REQUEST q JOIN REQUEST_CLASSIFICATION_LEAN c USING (request_id) JOIN ROUTE_POLICY p ON p.task_type=c.task_type
      WHERE p.model='claude-haiku-4-5');
INSERT INTO ARM_QUERY (arm, step, query_id) SELECT 'ROUTED_LEAN','answer',LAST_QUERY_ID(-1);
INSERT INTO ATTEMPT (arm, request_id, model, answer, input_tokens, output_tokens, source)
SELECT 'ROUTED_LEAN', request_id, 'claude-sonnet-4-5', r:choices[0]:messages::STRING, r:usage:prompt_tokens, r:usage:completion_tokens, 'eval'
FROM (SELECT q.request_id, AI_COMPLETE(model=>'claude-sonnet-4-5', prompt=>q.prompt, model_parameters=>{'temperature':0,'max_tokens':40}, show_details=>TRUE) r
      FROM ROUTING_REQUEST q JOIN REQUEST_CLASSIFICATION_LEAN c USING (request_id) JOIN ROUTE_POLICY p ON p.task_type=c.task_type
      WHERE p.model='claude-sonnet-4-5');
INSERT INTO ARM_QUERY (arm, step, query_id) SELECT 'ROUTED_LEAN','answer',LAST_QUERY_ID(-1);

-- Scoreboard (dynamic table, eval rows only; replaces the version from 03)
CREATE OR REPLACE DYNAMIC TABLE ARM_SCOREBOARD TARGET_LAG='1 minute' WAREHOUSE=COCO_DEMOS_WH AS
SELECT a.arm, COUNT(*) AS attempts,
       COUNT_IF(RTRIM(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(TRIM(a.answer)),'^(the )?answer( is)?\\s*:?\\s*',''),'[^a-z0-9.@:\\-]',''),'.')
              = RTRIM(REGEXP_REPLACE(LOWER(TRIM(q.expected_answer)),'[^a-z0-9.@:\\-]',''),'.')) AS passed,
       passed / COUNT(*) AS pass_rate, SUM(a.input_tokens) AS input_tokens, SUM(a.output_tokens) AS output_tokens
FROM ATTEMPT a JOIN ROUTING_REQUEST q USING (request_id) WHERE a.source='eval' GROUP BY a.arm;
CREATE OR REPLACE VIEW ARM_CREDIT_RECEIPT AS
SELECT q.arm, COUNT(DISTINCT q.query_id) AS queries, SUM(u.credits) AS billed_credits,
       SUM(IFF(q.step='classify', u.credits, 0)) AS router_credits,
       SUM(IFF(q.step='answer', u.credits, 0)) AS answer_credits,
       OBJECT_AGG(q.step||':'||u.function_name||':'||COALESCE(NULLIF(u.model_name,''),'built-in'), u.credits::VARIANT) AS by_step
FROM ARM_QUERY q JOIN (SELECT query_id, function_name, model_name, SUM(credits) credits
                       FROM SNOWFLAKE.ACCOUNT_USAGE.CORTEX_AI_FUNCTIONS_USAGE_HISTORY
                       WHERE start_time > DATEADD('day',-2,CURRENT_TIMESTAMP()) GROUP BY 1,2,3) u ON u.query_id=q.query_id
GROUP BY q.arm;
CREATE OR REPLACE VIEW GRADED_ATTEMPT AS
SELECT a.arm, a.request_id, q.expected_type,
       IFF(a.arm='ROUTED_LEAN', l.task_type, c.task_type) AS routed_type, a.model, a.answer, q.expected_answer,
       GRADE_ANSWER(a.answer, q.expected_answer) AS passed, a.input_tokens, a.output_tokens
FROM ATTEMPT a JOIN ROUTING_REQUEST q USING (request_id)
LEFT JOIN REQUEST_CLASSIFICATION c ON c.request_id=a.request_id
LEFT JOIN REQUEST_CLASSIFICATION_LEAN l ON l.request_id=a.request_id
WHERE a.source='eval';

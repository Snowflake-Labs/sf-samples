USE SCHEMA COCO_DEMOS.CROSS_LAB_ROUTER;
CREATE VIEW IF NOT EXISTS GRADED_ATTEMPT AS
SELECT a.arm, a.request_id, q.expected_type, c.task_type AS routed_type, a.model, a.answer, q.expected_answer,
       GRADE_ANSWER(a.answer, q.expected_answer) AS passed, a.input_tokens, a.output_tokens
FROM ATTEMPT a JOIN ROUTING_REQUEST q USING (request_id) LEFT JOIN REQUEST_CLASSIFICATION c USING (request_id);
-- Supporting cast: a dynamic table keeps the scoreboard current whenever ATTEMPT changes (live app runs, re-runs)
CREATE DYNAMIC TABLE IF NOT EXISTS ARM_SCOREBOARD TARGET_LAG='1 minute' WAREHOUSE=COCO_DEMOS_WH AS
SELECT a.arm, COUNT(*) AS attempts,
       COUNT_IF(RTRIM(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(TRIM(a.answer)),'^(the )?answer( is)?\\s*:?\\s*',''),'[^a-z0-9.@:\\-]',''),'.')
              = RTRIM(REGEXP_REPLACE(LOWER(TRIM(q.expected_answer)),'[^a-z0-9.@:\\-]',''),'.')) AS passed,
       passed / COUNT(*) AS pass_rate, SUM(a.input_tokens) AS input_tokens, SUM(a.output_tokens) AS output_tokens
FROM ATTEMPT a JOIN ROUTING_REQUEST q USING (request_id) GROUP BY a.arm;
-- Credit receipt: what Snowflake actually billed, joined by query id (no rate card)
CREATE VIEW IF NOT EXISTS ARM_CREDIT_RECEIPT AS
SELECT q.arm, COUNT(DISTINCT q.query_id) AS queries, SUM(u.credits) AS billed_credits,
       OBJECT_AGG(u.function_name||':'||u.model_name, u.credits::VARIANT) AS by_function_model
FROM ARM_QUERY q JOIN (SELECT query_id, function_name, model_name, SUM(credits) credits
                       FROM SNOWFLAKE.ACCOUNT_USAGE.CORTEX_AI_FUNCTIONS_USAGE_HISTORY
                       WHERE start_time > DATEADD('day',-2,CURRENT_TIMESTAMP()) GROUP BY 1,2,3) u ON u.query_id=q.query_id
GROUP BY q.arm;

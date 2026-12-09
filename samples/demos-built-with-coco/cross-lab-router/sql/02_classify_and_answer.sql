USE SCHEMA COCO_DEMOS.CROSS_LAB_ROUTER;
CREATE TABLE IF NOT EXISTS ARM_QUERY (arm STRING, step STRING, query_id STRING, ran_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS REQUEST_CLASSIFICATION (request_id INT, task_type STRING);
CREATE TABLE IF NOT EXISTS ATTEMPT (arm STRING, request_id INT, model STRING, answer STRING, input_tokens INT, output_tokens INT);

-- RequestClassified: one set-based AI_CLASSIFY over all requests (the router's brain)
INSERT INTO REQUEST_CLASSIFICATION
SELECT request_id, AI_CLASSIFY(prompt, [
  {'label':'extraction','description':'copy a specific value out of the given text'},
  {'label':'classification','description':'pick a label or sentiment from a fixed list'},
  {'label':'arithmetic','description':'a plain math calculation'},
  {'label':'reasoning','description':'a puzzle, trick question, counting letters, directions, or time logic'}])['labels'][0]::STRING
FROM ROUTING_REQUEST;
INSERT INTO ARM_QUERY (arm, step, query_id) SELECT 'ROUTED','classify',LAST_QUERY_ID(-1);

-- ALWAYS_FRONTIER arm: claude-sonnet-4-5 on every request
INSERT INTO ATTEMPT
SELECT 'ALWAYS_FRONTIER', request_id, 'claude-sonnet-4-5', r:choices[0]:messages::STRING, r:usage:prompt_tokens, r:usage:completion_tokens
FROM (SELECT request_id, AI_COMPLETE(model=>'claude-sonnet-4-5', prompt=>prompt, model_parameters=>{'temperature':0,'max_tokens':40}, show_details=>TRUE) r FROM ROUTING_REQUEST);
INSERT INTO ARM_QUERY (arm, step, query_id) SELECT 'ALWAYS_FRONTIER','answer',LAST_QUERY_ID(-1);

-- ROUTED arm: one branch per model, because AI_COMPLETE needs the model as a literal
INSERT INTO ATTEMPT
SELECT 'ROUTED', q.request_id, 'openai-gpt-5-nano', r:choices[0]:messages::STRING, r:usage:prompt_tokens, r:usage:completion_tokens
FROM (SELECT q.request_id, AI_COMPLETE(model=>'openai-gpt-5-nano', prompt=>q.prompt, show_details=>TRUE) r
      FROM ROUTING_REQUEST q JOIN REQUEST_CLASSIFICATION c USING (request_id) JOIN ROUTE_POLICY p ON p.task_type=c.task_type
      WHERE p.model='openai-gpt-5-nano') q;
INSERT INTO ARM_QUERY (arm, step, query_id) SELECT 'ROUTED','answer',LAST_QUERY_ID(-1);
INSERT INTO ATTEMPT
SELECT 'ROUTED', q.request_id, 'claude-haiku-4-5', r:choices[0]:messages::STRING, r:usage:prompt_tokens, r:usage:completion_tokens
FROM (SELECT q.request_id, AI_COMPLETE(model=>'claude-haiku-4-5', prompt=>q.prompt, model_parameters=>{'temperature':0,'max_tokens':40}, show_details=>TRUE) r
      FROM ROUTING_REQUEST q JOIN REQUEST_CLASSIFICATION c USING (request_id) JOIN ROUTE_POLICY p ON p.task_type=c.task_type
      WHERE p.model='claude-haiku-4-5') q;
INSERT INTO ARM_QUERY (arm, step, query_id) SELECT 'ROUTED','answer',LAST_QUERY_ID(-1);
INSERT INTO ATTEMPT
SELECT 'ROUTED', q.request_id, 'claude-sonnet-4-5', r:choices[0]:messages::STRING, r:usage:prompt_tokens, r:usage:completion_tokens
FROM (SELECT q.request_id, AI_COMPLETE(model=>'claude-sonnet-4-5', prompt=>q.prompt, model_parameters=>{'temperature':0,'max_tokens':40}, show_details=>TRUE) r
      FROM ROUTING_REQUEST q JOIN REQUEST_CLASSIFICATION c USING (request_id) JOIN ROUTE_POLICY p ON p.task_type=c.task_type
      WHERE p.model='claude-sonnet-4-5') q;
INSERT INTO ARM_QUERY (arm, step, query_id) SELECT 'ROUTED','answer',LAST_QUERY_ID(-1);

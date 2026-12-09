USE SCHEMA COCO_DEMOS.CROSS_LAB_ROUTER;
-- ATTEMPT was created by this demo; tag eval rows so live app runs never change the eval scoreboard
ALTER TABLE ATTEMPT ADD COLUMN IF NOT EXISTS source STRING DEFAULT 'eval';
UPDATE ATTEMPT SET source='eval' WHERE source IS NULL;
CREATE TABLE IF NOT EXISTS REQUEST_CLASSIFICATION_LEAN (request_id INT, task_type STRING);
-- Lean router: a one-word label from the smallest model, typed with a JSON-schema enum
INSERT INTO REQUEST_CLASSIFICATION_LEAN
SELECT request_id, AI_COMPLETE(model=>'openai-gpt-5-nano',
  prompt=>'Label the task type of this request. extraction = copy a value out of given text; classification = pick a label from a given list; arithmetic = plain math; reasoning = puzzle, trick question, letter counting, directions or time logic. Request: '||prompt,
  response_format=>{'type':'json','schema':{'type':'object','properties':{'t':{'type':'string','enum':['extraction','classification','arithmetic','reasoning']}},'required':['t']}}):t::STRING
FROM ROUTING_REQUEST;
INSERT INTO ARM_QUERY (arm, step, query_id) SELECT 'ROUTED_LEAN','classify',LAST_QUERY_ID(-1);

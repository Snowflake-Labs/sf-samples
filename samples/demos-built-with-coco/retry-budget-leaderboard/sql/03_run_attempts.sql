-- 3 models x 14 tasks x 5 attempts = 210 AI_COMPLETE calls, temperature 0.8 so retries differ.
-- AI_COMPLETE needs the model as a literal, so one branch per model.
INSERT INTO COCO_DEMOS.RETRY_BUDGET_LEADERBOARD.MODEL_ATTEMPT (RUN_ID, TASK_ID, MODEL, ATTEMPT_NO, RAW_ANSWER, PROMPT_TOKENS, COMPLETION_TOKENS, TOTAL_TOKENS)
WITH a AS (SELECT COLUMN1 SEQ FROM VALUES (1),(2),(3),(4),(5)),
r AS (
  SELECT t.TASK_ID, 'llama3.1-8b' MODEL, a.SEQ ATTEMPT_NO,
    AI_COMPLETE(model => 'llama3.1-8b',
      prompt => 'Predict exactly what this Python 3 program prints. Reply with only the printed output, nothing else. (attempt ' || a.SEQ || ')\n\n' || t.SNIPPET,
      model_parameters => {'temperature': 0.8, 'max_tokens': 200}, show_details => TRUE) RESP
  FROM COCO_DEMOS.RETRY_BUDGET_LEADERBOARD.CODING_TASK t, a
  UNION ALL
  SELECT t.TASK_ID, 'llama3.1-70b' MODEL, a.SEQ ATTEMPT_NO,
    AI_COMPLETE(model => 'llama3.1-70b',
      prompt => 'Predict exactly what this Python 3 program prints. Reply with only the printed output, nothing else. (attempt ' || a.SEQ || ')\n\n' || t.SNIPPET,
      model_parameters => {'temperature': 0.8, 'max_tokens': 200}, show_details => TRUE) RESP
  FROM COCO_DEMOS.RETRY_BUDGET_LEADERBOARD.CODING_TASK t, a
  UNION ALL
  SELECT t.TASK_ID, 'claude-haiku-4-5' MODEL, a.SEQ ATTEMPT_NO,
    AI_COMPLETE(model => 'claude-haiku-4-5',
      prompt => 'Predict exactly what this Python 3 program prints. Reply with only the printed output, nothing else. (attempt ' || a.SEQ || ')\n\n' || t.SNIPPET,
      model_parameters => {'temperature': 0.8, 'max_tokens': 200}, show_details => TRUE) RESP
  FROM COCO_DEMOS.RETRY_BUDGET_LEADERBOARD.CODING_TASK t, a)
SELECT 'RUN1', TASK_ID, MODEL, ATTEMPT_NO, RESP:choices[0]:messages::STRING,
  RESP:usage:prompt_tokens::INT, RESP:usage:completion_tokens::INT, RESP:usage:total_tokens::INT FROM r;

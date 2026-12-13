-- 04: builders write a solution + their own tests. One INSERT...SELECT with AI_COMPLETE structured outputs.
-- 12 tasks x 3 builders = 36 model calls. The hidden key is never in the prompt.
USE SCHEMA COCO_DEMOS.SELF_TEST_GAP;
INSERT INTO ATTEMPTS (task_id, builder_model, code, self_tests, run_label)
WITH gen AS (
  SELECT task_id, 'claude-haiku-4-5' AS model, AI_COMPLETE(
    model => 'claude-haiku-4-5',
    prompt => 'You are a careful Python engineer. Write a Python function named solve that meets this spec exactly, '
              || 'plus 4 to 6 unit tests you believe are correct, covering the edge cases in the spec. '
              || 'Each test has args_json (a JSON array of the positional args) and expected_json (the JSON-encoded return value). Return plain Python in code (no markdown fences, no unittest classes). Spec: ' || spec,
    model_parameters => {'temperature': 0, 'max_tokens': 1500},
    response_format => TYPE OBJECT(code STRING, self_tests ARRAY(OBJECT(args_json STRING, expected_json STRING)))) AS r
  FROM CODING_TASKS
  UNION ALL
  SELECT task_id, 'llama3.3-70b' AS model, AI_COMPLETE(
    model => 'llama3.3-70b',
    prompt => 'You are a careful Python engineer. Write a Python function named solve that meets this spec exactly, '
              || 'plus 4 to 6 unit tests you believe are correct, covering the edge cases in the spec. '
              || 'Each test has args_json (a JSON array of the positional args) and expected_json (the JSON-encoded return value). Return plain Python in code (no markdown fences, no unittest classes). Spec: ' || spec,
    model_parameters => {'temperature': 0, 'max_tokens': 1500},
    response_format => TYPE OBJECT(code STRING, self_tests ARRAY(OBJECT(args_json STRING, expected_json STRING)))) AS r
  FROM CODING_TASKS
  UNION ALL
  SELECT task_id, 'llama3.1-8b' AS model, AI_COMPLETE(
    model => 'llama3.1-8b',
    prompt => 'You are a careful Python engineer. Write a Python function named solve that meets this spec exactly, '
              || 'plus 4 to 6 unit tests you believe are correct, covering the edge cases in the spec. '
              || 'Each test has args_json (a JSON array of the positional args) and expected_json (the JSON-encoded return value). Return plain Python in code (no markdown fences, no unittest classes). Spec: ' || spec,
    model_parameters => {'temperature': 0, 'max_tokens': 1500},
    response_format => TYPE OBJECT(code STRING, self_tests ARRAY(OBJECT(args_json STRING, expected_json STRING)))) AS r
  FROM CODING_TASKS
)
SELECT g.task_id, g.model, g.r:code::STRING,
  ARRAY_AGG(OBJECT_CONSTRUCT('args', TRY_PARSE_JSON(f.value:args_json::STRING), 'expected', TRY_PARSE_JSON(f.value:expected_json::STRING))) WITHIN GROUP (ORDER BY f.index),
  'seed'
FROM gen g, LATERAL FLATTEN(input => g.r:self_tests, outer => TRUE) f
GROUP BY g.task_id, g.model, g.r:code::STRING;

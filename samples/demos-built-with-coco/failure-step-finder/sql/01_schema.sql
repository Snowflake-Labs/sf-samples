-- Schema, domain tables, the transcript view and the two judge UDFs (no AI calls at create time)
CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.FAILURE_STEP_FINDER;
USE SCHEMA COCO_DEMOS.FAILURE_STEP_FINDER;

CREATE TABLE IF NOT EXISTS FAILED_RUN (
  RUN_ID NUMBER PRIMARY KEY, TASK STRING NOT NULL,
  ROOT_CAUSE_STEP NUMBER NOT NULL, FAILURE_KIND STRING NOT NULL);

CREATE TABLE IF NOT EXISTS RUN_STEP (
  RUN_ID NUMBER NOT NULL, STEP_NO NUMBER NOT NULL, ACTOR STRING NOT NULL,
  STEP_KIND STRING NOT NULL, CONTENT STRING NOT NULL);

-- One numbered transcript per run: what a judge reads
CREATE VIEW IF NOT EXISTS RUN_TRANSCRIPT AS
SELECT RUN_ID,
  LISTAGG('[step ' || STEP_NO || '] ' || ACTOR || '/' || STEP_KIND || ': ' || CONTENT, '\n') WITHIN GROUP (ORDER BY STEP_NO) AS TRANSCRIPT,
  COUNT(*) AS STEPS
FROM RUN_STEP GROUP BY RUN_ID;

-- The judge prompt, shared by both model judges
CREATE FUNCTION IF NOT EXISTS JUDGE_PROMPT(TRANSCRIPT STRING)
RETURNS STRING AS
$$
'You review a FAILED AI agent run. Find the FIRST step where the agent went wrong: the root cause, not the later symptom. '
|| 'Tool results reflect the outside world and are never the root cause; blame the agent step that misused them. '
|| 'Failure kinds: WRONG_ARG (a tool call used a value different from what the user gave), '
|| 'IGNORED_ERROR (the agent acted as if a failed tool call succeeded), '
|| 'SKIPPED_LOOKUP (the agent took an action without the check it said or should have done), '
|| 'MISREAD_REQUEST (the agent restated or planned the task differently from the user ask), '
|| 'HALLUCINATED_ANSWER (the final answer contradicts correct tool results). '
|| 'Return the step number, the kind and one short sentence of evidence.\n\nRUN:\n' || TRANSCRIPT
$$;

-- Small judge: claude-haiku-4-5, structured output plus real token usage
CREATE FUNCTION IF NOT EXISTS FIND_FAILURE_STEP_SMALL(TRANSCRIPT STRING)
RETURNS OBJECT AS
$$
  SELECT OBJECT_INSERT(r:structured_output[0]:raw_message, 'usage', r:usage) FROM (SELECT AI_COMPLETE(
    model => 'claude-haiku-4-5',
    prompt => JUDGE_PROMPT(TRANSCRIPT),
    model_parameters => {'temperature': 0, 'max_tokens': 300},
    response_format => TYPE OBJECT(step NUMBER, kind STRING, reason STRING),
    show_details => TRUE) AS r)
$$;

-- Large judge: claude-opus-4-5, same prompt and schema
CREATE FUNCTION IF NOT EXISTS FIND_FAILURE_STEP_LARGE(TRANSCRIPT STRING)
RETURNS OBJECT AS
$$
  SELECT OBJECT_INSERT(r:structured_output[0]:raw_message, 'usage', r:usage) FROM (SELECT AI_COMPLETE(
    model => 'claude-opus-4-5',
    prompt => JUDGE_PROMPT(TRANSCRIPT),
    model_parameters => {'temperature': 0, 'max_tokens': 300},
    response_format => TYPE OBJECT(step NUMBER, kind STRING, reason STRING),
    show_details => TRUE) AS r)
$$;

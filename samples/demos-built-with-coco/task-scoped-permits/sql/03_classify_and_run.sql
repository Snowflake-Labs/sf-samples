-- Label each stored task's purpose with AI_CLASSIFY (24 model calls), then run every task both ways (48 RUN_TASK calls, 0 model calls)
USE SCHEMA COCO_DEMOS.TASK_SCOPED_PERMITS;
UPDATE AGENT_TASK t SET PURPOSE = AI_CLASSIFY(t.REQUEST,
    (SELECT ARRAY_AGG(OBJECT_CONSTRUCT('label', PURPOSE, 'description', DESCRIPTION)) FROM PURPOSE),
    OBJECT_CONSTRUCT('task_description', 'Classify why a customer-service agent would run this request, so it gets only the data that purpose needs.')):labels[0]::STRING,
  CLASSIFIED_AT = CURRENT_TIMESTAMP()
WHERE t.TASK_ID LIKE 'T%' AND t.PURPOSE IS NULL;

EXECUTE IMMEDIATE $$
DECLARE c CURSOR FOR SELECT TASK_ID FROM AGENT_TASK WHERE TASK_ID LIKE 'T%' ORDER BY TASK_ID;
BEGIN
  IF ((SELECT COUNT(*) FROM EXECUTION_LOG WHERE RUN_LABEL = 'stored') > 0) THEN RETURN 'already run'; END IF;
  FOR r IN c DO
    LET id STRING := r.TASK_ID;
    CALL RUN_TASK(:id, 'ROLE_GRANT', 'stored');
    CALL RUN_TASK(:id, 'PERMIT', 'stored');
  END FOR;
  RETURN 'ran 48';
END;
$$;

-- AI_CLASSIFY labels each first failed tool call (83 rows): one set-based statement, no prompt to write.
CREATE TABLE IF NOT EXISTS COCO_DEMOS.TRAJECTORY_TREE.ERROR_CAUSE (RUN_ID STRING, STEP_ID INT, ERROR_TEXT STRING, CAUSE STRING, CLASSIFIED_AT TIMESTAMP_LTZ);
INSERT INTO COCO_DEMOS.TRAJECTORY_TREE.ERROR_CAUSE
SELECT RUN_ID, STEP_ID, ERROR_TEXT,
       AI_CLASSIFY(ERROR_TEXT, [
         {'label': 'timeout', 'description': 'the service did not answer in time'},
         {'label': 'rate_limit', 'description': 'too many requests, quota or throttling'},
         {'label': 'bad_arguments', 'description': 'the request had an invalid or unknown parameter'},
         {'label': 'auth', 'description': 'permission denied, forbidden, expired token'},
         {'label': 'not_found', 'description': 'the object, record or file does not exist'}],
         {'task_description': 'Why did this agent tool call fail?'}):labels[0]::STRING,
       CURRENT_TIMESTAMP()
FROM COCO_DEMOS.TRAJECTORY_TREE.TRAJECTORY_STEP
WHERE STEP_KIND = 'tool_call' AND STATUS = 'error';

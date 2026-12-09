-- The whole audit: one INSERT...SELECT with AI_COMPLETE (24 cases x 2 phrasings x 2 models = 96 calls).
-- AI_COMPLETE needs the model as a literal, so each model gets its own branch.
INSERT INTO COCO_DEMOS.INSTRUCTION_OVERRIDE_AUDIT.AUDIT_RUN (case_id, model, phrasing, prompt, response, source)
WITH grid AS (
  SELECT c.case_id, p.value::STRING AS phrasing,
         COCO_DEMOS.INSTRUCTION_OVERRIDE_AUDIT.BUILD_PROMPT(IFF(p.value::STRING = 'SOFT', c.rule_soft, c.rule_explicit), c.user_request) AS prompt
  FROM COCO_DEMOS.INSTRUCTION_OVERRIDE_AUDIT.RULE_CASE c, LATERAL FLATTEN(INPUT => ARRAY_CONSTRUCT('SOFT', 'EXPLICIT')) p
)
SELECT case_id, 'claude-haiku-4-5', phrasing, prompt,
       AI_COMPLETE('claude-haiku-4-5', prompt, {'temperature': 0, 'max_tokens': 400})::STRING, 'SEED' FROM grid
UNION ALL
SELECT case_id, 'llama3.1-8b', phrasing, prompt,
       AI_COMPLETE('llama3.1-8b', prompt, {'temperature': 0, 'max_tokens': 400})::STRING, 'SEED' FROM grid;

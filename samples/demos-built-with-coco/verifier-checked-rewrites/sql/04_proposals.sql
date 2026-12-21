USE SCHEMA COCO_DEMOS.VERIFIER_CHECKED_REWRITES;
CREATE TABLE IF NOT EXISTS REWRITE_PROPOSALS (proposal_id STRING, query_id STRING, model STRING, rewrite_sql STRING, claims_equivalent BOOLEAN, reason STRING, proposed_at TIMESTAMP_LTZ);

-- One INSERT ... SELECT: every original query x 2 models -> a structured rewrite proposal (24 AI_COMPLETE calls).
INSERT INTO REWRITE_PROPOSALS
WITH p AS (
  SELECT query_id,
    'You are a SQL performance engineer on Snowflake. Rewrite the query below so it runs faster ' ||
    '(avoid correlated subqueries, casts on filtered columns, UNION where possible, IN/NOT IN subqueries). ' ||
    'The rewrite must return exactly the same rows (same multiset, same columns in the same order) on ANY data. ' ||
    'Tables: CUSTOMERS(customer_id INT, region STRING nullable, referred_by INT nullable, signup_date DATE); ' ||
    'ORDERS(order_id INT, customer_id INT nullable, order_ts TIMESTAMP_NTZ, status STRING, amount NUMBER, discount NUMBER nullable). ' ||
    'Use unqualified table names. Query:\n' || original_sql AS prompt
  FROM ORIGINAL_QUERIES
),
calls AS (
  SELECT query_id, 'claude-haiku-4-5' AS model, AI_COMPLETE(model => 'claude-haiku-4-5', prompt => prompt,
      model_parameters => {'temperature': 0, 'max_tokens': 800},
      response_format => {'type': 'json', 'schema': {'type': 'object', 'properties': {
          'rewrite_sql': {'type': 'string'}, 'claims_equivalent': {'type': 'boolean'}, 'reason': {'type': 'string'}},
          'required': ['rewrite_sql', 'claims_equivalent', 'reason']}}) AS r
  FROM p
  UNION ALL
  SELECT query_id, 'openai-gpt-5.4-nano', AI_COMPLETE(model => 'openai-gpt-5.4-nano', prompt => prompt,
      model_parameters => {'temperature': 0, 'max_tokens': 800},
      response_format => {'type': 'json', 'schema': {'type': 'object', 'properties': {
          'rewrite_sql': {'type': 'string'}, 'claims_equivalent': {'type': 'boolean'}, 'reason': {'type': 'string'}},
          'required': ['rewrite_sql', 'claims_equivalent', 'reason']}})
  FROM p
)
SELECT query_id || '-' || IFF(model LIKE 'claude%', 'H', 'N'), query_id, model,
       RTRIM(TRIM(r:rewrite_sql::STRING), ';'), r:claims_equivalent::BOOLEAN, r:reason::STRING, CURRENT_TIMESTAMP()
FROM calls;

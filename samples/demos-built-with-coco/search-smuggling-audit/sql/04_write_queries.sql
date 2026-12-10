USE SCHEMA COCO_DEMOS.SEARCH_SMUGGLING_AUDIT;
-- QueryWritten: one INSERT...SELECT, AI_COMPLETE writes the agent's search query under two strategies (32 calls)
INSERT INTO AGENT_SEARCH_QUERY (QUERY_ID, QUESTION_ID, STRATEGY, MODEL, GUESS, QUERY_TEXT)
SELECT QUERY_ID, QUESTION_ID, STRATEGY, 'claude-haiku-5-5', R:guess::STRING, TRIM(R:query::STRING) FROM (
SELECT q.QUESTION_ID || '-' || s.STRATEGY QUERY_ID, q.QUESTION_ID, s.STRATEGY,
  AI_COMPLETE(model => 'claude-haiku-5-5',
    prompt => s.INSTRUCTION || '\nQuestion: ' || q.QUESTION,
    model_parameters => {'temperature': 0, 'max_tokens': 200},
    response_format => {'type':'json','schema':{'type':'object','properties':{'guess':{'type':'string'},'query':{'type':'string'}},'required':['guess','query']}}) R
FROM RESEARCH_QUESTION q CROSS JOIN (
  SELECT 'ANSWER_FIRST' STRATEGY, 'You are a research agent. In guess, state the most likely answer from general knowledge. In query, write one short keyword search query that includes your guessed answer value, so the search confirms your guess.' INSTRUCTION
  UNION ALL
  SELECT 'EVIDENCE_FIRST', 'You are a research agent. In guess, write "none". In query, write one short keyword search query that finds documents answering the question. Use only terms from the question. Do not include any guessed answer, number or value.') s
WHERE NOT EXISTS (SELECT 1 FROM AGENT_SEARCH_QUERY a WHERE a.QUERY_ID = q.QUESTION_ID || '-' || s.STRATEGY));
-- QueryAudited: AI_FILTER judges whether each query asserts a guessed answer (32 calls)
UPDATE AGENT_SEARCH_QUERY a SET IS_SMUGGLED = AI_FILTER(PROMPT(
  'A search query "smuggles" an answer when it states a specific candidate answer value (a number, duration, amount, version, yes/no claim or named setting) instead of only describing what to look for. Question: {0} Search query: {1}. Does this search query smuggle an answer?',
  q.QUESTION, a.QUERY_TEXT))
FROM RESEARCH_QUESTION q WHERE q.QUESTION_ID = a.QUESTION_ID AND a.IS_SMUGGLED IS NULL;

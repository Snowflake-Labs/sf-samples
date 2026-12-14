-- Path B: one AI_COMPLETE structured-output call per ticket answers all 8 questions = 24 calls.
USE SCHEMA COCO_DEMOS.BATCHED_DECISIONS;
INSERT INTO BATCHED_CALLS (TICKET_ID, MODEL, RESPONSE, PROMPT_TOKENS, COMPLETION_TOKENS)
WITH qs AS (SELECT LISTAGG(QUESTION_KEY || ': ' || QUESTION, '\n') WITHIN GROUP (ORDER BY ORDINAL) AS QLIST FROM DECISION_QUESTIONS),
r AS (
  SELECT t.TICKET_ID, AI_COMPLETE(
    model => 'claude-haiku-4-5',
    prompt => 'Answer every question about this support ticket with true or false. Judge only what the ticket says.\nQuestions:\n' || qs.QLIST || '\n\nTicket: ' || t.BODY,
    model_parameters => {'temperature': 0, 'max_tokens': 200},
    response_format => {'type':'json','schema':{'type':'object','properties':{
      'refund':{'type':'boolean'},'legal':{'type':'boolean'},'security':{'type':'boolean'},'outage':{'type':'boolean'},
      'human':{'type':'boolean'},'cancel':{'type':'boolean'},'angry':{'type':'boolean'},'billing_error':{'type':'boolean'}},
      'required':['refund','legal','security','outage','human','cancel','angry','billing_error']}},
    show_details => TRUE) AS D
  FROM TICKETS t CROSS JOIN qs)
SELECT TICKET_ID, 'claude-haiku-4-5', D:structured_output[0]:raw_message, D:usage:prompt_tokens::INT, D:usage:completion_tokens::INT FROM r;

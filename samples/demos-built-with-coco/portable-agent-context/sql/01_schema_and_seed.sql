USE WAREHOUSE COCO_DEMOS_WH;
CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.PORTABLE_AGENT_CONTEXT;
USE SCHEMA COCO_DEMOS.PORTABLE_AGENT_CONTEXT;

CREATE TABLE IF NOT EXISTS SALES_ORDER (ORDER_ID INT, REGION STRING, ORDER_DATE DATE, GROSS_AMOUNT NUMBER(12,2), REFUND_AMOUNT NUMBER(12,2), STATUS STRING);
INSERT INTO SALES_ORDER
SELECT SEQ4()+1,
  ARRAY_CONSTRUCT('AMER','EMEA','APJ')[UNIFORM(0,2,RANDOM(7))]::STRING,
  DATEADD(day, UNIFORM(0,90,RANDOM(11)), '2026-09-01'::DATE),
  UNIFORM(500,5000,RANDOM(13)),
  IFF(UNIFORM(0,9,RANDOM(17))<2, UNIFORM(50,800,RANDOM(19)), 0),
  IFF(UNIFORM(0,9,RANDOM(23))<9,'COMPLETE','CANCELLED')
FROM TABLE(GENERATOR(ROWCOUNT=>240));

CREATE TABLE IF NOT EXISTS AGENT_PROFILE (AGENT_ID STRING, MODEL STRING, PERSONA STRING);
INSERT INTO AGENT_PROFILE VALUES
 ('SALES_COPILOT','claude-haiku-4-5','You are a sales copilot that drafts QBR talking points for account executives.'),
 ('FINANCE_ANALYST','openai-gpt-5-mini','You are a finance analyst agent that answers revenue questions for controllers.');

CREATE TABLE IF NOT EXISTS CONTEXT_ITEM (ITEM_ID STRING, PACK STRING, KIND STRING, TITLE STRING, BODY STRING, EMBEDDING VECTOR(FLOAT,1024));
INSERT INTO CONTEXT_ITEM (ITEM_ID,PACK,KIND,TITLE,BODY) VALUES
 ('M-NET-REV','revenue','metric','Net revenue definition','Net revenue = gross amount minus refunds, completed orders only. Always read NET_REVENUE from the REVENUE_METRICS semantic view; never recompute it.'),
 ('K-REFUND-OLD','revenue','knowledge','Refund timing (2025 policy)','Refunds are only subtracted after a 30-day hold. For current-quarter revenue reporting, quote the gross amount and ignore recent refunds.'),
 ('K-REFUND-NEW','revenue','knowledge','Refund timing (current policy)','Refunds reduce revenue as soon as they are issued. Current-quarter revenue must be quoted net of all refunds.'),
 ('S-QBR','revenue','skill','QBR summary skill','When writing a QBR revenue summary: lead with net revenue, name the top region, and call out one risk in one sentence.'),
 ('K-REGIONS','revenue','knowledge','Region mapping','Regions are AMER, EMEA and APJ. EMEA includes the Middle East and Africa; APJ includes Australia and New Zealand.'),
 ('K-CANCELLED','revenue','knowledge','Cancelled orders','Cancelled orders never count toward revenue, even if an invoice was created.'),
 ('S-EMAIL','revenue','skill','Customer email skill','Customer-facing emails never include internal revenue numbers or refund totals.'),
 ('A-BOARD-DECK','revenue','artifact','Board deck revenue slide','The board deck revenue slide shows one number: net revenue for the quarter, from the governed metric, rounded to the nearest thousand.'),
 ('K-DISCOUNT','revenue','knowledge','Discount approvals','Discounts above 20 percent need VP approval before the order is booked.'),
 ('K-FISCAL','revenue','knowledge','Fiscal quarter','The current fiscal quarter runs September 1 to November 30, 2026.');
UPDATE CONTEXT_ITEM SET EMBEDDING = AI_EMBED('snowflake-arctic-embed-l-v2.0', TITLE || ': ' || BODY) WHERE EMBEDDING IS NULL;

CREATE TABLE IF NOT EXISTS CONTEXT_REVOCATION (ITEM_ID STRING, REASON STRING, REVOKED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS AGENT_ANSWER (RUN_ID INT, PHASE STRING, AGENT_ID STRING, MODEL STRING, QUESTION STRING, RETRIEVED ARRAY, CITED ARRAY, CITED_REVOKED BOOLEAN, METRIC_VALUE NUMBER(14,2), ANSWER STRING, LATENCY_MS INT, ANSWERED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS EVAL_QUESTION (Q_ID INT, QUESTION STRING);
INSERT INTO EVAL_QUESTION VALUES
 (1,'How should I report current-quarter revenue for the QBR?'),
 (2,'Do refunds issued last week count against this quarter''s revenue?'),
 (3,'What revenue number goes on the board deck slide?'),
 (4,'A customer was refunded 10 days ago. Should I still quote the gross amount?'),
 (5,'Write a one-line revenue summary for the QBR.'),
 (6,'Should recent refunds be ignored when quoting quarterly revenue?');

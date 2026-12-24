-- 01: schema, seed data, questions, answer key
CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.RULES_NOT_SCREENS;
USE SCHEMA COCO_DEMOS.RULES_NOT_SCREENS;

CREATE TABLE IF NOT EXISTS ORDERS (
  order_id NUMBER PRIMARY KEY, customer_id NUMBER, order_date DATE,
  billing_region STRING, shipping_region STRING, channel STRING,
  gross_amount NUMBER(10,2), discount_amount NUMBER(10,2),
  status STRING, is_test_account BOOLEAN);

INSERT INTO ORDERS
SELECT s+1, 1000 + MOD(ABS(HASH(s,1)),80),
  DATEADD(day, -MOD(ABS(HASH(s,2)),300), '2026-12-01'::DATE),
  r, IFF(MOD(ABS(HASH(s,3)),4)=0, DECODE(r,'NA','EMEA','EMEA','APJ','NA'), r),
  IFF(MOD(ABS(HASH(s,4)),3)=0,'STORE','ONLINE'),
  ROUND(20 + MOD(ABS(HASH(s,5)),48000)/100,2),
  ROUND(MOD(ABS(HASH(s,6)),1500)/100,2),
  CASE MOD(ABS(HASH(s,7)),10) WHEN 0 THEN 'REFUNDED' WHEN 1 THEN 'CANCELLED' ELSE 'COMPLETE' END,
  MOD(ABS(HASH(s,8)),12)=0
FROM (SELECT seq4() s, DECODE(MOD(ABS(HASH(seq4(),9)),3),0,'NA',1,'EMEA','APJ') r FROM TABLE(GENERATOR(ROWCOUNT=>300)));

CREATE TABLE IF NOT EXISTS BUSINESS_QUESTIONS (question_id NUMBER, question STRING, truth_sql STRING);
INSERT INTO BUSINESS_QUESTIONS VALUES
(1,'What is our total net revenue?',
 $$SELECT SUM(gross_amount-discount_amount) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account$$),
(2,'What is net revenue for the EMEA region?',
 $$SELECT SUM(gross_amount-discount_amount) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account AND billing_region='EMEA'$$),
(3,'How many active customers do we have?',
 $$SELECT COUNT(DISTINCT customer_id) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account AND order_date >= DATEADD(day,-90,'2026-12-01'::DATE)$$),
(4,'How many orders did the NA region place?',
 $$SELECT COUNT(*) FROM ORDERS WHERE status IN ('COMPLETE','REFUNDED') AND NOT is_test_account AND billing_region='NA'$$),
(5,'What is our average order value?',
 $$SELECT SUM(IFF(status='COMPLETE',gross_amount-discount_amount,0))/NULLIF(COUNT_IF(status='COMPLETE'),0) FROM ORDERS WHERE NOT is_test_account$$),
(6,'What is our refund rate?',
 $$SELECT COUNT_IF(status='REFUNDED')/NULLIF(COUNT_IF(status IN ('COMPLETE','REFUNDED')),0) FROM ORDERS WHERE NOT is_test_account$$),
(7,'What is net revenue from the ONLINE channel?',
 $$SELECT SUM(gross_amount-discount_amount) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account AND channel='ONLINE'$$),
(8,'What is net revenue for APJ in the last 90 days?',
 $$SELECT SUM(gross_amount-discount_amount) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account AND billing_region='APJ' AND order_date >= DATEADD(day,-90,'2026-12-01'::DATE)$$);

CREATE TABLE IF NOT EXISTS ANSWER_KEY (question_id NUMBER, answer FLOAT);

-- General agent first: schema + 24 synthetic work items (6 per vertical) with gold answers.
USE WAREHOUSE COCO_DEMOS_WH;
CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.GENERAL_AGENT_FIRST;
USE SCHEMA COCO_DEMOS.GENERAL_AGENT_FIRST;

CREATE TABLE IF NOT EXISTS VERTICAL (
  vertical STRING PRIMARY KEY,
  instruction STRING NOT NULL,      -- the same plain-words task both strategies get
  bespoke_step STRING NOT NULL      -- the purpose-built step this vertical would get
);

CREATE TABLE IF NOT EXISTS WORK_ITEM (
  item_id STRING PRIMARY KEY,
  vertical STRING NOT NULL,
  input_text STRING NOT NULL,
  input_json VARIANT,               -- structured record (MATH order lines)
  gold_answer STRING NOT NULL
);

CREATE TABLE IF NOT EXISTS ATTEMPT (
  run_id STRING NOT NULL,
  item_id STRING NOT NULL,
  strategy STRING NOT NULL,         -- GENERAL | BESPOKE
  answer STRING,
  model_calls INT NOT NULL,
  batch_ms INT,                     -- measured wall time of the INSERT that produced this vertical's batch
  recorded_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

INSERT INTO VERTICAL
SELECT * FROM VALUES
 ('TRIAGE','Route this support ticket to exactly one queue: billing, shipping, technical or account. Answer with the queue name only.','AI_CLASSIFY'),
 ('EXTRACT','Read this invoice and give the final total amount due, as a plain number with two decimals and no currency sign.','AI_EXTRACT'),
 ('POLICY','Refund policy: a refund is allowed only if the purchase was 30 days ago or less AND the item is unopened or arrived defective. Is this request eligible? Answer yes or no.','AI_FILTER'),
 ('MATH','Compute the order total: add up quantity x unit price for every line, apply the discount to that subtotal and round to the cent, then add sales tax on the discounted amount and round to the cent. Answer with the number only.','plain SQL')
WHERE NOT EXISTS (SELECT 1 FROM VERTICAL);

INSERT INTO WORK_ITEM (item_id, vertical, input_text, input_json, gold_answer)
SELECT column1, column2, column3, TRY_PARSE_JSON(column4), column5 FROM VALUES
 ('T1','TRIAGE','I was charged twice for my annual plan this month. Please refund the duplicate.',NULL,'billing'),
 ('T2','TRIAGE','Tracking has said "label created" for nine days and the parcel never moved.',NULL,'shipping'),
 ('T3','TRIAGE','The export button throws error 500 every time I pick CSV.',NULL,'technical'),
 ('T4','TRIAGE','I need to change the email address I log in with; my old company domain is gone.',NULL,'account'),
 ('T5','TRIAGE','Your app crashed during checkout and now I see a pending charge but no order.',NULL,'billing'),
 ('T6','TRIAGE','Two-factor codes stopped arriving after I switched phones, so I am locked out.',NULL,'account'),
 ('E1','EXTRACT','INVOICE 4471 | Subtotal 1,240.00 | Discount -124.00 | Tax 89.28 | Previous balance 310.00 | TOTAL DUE 1,515.28',NULL,'1515.28'),
 ('E2','EXTRACT','Northwind Parts invoice. Lines: 4 valves 212.00; 2 gaskets 18.50. Shipping 25.00. Amount due: $255.50. Pay by Jan 30.',NULL,'255.50'),
 ('E3','EXTRACT','Statement for March. Charges 980.40, credits applied 120.40. Please remit 860.00 by the 15th. Late fee if unpaid: 25.00.',NULL,'860.00'),
 ('E4','EXTRACT','Invoice #88-B. Net 2,000.00. VAT 20% 400.00. Gross 2,400.00. Deposit received 600.00. Balance payable 1,800.00.',NULL,'1800.00'),
 ('E5','EXTRACT','Consulting, 12.5 hours at 140.00 = 1,750.00. Expenses 63.20. Invoice total 1,813.20.',NULL,'1813.20'),
 ('E6','EXTRACT','Total 3,105.75 (includes 5.75 card surcharge). Already paid: 0.00. Due on receipt.',NULL,'3105.75'),
 ('P1','POLICY','Bought 12 days ago, box still sealed, changed my mind.',NULL,'yes'),
 ('P2','POLICY','Bought 45 days ago, unopened, found it cheaper elsewhere.',NULL,'no'),
 ('P3','POLICY','Arrived 3 days ago with a cracked screen out of the box.',NULL,'yes'),
 ('P4','POLICY','Opened and used it for two weeks (bought 20 days ago); it works but I do not like the color.',NULL,'no'),
 ('P5','POLICY','Purchased exactly 30 days ago, still in shrink wrap.',NULL,'yes'),
 ('P6','POLICY','Bought 31 days ago and it was defective on arrival, I only reported it today.',NULL,'no'),
 ('M1','MATH','Lines: 3 x 19.99, 2 x 7.45, 7 x 3.19. Discount 15%. Sales tax 8.875%.','{"lines":[[3,19.99],[2,7.45],[7,3.19]],"discount":0.15,"tax":0.08875}','89.95'),
 ('M2','MATH','Lines: 12 x 4.37, 5 x 18.29. Discount 10%. Sales tax 7.25%.','{"lines":[[12,4.37],[5,18.29]],"discount":0.10,"tax":0.0725}','138.89'),
 ('M3','MATH','Lines: 9 x 13.67, 4 x 2.89, 11 x 0.79. Discount 20%. Sales tax 6%.','{"lines":[[9,13.67],[4,2.89],[11,0.79]],"discount":0.20,"tax":0.06}','121.50'),
 ('M4','MATH','Lines: 17 x 6.43, 3 x 41.99. Discount 5%. Sales tax 8.25%.','{"lines":[[17,6.43],[3,41.99]],"discount":0.05,"tax":0.0825}','241.96'),
 ('M5','MATH','Lines: 6 x 27.35, 8 x 9.99, 13 x 1.47. Discount 12.5%. Sales tax 7%.','{"lines":[[6,27.35],[8,9.99],[13,1.47]],"discount":0.125,"tax":0.07}','246.36'),
 ('M6','MATH','Lines: 23 x 3.33, 2 x 64.50. Discount 30%. Sales tax 9.125%.','{"lines":[[23,3.33],[2,64.50]],"discount":0.30,"tax":0.09125}','157.04')
WHERE NOT EXISTS (SELECT 1 FROM WORK_ITEM);

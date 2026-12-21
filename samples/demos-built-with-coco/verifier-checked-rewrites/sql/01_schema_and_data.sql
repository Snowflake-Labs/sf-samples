USE WAREHOUSE COCO_DEMOS_WH;
CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.VERIFIER_CHECKED_REWRITES COMMENT = 'Demo: verifier-checked SQL rewrites - AI_COMPLETE proposes faster equivalent queries, a HASH_AGG + EXCEPT verifier decides; dynamic table scoreboard';
USE SCHEMA COCO_DEMOS.VERIFIER_CHECKED_REWRITES;

CREATE TABLE IF NOT EXISTS CUSTOMERS (customer_id INT, region STRING, referred_by INT, signup_date DATE);
INSERT INTO CUSTOMERS
SELECT seq4()+1,
       CASE WHEN seq4() % 17 = 5 THEN NULL ELSE ARRAY_CONSTRUCT('north','south','east','west')[seq4() % 4]::STRING END,
       IFF(seq4() % 3 = 0, NULL, (seq4() % 7) + 1),
       DATEADD(day, seq4() * 5, '2025-01-01'::DATE)
FROM TABLE(GENERATOR(ROWCOUNT => 60));

CREATE TABLE IF NOT EXISTS ORDERS (order_id INT, customer_id INT, order_ts TIMESTAMP_NTZ, status STRING, amount NUMBER(10,2), discount NUMBER(10,2));
INSERT INTO ORDERS
SELECT seq4()+1,
       IFF(seq4() % 80 = 7, NULL, (seq4() * 7) % 50 + 1),                    -- customers 51-60 never order; 5 orders have no customer
       DATEADD(minute, (seq4() * 1597) % 525600, '2026-01-01'::TIMESTAMP_NTZ), -- spread over 2026, some late on Dec 31
       ARRAY_CONSTRUCT('paid','paid','paid','refunded','pending')[seq4() % 5]::STRING,
       ROUND(20 + (seq4() * 37) % 480, 0),                                    -- whole amounts -> ties
       IFF(seq4() % 3 = 0, NULL, ((seq4() * 13) % 40))
FROM TABLE(GENERATOR(ROWCOUNT => 400));

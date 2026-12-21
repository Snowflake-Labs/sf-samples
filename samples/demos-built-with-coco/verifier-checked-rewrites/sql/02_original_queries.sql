USE SCHEMA COCO_DEMOS.VERIFIER_CHECKED_REWRITES;
CREATE TABLE IF NOT EXISTS ORIGINAL_QUERIES (query_id STRING, title STRING, original_sql STRING, trap STRING);
INSERT INTO ORIGINAL_QUERIES VALUES
('Q01','Customers who never ordered','SELECT customer_id FROM CUSTOMERS WHERE customer_id NOT IN (SELECT customer_id FROM ORDERS)','NULL inside NOT IN'),
('Q02','Discounted orders per region','SELECT c.region, COUNT(o.discount) AS discounted FROM CUSTOMERS c JOIN ORDERS o ON o.customer_id = c.customer_id GROUP BY c.region','COUNT(col) skips NULLs'),
('Q03','Paid orders with customer region','SELECT o.order_id, c.region FROM CUSTOMERS c LEFT JOIN ORDERS o ON o.customer_id = c.customer_id WHERE o.status = ''paid''','LEFT JOIN filtered on the right side'),
('Q04','December orders','SELECT order_id FROM ORDERS WHERE order_ts::DATE BETWEEN ''2026-12-01'' AND ''2026-12-31''','timestamp upper bound'),
('Q05','Region and status pairs','SELECT DISTINCT c.region, o.status FROM CUSTOMERS c JOIN ORDERS o ON o.customer_id = c.customer_id','none (DISTINCT = GROUP BY)'),
('Q06','Customers with a refund or a big order','SELECT customer_id FROM ORDERS WHERE status = ''refunded'' UNION SELECT customer_id FROM ORDERS WHERE amount > 400','UNION removes duplicates'),
('Q07','Customers with a paid order','SELECT * FROM CUSTOMERS WHERE customer_id IN (SELECT customer_id FROM ORDERS WHERE status = ''paid'')','IN vs JOIN fan-out'),
('Q08','Average discount','SELECT AVG(discount) AS avg_discount FROM ORDERS','AVG skips NULLs'),
('Q09','Biggest order per customer','SELECT o.customer_id, o.order_id, o.amount FROM ORDERS o WHERE o.amount = (SELECT MAX(i.amount) FROM ORDERS i WHERE i.customer_id = o.customer_id)','ties on the max'),
('Q10','Paid or large orders','SELECT order_id FROM ORDERS WHERE status = ''paid'' OR amount > 300','OR vs UNION ALL double count'),
('Q11','Referrers in use','SELECT COUNT(DISTINCT referred_by) AS referrers FROM CUSTOMERS','none'),
('Q12','Revenue by region','SELECT c.region, (SELECT SUM(o.amount) FROM ORDERS o JOIN CUSTOMERS c2 ON c2.customer_id = o.customer_id WHERE c2.region = c.region) AS revenue FROM (SELECT DISTINCT region FROM CUSTOMERS) c','NULL region in a correlated equality');

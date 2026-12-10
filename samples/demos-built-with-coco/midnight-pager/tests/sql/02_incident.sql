-- The seeded incident has the planted bug and nothing else. Expect 0 rows.
SELECT 'FAIL order count' AS result FROM COCO_DEMOS.MIDNIGHT_PAGER.RAW_ORDERS HAVING COUNT(*) <> 14010
UNION ALL
SELECT 'FAIL FX rows' FROM COCO_DEMOS.MIDNIGHT_PAGER.FX_RATES HAVING COUNT(*) <> 32
UNION ALL
-- 2026-12-02 has only USD and CAD rates
SELECT 'FAIL late-day FX currencies' FROM (
  SELECT LISTAGG(currency, ',') WITHIN GROUP (ORDER BY currency) c FROM COCO_DEMOS.MIDNIGHT_PAGER.FX_RATES WHERE rate_date = '2026-12-02')
WHERE c <> 'CAD,USD'
UNION ALL
-- Exactly 734 orders (EUR 299, GBP 286, JPY 149) never reach FCT_REVENUE, all on 2026-12-02
SELECT 'FAIL dropped orders total' FROM COCO_DEMOS.MIDNIGHT_PAGER.REVENUE_GAP HAVING SUM(orders_dropped) <> 734
UNION ALL
SELECT 'FAIL dropped by currency ' || currency FROM COCO_DEMOS.MIDNIGHT_PAGER.REVENUE_GAP
WHERE order_date = '2026-12-02'
  AND orders_dropped <> DECODE(currency, 'EUR', 299, 'GBP', 286, 'JPY', 149, 0)
UNION ALL
SELECT 'FAIL drop outside the bad night' FROM COCO_DEMOS.MIDNIGHT_PAGER.REVENUE_GAP WHERE order_date <> '2026-12-02' AND orders_dropped > 0
UNION ALL
-- FCT_REVENUE agrees: every order is counted before the deploy, the late-FX orders are missing after it
SELECT 'FAIL fct order totals' FROM (
  SELECT r.order_date, r.n, f.n AS fct FROM
    (SELECT order_date, COUNT(*) n FROM COCO_DEMOS.MIDNIGHT_PAGER.RAW_ORDERS GROUP BY 1) r
    JOIN (SELECT order_date, SUM(orders) n FROM COCO_DEMOS.MIDNIGHT_PAGER.FCT_REVENUE GROUP BY 1) f USING (order_date))
WHERE fct <> n - IFF(order_date = '2026-12-02', 734, 0)
UNION ALL
-- EMEA (EUR and GBP only) disappears entirely on the bad night
SELECT 'FAIL EMEA should be missing on 2026-12-02' FROM COCO_DEMOS.MIDNIGHT_PAGER.FCT_REVENUE
WHERE order_date = '2026-12-02' AND region = 'EMEA';

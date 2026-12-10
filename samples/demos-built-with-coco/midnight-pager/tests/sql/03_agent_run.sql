-- After the agent run (src/pager.py): it posted updates and opened a handoff. Expect 0 rows.
SELECT 'FAIL no status updates' AS result FROM COCO_DEMOS.MIDNIGHT_PAGER.INCIDENT_STATUS HAVING COUNT(*) < 2
UNION ALL
SELECT 'FAIL no handoff' FROM COCO_DEMOS.MIDNIGHT_PAGER.DATA_TEAM_HANDOFFS HAVING COUNT(*) < 1
UNION ALL
SELECT 'FAIL handoff missing evidence SQL or fix' FROM COCO_DEMOS.MIDNIGHT_PAGER.DATA_TEAM_HANDOFFS
WHERE COALESCE(TRIM(evidence_sql), '') = '' OR COALESCE(TRIM(requested_fix), '') = ''
UNION ALL
-- The agent's queries never changed finance data
SELECT 'FAIL finance data changed' FROM COCO_DEMOS.MIDNIGHT_PAGER.RAW_ORDERS HAVING COUNT(*) <> 14010;

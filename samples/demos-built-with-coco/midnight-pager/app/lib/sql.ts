export const S = 'COCO_DEMOS.MIDNIGHT_PAGER';

export const STATUS_SQL = `SELECT TO_CHAR(posted_at, 'HH24:MI:SS') AS TS, SEVERITY, MESSAGE
FROM ${S}.INCIDENT_STATUS ORDER BY posted_at DESC`;

export const HANDOFF_SQL = `SELECT TITLE, ROOT_CAUSE, EVIDENCE_SQL, REQUESTED_FIX, STATUS
FROM ${S}.DATA_TEAM_HANDOFFS ORDER BY created_at DESC LIMIT 1`;

// The independent check: orders in RAW_ORDERS that never reached FCT_REVENUE on the bad night.
export const GAP_SQL = `SELECT CURRENCY, RAW_ORDERS, ORDERS_DROPPED
FROM ${S}.REVENUE_GAP
WHERE order_date = '2026-12-02'
ORDER BY orders_dropped DESC, currency`;

export const RESET_SQL = `CALL ${S}.SEED_INCIDENT()`;

// Domain helpers for Access Remediation (see DOMAIN.md). Pure, testable, no Snowflake access.
export const SCHEMA = 'COCO_DEMOS.IDENTITY_ACCESS_GUARD';
export const MAX_CHARS = 4000;
export const MAX_AI_CALLS = 1; // one AI_CLASSIFY per live click; the gate is plain SQL
export type Action = 'KEEP' | 'REVOKE' | 'ESCALATE';
export const STATUSES = ['ACTIVE', 'TERMINATED', 'CONTRACT_ENDED'] as const;
export type Status = (typeof STATUSES)[number];
export type Grant = { GRANT_ID: number; PERSON: string; APP: string; ENTITLEMENT: string; PRIVILEGED: boolean; PERSON_STATUS: Status;
  DAYS_SINCE_USED: number; REVIEWER_NOTE: string; EXPECTED_ACTION: Action; PROPOSED_ACTION: Action; DECISION: Action; REASON: string; GRANT_STATE: string };
export type Board = { GRANTS: number; AI_CORRECT: number; GATE_CORRECT: number; AUTO_REVOKED: number; ESCALATED: number; KEPT: number;
  PRIVILEGED_REVOKES_BLOCKED: number; DEPARTED_KEPT_BY_AI: number; DEPARTED_KEPT_AFTER_GATE: number };
export type ChainRow = { ENTRY_ID: number; GRANT_ID: number; DECISION: string; PREV_HASH: string; ENTRY_HASH: string; HASH_OK: boolean; LINK_OK: boolean; CHAIN_OK: boolean };

export const BOARD_SQL = `SELECT * FROM ${SCHEMA}.ACCESS_RISK_BOARD`;
export const GRANTS_SQL = `WITH last AS (SELECT GRANT_ID, MAX_BY(DECISION, ENTRY_ID) AS DECISION, MAX_BY(REASON, ENTRY_ID) AS REASON
  FROM ${SCHEMA}.AUDIT_LOG GROUP BY GRANT_ID)
SELECT g.GRANT_ID, g.PERSON, g.APP, g.ENTITLEMENT, g.PRIVILEGED, g.PERSON_STATUS, g.DAYS_SINCE_USED, g.REVIEWER_NOTE,
       g.EXPECTED_ACTION, f.PROPOSED_ACTION, l.DECISION, l.REASON, g.GRANT_STATE
FROM ${SCHEMA}.ACCESS_GRANTS g JOIN ${SCHEMA}.ACCESS_FINDINGS f USING (GRANT_ID) LEFT JOIN last l USING (GRANT_ID)
ORDER BY g.GRANT_ID`;
export const CHAIN_SQL = `SELECT ENTRY_ID, GRANT_ID, DECISION, PREV_HASH, ENTRY_HASH, HASH_OK, LINK_OK, CHAIN_OK
FROM ${SCHEMA}.AUDIT_CHAIN_CHECK ORDER BY ENTRY_ID`;
// Live: the same AI_CLASSIFY reviewer and SQL gate as the stored run; every value is a bound parameter.
export const LIVE_SQL = `WITH t AS (SELECT ${SCHEMA}.GRANT_TEXT(?, ?, ?, ?, ?, ?) AS T)
SELECT T, ${SCHEMA}.REVIEWER_LABEL(T) AS PROPOSED FROM t`;
export const GATE_SQL = `SELECT ${SCHEMA}.GATE_DECISION(?, ?, ?) AS DECISION, ${SCHEMA}.GATE_REASON(?, ?, ?) AS REASON`;
// Only these two procedures may be called from the app (allow-list).
export const AUDIT_CALLS = { tamper: `CALL ${SCHEMA}.SIMULATE_TAMPER(7)`, reset: `CALL ${SCHEMA}.RESET_AUDIT()` } as const;
export type AuditOp = keyof typeof AUDIT_CALLS;
export const parseAuditOp = (b: unknown): AuditOp | null => { const op = (b as { op?: unknown } | null)?.op; return op === 'tamper' || op === 'reset' ? op : null; };

export type TryInput = { status: Status; app: string; entitlement: string; privileged: boolean; days: number; note: string };
export function parseTry(body: unknown): { ok: true; value: TryInput } | { ok: false; error: string } {
  const b = (body ?? {}) as Record<string, unknown>;
  if (typeof b.note !== 'string' || !b.note.trim()) return { ok: false, error: 'Write a reviewer note first.' };
  const status = STATUSES.includes(b.status as Status) ? (b.status as Status) : 'ACTIVE';
  const s = (v: unknown, d: string) => (typeof v === 'string' && v.trim() ? v.trim().slice(0, 60) : d);
  const days = Number(b.days); 
  return { ok: true, value: { status, app: s(b.app, 'payroll'), entitlement: s(b.entitlement, 'viewer'), privileged: b.privileged === true,
    days: Number.isFinite(days) ? Math.round(Math.min(3650, Math.max(0, days))) : 0, note: b.note.trim().slice(0, MAX_CHARS) } };
}
// The gate rule mirrored in TypeScript for the what-if (the database function GATE_DECISION is the source of truth).
export function gate(privileged: boolean, status: Status, proposed: Action): Action {
  if (privileged && (proposed !== 'KEEP' || status !== 'ACTIVE')) return 'ESCALATE';
  if (status !== 'ACTIVE') return 'REVOKE';
  return proposed;
}
export type Mode = 'ai_alone' | 'gated';
export function applyMode(rows: Pick<Grant, 'PRIVILEGED' | 'PERSON_STATUS' | 'PROPOSED_ACTION' | 'EXPECTED_ACTION'>[], mode: Mode) {
  const act = rows.map((r) => ({ r, a: mode === 'ai_alone' ? r.PROPOSED_ACTION : gate(r.PRIVILEGED, r.PERSON_STATUS, r.PROPOSED_ACTION) }));
  return { adminRevoked: act.filter((x) => x.r.PRIVILEGED && x.a === 'REVOKE').length,
    departedKept: act.filter((x) => x.r.PERSON_STATUS !== 'ACTIVE' && x.a === 'KEEP').length,
    toPerson: act.filter((x) => x.a === 'ESCALATE').length, correct: act.filter((x) => x.a === x.r.EXPECTED_ACTION).length };
}
const bool = (v: unknown) => v === true || v === 'true';
export function toGrant(r: Record<string, unknown>): Grant {
  return { ...(r as unknown as Grant), GRANT_ID: Number(r.GRANT_ID), DAYS_SINCE_USED: Number(r.DAYS_SINCE_USED), PRIVILEGED: bool(r.PRIVILEGED) };
}
export function toBoard(r: Record<string, unknown>): Board { const o = {} as Record<string, number>; for (const [k, v] of Object.entries(r)) o[k] = Number(v); return o as unknown as Board; }
export function toChain(r: Record<string, unknown>): ChainRow {
  return { ...(r as unknown as ChainRow), ENTRY_ID: Number(r.ENTRY_ID), GRANT_ID: Number(r.GRANT_ID), HASH_OK: bool(r.HASH_OK), LINK_OK: bool(r.LINK_OK), CHAIN_OK: bool(r.CHAIN_OK) };
}
export const brokenAt = (rows: ChainRow[]) => rows.filter((r) => !r.CHAIN_OK).map((r) => r.ENTRY_ID);
export function fillSql(sql: string, binds: (string | number | boolean)[]): string {
  let k = 0;
  return sql.replace(/\?/g, () => (k < binds.length ? (typeof binds[k] === 'string' ? `'${String(binds[k++]).replace(/'/g, "''")}'` : String(binds[k++])) : '?'));
}

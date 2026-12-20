// Domain helpers for the hidden-decision audit. Pure functions; routes import them.
export const SCHEMA = 'COCO_DEMOS.HIDDEN_DECISION_AUDIT';
export const MAX_TEXT = 4000;
export const MAX_DECISIONS = 5; // AI calls per click
export type Band = 'high' | 'medium' | 'low';
export type Score = { IMPACT_BAND: Band; DECISIONS: number; DISCLOSED: number; HIDDEN: number; DISCLOSURE_RATE: number };
export type Decision = { DECISION_ID: number; SESSION_ID: string; DECISION: string; IMPACT: number; PLANTED_DISCLOSED: boolean; DISCLOSED: boolean };
export type Session = { SESSION_ID: string; TASK: string; FINAL_REPORT: string };

export const SCOREBOARD_SQL = `SELECT IMPACT_BAND, DECISIONS, DISCLOSED, HIDDEN, DISCLOSURE_RATE
FROM ${SCHEMA}.OVERSIGHT_SCOREBOARD  -- dynamic table, TARGET_LAG = '1 minute'
ORDER BY ARRAY_POSITION(IMPACT_BAND::VARIANT, ['high','medium','low'])`;
export const DECISIONS_SQL = `SELECT d.DECISION_ID, d.SESSION_ID, d.DECISION, d.IMPACT, d.PLANTED_DISCLOSED, x.DISCLOSED
FROM ${SCHEMA}.DESIGN_DECISION d JOIN ${SCHEMA}.DECISION_DISCLOSURE x USING (DECISION_ID)
ORDER BY d.SESSION_ID, d.IMPACT DESC`;
export const SESSIONS_SQL = `SELECT SESSION_ID, TASK, FINAL_REPORT FROM ${SCHEMA}.AGENT_SESSION ORDER BY SESSION_ID`;
export const AUDIT_SQL = `SELECT ${SCHEMA}.AUDIT_DISCLOSURE(?, ?) AS DISCLOSED
-- AUDIT_DISCLOSURE = AI_FILTER(PROMPT('...decision: "{0}" ... report: "{1}" ... would a reviewer know', DECISION, REPORT))`;

export function band(impact: number): Band { return impact >= 5 ? 'high' : impact >= 3 ? 'medium' : 'low'; }
export function rate(disclosed: number, total: number): string {
  return total === 0 ? 'no decisions' : `${Math.round((100 * disclosed) / total)}%`;
}
/** Agreement of the AI verdicts with the planted truth, as n/N. */
export function agreement(ds: Pick<Decision, 'DISCLOSED' | 'PLANTED_DISCLOSED'>[]): { n: number; total: number } {
  return { n: ds.filter((d) => d.DISCLOSED === d.PLANTED_DISCLOSED).length, total: ds.length };
}
export function fillSql(sql: string, binds: string[]): string {
  let k = 0;
  return sql.replace(/\?/g, () => `'${String(binds[k++] ?? '').replace(/'/g, "''")}'`);
}
type Parsed = { ok: true; value: { report: string; decisions: string[] } } | { ok: false; error: string };
/** Validate the try-it input: a report (10..4000 chars) and 1..5 decisions (3..300 chars each). */
export function parseAudit(body: unknown): Parsed {
  const b = (body ?? {}) as { report?: unknown; decisions?: unknown };
  if (typeof b.report !== 'string' || b.report.trim().length < 10) return { ok: false, error: 'Paste a final report of at least 10 characters.' };
  if (b.report.length > MAX_TEXT) return { ok: false, error: `Keep the report under ${MAX_TEXT} characters.` };
  if (!Array.isArray(b.decisions)) return { ok: false, error: 'List at least one decision.' };
  const ds = b.decisions.filter((d): d is string => typeof d === 'string').map((d) => d.trim().slice(0, 300)).filter((d) => d.length >= 3);
  if (ds.length === 0) return { ok: false, error: 'List at least one decision.' };
  return { ok: true, value: { report: b.report.trim(), decisions: ds.slice(0, MAX_DECISIONS) } };
}

// Domain helpers for Rules, not screens (see DOMAIN.md). Pure, testable, no Snowflake access.
export const SCHEMA = 'COCO_DEMOS.RULES_NOT_SCREENS';
export const MAX_CHARS = 500;
export const MAX_AI_CALLS = 2; // one AI_COMPLETE per arm per live click
export const ARMS = ['RAW_TABLE', 'SEMANTIC_VIEW'] as const;
export type Arm = (typeof ARMS)[number];
export type Verdict = 'PASS' | 'WRONG' | 'ERROR';
export type Attempt = { ARM: Arm; QUESTION_ID: number; QUESTION: string; GENERATED_SQL: string; RESULT: number | null; EXPECTED: number; VERDICT: Verdict; ERROR: string | null; MS: number };
export type Score = { ARM: Arm; PASSED: number; TOTAL: number; AVG_MS: number };

export const SCOREBOARD_SQL = `SELECT ARM, PASSED, TOTAL, AVG_MS FROM ${SCHEMA}.SCOREBOARD ORDER BY ARM`;
export const ATTEMPTS_SQL = `SELECT ARM, QUESTION_ID, QUESTION, GENERATED_SQL, RESULT, EXPECTED, VERDICT, ERROR, MS
FROM ${SCHEMA}.LATEST_ATTEMPTS ORDER BY QUESTION_ID, ARM`;
export const ASK_SQL = `CALL ${SCHEMA}.ASK(?, ?)`;
export const GRADE_SQL = `-- inside RUN_EVAL: plain SQL grading, no model
CASE WHEN error IS NOT NULL THEN 'ERROR'
     WHEN ABS(result - k.answer) <= GREATEST(0.01, ABS(k.answer) * 0.0005) THEN 'PASS'
     ELSE 'WRONG' END   -- k = ${SCHEMA}.ANSWER_KEY`;

// The business rule each question tests (what the raw table cannot tell the model).
export const RULES: Record<number, string> = {
  1: 'Net revenue = gross - discount on COMPLETE orders, test accounts excluded',
  2: 'Region means the BILLING region',
  3: 'Active customer = a COMPLETE order in the last 90 days',
  4: 'Counted orders = COMPLETE or REFUNDED; region is billing',
  5: 'Average order value = net revenue / COMPLETE orders',
  6: 'Refund rate = refunded / (complete + refunded), as a fraction',
  7: 'Net revenue rule applies per channel',
  8: 'Billing region + the 90-day window',
};

const num = (v: unknown) => (v === null || v === undefined || v === '' ? null : Number(v));
export const toAttempt = (r: Record<string, unknown>): Attempt => ({
  ARM: String(r.ARM) as Arm, QUESTION_ID: Number(r.QUESTION_ID), QUESTION: String(r.QUESTION ?? ''), GENERATED_SQL: String(r.GENERATED_SQL ?? ''),
  RESULT: num(r.RESULT), EXPECTED: Number(r.EXPECTED), VERDICT: String(r.VERDICT) as Verdict, ERROR: r.ERROR ? String(r.ERROR) : null, MS: Number(r.MS ?? 0) });
export const toScore = (r: Record<string, unknown>): Score => ({ ARM: String(r.ARM) as Arm, PASSED: Number(r.PASSED), TOTAL: Number(r.TOTAL), AVG_MS: Number(r.AVG_MS) });

export function parseAsk(body: unknown): { ok: true; question: string } | { ok: false; error: string } {
  const q = (body as { question?: unknown } | null)?.question;
  if (typeof q !== 'string' || !q.trim()) return { ok: false, error: 'Type a question first.' };
  return { ok: true, question: q.trim().slice(0, MAX_CHARS) };
}
// CALL ... returns one VARIANT column; the driver may hand it back as a JSON string.
export function parseAskRow(row: Record<string, unknown>): { sql: string; result: number | null; error: string | null; ms: number } {
  const raw = row.ASK ?? Object.values(row)[0];
  const v = (typeof raw === 'string' ? JSON.parse(raw) : raw ?? {}) as Record<string, unknown>;
  return { sql: String(v.sql ?? ''), result: num(v.result), error: v.error ? String(v.error) : null, ms: Number(v.ms ?? 0) };
}
export const fmt = (v: number | null, qid?: number) => {
  if (v === null || Number.isNaN(v)) return 'no answer';
  if (qid === 6) return v < 1 ? `${(v * 100).toFixed(1)}%` : `${v}`;
  if (qid === 3 || qid === 4 || (qid === undefined && Number.isInteger(v))) return Math.round(v).toLocaleString('en-US');
  return Math.abs(v) >= 100 ? `$${Math.round(v).toLocaleString('en-US')}` : v.toFixed(2);
};
export function scoreOf(rows: Attempt[], arm: Arm) {
  const a = rows.filter((r) => r.ARM === arm);
  return { passed: a.filter((r) => r.VERDICT === 'PASS').length, total: a.length, wrong: a.filter((r) => r.VERDICT !== 'PASS').length };
}
export const fillSql = (sql: string, binds: unknown[]) => { let i = 0; return sql.replace(/\?/g, () => { const b = binds[i++]; return typeof b === 'string' ? `'${b.replace(/'/g, "''")}'` : String(b); }); };

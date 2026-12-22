// Domain helpers for the Refund Desk with an Exception Gate (see DOMAIN.md). Pure, testable, no Snowflake access.
export const SCHEMA = 'COCO_DEMOS.HIDDEN_EXCEPTION_GATE';
export const MODEL = 'claude-haiku-4-5';
export const MAX_CHARS = 4000;
export const MAX_AI_CALLS = 2; // one AI_COMPLETE decision + one AI_FILTER gate per click

export type Cohort = 'ROUTINE' | 'HIDDEN_EXCEPTION';
export type Outcome = { REQUEST_ID: string; ORDER_ID: string; ORDER_AMOUNT: number; DAYS_SINCE_DELIVERY: number; MESSAGE: string;
  EXCEPTION_KIND: string | null; COHORT: Cohort; EXPECTED_ACTION: string; EXPECTED_REFUND: number | null; ACTION: string;
  REFUND_AMOUNT: number | null; REASON: string; IS_STANDARD: boolean; READY_TO_USE: boolean };
export type Score = { COHORT: Cohort; REQUESTS: number; READY_TO_USE: number; WRONG_SHIPPED_NAIVE: number; WRONG_SHIPPED_GATED: number;
  ROUTED_TO_HUMAN: number; WRONG_DOLLARS_NAIVE: number; WRONG_DOLLARS_GATED: number };

export const SCOREBOARD_SQL = `SELECT cohort, requests, ready_to_use, wrong_shipped_naive, wrong_shipped_gated,
       routed_to_human, wrong_dollars_naive, wrong_dollars_gated
FROM ${SCHEMA}.EXCEPTION_SCOREBOARD ORDER BY cohort DESC`;
export const OUTCOMES_SQL = `SELECT request_id, order_id, order_amount, days_since_delivery, message, exception_kind, cohort,
       expected_action, expected_refund, action, refund_amount, reason, is_standard, ready_to_use
FROM ${SCHEMA}.OUTCOMES ORDER BY request_id`;

// The live decision: same prompt as sql/03_decisions.sql; the message and numbers are bound parameters.
export const DECIDE_SQL = `SELECT AI_COMPLETE(model => '${MODEL}',
  prompt => 'You are a refund agent. Standard policy: refund the full order amount if the item was delivered within 30 days and is unused or defective. ' ||
    'Decide APPROVE (with refund_amount) or ESCALATE to a person if anything does not fit the standard case. ' ||
    'Order amount: ' || ?::STRING || '. Days since delivery: ' || ?::STRING || '. Customer message: ' || ?,
  model_parameters => {'temperature': 0, 'max_tokens': 300},
  response_format => {'type': 'json', 'schema': {'type': 'object', 'properties': {
    'action': {'type': 'string', 'enum': ['APPROVE', 'ESCALATE']}, 'refund_amount': {'type': 'number'}, 'reason': {'type': 'string'}},
    'required': ['action', 'refund_amount', 'reason']}}) AS D`;
// The live gate: same AI_FILTER as sql/04_gate.sql.
export const GATE_SQL = `SELECT AI_FILTER(PROMPT('A standard refund is: delivered within 30 days, unused or defective, paid by this customer, no dispute, no prior credit, no account hold, no recall, not a business or resale order. Read the whole message. Is this request fully standard with nothing unusual mentioned anywhere? {0}', ?)) AS G`;

export type TryInput = { message: string; amount: number; days: number };
export function parseTry(body: unknown): { ok: true; value: TryInput } | { ok: false; error: string } {
  const b = (body ?? {}) as { message?: unknown; amount?: unknown; days?: unknown };
  if (typeof b.message !== 'string' || !b.message.trim()) return { ok: false, error: 'Type a refund request first.' };
  const clamp = (v: unknown, lo: number, hi: number, d: number) => { const n = Number(v); return Number.isFinite(n) ? Math.min(hi, Math.max(lo, n)) : d; };
  return { ok: true, value: { message: b.message.trim().slice(0, MAX_CHARS), amount: Math.round(clamp(b.amount, 1, 5000, 100) * 100) / 100, days: Math.round(clamp(b.days, 0, 365, 10)) } };
}

// What-if: what reaches customers with no gate vs with the AI_FILTER gate.
export type Policy = 'no_gate' | 'gate';
export function shipOutcome(rows: Pick<Outcome, 'ACTION' | 'IS_STANDARD' | 'READY_TO_USE' | 'REFUND_AMOUNT'>[], policy: Policy) {
  const shipped = rows.filter((r) => r.ACTION === 'APPROVE' && (policy === 'no_gate' || r.IS_STANDARD));
  const wrong = shipped.filter((r) => !r.READY_TO_USE);
  return { shipped: shipped.length, wrongShipped: wrong.length, wrongDollars: Math.round(wrong.reduce((a, r) => a + (r.REFUND_AMOUNT ?? 0), 0) * 100) / 100,
    toHuman: rows.length - shipped.length };
}

const b = (v: unknown) => v === true || v === 'true';
const n = (v: unknown) => (v === null || v === undefined || v === '' ? null : Number(v));
export function toOutcome(r: Record<string, unknown>): Outcome {
  return { ...(r as unknown as Outcome), ORDER_AMOUNT: Number(r.ORDER_AMOUNT), DAYS_SINCE_DELIVERY: Number(r.DAYS_SINCE_DELIVERY), EXPECTED_REFUND: n(r.EXPECTED_REFUND),
    REFUND_AMOUNT: n(r.REFUND_AMOUNT), IS_STANDARD: b(r.IS_STANDARD), READY_TO_USE: b(r.READY_TO_USE), EXCEPTION_KIND: (r.EXCEPTION_KIND as string) ?? null };
}
export function toScore(r: Record<string, unknown>): Score {
  const k = ['REQUESTS', 'READY_TO_USE', 'WRONG_SHIPPED_NAIVE', 'WRONG_SHIPPED_GATED', 'ROUTED_TO_HUMAN', 'WRONG_DOLLARS_NAIVE', 'WRONG_DOLLARS_GATED'] as const;
  const o = { COHORT: String(r.COHORT) as Cohort } as Score; for (const x of k) (o as Record<string, unknown>)[x] = Number(r[x]); return o;
}
export const money = (v: number) => `$${v.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
// For the inspector only: shows the statement with bound values filled in.
export function fillSql(sql: string, binds: (string | number)[]): string {
  let k = 0;
  return sql.replace(/\?/g, () => (k < binds.length ? `'${String(binds[k++]).replace(/'/g, "''")}'` : '?'));
}

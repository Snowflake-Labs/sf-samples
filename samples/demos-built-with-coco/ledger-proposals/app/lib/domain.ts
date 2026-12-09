/** Bookkeeping Review domain: AI proposes, the owner decides, only approved proposals post. */
export const SCHEMA = 'COCO_DEMOS.LEDGER_PROPOSALS';
export const ACCOUNTS = ['Software & SaaS', 'Travel', 'Meals & Entertainment', 'Office Supplies', 'Advertising', 'Rent & Utilities', 'Professional Fees', 'Payroll'] as const;
export const MAX_MEMO = 4000;
export const MAX_AI_CALLS = 1; // try-it runs exactly one AI_CLASSIFY per click
export const MAX_ID = 40;

type Ok<T> = { ok: true; value: T } | { ok: false; error: string };

export function parsePropose(body: unknown): Ok<{ memo: string; amount: number }> {
  const b = (body ?? {}) as { memo?: unknown; amount?: unknown };
  const memo = typeof b.memo === 'string' ? b.memo.trim() : '';
  if (!memo) return { ok: false, error: 'Type a bank memo first.' };
  if (memo.length > MAX_MEMO) return { ok: false, error: `Memo is limited to ${MAX_MEMO} characters.` };
  const n = Number(b.amount);
  const amount = Number.isFinite(n) ? Math.min(1_000_000, Math.max(0, Math.round(n * 100) / 100)) : 0;
  return { ok: true, value: { memo, amount } };
}

export function parseReview(body: unknown): Ok<{ id: number; decision: 'APPROVE' | 'REJECT'; override: string | null }> {
  const b = (body ?? {}) as { id?: unknown; decision?: unknown; override?: unknown };
  const id = Number(b.id);
  if (!Number.isInteger(id) || id < 1 || id > MAX_ID) return { ok: false, error: 'Unknown proposal.' };
  if (b.decision !== 'APPROVE' && b.decision !== 'REJECT') return { ok: false, error: 'Decision must be APPROVE or REJECT.' };
  let override: string | null = null;
  if (b.override != null && b.override !== '') {
    if (!(ACCOUNTS as readonly string[]).includes(String(b.override))) return { ok: false, error: 'Unknown GL account.' };
    override = String(b.override);
  }
  return { ok: true, value: { id, decision: b.decision, override } };
}

export function fillSql(sql: string, binds: (string | number | null)[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => {
    const v = binds[i++];
    return v == null ? 'NULL' : typeof v === 'number' ? String(v) : `'${v.replace(/'/g, "''")}'`;
  });
}

export const PROPOSE_SQL = `SELECT AI_CLASSIFY(
  ? || ' | amount $' || ?,
  (SELECT ARRAY_AGG(OBJECT_CONSTRUCT('label', label, 'description', description))
     FROM ${SCHEMA}.GL_ACCOUNT),
  {'task_description': 'Pick the general-ledger expense account for this small-business bank transaction'}
):labels[0]::STRING AS PROPOSED_ACCOUNT`;

export const REVIEW_SQL = `CALL ${SCHEMA}.REVIEW_PROPOSAL(?, ?, ?, 'owner')`;

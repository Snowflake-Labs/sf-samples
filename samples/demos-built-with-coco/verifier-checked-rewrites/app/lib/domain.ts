// Domain helpers for Query Rewrite Review (see DOMAIN.md). Pure, testable, no Snowflake access.
export const SCHEMA = 'COCO_DEMOS.VERIFIER_CHECKED_REWRITES';
export const QUERY_IDS = ['Q01', 'Q02', 'Q03', 'Q04', 'Q05', 'Q06', 'Q07', 'Q08', 'Q09', 'Q10', 'Q11', 'Q12'] as const;
export const MODELS = ['claude-haiku-4-5', 'openai-gpt-5.4-nano'] as const;
export type Model = (typeof MODELS)[number];
export const MAX_AI_CALLS = 2;

export type Status = 'SAME' | 'DIFFERS' | 'REJECTED';
export type Review = { PROPOSAL_ID: string; QUERY_ID: string; TITLE: string; TRAP: string; MODEL: string; ORIGINAL_SQL: string; REWRITE_SQL: string;
  CLAIMS_EQUIVALENT: boolean; REASON: string; STATUS: Status; ORIG_ROWS: number | null; REWRITE_ROWS: number | null; DIFF_ROWS: number | null; NOTE: string | null };
export type Score = { MODEL: string; PROPOSALS: number; CLAIMED_SAME: number; VERIFIED_SAME: number; FALSE_CLAIMS: number; REJECTED: number };

export const SCOREBOARD_SQL = `SELECT model, proposals, claimed_same, verified_same, false_claims, rejected
FROM ${SCHEMA}.REVIEW_SCOREBOARD ORDER BY model`;
export const REVIEWS_SQL = `SELECT p.proposal_id, p.query_id, q.title, q.trap, p.model, q.original_sql, p.rewrite_sql,
       p.claims_equivalent, p.reason, v.status, v.orig_rows, v.rewrite_rows, v.diff_rows, v.note
FROM ${SCHEMA}.REWRITE_PROPOSALS p
JOIN ${SCHEMA}.ORIGINAL_QUERIES q USING (query_id)
JOIN ${SCHEMA}.VERDICTS v USING (proposal_id)
ORDER BY p.query_id, p.model`;

// The live proposal: same prompt as sql/04_proposals.sql. The model name comes from the allow-list only.
export function proposeSql(model: Model): string {
  if (!MODELS.includes(model)) throw new Error('model not allowed');
  return `SELECT AI_COMPLETE(model => '${model}',
  prompt => 'You are a SQL performance engineer on Snowflake. Rewrite the query below so it runs faster ' ||
    '(avoid correlated subqueries, casts on filtered columns, UNION where possible, IN/NOT IN subqueries). ' ||
    'The rewrite must return exactly the same rows (same multiset, same columns in the same order) on ANY data. ' ||
    'Tables: CUSTOMERS(customer_id INT, region STRING nullable, referred_by INT nullable, signup_date DATE); ' ||
    'ORDERS(order_id INT, customer_id INT nullable, order_ts TIMESTAMP_NTZ, status STRING, amount NUMBER, discount NUMBER nullable). ' ||
    'Use unqualified table names. Query:\\n' || original_sql,
  model_parameters => {'temperature': 0, 'max_tokens': 800},
  response_format => {'type': 'json', 'schema': {'type': 'object', 'properties': {
    'rewrite_sql': {'type': 'string'}, 'claims_equivalent': {'type': 'boolean'}, 'reason': {'type': 'string'}},
    'required': ['rewrite_sql', 'claims_equivalent', 'reason']}}) AS R, original_sql AS O
FROM ${SCHEMA}.ORIGINAL_QUERIES WHERE query_id = ?`;
}
export const CHECK_SQL = `CALL ${SCHEMA}.CHECK_PAIR(?, ?)`;

export type CheckInput = { queryId: (typeof QUERY_IDS)[number]; models: Model[] };
export function parseCheck(body: unknown): { ok: true; value: CheckInput } | { ok: false; error: string } {
  const b = (body ?? {}) as { queryId?: unknown; models?: unknown };
  if (typeof b.queryId !== 'string' || !(QUERY_IDS as readonly string[]).includes(b.queryId)) return { ok: false, error: 'Pick one of the 12 stored queries.' };
  const models = Array.isArray(b.models) ? b.models.filter((m): m is Model => (MODELS as readonly string[]).includes(m as string)) : [];
  const uniq = Array.from(new Set(models)).slice(0, MAX_AI_CALLS);
  if (!uniq.length) return { ok: false, error: 'Pick at least one model.' };
  return { ok: true, value: { queryId: b.queryId as CheckInput['queryId'], models: uniq } };
}

// What-if: which rewrites would ship under each policy, and how many wrong ones get through.
export type Policy = 'trust_claim' | 'verifier';
export function shipOutcome(rows: Pick<Review, 'CLAIMS_EQUIVALENT' | 'STATUS'>[], policy: Policy) {
  const shipped = rows.filter((r) => (policy === 'trust_claim' ? r.CLAIMS_EQUIVALENT : r.STATUS === 'SAME'));
  return {
    shipped: shipped.length,
    wrongShipped: shipped.filter((r) => r.STATUS !== 'SAME').length,
    goodHeldBack: rows.filter((r) => r.STATUS === 'SAME' && !shipped.includes(r)).length,
  };
}

// Normalises driver output: NUMBER arrives as strings, BOOLEAN as booleans.
export function toReview(r: Record<string, unknown>): Review {
  const n = (v: unknown) => (v === null || v === undefined || v === '' ? null : Number(v));
  return { ...(r as unknown as Review), CLAIMS_EQUIVALENT: r.CLAIMS_EQUIVALENT === true || r.CLAIMS_EQUIVALENT === 'true',
    ORIG_ROWS: n(r.ORIG_ROWS), REWRITE_ROWS: n(r.REWRITE_ROWS), DIFF_ROWS: n(r.DIFF_ROWS) };
}
export function toScore(r: Record<string, unknown>): Score {
  return { MODEL: String(r.MODEL), PROPOSALS: +String(r.PROPOSALS), CLAIMED_SAME: +String(r.CLAIMED_SAME), VERIFIED_SAME: +String(r.VERIFIED_SAME), FALSE_CLAIMS: +String(r.FALSE_CLAIMS), REJECTED: +String(r.REJECTED) };
}
// For the inspector only: shows the statement with bound values filled in.
export function fillSql(sql: string, binds: string[]): string {
  let k = 0;
  return sql.replace(/\?/g, () => (k < binds.length ? `'${String(binds[k++]).replace(/'/g, "''")}'` : '?'));
}

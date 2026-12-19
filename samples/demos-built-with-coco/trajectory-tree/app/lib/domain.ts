// Ubiquitous language (DOMAIN.md): a Trajectory is a tree of Steps; a failed ToolCall may be followed by
// Retries; a Fork spawns a sub-agent whose result the parent may never use. Every Step's tokens land in one
// Bucket: useful, failed_retry or dead_fork. A RetryPolicy decides which retries to skip.
export const S = 'COCO_DEMOS.TRAJECTORY_TREE';
export const CAUSES = ['timeout', 'rate_limit', 'bad_arguments', 'auth', 'not_found'] as const;
export type Cause = (typeof CAUSES)[number];
export const MAX_TEXT = 4000;
export const NO_CAP = 99;

export const TOTALS_SQL = `SELECT SUM(TOTAL_TOKENS) AS TOTAL, SUM(USEFUL_TOKENS) AS USEFUL,
       SUM(RETRY_WASTE_TOKENS) AS RETRY_WASTE, SUM(DEAD_FORK_TOKENS) AS DEAD_FORK,
       SUM(STEPS) AS STEPS, SUM(RETRIES) AS RETRIES, SUM(FORKS) AS FORKS, COUNT(*) AS RUNS
FROM ${S}.RUN_TOKEN_LEDGER`;
export const RUNS_SQL = `SELECT RUN_ID, TASK, OUTCOME, TOTAL_TOKENS, RETRY_WASTE_TOKENS, DEAD_FORK_TOKENS, RETRIES, FORKS
FROM ${S}.RUN_TOKEN_LEDGER ORDER BY (RETRY_WASTE_TOKENS + DEAD_FORK_TOKENS) DESC`;
export const CAUSE_SQL = `SELECT e.CAUSE, p.RETRYABLE, COUNT(*) AS RETRIES, COUNT_IF(s.STATUS = 'ok') AS RECOVERED, SUM(s.TOKENS) AS TOKENS
FROM ${S}.TRAJECTORY_STEP s
JOIN ${S}.ERROR_CAUSE e ON e.RUN_ID = s.RUN_ID AND e.STEP_ID = s.RETRY_OF
JOIN ${S}.CAUSE_POLICY p ON p.CAUSE = e.CAUSE
WHERE s.STEP_KIND = 'retry' GROUP BY 1, 2 ORDER BY TOKENS DESC`;
export const ACCURACY_SQL = `SELECT COUNT(*) AS N, COUNT_IF(e.CAUSE = g.GOLD_CAUSE) AS CORRECT
FROM ${S}.ERROR_CAUSE e JOIN ${S}.GOLD_CAUSE g USING (RUN_ID, STEP_ID)`;
export const RUN_SQL = `SELECT l.STEP_ID, l.PARENT_STEP_ID, l.AGENT_ID, l.STEP_KIND, l.TOKENS, l.STATUS, l.DEPTH, l.RETRY_OF,
       l.ERROR_TEXT, b.BUCKET, e.CAUSE, TO_JSON(t.STEP) AS RAW
FROM ${S}.STEP_LINEAGE l
JOIN ${S}.STEP_BUCKET b ON b.RUN_ID = l.RUN_ID AND b.STEP_ID = l.STEP_ID
JOIN ${S}.TRAJECTORY_STEP t ON t.RUN_ID = l.RUN_ID AND t.STEP_ID = l.STEP_ID
LEFT JOIN ${S}.ERROR_CAUSE e ON e.RUN_ID = l.RUN_ID AND e.STEP_ID = COALESCE(l.RETRY_OF, l.STEP_ID)
WHERE l.RUN_ID = ? ORDER BY l.PATH`;
export const POLICY_SQL = `SELECT SAVED_TOKENS, RETRIES_SKIPPED, LOST_RECOVERIES
FROM TABLE(${S}.RETRY_POLICY_SAVINGS(?, ?))`;
export const CLASSIFY_SQL = `SELECT AI_CLASSIFY(?, [
  {'label': 'timeout', 'description': 'the service did not answer in time'},
  {'label': 'rate_limit', 'description': 'too many requests, quota or throttling'},
  {'label': 'bad_arguments', 'description': 'the request had an invalid or unknown parameter'},
  {'label': 'auth', 'description': 'permission denied, forbidden, expired token'},
  {'label': 'not_found', 'description': 'the object, record or file does not exist'}],
  {'task_description': 'Classify why this agent tool call failed.'}):labels[0]::STRING AS CAUSE`;
export const RETRYABLE_SQL = `SELECT RETRYABLE FROM ${S}.CAUSE_POLICY WHERE CAUSE = ?`;

export type Ok<T> = { ok: true; value: T } | { ok: false; error: string };

export function parseRunId(v: unknown): Ok<string> {
  return typeof v === 'string' && /^R\d{2}$/.test(v) ? { ok: true, value: v } : { ok: false, error: 'Unknown run.' };
}

/** maxRetries is clamped to 0..5; anything above 5 (or missing) means no cap. */
export function parsePolicy(b: unknown): Ok<{ maxRetries: number; skipNonRetryable: boolean }> {
  if (!b || typeof b !== 'object') return { ok: false, error: 'Send maxRetries and skipNonRetryable.' };
  const o = b as Record<string, unknown>;
  const n = Number(o.maxRetries);
  const maxRetries = !Number.isFinite(n) || n > 5 ? NO_CAP : Math.max(0, Math.floor(n));
  return { ok: true, value: { maxRetries, skipNonRetryable: o.skipNonRetryable === true } };
}

export function parseClassify(b: unknown): Ok<{ text: string }> {
  const t = b && typeof b === 'object' ? (b as Record<string, unknown>).text : undefined;
  if (typeof t !== 'string' || t.trim().length < 5) return { ok: false, error: 'Paste an error message (5+ characters).' };
  if (t.length > MAX_TEXT) return { ok: false, error: `Keep it under ${MAX_TEXT} characters.` };
  return { ok: true, value: { text: t.trim() } };
}

/** Fill ? placeholders for display only (the query itself always runs with binds). */
export function fillSql(sql: string, binds: unknown[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => {
    const v = binds[i++];
    return typeof v === 'string' ? `'${v.replace(/'/g, "''").slice(0, 200)}'` : String(v);
  });
}

export const pct = (part: number, whole: number) => (whole ? Math.round((1000 * part) / whole) / 10 : 0);

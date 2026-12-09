// Ubiquitous language: CodingTask, Attempt, RetryBudget (k), PassAtK, TokensSpent. See DOMAIN.md.
export const SCHEMA = 'COCO_DEMOS.RETRY_BUDGET_LEADERBOARD';
export const MODELS = ['llama3.1-8b', 'llama3.1-70b', 'claude-haiku-4-5'] as const;
export type Model = (typeof MODELS)[number];
export const MAX_TRIES = 5; // AI call cap per click
export const MAX_SNIPPET = 4000;

export function clampK(v: unknown): number {
  const n = Math.round(Number(v));
  if (!Number.isFinite(n)) return 1;
  return Math.min(MAX_TRIES, Math.max(1, n));
}
export function isModel(v: unknown): v is Model {
  return typeof v === 'string' && (MODELS as readonly string[]).includes(v);
}
export function isTaskId(v: unknown): v is string {
  return typeof v === 'string' && /^T\d{2}$/.test(v);
}
export type TryRequest = { model: Model; tries: number; taskId?: string; snippet?: string; expected?: string };
export function parseTry(body: unknown): { ok: true; value: TryRequest } | { ok: false; error: string } {
  const b = (body ?? {}) as Record<string, unknown>;
  if (!isModel(b.model)) return { ok: false, error: 'Pick one of the listed models.' };
  const tries = clampK(b.tries);
  if (b.taskId !== undefined) {
    if (!isTaskId(b.taskId)) return { ok: false, error: 'Unknown task.' };
    return { ok: true, value: { model: b.model, tries, taskId: b.taskId } };
  }
  if (typeof b.snippet !== 'string' || !b.snippet.trim()) return { ok: false, error: 'Paste a snippet or pick a task.' };
  if (b.snippet.length > MAX_SNIPPET) return { ok: false, error: `Snippet is over ${MAX_SNIPPET} characters.` };
  const expected = typeof b.expected === 'string' ? b.expected.slice(0, 500) : '';
  if (!expected.trim()) return { ok: false, error: 'Add the expected output so the attempt can be graded.' };
  return { ok: true, value: { model: b.model, tries, snippet: b.snippet, expected } };
}

export const PROMPT_PREFIX = 'Predict exactly what this Python 3 program prints. Reply with only the printed output, nothing else. (attempt ';

export function attemptSql(model: Model): string {
  // model comes from the allow-list only (AI_COMPLETE needs a literal); everything else is bound.
  return `SELECT AI_COMPLETE(model => '${model}',
  prompt => ? || ? || ')\\n\\n' || ?,
  model_parameters => {'temperature': 0.8, 'max_tokens': 200},
  show_details => TRUE) AS RESP`;
}

export const LEADERBOARD_SQL = `SELECT MODEL, K, TASKS, SOLVED, TOKENS_SPENT_ALL_TRIES, RANK_AT_K
FROM ${SCHEMA}.RETRY_LEADERBOARD
WHERE RUN_ID = 'RUN1' AND K = ?
ORDER BY RANK_AT_K, TOKENS_SPENT_ALL_TRIES`;

export const ATTEMPTS_SQL = `SELECT TASK_ID, ATTEMPT_NO, ANSWER, EXPECTED_OUTPUT, IS_CORRECT, TOTAL_TOKENS
FROM ${SCHEMA}.ATTEMPT_GRADE
WHERE RUN_ID = 'RUN1' AND MODEL = ?
ORDER BY TASK_ID, ATTEMPT_NO`;

export function fillSql(sql: string, binds: (string | number)[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => {
    const v = binds[i++];
    return typeof v === 'number' ? String(v) : `'${String(v).replace(/'/g, "''").slice(0, 300)}'`;
  });
}

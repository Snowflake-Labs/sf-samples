// Pure helpers shared by routes and tests. No Snowflake imports here.
export const MAX_TEXT = 4000;
export const TEAM_MIN = 1;
export const TEAM_MAX = 40;
export const SCHEMA = 'COCO_DEMOS.AGENT_TEAM_SCALING';

export function clampTeamSize(v: unknown): number {
  const n = Math.floor(Number(v));
  if (!Number.isFinite(n)) return 10;
  return Math.min(TEAM_MAX, Math.max(TEAM_MIN, n));
}

export function validateText(v: unknown): { ok: true; text: string } | { ok: false; error: string } {
  if (typeof v !== 'string' || v.trim().length === 0) return { ok: false, error: 'Paste an invoice first.' };
  if (v.length > MAX_TEXT) return { ok: false, error: `Keep it under ${MAX_TEXT} characters.` };
  return { ok: true, text: v };
}

export function clampItemId(v: unknown): number | null {
  const n = Math.floor(Number(v));
  return Number.isFinite(n) && n >= 1 && n <= 40 ? n : null;
}

export const EXTRACT_SQL = `SELECT AI_EXTRACT(
  text => ?,
  responseFormat => {'total': 'What is the total amount due? Answer with the number only.'}
):response:total::STRING AS total`;

export const TEAM_SQL = `WITH t AS (
  SELECT item_id, latency_ms, passed,
         SUM(latency_ms) OVER (PARTITION BY MOD(item_id - 1, ?) ORDER BY item_id) AS finish_ms
  FROM ${SCHEMA}.AGENT_ATTEMPT
  WHERE run_id = (SELECT MAX(run_id) FROM ${SCHEMA}.AGENT_ATTEMPT)
), c AS (
  SELECT finish_ms, item_id, SUM(IFF(passed,1,0)) OVER (ORDER BY finish_ms, item_id) AS solved
  FROM t
)
SELECT finish_ms, solved FROM c ORDER BY finish_ms, item_id`;

export const RUN_SQL = `CALL ${SCHEMA}.RUN_SET_BASED();
-- inside: one SELECT, AI_EXTRACT on all 40 work items at once,
-- graded in SQL against expected_total`;

export const HOW_IT_WORKS = [
  { id: 'items', label: 'WORK_ITEM', feature: 'Table: 40 invoices + answer key' },
  { id: 'agent', label: 'AI_EXTRACT', feature: 'Task-specific AI function (one call per item)' },
  { id: 'attempts', label: 'AGENT_ATTEMPT', feature: 'Per-call latency + SQL-graded pass/fail' },
  { id: 'timeline', label: 'TEAM_TIMELINE', feature: 'View: lanes for team sizes 1..40' },
  { id: 'board', label: 'TEAM_SCOREBOARD', feature: 'Dynamic table, TARGET_LAG 1 minute' },
  { id: 'ui', label: 'This app', feature: 'Next.js, server routes, bound parameters' },
] as const;

export function msTo95(points: { finish_ms: number; solved: number }[]): number {
  if (points.length === 0) return 0;
  const final = points[points.length - 1].solved;
  const need = Math.ceil(0.95 * final);
  return points.find((p) => p.solved >= need)?.finish_ms ?? points[points.length - 1].finish_ms;
}

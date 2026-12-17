/**
 * Domain model and request validation for the failure step finder demo.
 * Names follow DOMAIN.md: FailedRun, RunStep, Judge, StepVerdict.
 */

export const SCHEMA = 'COCO_DEMOS.FAILURE_STEP_FINDER';

/** Model judges the viewer may call live, mapped to their UDFs (allow-list; never built from input). */
export const JUDGES = { small: 'FIND_FAILURE_STEP_SMALL', large: 'FIND_FAILURE_STEP_LARGE' } as const;
export type JudgeKey = keyof typeof JUDGES;
export const JUDGE_MODEL: Record<JudgeKey, string> = { small: 'claude-haiku-4-5', large: 'claude-opus-4-5' };

export const MAX_INPUT_CHARS = 4000;
export const MAX_STEPS = 12;
export const MAX_AI_CALLS_PER_CLICK = 2;
export const RUN_COUNT = 30;

export type Step = { actor: 'user' | 'agent' | 'tool'; kind: 'message' | 'tool_call' | 'tool_result'; content: string };
export type Verdict = { step: number | null; kind: string; reason: string; promptTokens: number; completionTokens: number };

type Parsed<T> = { ok: true; value: T } | { ok: false; error: string };

const ACTORS = ['user', 'agent', 'tool'];
const KINDS = ['message', 'tool_call', 'tool_result'];

/**
 * Parse a pasted trace: one step per line, "actor/kind: content" (e.g. "agent/tool_call: get_order(...)").
 * A line without a known prefix is an agent message.
 */
export function parseTrace(text: string): Step[] {
  return text
    .split('\n')
    .map((l) => l.replace(/^\s*\[step \d+\]\s*/i, '').trim())
    .filter(Boolean)
    .map((line) => {
      const m = line.match(/^(\w+)\/(\w+):\s*(.*)$/);
      if (m && ACTORS.includes(m[1].toLowerCase()) && KINDS.includes(m[2].toLowerCase())) {
        return { actor: m[1].toLowerCase(), kind: m[2].toLowerCase(), content: m[3] } as Step;
      }
      return { actor: 'agent', kind: 'message', content: line } as Step;
    });
}

/** The numbered transcript a judge reads, same shape as the RUN_TRANSCRIPT view. */
export function toTranscript(steps: Step[]): string {
  return steps.map((s, i) => `[step ${i + 1}] ${s.actor}/${s.kind}: ${s.content}`).join('\n');
}

/** Try it: the viewer's own trace and up to MAX_AI_CALLS_PER_CLICK judges. */
export function parseJudgeRequest(body: unknown): Parsed<{ transcript: string; steps: number; judges: JudgeKey[] }> {
  if (!body || typeof body !== 'object') return { ok: false, error: 'Paste a trace and pick a judge.' };
  const b = body as Record<string, unknown>;
  const text = typeof b.trace === 'string' ? b.trace.slice(0, MAX_INPUT_CHARS) : '';
  const steps = parseTrace(text);
  if (steps.length < 2) return { ok: false, error: 'Paste at least two steps, one per line.' };
  if (steps.length > MAX_STEPS) return { ok: false, error: `At most ${MAX_STEPS} steps.` };
  const judges = Array.isArray(b.judges) ? [...new Set(b.judges)] : [];
  if (judges.length === 0 || !judges.every((j) => typeof j === 'string' && j in JUDGES)) return { ok: false, error: 'Unknown judge.' };
  if (judges.length > MAX_AI_CALLS_PER_CLICK) return { ok: false, error: `At most ${MAX_AI_CALLS_PER_CLICK} judges per click.` };
  return { ok: true, value: { transcript: toTranscript(steps), steps: steps.length, judges: judges as JudgeKey[] } };
}

/** Drill-down: a stored run id, clamped to the seeded range. */
export function parseRunId(p: string | null): number | null {
  const n = Number(p);
  return Number.isInteger(n) && n >= 1 && n <= RUN_COUNT ? n : null;
}

/** Read the judge UDF's object; anything malformed becomes "no verdict". */
export function toVerdict(raw: unknown): Verdict {
  let v: Record<string, unknown> | null = null;
  try { v = typeof raw === 'string' ? JSON.parse(raw) : (raw as Record<string, unknown>); } catch { v = null; }
  const usage = (v?.usage ?? {}) as Record<string, unknown>;
  const step = Number(v?.step);
  return {
    step: Number.isInteger(step) && step > 0 ? step : null,
    kind: String(v?.kind ?? 'NONE'),
    reason: String(v?.reason ?? 'No verdict returned'),
    promptTokens: Number(usage.prompt_tokens ?? 0),
    completionTokens: Number(usage.completion_tokens ?? 0),
  };
}

/** Show the statement that ran with its bound values filled in (display only; queries always bind). */
export function fillSql(sql: string, binds: (string | number)[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => {
    const b = binds[i++];
    return typeof b === 'string' ? `'${b.replace(/'/g, "''")}'` : String(b);
  });
}

// --- SQL (every user value is bound; UDF names come from the JUDGES allow-list) ---

export const judgeSql = (j: JudgeKey) => `SELECT ${SCHEMA}.${JUDGES[j]}(?)::string AS V`;

export const SCOREBOARD_SQL = `SELECT JUDGE, RUNS, EXACT_HITS, WITHIN_ONE, KIND_HITS, BLAMED_LAST_STEP, PROMPT_TOKENS, COMPLETION_TOKENS
FROM ${SCHEMA}.JUDGE_SCOREBOARD ORDER BY EXACT_HITS`;

export const BY_KIND_SQL = `SELECT v.JUDGE, f.FAILURE_KIND, COUNT(*) AS RUNS, COUNT_IF(v.PREDICTED_STEP = f.ROOT_CAUSE_STEP) AS HITS
FROM ${SCHEMA}.STEP_VERDICT v JOIN ${SCHEMA}.FAILED_RUN f USING (RUN_ID) GROUP BY ALL ORDER BY 2, 1`;

export const RUNS_SQL = `SELECT f.RUN_ID, f.TASK, f.FAILURE_KIND, f.ROOT_CAUSE_STEP,
  MAX(IFF(v.JUDGE = 'LAST_STEP', v.PREDICTED_STEP, NULL)) AS LAST_STEP,
  MAX(IFF(v.JUDGE = 'claude-haiku-4-5', v.PREDICTED_STEP, NULL)) AS SMALL,
  MAX(IFF(v.JUDGE = 'claude-opus-4-5', v.PREDICTED_STEP, NULL)) AS LARGE
FROM ${SCHEMA}.FAILED_RUN f LEFT JOIN ${SCHEMA}.STEP_VERDICT v USING (RUN_ID)
GROUP BY ALL ORDER BY f.RUN_ID`;

export const RUN_STEPS_SQL = `SELECT STEP_NO, ACTOR, STEP_KIND, CONTENT FROM ${SCHEMA}.RUN_STEP WHERE RUN_ID = ? ORDER BY STEP_NO`;

export const RUN_VERDICTS_SQL = `SELECT JUDGE, PREDICTED_STEP, PREDICTED_KIND, REASON, PROMPT_TOKENS, COMPLETION_TOKENS
FROM ${SCHEMA}.STEP_VERDICT WHERE RUN_ID = ? ORDER BY JUDGE`;

// Domain terms from DOMAIN.md: coding task -> attempt (solution + self tests) -> two verdicts -> acceptance gate.
export const SCHEMA = 'COCO_DEMOS.SELF_TEST_GAP';
export const BUILDERS = ['claude-haiku-4-5', 'llama3.3-70b', 'llama3.1-8b'] as const;
export type Builder = (typeof BUILDERS)[number];
export const MAX_AI_CALLS = 1; // per click: one AI_COMPLETE call
export const MAX_SPEC = 4000;
export const TASK_RE = /^[a-z_]{3,40}$/;

export const BOARD_SQL = `SELECT BUILDER_MODEL, ATTEMPTS, SELF_PASSES, HIDDEN_PASSES, FALSE_GREENS, FALSE_REDS, WRONG_SHIP_CALLS
FROM ${SCHEMA}.GAP_SCOREBOARD ORDER BY HIDDEN_PASSES DESC`;
export const ATTEMPTS_SQL = `SELECT ATTEMPT_ID, TASK_ID, BUILDER_MODEL,
  SELF_VERDICT:passed::INT AS SELF_PASSED, SELF_VERDICT:total::INT AS SELF_TOTAL,
  HIDDEN_VERDICT:passed::INT AS HIDDEN_PASSED, HIDDEN_VERDICT:total::INT AS HIDDEN_TOTAL,
  SELF_PASS, HIDDEN_PASS, FALSE_GREEN
FROM ${SCHEMA}.ACCEPTANCE_GATE WHERE RUN_LABEL = 'seed' ORDER BY TASK_ID, BUILDER_MODEL`;
export const TASKS_SQL = `SELECT TASK_ID, SPEC FROM ${SCHEMA}.CODING_TASKS ORDER BY TASK_ID`;
export const DETAIL_SQL = `SELECT g.TASK_ID, g.BUILDER_MODEL, g.CODE, g.SELF_TESTS::STRING AS SELF_TESTS,
  g.SELF_VERDICT::STRING AS SELF_VERDICT, g.HIDDEN_VERDICT::STRING AS HIDDEN_VERDICT, t.SPEC
FROM ${SCHEMA}.ACCEPTANCE_GATE g JOIN ${SCHEMA}.CODING_TASKS t USING (TASK_ID) WHERE g.ATTEMPT_ID = ?`;

/** The live attempt: one AI_COMPLETE writes code + self tests, RUN_TESTS grades both test sets. Model is allow-listed (it must be a literal). */
export function trySql(model: Builder): string {
  return `WITH gen AS (
  SELECT t.TASK_ID, t.HIDDEN_TESTS, AI_COMPLETE(
    model => '${model}',
    prompt => 'You are a careful Python engineer. Write a Python function named solve that meets this spec exactly, '
      || 'plus 4 to 6 unit tests you believe are correct, covering the edge cases in the spec. '
      || 'Each test has args_json (a JSON array of the positional args) and expected_json (the JSON-encoded return value). '
      || 'Return plain Python in code (no markdown fences, no unittest classes). Spec: ' || ?,
    model_parameters => {'temperature': 0, 'max_tokens': 1500},
    response_format => TYPE OBJECT(code STRING, self_tests ARRAY(OBJECT(args_json STRING, expected_json STRING)))) AS R
  FROM ${SCHEMA}.CODING_TASKS t WHERE t.TASK_ID = ?
), attempt AS (
  SELECT g.R:code::STRING AS CODE, g.HIDDEN_TESTS,
    ARRAY_AGG(OBJECT_CONSTRUCT('args', TRY_PARSE_JSON(f.value:args_json::STRING), 'expected', TRY_PARSE_JSON(f.value:expected_json::STRING))) AS SELF_TESTS
  FROM gen g, LATERAL FLATTEN(input => g.R:self_tests, outer => TRUE) f GROUP BY 1, 2
)
SELECT CODE, SELF_TESTS::STRING AS SELF_TESTS,
  ${SCHEMA}.RUN_TESTS(CODE, SELF_TESTS::VARIANT)::STRING AS SELF_VERDICT,
  ${SCHEMA}.RUN_TESTS(CODE, HIDDEN_TESTS)::STRING AS HIDDEN_VERDICT
FROM attempt`;
}

export type Parsed<T> = { ok: true; value: T } | { ok: false; error: string };

export function parseTry(body: unknown): Parsed<{ taskId: string; model: Builder; spec: string }> {
  const b = (body ?? {}) as { taskId?: unknown; model?: unknown; spec?: unknown };
  const taskId = typeof b.taskId === 'string' ? b.taskId : '';
  if (!TASK_RE.test(taskId)) return { ok: false, error: 'Pick a coding task.' };
  if (!BUILDERS.includes(b.model as Builder)) return { ok: false, error: 'Pick one of the three builders.' };
  const spec = typeof b.spec === 'string' ? b.spec.trim().slice(0, MAX_SPEC) : '';
  if (spec.length < 10) return { ok: false, error: 'The spec needs at least 10 characters.' };
  return { ok: true, value: { taskId, model: b.model as Builder, spec } };
}

export function parseAttemptId(body: unknown): Parsed<string> {
  const id = (body as { attemptId?: unknown })?.attemptId;
  return typeof id === 'string' && /^[0-9a-f-]{36}$/.test(id) ? { ok: true, value: id } : { ok: false, error: 'Unknown attempt.' };
}

export type Verdict = { passed: number; total: number; failures?: unknown[] };
export function decide(self: Verdict, hidden: Verdict) {
  const selfPass = self.total > 0 && self.passed === self.total;
  const hiddenPass = hidden.passed === hidden.total;
  return { selfPass, hiddenPass, falseGreen: selfPass && !hiddenPass, falseRed: hiddenPass && !selfPass, ships: hiddenPass };
}

/** Gate what-if: which rule decides shipping. */
export type GateRule = 'self' | 'hidden';
export function gateSummary(rows: { SELF_PASS: boolean; HIDDEN_PASS: boolean }[], rule: GateRule) {
  const shipped = rows.filter((r) => (rule === 'self' ? r.SELF_PASS : r.HIDDEN_PASS));
  return {
    shipped: shipped.length,
    shippedBroken: shipped.filter((r) => !r.HIDDEN_PASS).length,
    blockedCorrect: rows.filter((r) => r.HIDDEN_PASS && !(rule === 'self' ? r.SELF_PASS : r.HIDDEN_PASS)).length,
  };
}

/** The statement as it ran, with bound values inlined for the Show-me-the-code panel. */
export function fillSql(sql: string, binds: string[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => {
    const v = binds[i++] ?? '';
    const s = v.length > 160 ? v.slice(0, 160) + '…' : v;
    return `'${s.replace(/'/g, "''")}'`;
  });
}

// Ubiquitous language: RoutingRequest, TaskType, RoutePolicy, Arm, Attempt, Grade, CreditReceipt. See DOMAIN.md.
export const SCHEMA = 'COCO_DEMOS.CROSS_LAB_ROUTER';
export const TASK_TYPES = ['extraction', 'classification', 'arithmetic', 'reasoning'] as const;
export type TaskType = (typeof TASK_TYPES)[number];
export const MODELS = ['openai-gpt-5-nano', 'claude-haiku-4-5', 'claude-sonnet-4-5'] as const;
export type Model = (typeof MODELS)[number];
export const FRONTIER: Model = 'claude-sonnet-4-5';
// Mirrors table ROUTE_POLICY (the app reads the table for display; this copy is the allow-list).
export const POLICY: Record<TaskType, Model> = {
  extraction: 'openai-gpt-5-nano', classification: 'openai-gpt-5-nano', arithmetic: 'claude-haiku-4-5', reasoning: 'claude-sonnet-4-5',
};
export const LAB: Record<Model, string> = { 'openai-gpt-5-nano': 'OpenAI', 'claude-haiku-4-5': 'Anthropic', 'claude-sonnet-4-5': 'Anthropic' };
export const ARMS = ['ALWAYS_FRONTIER', 'ROUTED', 'ROUTED_LEAN'] as const;
export type Arm = (typeof ARMS)[number];
export const ROUTERS = ['classify', 'lean'] as const;
export type Router = (typeof ROUTERS)[number];
export const MAX_TEXT = 4000;
export const MAX_AI_CALLS_PER_CLICK = 3; // classify + routed answer + frontier answer

export const isArm = (v: unknown): v is Arm => typeof v === 'string' && (ARMS as readonly string[]).includes(v);
export const isModel = (v: unknown): v is Model => typeof v === 'string' && (MODELS as readonly string[]).includes(v);
export const isTaskType = (v: unknown): v is TaskType => typeof v === 'string' && (TASK_TYPES as readonly string[]).includes(v);

export function parseRoute(body: unknown): { ok: true; value: { text: string; router: Router } } | { ok: false; error: string } {
  const b = (body ?? {}) as Record<string, unknown>;
  if (typeof b.router !== 'string' || !(ROUTERS as readonly string[]).includes(b.router)) return { ok: false, error: 'Pick a router.' };
  if (typeof b.text !== 'string' || !b.text.trim()) return { ok: false, error: 'Type a request first.' };
  if (b.text.length > MAX_TEXT) return { ok: false, error: `Request is over ${MAX_TEXT} characters.` };
  return { ok: true, value: { text: b.text, router: b.router as Router } };
}

const LABELS = `[
  {'label':'extraction','description':'copy a specific value out of the given text'},
  {'label':'classification','description':'pick a label or sentiment from a fixed list'},
  {'label':'arithmetic','description':'a plain math calculation'},
  {'label':'reasoning','description':'a puzzle, trick question, counting letters, directions, or time logic'}]`;
const LEAN_PROMPT = 'Label the task type of this request. extraction = copy a value out of given text; classification = pick a label from a given list; arithmetic = plain math; reasoning = puzzle, trick question, letter counting, directions or time logic. Request: ';

export function classifySql(router: Router): string {
  if (router === 'classify') return `SELECT AI_CLASSIFY(?, ${LABELS})['labels'][0]::STRING AS TASK_TYPE`;
  return `SELECT AI_COMPLETE(model => 'openai-gpt-5-nano',
  prompt => '${LEAN_PROMPT}' || ?,
  response_format => {'type':'json','schema':{'type':'object','properties':{'t':{'type':'string','enum':['extraction','classification','arithmetic','reasoning']}},'required':['t']}}):t::STRING AS TASK_TYPE`;
}

export function answerSql(model: Model): string {
  if (!isModel(model)) throw new Error('model not allowed');
  const params = model === 'openai-gpt-5-nano' ? '' : `\n  model_parameters => {'temperature': 0, 'max_tokens': 40},`;
  return `SELECT AI_COMPLETE(model => '${model}',
  prompt => ?,${params}
  show_details => TRUE) AS RESP`;
}

export const SCOREBOARD_SQL = `SELECT s.ARM, s.ATTEMPTS, s.PASSED, s.PASS_RATE, s.INPUT_TOKENS, s.OUTPUT_TOKENS,
       r.BILLED_CREDITS, r.ROUTER_CREDITS, r.ANSWER_CREDITS
FROM ${SCHEMA}.ARM_SCOREBOARD s
LEFT JOIN ${SCHEMA}.ARM_CREDIT_RECEIPT r ON r.ARM = s.ARM
ORDER BY s.ARM`;

export const ATTEMPTS_SQL = `SELECT REQUEST_ID, EXPECTED_TYPE, ROUTED_TYPE, MODEL, ANSWER, EXPECTED_ANSWER, PASSED
FROM ${SCHEMA}.GRADED_ATTEMPT
WHERE ARM = ?
ORDER BY REQUEST_ID`;

export function fillSql(sql: string, binds: (string | number)[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => {
    const v = binds[i++];
    return typeof v === 'number' ? String(v) : `'${String(v).replace(/'/g, "''").slice(0, 300)}'`;
  });
}

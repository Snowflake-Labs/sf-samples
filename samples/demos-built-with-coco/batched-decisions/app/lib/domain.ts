// Domain terms from DOMAIN.md: ticket -> decision questions -> decisions (per-question or batched) -> policy rules -> queue.
export const SCHEMA = 'COCO_DEMOS.BATCHED_DECISIONS';
export const KEYS = ['refund', 'legal', 'security', 'outage', 'human', 'cancel', 'angry', 'billing_error'] as const;
export type Key = (typeof KEYS)[number];
export const QUESTIONS: Record<Key, string> = {
  refund: 'Does the customer ask for a refund or chargeback?',
  legal: 'Does the customer threaten legal action or mention a lawyer?',
  security: 'Does the customer report a security problem such as a hacked account, leaked credentials or a suspicious login?',
  outage: 'Does the customer report that the service is down or unavailable right now?',
  human: 'Does the customer explicitly ask to talk to a human?',
  cancel: 'Does the customer say they will cancel or leave?',
  angry: 'Is the customer angry or hostile?',
  billing_error: 'Does the customer report being charged incorrectly, such as a double charge or wrong amount?',
};
export const MAX_TEXT = 4000;
export const MAX_PER_QUESTION = 4; // per click: at most 4 AI_FILTER calls (cap is 5)
export const RULE_IDS = ['R1', 'R2', 'R3', 'R4', 'R5', 'R6', 'R7'] as const;
export type Rule = { RULE_ID: string; PRIORITY: number; QUESTION_KEY: string; QUEUE: string; ENABLED: boolean };
export type Decisions = Partial<Record<Key, boolean>>;

export const SCOREBOARD_SQL = `SELECT APPROACH, CORRECT, TOTAL, MISSED, FALSE_ALARMS, AI_CALLS, ELAPSED_S FROM ${SCHEMA}.DECISION_SCOREBOARD ORDER BY AI_CALLS DESC`;
export const TICKETS_SQL = `SELECT t.TICKET_ID, t.CUSTOMER_TIER, t.BODY,
  (SELECT OBJECT_AGG(QUESTION_KEY, ANSWER::VARIANT) FROM ${SCHEMA}.GOLD_ANSWERS g WHERE g.TICKET_ID = t.TICKET_ID)::STRING AS GOLD,
  (SELECT OBJECT_AGG(QUESTION_KEY, ANSWER::VARIANT) FROM ${SCHEMA}.SINGLE_DECISIONS s WHERE s.TICKET_ID = t.TICKET_ID)::STRING AS PER_QUESTION,
  c.RESPONSE::STRING AS BATCHED, c.PROMPT_TOKENS, c.COMPLETION_TOKENS, r.QUEUE, r.RULE_ID
FROM ${SCHEMA}.TICKETS t JOIN ${SCHEMA}.BATCHED_CALLS c USING (TICKET_ID) JOIN ${SCHEMA}.ROUTED_TICKETS r USING (TICKET_ID) ORDER BY t.TICKET_ID`;
export const RULES_SQL = `SELECT RULE_ID, PRIORITY, QUESTION_KEY, QUEUE, ENABLED FROM ${SCHEMA}.POLICY_RULES ORDER BY PRIORITY`;
export const TOGGLE_SQL = `UPDATE ${SCHEMA}.POLICY_RULES SET ENABLED = ? WHERE RULE_ID = ?`;
export const RESET_SQL = `UPDATE ${SCHEMA}.POLICY_RULES SET ENABLED = TRUE`;
export const REFRESH_SQL = `ALTER DYNAMIC TABLE ${SCHEMA}.ROUTED_TICKETS REFRESH`;

export function batchedSql(): string {
  const qlist = KEYS.map((k) => `${k}: ${QUESTIONS[k]}`).join('\\n');
  const props = KEYS.map((k) => `'${k}':{'type':'boolean'}`).join(',');
  return `SELECT AI_COMPLETE(
  model => 'claude-haiku-4-5',
  prompt => 'Answer every question about this support ticket with true or false. Judge only what the ticket says.\\nQuestions:\\n${qlist}\\n\\nTicket: ' || ?,
  model_parameters => {'temperature': 0, 'max_tokens': 200},
  response_format => {'type':'json','schema':{'type':'object','properties':{${props}},'required':[${KEYS.map((k) => `'${k}'`).join(',')}]}},
  show_details => TRUE) AS D,
  D:structured_output[0]:raw_message::STRING AS R, D:usage:prompt_tokens::INT AS PT, D:usage:completion_tokens::INT AS CT`;
}
/** One AI_FILTER per picked question; keys are allow-listed so they can be literals. */
export function perQuestionSql(keys: Key[]): string {
  return `SELECT ${keys.map((k) => `AI_FILTER(PROMPT('Support ticket: {0}\\nQuestion: {1}', ?, '${QUESTIONS[k].replace(/'/g, "''")}')) AS "${k}"`).join(',\n  ')}`;
}

export type Parsed<T> = { ok: true; value: T } | { ok: false; error: string };
export function parseTry(body: unknown): Parsed<{ text: string; mode: 'batched' | 'per_question'; keys: Key[] }> {
  const b = (body ?? {}) as { text?: unknown; mode?: unknown; keys?: unknown };
  const text = typeof b.text === 'string' ? b.text.trim().slice(0, MAX_TEXT) : '';
  if (text.length < 10) return { ok: false, error: 'Type a ticket of at least 10 characters.' };
  if (b.mode !== 'batched' && b.mode !== 'per_question') return { ok: false, error: 'Pick batched or per-question.' };
  let keys: Key[] = [];
  if (b.mode === 'per_question') {
    if (!Array.isArray(b.keys) || b.keys.length === 0 || !b.keys.every((k) => KEYS.includes(k as Key))) return { ok: false, error: 'Pick up to 4 known questions.' };
    keys = [...new Set(b.keys as Key[])].slice(0, MAX_PER_QUESTION);
  }
  return { ok: true, value: { text, mode: b.mode, keys } };
}
export function parsePolicy(body: unknown): Parsed<{ reset: true } | { ruleId: string; enabled: boolean }> {
  const b = (body ?? {}) as { ruleId?: unknown; enabled?: unknown; reset?: unknown };
  if (b.reset === true) return { ok: true, value: { reset: true } };
  if (!RULE_IDS.includes(b.ruleId as (typeof RULE_IDS)[number]) || typeof b.enabled !== 'boolean') return { ok: false, error: 'Unknown policy rule.' };
  return { ok: true, value: { ruleId: b.ruleId as string, enabled: b.enabled } };
}

/** The policy layer, same logic as the ROUTED_TICKETS dynamic table. */
export function routeFor(d: Decisions, rules: Rule[]) {
  const hit = [...rules].sort((a, b) => a.PRIORITY - b.PRIORITY).find((r) => r.ENABLED && d[r.QUESTION_KEY as Key] === true);
  return { queue: hit?.QUEUE ?? 'GENERAL', ruleId: hit?.RULE_ID ?? null };
}

export function fillSql(sql: string, binds: unknown[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => { const v = String(binds[i++] ?? ''); const s = v.length > 160 ? v.slice(0, 160) + '…' : v; return typeof binds[i - 1] === 'boolean' ? v.toUpperCase() : `'${s.replace(/'/g, "''")}'`; });
}

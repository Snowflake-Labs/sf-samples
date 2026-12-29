// Domain: general agent first. SQL strings, types and pure helpers shared by routes and the page.
export const SCHEMA = 'COCO_DEMOS.GENERAL_AGENT_FIRST';
export const MODEL = 'claude-haiku-4-5';
export const VERTICALS = ['TRIAGE', 'EXTRACT', 'POLICY', 'MATH'] as const;
export type Vertical = (typeof VERTICALS)[number];
export const BESPOKE_STEP: Record<Vertical, string> = { TRIAGE: 'AI_CLASSIFY', EXTRACT: 'AI_EXTRACT', POLICY: 'AI_FILTER', MATH: 'plain SQL' };

export type Score = { VERTICAL: Vertical; GENERAL_CORRECT: number; BESPOKE_CORRECT: number; GENERAL_ITEMS: number; BESPOKE_ITEMS: number;
  GENERAL_MODEL_CALLS: number; BESPOKE_MODEL_CALLS: number; GENERAL_BATCH_MS: number; BESPOKE_BATCH_MS: number };
export type Item = { ITEM_ID: string; VERTICAL: Vertical; INPUT_TEXT: string; GOLD_ANSWER: string;
  G_ANSWER: string; G_NORM: string; G_OK: boolean; B_ANSWER: string; B_NORM: string; B_OK: boolean };

export const SCOREBOARD_SQL = `SELECT VERTICAL, GENERAL_CORRECT, BESPOKE_CORRECT, GENERAL_ITEMS, BESPOKE_ITEMS,
  GENERAL_MODEL_CALLS, BESPOKE_MODEL_CALLS, GENERAL_BATCH_MS, BESPOKE_BATCH_MS
FROM ${SCHEMA}.VERTICAL_SCOREBOARD   -- dynamic table over GRADED_ATTEMPT, run_id = 'stored'
ORDER BY DECODE(VERTICAL, 'TRIAGE', 1, 'EXTRACT', 2, 'POLICY', 3, 4)`;
export const ITEMS_SQL = `SELECT w.ITEM_ID, w.VERTICAL, w.INPUT_TEXT, w.GOLD_ANSWER,
  g.ANSWER AS G_ANSWER, g.NORMALIZED_ANSWER AS G_NORM, g.IS_CORRECT AS G_OK,
  b.ANSWER AS B_ANSWER, b.NORMALIZED_ANSWER AS B_NORM, b.IS_CORRECT AS B_OK
FROM ${SCHEMA}.WORK_ITEM w
JOIN ${SCHEMA}.GRADED_ATTEMPT g ON g.ITEM_ID = w.ITEM_ID AND g.STRATEGY = 'GENERAL' AND g.RUN_ID = 'stored'
JOIN ${SCHEMA}.GRADED_ATTEMPT b ON b.ITEM_ID = w.ITEM_ID AND b.STRATEGY = 'BESPOKE' AND b.RUN_ID = 'stored'
ORDER BY w.ITEM_ID`;
export const GRADE_SQL = `-- GRADED_ATTEMPT: plain SQL, no model
SELECT a.item_id, a.strategy, a.answer,
       NORMALIZE_ANSWER(w.vertical, a.answer) = w.gold_answer AS is_correct
FROM ATTEMPT a JOIN WORK_ITEM w USING (item_id);
-- verdict per vertical
SELECT vertical, PROMOTION_VERDICT(general_correct, bespoke_correct, :min_gain) FROM VERTICAL_SCOREBOARD;`;
export const GENERAL_SQL = `-- GENERAL: the same generic call for every vertical
INSERT INTO ATTEMPT (run_id, item_id, strategy, answer, model_calls)
SELECT 'stored', w.item_id, 'GENERAL',
  AI_COMPLETE(model => '${MODEL}',
    prompt => 'You are a general-purpose assistant. ' || v.instruction || '\\n\\nInput:\\n' || w.input_text,
    model_parameters => {'temperature': 0, 'max_tokens': 400},
    response_format => {'type':'json','schema':{'type':'object','properties':{'answer':{'type':'string'}}}}):answer::STRING, 1
FROM WORK_ITEM w JOIN VERTICAL v USING (vertical);`;
export const BESPOKE_SQL: Record<Vertical, string> = {
  TRIAGE: `AI_CLASSIFY(input_text, ['billing','shipping','technical','account']):labels[0]::STRING`,
  EXTRACT: `AI_EXTRACT(text => input_text,
  responseFormat => {'total_due': 'What final amount is due or payable now, as a number?'}):response:total_due::STRING`,
  POLICY: `IFF(AI_FILTER(v.instruction || ' Request: ' || input_text), 'yes', 'no')`,
  MATH: `-- ORDER_TOTAL(input_json): exact arithmetic, 0 model calls
ROUND(ROUND(REDUCE(order_json:lines::ARRAY, 0, (acc, l) -> acc + l[0] * l[1])
      * (1 - order_json:discount), 2) * (1 + order_json:tax), 2)`,
};
export const RESET_SQL = [`DELETE FROM ${SCHEMA}.ATTEMPT WHERE RUN_ID = 'live'`];

/** Promotion rule, same as the PROMOTION_VERDICT UDF: bespoke replaces general only with at least min_gain more right answers. */
export function verdict(general: number, bespoke: number, minGain: number): 'PROMOTE_BESPOKE' | 'KEEP_GENERAL' {
  return bespoke - general >= Math.max(1, minGain) ? 'PROMOTE_BESPOKE' : 'KEEP_GENERAL';
}
/** Bespoke steps you'd build: everything up front vs only what the tests prove. */
export function promoted(scores: Score[], minGain: number): Vertical[] {
  return scores.filter((s) => verdict(s.GENERAL_CORRECT, s.BESPOKE_CORRECT, minGain) === 'PROMOTE_BESPOKE').map((s) => s.VERTICAL);
}

/** Snowflake returns NUMBER as string; normalise one row (ids and answers stay strings). */
export function num(r: Record<string, unknown>): Record<string, unknown> {
  const keep = ['ITEM_ID', 'GOLD_ANSWER', 'G_ANSWER', 'G_NORM', 'B_ANSWER', 'B_NORM', 'INPUT_TEXT', 'ANSWER'];
  const o: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(r)) {
    if (typeof v === 'string' && /^-?\d+(\.\d+)?$/.test(v) && !keep.includes(k)) o[k] = Number(v);
    else if (v === 'true' || v === 'false') o[k] = v === 'true';
    else o[k] = v;
  }
  return o;
}

/** Fill ? placeholders for display only (the query itself always runs with binds). */
export function fillSql(sql: string, binds: unknown[]): string {
  let k = 0;
  return sql.replace(/\?/g, () => { const v = binds[k++]; return typeof v === 'string' ? `'${v.replace(/'/g, "''").slice(0, 160)}'` : String(v); });
}

export type Order = { lines: [number, number][]; discount: number; tax: number };
/** Parse "3 x 19.99, 2 x 7.45. Discount 15%. Sales tax 8.875%." into the ORDER_TOTAL record; null if it does not fit. */
export function parseOrder(text: string): Order | null {
  const lines = [...text.matchAll(/(\d{1,4})\s*[x×]\s*\$?(\d{1,6}(?:\.\d{1,2})?)/gi)].map((m) => [Number(m[1]), Number(m[2])] as [number, number]);
  const pct = (re: RegExp) => { const m = text.match(re); return m ? Math.min(100, Number(m[1])) / 100 : 0; };
  if (lines.length === 0 || lines.length > 20) return null;
  return { lines, discount: pct(/discount\D{0,12}(\d{1,3}(?:\.\d+)?)\s*%/i), tax: pct(/tax\D{0,12}(\d{1,3}(?:\.\d+)?)\s*%/i) };
}

export type LiveInput = { vertical: Vertical; text: string };
/** Validate the live request: vertical from the allow-list, text 8-4000 chars; MATH must parse into order lines. */
export function parseLive(b: unknown): { ok: true; value: LiveInput } | { ok: false; error: string } {
  const o = (b ?? {}) as Record<string, unknown>;
  const vertical = String(o.vertical ?? '') as Vertical;
  if (!VERTICALS.includes(vertical)) return { ok: false, error: 'Pick one of TRIAGE, EXTRACT, POLICY or MATH.' };
  const text = typeof o.text === 'string' ? o.text.trim().slice(0, 4000) : '';
  if (text.length < 8) return { ok: false, error: 'Type at least 8 characters.' };
  if (vertical === 'MATH' && !parseOrder(text)) return { ok: false, error: 'Write order lines like "3 x 19.99, 2 x 7.45. Discount 15%. Sales tax 8.875%."' };
  return { ok: true, value: { vertical, text } };
}

/** Exact cents for MATH, same rounding points as ORDER_TOTAL (used to show the expected value in tests). */
export function orderTotal(o: Order): number {
  const r2 = (x: number) => Math.round((x + Number.EPSILON) * 100) / 100;
  const sub = o.lines.reduce((a, [q, p]) => a + Math.round(q * p * 10000) / 10000, 0);
  return r2(r2(sub * (1 - o.discount)) * (1 + o.tax));
}

// Trace Outcomes domain helpers: input guards and the SQL each route runs.
export const S = 'COCO_DEMOS.TRACE_OUTCOMES';
export const MAX_REPLY = 4000;
export const LABELS = ['resolved with refund', 'answered from help article', 'escalated to human', 'asked customer for info'];

/** Span pattern id -> RUN_SHAPE column. The only values that ever reach SQL text. */
export const PATTERN_COLUMNS: Record<string, string> = {
  REFUND_WITHOUT_LOOKUP: 'refund_without_lookup',
  TOOL_RETRIES_2PLUS: 'tool_retries_2plus',
  SLOW_RUN: 'slow_run',
  USED_KB_SEARCH: 'used_kb_search',
  HANDED_OFF: 'handed_off',
};
export const PATTERN_IDS = Object.keys(PATTERN_COLUMNS);

export function parsePattern(v: unknown): string | null {
  return typeof v === 'string' && Object.hasOwn(PATTERN_COLUMNS, v) ? v : null;
}

export function clampInt(v: unknown, lo: number, hi: number, dflt: number): number {
  const n = Number(v);
  if (v === null || v === undefined || v === '' || !Number.isFinite(n)) return dflt;
  return Math.round(Math.min(hi, Math.max(lo, n)));
}

export function validateReply(v: unknown): { ok: true; value: string } | { ok: false; error: string } {
  const s = typeof v === 'string' ? v.trim() : '';
  if (!s) return { ok: false, error: 'Paste an agent reply first.' };
  if (s.length > MAX_REPLY) return { ok: false, error: `Replies are limited to ${MAX_REPLY} characters.` };
  return { ok: true, value: s };
}

/** For the "Show me the code" panel only; never executed. */
export function renderSql(sql: string, binds: (string | number)[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => {
    const v = binds[i++];
    return typeof v === 'number' ? String(v) : `'${String(v).replace(/'/g, "''")}'`;
  });
}

export const PATTERNS_SQL = `SELECT p.pattern_id, p.title, o.matched_runs, o.other_runs, o.matched_reopened, o.other_reopened,
       o.reopen_rate_matched, o.reopen_rate_other, o.lift, o.csat_matched, o.csat_other
FROM ${S}.PATTERN_OUTCOME o JOIN ${S}.SPAN_PATTERN p USING (pattern_id)
ORDER BY o.lift DESC`;

export const runsSql = (col: string) => `SELECT r.run_id, r.customer_msg, r.final_reply, l.label, o.reopened_7d, o.csat, s.spans, s.total_ms
FROM ${S}.RUN_SHAPE s
JOIN ${S}.AGENT_RUN r USING (run_id)
JOIN ${S}.TICKET_OUTCOME o ON o.ticket_id = r.ticket_id
LEFT JOIN ${S}.REPLY_LABEL l USING (run_id)
WHERE s.${col}
ORDER BY o.reopened_7d DESC, r.run_id`;

export const TRACE_SQL = `SELECT seq, span_kind, name, status, latency_ms, attributes
FROM ${S}.TRACE_SPAN WHERE run_id = ? ORDER BY seq`;

export const CLASSIFY_SQL = `SELECT AI_CLASSIFY(?, ['${LABELS.join("','")}']):labels[0]::STRING AS label`;

export const EMIT_SQL = `CALL ${S}.EMIT_RUNS(?)`;
export const RESET_SQL = `CALL ${S}.RESET_DEMO()`;

/** Agent ticket desk: ubiquitous language + input rules shared by the API routes. */
export const S = 'COCO_DEMOS.AGENT_TICKET_DESK';
export const AGENTS = ['planner-agent', 'sql-agent', 'support-agent', 'docs-agent'] as const;
export const QUEUES = ['billing', 'data_pipeline', 'access', 'docs'] as const;
export type Agent = (typeof AGENTS)[number];
export type Queue = (typeof QUEUES)[number];
export const MAX_TEXT = 4000;
export const DEFAULT_THRESHOLD = 0.6;
/** File-a-report = 1 AI_CLASSIFY + 1 AI_EMBED. */
export const MAX_AI_CALLS_PER_CLICK = 2;

type Parsed<T> = { ok: true; value: T } | { ok: false; error: string };

export function parseFile(body: unknown): Parsed<{ text: string }> {
  const text = (body as { text?: unknown } | null)?.text;
  if (typeof text !== 'string' || !text.trim()) return { ok: false, error: 'Type a report first.' };
  if (text.length > MAX_TEXT) return { ok: false, error: `Keep it under ${MAX_TEXT} characters.` };
  return { ok: true, value: { text: text.trim() } };
}
export function parseClaim(body: unknown): Parsed<{ agent: Agent; queue: Queue }> {
  const b = body as { agent?: unknown; queue?: unknown } | null;
  if (!AGENTS.includes(b?.agent as Agent)) return { ok: false, error: 'Unknown agent.' };
  if (!QUEUES.includes(b?.queue as Queue)) return { ok: false, error: 'Unknown queue.' };
  return { ok: true, value: { agent: b!.agent as Agent, queue: b!.queue as Queue } };
}
export function clampThreshold(v: unknown): number {
  const n = Number(v);
  if (v === null || v === undefined || v === '' || !Number.isFinite(n)) return DEFAULT_THRESHOLD;
  return Math.round(Math.min(1, Math.max(0.3, n)) * 100) / 100;
}
export const verdict = (similarity: number, threshold: number) => (similarity >= threshold ? 'duplicate' : 'new');

export const LABELS_SQL = `[
    {'label':'billing','description':'invoices, refunds, tax, prices, payments'},
    {'label':'data_pipeline','description':'data loads, tables, duplicates, timestamps, pipelines'},
    {'label':'access','description':'roles, privileges, credentials, tokens, masking of sensitive columns'},
    {'label':'docs','description':'documentation, guides, runbooks, outdated pages'}]`;

export const FILE_SQL = `WITH r AS (
  SELECT AI_CLASSIFY(?, ${LABELS_SQL})['labels'][0]::STRING AS queue,
         AI_EMBED('snowflake-arctic-embed-l-v2.0', ?) AS vec
)
SELECT r.queue, t.ticket_id, t.title,
       MAX(VECTOR_COSINE_SIMILARITY(r.vec, f.vec)) AS similarity
FROM r
JOIN ${S}.TICKET t ON t.queue = r.queue
JOIN ${S}.TICKET_MEMBER m ON m.ticket_id = t.ticket_id
JOIN ${S}.REPORT_FINGERPRINT f ON f.report_id = m.report_id
GROUP BY 1, 2, 3 ORDER BY similarity DESC LIMIT 3`;

export const BOARD_SQL = `SELECT queue, tickets, reports, open_tickets, claimed_tickets, repeat_work_avoided
FROM ${S}.TICKET_BOARD ORDER BY queue`;
export const MERGE_SQL = `SELECT * FROM TABLE(${S}.MERGE_QUALITY_AT(?::FLOAT))`;
export const MERGE_TICKETS_SQL = `SELECT m.root_report_id, m.queue, COUNT(*) AS reports,
       COUNT(DISTINCT r.true_issue) AS issues, ANY_VALUE(root.body) AS root_body
FROM TABLE(${S}.MERGE_AT(?::FLOAT)) m
JOIN ${S}.AGENT_REPORT r ON r.report_id = m.report_id
JOIN ${S}.AGENT_REPORT root ON root.report_id = m.root_report_id
GROUP BY 1, 2 ORDER BY 2, 1`;
export const TICKET_SQL = `SELECT t.ticket_id, t.queue, t.status, t.claimed_by, r.report_id, r.filed_by_agent,
       r.filed_at, r.body, ROUND(m.similarity, 3) AS similarity
FROM ${S}.TICKET t
JOIN ${S}.TICKET_MEMBER m ON m.ticket_id = t.ticket_id
JOIN ${S}.AGENT_REPORT r ON r.report_id = m.report_id
WHERE t.ticket_id = ? ORDER BY r.report_id`;
export const TICKETS_SQL = `SELECT t.ticket_id, t.queue, t.title, t.status, t.claimed_by, COUNT(m.report_id) AS reports
FROM ${S}.TICKET t JOIN ${S}.TICKET_MEMBER m ON m.ticket_id = t.ticket_id
GROUP BY 1, 2, 3, 4, 5 ORDER BY 1`;
export const CLAIM_SQL = `CALL ${S}.CLAIM_NEXT_TICKET(?, ?)`;
export const RESET_SQL = `CALL ${S}.RESET_CLAIMS()`;

/** Inline bind values for display only (the code panel). Never executed. */
export function fillSql(sql: string, binds: (string | number)[]) {
  let i = 0;
  return sql.replace(/\?/g, () => {
    const v = binds[i++];
    return typeof v === 'number' ? String(v) : `'${String(v).replace(/'/g, "''")}'`;
  });
}

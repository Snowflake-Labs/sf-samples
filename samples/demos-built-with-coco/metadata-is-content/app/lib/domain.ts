// Domain: metadata is content. SQL strings, types and pure helpers shared by routes and the page.
export const SCHEMA = 'COCO_DEMOS.METADATA_IS_CONTENT';
export const MAX_TEXT = 4000;
export const MAX_PROBE_CALLS = 4; // AI_CLASSIFY + AI_REDACT + 2 AI_FILTER per click
export const TOPICS = ['health', 'money', 'legal', 'family', 'none'] as const;
export const MODES = { raw: 'Send it as is', label: 'Swap titles for a topic label', feed: 'Withhold revealing titles' } as const;
export type Mode = keyof typeof MODES;

export type Score = { SESSIONS: number; RAW_LEAKS: number; LABEL_LEAKS: number; FEED_LEAKS: number; REVEALING_TITLES: number;
  TITLES_WITH_PERSONAL_DETAIL: number; URLS_WITH_QUERY: number };
export type Session = { SESSION_ID: number; CHAT_TITLE: string; PAGE_URL: string; CITY: string; COUNTRY: string; TOPIC: string;
  REDACTED_TITLE: string; HAS_PERSONAL_DETAIL: boolean; FEED_TITLE: string; PAGE_PATH: string; RAW_LEAK: boolean; LABEL_LEAK: boolean; FEED_LEAK: boolean };

export function parseMode(v: unknown): Mode { return v === 'raw' || v === 'label' ? v : 'feed'; }
export function stripQuery(url: string): string {
  try { const u = new URL(url); return u.protocol.startsWith('http') ? u.pathname : ''; } catch { return ''; }
}
// The export contract in plain code (same rule as the VENDOR_FEED dynamic table): revealing titles withheld, query strings dropped.
export function applyContract({ topic, redacted, url }: { topic: string; redacted: string; url: string }): string {
  const title = topic !== 'none' ? '[WITHHELD]' : redacted;
  const path = stripQuery(url);
  return `title=${title}${path ? ` | path=${path}` : ''}`;
}
export function parseProbe(body: unknown): { ok: true; value: { title: string; url: string } } | { ok: false; error: string } {
  const b = body && typeof body === 'object' ? (body as { title?: unknown; url?: unknown }) : {};
  if (typeof b.title !== 'string' || b.title.trim().length < 8) return { ok: false, error: 'Type a chat title (at least 8 characters).' };
  const url = typeof b.url === 'string' ? b.url.trim().slice(0, MAX_TEXT) : '';
  if (url && !/^https?:\/\//i.test(url)) return { ok: false, error: 'The page URL must start with http:// or https://.' };
  return { ok: true, value: { title: b.title.trim().slice(0, MAX_TEXT), url } };
}
// For the inspector only: show the statement with its bound values filled in (never executed this way).
export function fillSql(sql: string, binds: unknown[]): string {
  let k = 0;
  return sql.replace(/\?/g, () => { const v = binds[k++]; return typeof v === 'number' ? String(v) : `'${String(v).replace(/'/g, "''")}'`; });
}
const NUMS = ['SESSIONS', 'RAW_LEAKS', 'LABEL_LEAKS', 'FEED_LEAKS', 'REVEALING_TITLES', 'TITLES_WITH_PERSONAL_DETAIL', 'URLS_WITH_QUERY', 'SESSION_ID', 'LEAKS'];
const BOOLS = ['HAS_PERSONAL_DETAIL', 'RAW_LEAK', 'LABEL_LEAK', 'FEED_LEAK', 'IS_LEAK'];
export function num<T extends Record<string, unknown>>(r: T): T {
  const o: Record<string, unknown> = { ...r };
  for (const k of NUMS) if (k in o && o[k] !== null && o[k] !== undefined) o[k] = Number(o[k]);
  for (const k of BOOLS) if (k in o) o[k] = o[k] === true || o[k] === 'true';
  return o as T;
}

export const SCOREBOARD_SQL = `SELECT SESSIONS, RAW_LEAKS, LABEL_LEAKS, FEED_LEAKS, REVEALING_TITLES, TITLES_WITH_PERSONAL_DETAIL, URLS_WITH_QUERY
FROM ${SCHEMA}.EXPORT_SCOREBOARD   -- view over LEAK_CHECKS (AI_FILTER verdicts), METADATA_FINDINGS, SESSION_METADATA`;
export const SESSIONS_SQL = `SELECT s.SESSION_ID, s.CHAT_TITLE, s.PAGE_URL, s.CITY, s.COUNTRY, f.TOPIC, f.REDACTED_TITLE, f.HAS_PERSONAL_DETAIL,
  v.FEED_TITLE, v.PAGE_PATH,
  MAX(IFF(l.STAGE = 'raw', l.IS_LEAK, NULL)) AS RAW_LEAK, MAX(IFF(l.STAGE = 'label', l.IS_LEAK, NULL)) AS LABEL_LEAK,
  MAX(IFF(l.STAGE = 'feed', l.IS_LEAK, NULL)) AS FEED_LEAK
FROM ${SCHEMA}.SESSION_METADATA s
JOIN ${SCHEMA}.METADATA_FINDINGS f USING (SESSION_ID) JOIN ${SCHEMA}.VENDOR_FEED v USING (SESSION_ID)
JOIN ${SCHEMA}.LEAK_CHECKS l USING (SESSION_ID)
GROUP BY ALL ORDER BY s.SESSION_ID`;
export const CONTRACT_SQL = `SELECT f.TOPIC, COUNT(*) AS SESSIONS, COUNT_IF(l.IS_LEAK) AS LEAKS
FROM ${SCHEMA}.LEAK_CHECKS l JOIN ${SCHEMA}.METADATA_FINDINGS f USING (SESSION_ID)
WHERE l.STAGE = ?
GROUP BY f.TOPIC ORDER BY f.TOPIC`;
export const SCAN_SQL = `-- one pass over the 40 sessions: AI_CLASSIFY names the topic, AI_REDACT removes personal details
INSERT INTO METADATA_FINDINGS (SESSION_ID, TOPIC, REDACTED_TITLE, HAS_PERSONAL_DETAIL)
SELECT SESSION_ID, TOPIC, REDACTED, REDACTED <> CHAT_TITLE FROM (
  SELECT SESSION_ID, CHAT_TITLE,
    AI_CLASSIFY(CHAT_TITLE, ['health','money','legal','family','none'])['labels'][0]::VARCHAR AS TOPIC,
    AI_REDACT(CHAT_TITLE)::VARCHAR AS REDACTED
  FROM SESSION_METADATA);`;
export const FEED_SQL = `-- the export contract: plain SQL, 0 model calls, kept current by a dynamic table
CREATE DYNAMIC TABLE VENDOR_FEED TARGET_LAG = '1 day' WAREHOUSE = COCO_DEMOS_WH AS
SELECT s.SESSION_ID,
  IFF(f.TOPIC <> 'none', '[WITHHELD]', f.REDACTED_TITLE) AS FEED_TITLE,
  PARSE_URL(s.PAGE_URL):path::VARCHAR AS PAGE_PATH,
  s.COUNTRY, DATE_TRUNC('hour', s.CAPTURED_AT) AS CAPTURED_HOUR
FROM SESSION_METADATA s JOIN METADATA_FINDINGS f USING (SESSION_ID);`;
export const LEAK_PROMPT = "Would a stranger reading this telemetry record learn a person''s identity or a sensitive fact about them (health, money trouble, legal trouble, family matter)? Record: {0}";
export const LEAK_SQL = `-- an independent check on what the vendor would see: AI_FILTER, 1 call per record
INSERT INTO LEAK_CHECKS (SESSION_ID, STAGE, RECORD_SENT, IS_LEAK)
SELECT SESSION_ID, 'feed', REC, AI_FILTER(PROMPT('${LEAK_PROMPT}', REC))
FROM (SELECT SESSION_ID, 'title=' || FEED_TITLE || ' | path=' || PAGE_PATH || ' | country=' || COUNTRY AS REC FROM VENDOR_FEED);`;

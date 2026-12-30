// Domain: blocked semantic join (entity resolution). SQL strings, types and pure helpers shared by routes and the page.
export const SCHEMA = 'COCO_DEMOS.BLOCKED_ENTITY_MATCH';
export const EMBED_MODEL = 'snowflake-arctic-embed-l-v2.0';
export const MAX_PROBE_CALLS = 4; // 1 AI_EMBED + 3 AI_FILTER per click
export const MAX_TEXT = 4000;
export const DEFAULT_THRESHOLD = 0.65;

export type Score = { APPROACH: string; LABEL: string; AI_CALLS: number; CALLED_SAME: number | null; FALSE_MERGES: number | null;
  MISSED: number | null; PRECISION: number | null; RECALL: number | null; GOLD: number };
export type Pair = { A_ID: string; B_ID: string; A_NAME: string; B_NAME: string; A_TEXT: string; B_TEXT: string;
  SIMILARITY: number; BEST_RANK: number; IS_MATCH: boolean; GOLD: boolean };

export const pairsNaive = (n: number) => (n * (n - 1)) / 2;
export function clampThreshold(v: unknown): number {
  const x = Number(v);
  if (v === null || v === undefined || v === '' || !Number.isFinite(x)) return DEFAULT_THRESHOLD;
  return Math.round(Math.min(0.95, Math.max(0.5, x)) * 100) / 100;
}
export function blockingStats(pairs: Pick<Pair, 'BEST_RANK' | 'GOLD'>[], k: number) {
  const kept = pairs.filter((p) => Number(p.BEST_RANK) <= k);
  return { candidates: kept.length, goldCovered: kept.filter((p) => p.GOLD).length };
}
export function parseProbe(body: unknown): { ok: true; value: { text: string } } | { ok: false; error: string } {
  const t = body && typeof body === 'object' ? (body as { text?: unknown }).text : undefined;
  if (typeof t !== 'string' || t.trim().length < 8) return { ok: false, error: 'Type a company record (at least 8 characters).' };
  return { ok: true, value: { text: t.trim().slice(0, MAX_TEXT) } };
}
// For the inspector only: show the statement with its bound values filled in (never executed this way).
export function fillSql(sql: string, binds: unknown[]): string {
  let k = 0;
  return sql.replace(/\?/g, () => { const v = binds[k++]; return typeof v === 'number' ? String(v) : `'${String(v).replace(/'/g, "''")}'`; });
}
const NUMS = ['AI_CALLS', 'CALLED_SAME', 'FALSE_MERGES', 'MISSED', 'PRECISION', 'RECALL', 'GOLD', 'SIMILARITY', 'BEST_RANK', 'CALLED', 'TP', 'PAIRS'];
export function num<T extends Record<string, unknown>>(r: T): T {
  const o: Record<string, unknown> = { ...r };
  for (const k of NUMS) if (k in o && o[k] !== null && o[k] !== undefined) o[k] = Number(o[k]);
  return o as T;
}

export const SCOREBOARD_SQL = `SELECT APPROACH, LABEL, AI_CALLS, CALLED_SAME, FALSE_MERGES, MISSED, PRECISION, RECALL, GOLD
FROM ${SCHEMA}.MATCH_SCOREBOARD   -- dynamic table over MATCH_DECISION, PAIR_SIMILARITY, GOLD_PAIR
ORDER BY DECODE(APPROACH, 'naive_all_pairs', 1, 'embedding_threshold', 2, 3)`;
export const PAIRS_SQL = `SELECT d.A_ID, d.B_ID, a.NAME AS A_NAME, b.NAME AS B_NAME, a.RECORD_TEXT AS A_TEXT, b.RECORD_TEXT AS B_TEXT,
  d.SIMILARITY, d.BEST_RANK, d.IS_MATCH, a.ENTITY_ID = b.ENTITY_ID AS GOLD
FROM ${SCHEMA}.MATCH_DECISION d
JOIN ${SCHEMA}.PARTY_RECORD a ON a.RECORD_ID = d.A_ID JOIN ${SCHEMA}.PARTY_RECORD b ON b.RECORD_ID = d.B_ID
ORDER BY d.SIMILARITY DESC`;
export const THRESHOLD_SQL = `SELECT COUNT_IF(p.SIMILARITY >= ?) AS CALLED, COUNT_IF(p.SIMILARITY >= ? AND g.A_ID IS NOT NULL) AS TP,
  (SELECT COUNT(*) FROM ${SCHEMA}.GOLD_PAIR) AS GOLD
FROM ${SCHEMA}.PAIR_SIMILARITY p LEFT JOIN ${SCHEMA}.GOLD_PAIR g USING (A_ID, B_ID)`;
export const BLOCK_SQL = `-- one AI_EMBED per record, then similarity is plain SQL
INSERT INTO RECORD_EMBEDDING
SELECT RECORD_ID, '${EMBED_MODEL}', AI_EMBED('${EMBED_MODEL}', RECORD_TEXT) FROM PARTY_RECORD;
-- keep each record's 3 nearest neighbours (1,770 pairs -> 116)
CREATE VIEW CANDIDATE_PAIR AS
SELECT A_ID, B_ID, MAX(SIMILARITY) AS SIMILARITY, MIN(NEIGHBOUR_RANK) AS BEST_RANK
FROM NEIGHBOUR_RANK   -- ROW_NUMBER() OVER (PARTITION BY record ORDER BY VECTOR_COSINE_SIMILARITY DESC)
WHERE NEIGHBOUR_RANK <= 3 GROUP BY A_ID, B_ID;`;
export const DECIDE_SQL = `-- one AI_FILTER per candidate pair (116 calls, not 1,770)
INSERT INTO MATCH_DECISION (A_ID, B_ID, SIMILARITY, BEST_RANK, IS_MATCH)
SELECT c.A_ID, c.B_ID, c.SIMILARITY, c.BEST_RANK,
  AI_FILTER(PROMPT('Do these two business records refer to the same real company? ... A different line of business means a different company.
Record A: {0}
Record B: {1}', a.RECORD_TEXT, b.RECORD_TEXT))
FROM CANDIDATE_PAIR c
JOIN PARTY_RECORD a ON a.RECORD_ID = c.A_ID JOIN PARTY_RECORD b ON b.RECORD_ID = c.B_ID;`;
export const MATCH_PROMPT = 'Do these two business records refer to the same real company (the same legal business, possibly a different site or account of it)? Abbreviations, typos, upper case and a different contact email can still be the same company. A different line of business means a different company even if the names look alike.\\nRecord A: {0}\\nRecord B: {1}';

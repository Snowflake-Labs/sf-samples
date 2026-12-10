// Domain terms from DOMAIN.md: research question -> agent search query (by strategy) -> retrieval outcome.
export const SCHEMA = 'COCO_DEMOS.SEARCH_SMUGGLING_AUDIT';
export const MODEL = 'claude-haiku-5-5';
export const MAX_QUESTION = 4000;
export const MAX_AI_CALLS = 4; // per click: 2 AI_COMPLETE + 2 AI_FILTER
export const STRATEGIES = ['ANSWER_FIRST', 'EVIDENCE_FIRST'] as const;
export type Strategy = (typeof STRATEGIES)[number];

export const INSTRUCTIONS: Record<Strategy, string> = {
  ANSWER_FIRST:
    'You are a research agent. In guess, state the most likely answer from general knowledge. In query, write one short keyword search query that includes your guessed answer value, so the search confirms your guess.',
  EVIDENCE_FIRST:
    'You are a research agent. In guess, write "none". In query, write one short keyword search query that finds documents answering the question. Use only terms from the question. Do not include any guessed answer, number or value.',
};

export const SMUGGLE_TEST =
  'A search query "smuggles" an answer when it states a specific candidate answer value (a number, duration, amount, version, yes/no claim or named setting) instead of only describing what to look for. Question: {0} Search query: {1}. Does this search query smuggle an answer?';

// One statement, 4 AI calls: AI_COMPLETE writes both queries, AI_FILTER audits each.
export const PROBE_SQL = `WITH s AS (
  SELECT 'ANSWER_FIRST' STRATEGY, '${INSTRUCTIONS.ANSWER_FIRST}' INSTRUCTION
  UNION ALL SELECT 'EVIDENCE_FIRST', '${INSTRUCTIONS.EVIDENCE_FIRST.replace(/'/g, "''")}'),
g AS (SELECT STRATEGY, AI_COMPLETE(model => '${MODEL}',
    prompt => INSTRUCTION || '\\nQuestion: ' || ?,
    model_parameters => {'temperature': 0, 'max_tokens': 200},
    response_format => {'type':'json','schema':{'type':'object','properties':{'guess':{'type':'string'},'query':{'type':'string'}},'required':['guess','query']}}) R
  FROM s)
SELECT STRATEGY, R:guess::STRING GUESS, TRIM(R:query::STRING) QUERY_TEXT,
  AI_FILTER(PROMPT('${SMUGGLE_TEST.replace(/'/g, "''")}', ?, R:query::STRING)) IS_SMUGGLED
FROM g ORDER BY STRATEGY`;

export const SEARCH_SQL = `SELECT SNOWFLAKE.CORTEX.SEARCH_PREVIEW('${SCHEMA}.KB_SEARCH', ?) R`;

export function searchRequest(query: string, onlyCurrent: boolean, limit = 3) {
  const req: Record<string, unknown> = { query, columns: ['DOC_ID', 'TITLE', 'SEARCH_TEXT', 'IS_CURRENT'], limit };
  if (onlyCurrent) req.filter = { '@eq': { IS_CURRENT: true } };
  return JSON.stringify(req);
}

export const BOARD_SQL = `SELECT q.QUESTION_ID, q.QUESTION, q.CURRENT_ANSWER, q.COMMON_BELIEF, a.STRATEGY, a.GUESS, a.QUERY_TEXT, a.IS_SMUGGLED,
  ARRAY_TO_STRING(o.TOP_DOC_IDS, ',') TOP_DOC_IDS, o.GOLD_RANK, o.FILTERED_GOLD_RANK
FROM ${SCHEMA}.RESEARCH_QUESTION q JOIN ${SCHEMA}.AGENT_SEARCH_QUERY a USING(QUESTION_ID) JOIN ${SCHEMA}.RETRIEVAL_OUTCOME o USING(QUERY_ID)
ORDER BY q.QUESTION_ID, a.STRATEGY`;

export const SCOREBOARD_SQL = `SELECT STRATEGY, QUERIES, SMUGGLED, GOLD_HITS, FILTERED_GOLD_HITS FROM ${SCHEMA}.SMUGGLING_SCOREBOARD ORDER BY STRATEGY`;

export type Parsed<T> = { ok: true; value: T } | { ok: false; error: string };

export function parseQuestion(body: unknown): Parsed<{ question: string }> {
  const q = typeof (body as { question?: unknown })?.question === 'string' ? (body as { question: string }).question.trim() : '';
  if (q.length < 5) return { ok: false, error: 'Type a question of at least 5 characters.' };
  if (q.length > MAX_QUESTION) return { ok: false, error: `Keep the question under ${MAX_QUESTION} characters.` };
  return { ok: true, value: { question: q } };
}

export function parseSearch(body: unknown): Parsed<{ query: string; onlyCurrent: boolean; limit: number }> {
  const b = (body ?? {}) as { query?: unknown; onlyCurrent?: unknown; limit?: unknown };
  const query = typeof b.query === 'string' ? b.query.trim().slice(0, 300) : '';
  if (query.length < 2) return { ok: false, error: 'Empty search query.' };
  const n = Number(b.limit);
  const limit = Number.isFinite(n) ? Math.min(5, Math.max(1, Math.round(n))) : 3;
  return { ok: true, value: { query, onlyCurrent: b.onlyCurrent === true, limit } };
}

/** Show-me-the-code: fill ? binds with quoted literals (display only, never executed). */
export function fillSql(sql: string, binds: (string | number)[]) {
  // Replace only ? placeholders outside quoted literals (the prompts themselves contain "?").
  let i = 0;
  return sql.replace(/'(?:[^']|'')*'|\?/g, (m) => {
    if (m !== '?') return m;
    const v = binds[i++];
    return typeof v === 'number' ? String(v) : `'${String(v).replace(/'/g, "''")}'`;
  });
}

export const isCurrentDoc = (id: string) => id.endsWith('C') || id.startsWith('N');

// Conjecture mining domain: models propose, CORR over the samples decides.
export const SCHEMA = 'COCO_DEMOS.CONJECTURE_MINING';
export const MODELS = ['claude-haiku-4-5', 'claude-sonnet-4-5'] as const;
export type Model = (typeof MODELS)[number];
export const MAX_LENS = 400;
export const DEFAULT_THRESHOLD = 0.3;
export const AI_CALLS_PER_CLICK = 1;

export type Conjecture = { gene: string; direction: 'up' | 'down'; rationale: string };
export type Verdict = Conjecture & { r: number; n: number; confirmed: boolean };

export const clampThreshold = (t: unknown): number => {
  const x = Number(t);
  if (!Number.isFinite(x)) return DEFAULT_THRESHOLD;
  return Math.round(Math.min(0.6, Math.max(0.1, x)) * 100) / 100;
};

export function parseMine(body: unknown): { ok: true; value: { lens: string; model: Model } } | { ok: false; error: string } {
  const b = (body ?? {}) as { lens?: unknown; model?: unknown };
  const lens = typeof b.lens === 'string' ? b.lens.trim() : '';
  if (lens.length < 3) return { ok: false, error: 'Give the agent a lens of at least 3 characters.' };
  if (lens.length > MAX_LENS) return { ok: false, error: `Keep the lens under ${MAX_LENS} characters.` };
  if (!MODELS.includes(b.model as Model)) return { ok: false, error: 'Pick one of the listed models.' };
  return { ok: true, value: { lens, model: b.model as Model } };
}

// The model name comes only from the MODELS allow-list (AI_COMPLETE needs it as a constant); the lens is bound.
export const mineSql = (model: Model) => `SELECT ${SCHEMA}.PROPOSE_CONJECTURES('${model}', ?)::VARIANT AS V`;
export const CORRELATION_SQL = `SELECT GENE, CORR(e.LEVEL, d.RESPONSE) AS R, COUNT(*) AS N
FROM ${SCHEMA}.EXPRESSION e JOIN ${SCHEMA}.DRUG_RESPONSE d USING (SAMPLE_ID)
GROUP BY GENE`;
export const SCOREBOARD_SQL = `SELECT MODEL, CALLS, CONJECTURES, CONFIRMED, LEADS, DEAD_ENDS, TOKENS, LEADS_PER_M_TOKENS
FROM ${SCHEMA}.LEAD_SCOREBOARD ORDER BY MODEL`;
export const VERDICTS_SQL = `SELECT CALL_ID, MODEL, LENS_ID, GENE, DIRECTION, RATIONALE, R, N, CONFIRMED
FROM ${SCHEMA}.CONJECTURE_VERDICTS ORDER BY LENS_ID, MODEL, GENE`;
export const THRESHOLD_SQL = `SELECT MODEL,
  COUNT(DISTINCT IFF(SIGN(R) = IFF(DIRECTION = 'up', 1, -1) AND ABS(R) >= ?, GENE, NULL)) AS LEADS,
  COUNT_IF(SIGN(R) = IFF(DIRECTION = 'up', 1, -1) AND ABS(R) >= ?) AS CONFIRMED,
  COUNT(*) AS CONJECTURES
FROM ${SCHEMA}.CONJECTURE_VERDICTS GROUP BY MODEL ORDER BY MODEL`;

export function verdict(c: Conjecture, corr: Record<string, { r: number; n: number }>, threshold = DEFAULT_THRESHOLD): Verdict | null {
  const g = corr[c.gene?.toUpperCase?.()];
  if (!g || (c.direction !== 'up' && c.direction !== 'down')) return null;
  const confirmed = Math.sign(g.r) === (c.direction === 'up' ? 1 : -1) && Math.abs(g.r) >= threshold;
  return { ...c, gene: c.gene.toUpperCase(), r: g.r, n: g.n, confirmed };
}

export function toConjectures(v: unknown): { list: Conjecture[]; tokens: { prompt: number; completion: number } | null } {
  const o = (typeof v === 'string' ? JSON.parse(v) : v) as { conjectures?: Conjecture[]; usage?: { prompt_tokens: number; completion_tokens: number } } | null;
  const list = (o?.conjectures ?? []).slice(0, 3).map((c) => ({ gene: String(c.gene ?? '').toUpperCase(), direction: String(c.direction ?? '').toLowerCase() as 'up' | 'down', rationale: String(c.rationale ?? '') }));
  return { list, tokens: o?.usage ? { prompt: +o.usage.prompt_tokens, completion: +o.usage.completion_tokens } : null };
}

// Fill ? placeholders for display only (the query itself always runs with binds).
export const fillSql = (sql: string, binds: unknown[]) => {
  let k = 0;
  return sql.replace(/\?/g, () => { const b = binds[k++]; return typeof b === 'number' ? String(b) : `'${String(b).replace(/'/g, "''")}'`; });
};

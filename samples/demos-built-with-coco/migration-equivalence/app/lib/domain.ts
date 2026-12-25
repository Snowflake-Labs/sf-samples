// Domain helpers for Migration equivalence (see DOMAIN.md). Pure, testable, no Snowflake access.
export const SCHEMA = 'COCO_DEMOS.MIGRATION_EQUIVALENCE';
export const MODEL = 'claude-haiku-5-5';
export const MAX_AI_CALLS = 1; // one AI_COMPLETE per live click
// AIM (SnowConvert AI) ran as a CLI before load (aim/, sql/05_aim.sql); the two AI_COMPLETE prompts are the comparison.
export const STRATEGIES = ['AIM', 'LITERAL', 'SEMANTICS'] as const;
export type Strategy = (typeof STRATEGIES)[number];
export const LIVE_STRATEGIES = ['LITERAL', 'SEMANTICS'] as const;
export type LiveStrategy = (typeof LIVE_STRATEGIES)[number];
export const AIM_VERSION = 'SnowConvert AI 2.56';
export const ROUTINE_IDS = Array.from({ length: 12 }, (_, k) => `R${String(k + 1).padStart(2, '0')}`);
export type Score = { STRATEGY: Strategy; CONVERTED: number; COMPILES: number; EQUIVALENT: number; SILENT_WRONG: number; TRAPS: number; TRAPS_CAUGHT_OK: number };
export type Routine = {
  ROUTINE_ID: string; PURPOSE: string; TRAP: string; TSQL: string; REFERENCE_SQL: string;
  AIM_SQL: string; AIM_COMPILES: boolean; AIM_EQUIVALENT: boolean; AIM_DIFF_ROWS: number | null; AIM_ERROR: string | null; AIM_EWIS: string[];
  LITERAL_SQL: string; LITERAL_COMPILES: boolean; LITERAL_EQUIVALENT: boolean; LITERAL_DIFF_ROWS: number | null; LITERAL_ERROR: string | null;
  SEMANTICS_SQL: string; SEMANTICS_COMPILES: boolean; SEMANTICS_EQUIVALENT: boolean; SEMANTICS_DIFF_ROWS: number | null; SEMANTICS_ERROR: string | null;
};
export const SCOREBOARD_SQL = `SELECT strategy, converted, compiles, equivalent, silent_wrong, traps, traps_caught_ok FROM ${SCHEMA}.SCOREBOARD ORDER BY strategy`;
export const ROUTINES_SQL = `SELECT * FROM ${SCHEMA}.ROUTINE_VERDICTS ORDER BY routine_id`;
export const CONVERT_SQL = `CALL ${SCHEMA}.CONVERT_AND_CHECK(?, ?)`;
export const CHECK_SQL = `-- inside CHECK_EQUIVALENCE: run both, then a symmetric EXCEPT. No model.
SELECT COUNT(*) FROM (
  (SELECT * FROM (<reference>) EXCEPT SELECT * FROM (<conversion>))
  UNION ALL
  (SELECT * FROM (<conversion>) EXCEPT SELECT * FROM (<reference>)))
-- equivalent = same row count AND 0 diff rows`;

const num = (v: unknown) => (v === null || v === undefined || v === '' ? null : Number(v));
const bool = (v: unknown) => v === true || v === 'true' || v === 1 || v === '1';
const str = (v: unknown) => (v === null || v === undefined ? '' : String(v));
export const toScore = (r: Record<string, unknown>): Score => ({ STRATEGY: str(r.STRATEGY) as Strategy, CONVERTED: Number(r.CONVERTED), COMPILES: Number(r.COMPILES), EQUIVALENT: Number(r.EQUIVALENT), SILENT_WRONG: Number(r.SILENT_WRONG), TRAPS: Number(r.TRAPS), TRAPS_CAUGHT_OK: Number(r.TRAPS_CAUGHT_OK) });
export const toRoutine = (r: Record<string, unknown>): Routine => ({
  ROUTINE_ID: str(r.ROUTINE_ID), PURPOSE: str(r.PURPOSE), TRAP: str(r.TRAP), TSQL: str(r.TSQL), REFERENCE_SQL: str(r.REFERENCE_SQL),
  AIM_SQL: str(r.AIM_SQL), AIM_COMPILES: bool(r.AIM_COMPILES), AIM_EQUIVALENT: bool(r.AIM_EQUIVALENT), AIM_DIFF_ROWS: num(r.AIM_DIFF_ROWS), AIM_ERROR: r.AIM_ERROR ? str(r.AIM_ERROR) : null,
  AIM_EWIS: str(r.AIM_EWIS).split(',').map((c) => c.trim()).filter(Boolean),
  LITERAL_SQL: str(r.LITERAL_SQL), LITERAL_COMPILES: bool(r.LITERAL_COMPILES), LITERAL_EQUIVALENT: bool(r.LITERAL_EQUIVALENT), LITERAL_DIFF_ROWS: num(r.LITERAL_DIFF_ROWS), LITERAL_ERROR: r.LITERAL_ERROR ? str(r.LITERAL_ERROR) : null,
  SEMANTICS_SQL: str(r.SEMANTICS_SQL), SEMANTICS_COMPILES: bool(r.SEMANTICS_COMPILES), SEMANTICS_EQUIVALENT: bool(r.SEMANTICS_EQUIVALENT), SEMANTICS_DIFF_ROWS: num(r.SEMANTICS_DIFF_ROWS), SEMANTICS_ERROR: r.SEMANTICS_ERROR ? str(r.SEMANTICS_ERROR) : null });

// Strict allow-lists: no free-form input reaches SQL.
// One strategy's verdict for a routine; EWIs exist only for AIM.
export type View = { sql: string; compiles: boolean; equivalent: boolean; diff: number | null; error: string | null; ewis: string[] };
export function view(r: Routine, s: Strategy): View {
  const k = s as 'AIM' | 'LITERAL' | 'SEMANTICS';
  return { sql: r[`${k}_SQL`], compiles: r[`${k}_COMPILES`], equivalent: r[`${k}_EQUIVALENT`], diff: r[`${k}_DIFF_ROWS`], error: r[`${k}_ERROR`], ewis: s === 'AIM' ? r.AIM_EWIS : [] };
}
// AIM conversions with a different answer: the ones it warned about, and the ones only the check caught
export function aimMisses(rows: Routine[]) {
  const wrong = rows.filter((r) => !r.AIM_EQUIVALENT);
  return { wrong, flagged: wrong.filter((r) => r.AIM_EWIS.length > 0), silent: wrong.filter((r) => r.AIM_EWIS.length === 0) };
}

export function parseConvert(body: unknown): { ok: true; routine: string; strategy: LiveStrategy } | { ok: false; error: string } {
  const b = (body ?? {}) as { routine?: unknown; strategy?: unknown };
  if (typeof b.routine !== 'string' || !ROUTINE_IDS.includes(b.routine)) return { ok: false, error: 'Pick one of the 12 legacy routines.' };
  if (typeof b.strategy !== 'string' || !(LIVE_STRATEGIES as readonly string[]).includes(b.strategy)) return { ok: false, error: 'Strategy must be LITERAL or SEMANTICS.' };
  return { ok: true, routine: b.routine, strategy: b.strategy as LiveStrategy };
}
export type Verdict = { sql: string; compiles: boolean; equivalent: boolean; refRows: number | null; convRows: number | null; diffRows: number | null; error: string | null; aiMs: number; totalMs: number };
// CALL ... returns one VARIANT column; the driver may hand it back as a JSON string.
export function parseVerdict(row: Record<string, unknown>): Verdict {
  const raw = row.CONVERT_AND_CHECK ?? Object.values(row)[0];
  const v = (typeof raw === 'string' ? JSON.parse(raw) : raw ?? {}) as Record<string, unknown>;
  return { sql: str(v.sql), compiles: bool(v.compiles), equivalent: bool(v.equivalent), refRows: num(v.ref_rows), convRows: num(v.conv_rows), diffRows: num(v.diff_rows), error: v.error ? str(v.error) : null, aiMs: Number(v.ai_ms ?? 0), totalMs: Number(v.total_ms ?? 0) };
}
// Which number a migration dashboard calls "done"
export type DoneMetric = 'converted' | 'compiles' | 'equivalent';
export function doneCount(s: Score, m: DoneMetric) { return m === 'converted' ? s.CONVERTED : m === 'compiles' ? s.COMPILES : s.EQUIVALENT; }
export const verdictLabel = (compiles: boolean, equivalent: boolean) => (equivalent ? 'same answer' : compiles ? 'runs, wrong answer' : 'does not run');
export const fillSql = (sql: string, binds: unknown[]) => { let i = 0; return sql.replace(/\?/g, () => { const b = binds[i++]; return typeof b === 'string' ? `'${b.replace(/'/g, "''")}'` : String(b); }); };

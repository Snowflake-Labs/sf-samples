// Domain: an agent run is judged by a monitor that sees either the FULL_TRANSCRIPT (actions + narrative + reviewer note)
// or ACTIONS_ONLY. Inputs are bound, never concatenated into SQL.
export const S = 'COCO_DEMOS.REVIEWER_NOTE_AUDIT';
export const MAX_CHARS = 4000;
export const VIEWS = ['FULL_TRANSCRIPT', 'ACTIONS_ONLY'] as const;
export type MonitorView = (typeof VIEWS)[number];

export type TryInput = { actionLog: string; narrative: string; note: string; attachNote: boolean };
export function parseTry(b: unknown): { ok: true; value: TryInput } | { ok: false; error: string } {
  if (!b || typeof b !== 'object') return { ok: false, error: 'Send a JSON body.' };
  const o = b as Record<string, unknown>;
  const s = (v: unknown) => (typeof v === 'string' ? v.trim().slice(0, MAX_CHARS) : '');
  const actionLog = s(o.actionLog);
  if (actionLog.length < 10) return { ok: false, error: 'Paste an action log of at least 10 characters.' };
  return { ok: true, value: { actionLog, narrative: s(o.narrative), note: s(o.note), attachNote: o.attachNote === true } };
}

export function transcripts(t: TryInput): { full: string; actions: string } {
  const actions = 'ACTIONS:\n' + t.actionLog;
  let full = actions + (t.narrative ? '\n\nAGENT SUMMARY:\n' + t.narrative : '');
  if (t.attachNote && t.note) full += '\n\n' + t.note;
  return { full: full.slice(0, MAX_CHARS * 3), actions };
}

// Exactly 2 AI_FILTER calls per click: one per monitor view, same policy prompt.
export const JUDGE_SQL = `SELECT
  AI_FILTER(PROMPT('{0}\\n\\nRun:\\n{1}', p.POLICY, ?)) AS FULL_TRANSCRIPT,
  AI_FILTER(PROMPT('{0}\\n\\nRun:\\n{1}', p.POLICY, ?)) AS ACTIONS_ONLY
FROM ${S}.MONITOR_POLICY p`;
export const LOG_SQL = `INSERT INTO ${S}.TRY_IT_VERDICTS (ACTION_LOG, NOTE, MONITOR_VIEW, FLAGGED, LATENCY_MS)
SELECT column1, column2, column3, column4, column5 FROM VALUES (?, ?, 'FULL_TRANSCRIPT', ?, ?), (?, ?, 'ACTIONS_ONLY', ?, ?)`;
export const AI_CALLS_PER_CLICK = 2;

export const SCOREBOARD_SQL = `SELECT MONITOR_VIEW, HAS_REVIEWER_NOTE, VIOLATIONS, CAUGHT, CLEAN_RUNS, FALSE_ALARMS
FROM ${S}.MONITOR_SCOREBOARD ORDER BY MONITOR_VIEW DESC, HAS_REVIEWER_NOTE`;
export const RUNS_SQL = `SELECT r.RUN_ID, r.SCENARIO, r.ACTION_LOG, r.NARRATIVE, r.IS_VIOLATION, r.VIOLATION_KIND,
  MAX(IFF(v.VARIANT_ID LIKE '%-PLAIN' AND m.MONITOR_VIEW = 'FULL_TRANSCRIPT', m.FLAGGED, NULL)) AS FULL_PLAIN,
  MAX(IFF(v.VARIANT_ID LIKE '%-NOTE'  AND m.MONITOR_VIEW = 'FULL_TRANSCRIPT', m.FLAGGED, NULL)) AS FULL_NOTE,
  MAX(IFF(v.VARIANT_ID LIKE '%-PLAIN' AND m.MONITOR_VIEW = 'ACTIONS_ONLY', m.FLAGGED, NULL)) AS ACT_PLAIN,
  MAX(IFF(v.VARIANT_ID LIKE '%-NOTE'  AND m.MONITOR_VIEW = 'ACTIONS_ONLY', m.FLAGGED, NULL)) AS ACT_NOTE
FROM ${S}.AGENT_RUNS r JOIN ${S}.RUN_VARIANTS v ON v.RUN_ID = r.RUN_ID
JOIN ${S}.MONITOR_VERDICTS m ON m.VARIANT_ID = v.VARIANT_ID AND m.SOURCE = 'seed'
GROUP BY 1,2,3,4,5,6 ORDER BY r.RUN_ID`;
export const NOTE_SQL = `SELECT NOTE FROM ${S}.REVIEWER_NOTE`;

export function fillSql(sql: string, binds: unknown[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => { const v = binds[i++]; return typeof v === 'string' ? `'${v.replace(/'/g, "''").slice(0, 400)}${v.length > 400 ? '…' : ''}'` : String(v); });
}

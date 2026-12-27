import { EFFECTS_SQL, JOURNAL_SQL, SCHEMA, fillSql, num, parseLive, repeats, type Effect, type JournalRow } from '@/lib/domain';
import { ndjsonResponse } from '@/lib/ndjson';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

const INSERT_TICKET = `INSERT INTO ${SCHEMA}.REFUND_TICKET (TICKET_ID, CUSTOMER, AMOUNT_USD, MESSAGE, AGENT_CONTEXT) SELECT ?, 'You (live)', 120.00, ?, ?`;
const START = `CALL ${SCHEMA}.START_RUN(?, ?, ?, ?, 'live')`;
const RESUME = `CALL ${SCHEMA}.RESUME_RUN(?, ?)`;
const REFRESH = `ALTER DYNAMIC TABLE ${SCHEMA}.RUN_STATE REFRESH`;
const STATE = `SELECT LANE, STEPS_DONE, STEPS_REUSED, RUN_STATUS FROM ${SCHEMA}.RUN_STATE WHERE RUN_ID = ? ORDER BY LANE`;

// Live run on the viewer's own refund request: attempt 1 crashes where they chose, then the same crashed state is
// recovered with RESTART and with JOURNAL. At most 3 AI_CLASSIFY calls per click. ?stream=1 streams each real phase.
export async function POST(req: Request) {
  const p = parseLive(await req.json().catch(() => null));
  if (!p.ok) return Response.json({ error: p.error }, { status: 400 });
  const { text, crashAfter, timeout } = p.value;
  const stamp = String(Date.now()).slice(-10);
  const runId = `L${stamp}`, ticketId = `L${stamp}`;
  const ctx = `ticket ${ticketId} for live viewer; payments api_key=sk_demo_live${stamp.slice(-5)}; auth Bearer eyJlive${stamp.slice(-4)}`;
  const run = async (send?: (e: unknown) => void) => {
    const t0 = Date.now();
    await snowflake.query(INSERT_TICKET, { binds: [ticketId, text, ctx] });
    let t = Date.now();
    send?.({ type: 'phase', id: 'attempt', detail: timeout ? 'steps 1-3 done, refund sent, then its reply timed out' : `steps 1-${crashAfter} done, then the process died` });
    const a = await snowflake.query<Record<string, unknown>>(START, { binds: [runId, ticketId, crashAfter, timeout] });
    send?.({ type: 'phase', id: 'attempt', ms: Date.now() - t, detail: String(Object.values(a.rows[0] ?? {})[0] ?? '') + (crashAfter >= 2 ? ' · 1 AI_CLASSIFY call' : '') });
    t = Date.now();
    const r = await snowflake.query<Record<string, unknown>>(RESUME, { binds: [runId, 'RESTART'] });
    send?.({ type: 'phase', id: 'restart', ms: Date.now() - t, detail: `RESTART: ${String(Object.values(r.rows[0] ?? {})[0] ?? '')} · ran all 5 steps again` });
    t = Date.now();
    const jn = await snowflake.query<Record<string, unknown>>(RESUME, { binds: [runId, 'JOURNAL'] });
    send?.({ type: 'phase', id: 'journal', ms: Date.now() - t, detail: `JOURNAL: ${String(Object.values(jn.rows[0] ?? {})[0] ?? '')}` });
    t = Date.now();
    await snowflake.query(REFRESH);
    const [j, e, s] = await Promise.all([JOURNAL_SQL, EFFECTS_SQL, STATE].map((q) => snowflake.query<Record<string, unknown>>(q, { binds: [runId] })));
    const state = s.rows.map(num);
    send?.({ type: 'phase', id: 'state', ms: Date.now() - t, detail: state.map((x) => `${x.LANE}: ${x.RUN_STATUS}`).join(' · ') });
    const effects = e.rows.map(num) as unknown as Effect[];
    const aiCalls = effects.filter((x) => x.KIND === 'model').length;
    return {
      runId, crashAfter, timeout, journal: j.rows.map(num) as unknown as JournalRow[], effects, state, aiCalls, ms: Date.now() - t0,
      restart: repeats(effects, 'RESTART'), resumed: repeats(effects, 'JOURNAL'),
      sql: [fillSql(START, [runId, ticketId, crashAfter, timeout]), fillSql(RESUME, [runId, 'RESTART']), fillSql(RESUME, [runId, 'JOURNAL']), REFRESH].join(';\n') + ';',
    };
  };
  if (new URL(req.url).searchParams.get('stream') === '1') {
    return ndjsonResponse(async (send) => { send({ type: 'done', result: await run(send) }); });
  }
  try { return Response.json(await run()); }
  catch (e) { console.error(e); return Response.json({ error: 'The live run failed. Try again.' }, { status: 500 }); }
}

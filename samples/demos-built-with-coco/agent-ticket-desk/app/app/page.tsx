'use client';
import { BUILT_WITH, CodePanel, HowItWorks } from '@/components/demo';
import { useCallback, useEffect, useState } from 'react';

type BoardRow = { QUEUE: string; TICKETS: number; REPORTS: number; OPEN_TICKETS: number; CLAIMED_TICKETS: number; REPEAT_WORK_AVOIDED: number };
type TicketRow = { TICKET_ID: number; QUEUE: string; TITLE: string; STATUS: string; CLAIMED_BY: string | null; REPORTS: number };
type Quality = { REPORTS: number; TICKETS: number; MIXED_TICKETS: number; SPLIT_ISSUES: number; REPEAT_WORK_AVOIDED: number };
type Member = { REPORT_ID: number; FILED_BY_AGENT: string; BODY: string; SIMILARITY: number };
type FileRes = { queue?: string; verdict?: string; matches?: { TICKET_ID: number; TITLE: string; SIMILARITY: number }[]; ms?: number; sql?: string; error?: string };
type Claim = { agent: string; claimed: boolean; ticket_id?: number; reason?: string; sql: string };
const QUEUES = ['billing', 'data_pipeline', 'access', 'docs'];
const SAMPLES = [
  'The orders table is empty this morning, looks like last night\'s load never finished.',
  'Analysts get insufficient privileges when they query the finance schema.',
  'The pricing page in the docs still lists last year\'s plans.',
];

function Card({ title, children, id }: { title: string; children: React.ReactNode; id?: string }) {
  return <section id={id} className="rounded-xl border bg-card p-5 shadow-sm"><h2 className="mb-3 text-lg font-semibold">{title}</h2>{children}</section>;
}

export default function Page() {
  const [board, setBoard] = useState<{ rows: BoardRow[]; tickets: TicketRow[]; sql?: string; ms?: number; error?: string }>({ rows: [], tickets: [] });
  const [th, setTh] = useState(0.6);
  const [merge, setMerge] = useState<{ quality?: Quality; sql?: string; ms?: number }>({});
  const [sel, setSel] = useState<number | null>(null);
  const [members, setMembers] = useState<{ rows: Member[]; sql?: string }>({ rows: [] });
  const [text, setText] = useState(SAMPLES[0]);
  const [res, setRes] = useState<FileRes | null>(null);
  const [busy, setBusy] = useState(false);
  const [race, setRace] = useState<{ results?: Claim[]; error?: string } | null>(null);
  const [raceQ, setRaceQ] = useState('access');
  const [racing, setRacing] = useState(false);

  const loadBoard = useCallback(() => fetch('/api/board').then(r => r.json()).then(setBoard).catch(() => setBoard({ rows: [], tickets: [], error: 'Could not load.' })), []);
  useEffect(() => { loadBoard(); }, [loadBoard]);
  useEffect(() => { const t = setTimeout(() => fetch(`/api/merge?threshold=${th}`).then(r => r.json()).then(setMerge), 150); return () => clearTimeout(t); }, [th]);
  useEffect(() => { if (sel) fetch(`/api/ticket?id=${sel}`).then(r => r.json()).then(setMembers); }, [sel]);

  const totals = board.rows.reduce((a, r) => ({ reports: a.reports + Number(r.REPORTS), tickets: a.tickets + Number(r.TICKETS), claimed: a.claimed + Number(r.CLAIMED_TICKETS) }), { reports: 0, tickets: 0, claimed: 0 });

  async function file() {
    setBusy(true); setRes(null);
    try { const r = await fetch('/api/file', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text, threshold: th }) }); setRes(await r.json()); }
    catch { setRes({ error: 'Request failed.' }); }
    setBusy(false);
  }
  async function runRace() {
    setRacing(true); setRace(null);
    try { const r = await fetch('/api/claim', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ race: true, queue: raceQ }) }); setRace(await r.json()); }
    catch { setRace({ error: 'Request failed.' }); }
    setRacing(false); loadBoard();
  }
  async function reset() { await fetch('/api/reset', { method: 'POST' }); setRace(null); loadBoard(); }
  const claimedIds = (race?.results ?? []).filter(c => c.claimed).map(c => c.ticket_id);
  const doubles = claimedIds.length - new Set(claimedIds).size;

  return (
    <main className="mx-auto max-w-6xl space-y-5 p-6">
      <header>
        <p className="text-sm font-semibold uppercase tracking-wide text-primary">Agent ticket desk</p>
        <h1 className="text-3xl font-bold">Agents file, merge and claim tickets, so nobody does a job twice</h1>
        <p className="text-muted-foreground">4 agents filed 27 reports about 12 real issues. AI_CLASSIFY picks the queue, AI_EMBED fingerprints each report, and plain SQL merges duplicates and hands out work.</p>
      </header>

      <section className="grid grid-cols-4 gap-3" data-testid="kpis">
        {[{ k: 'Agent reports', v: totals.reports }, { k: 'Tickets', v: totals.tickets }, { k: 'Repeat jobs avoided', v: totals.reports - totals.tickets }, { k: 'Claimed', v: totals.claimed }].map(x => (
          <div key={x.k} className="rounded-xl border bg-card p-4 shadow-sm"><p className="text-xs uppercase text-muted-foreground">{x.k}</p><p data-testid={`kpi-${x.k}`} className="text-3xl font-bold">{x.v}</p></div>
        ))}
      </section>

      <Card title="Ticket board (dynamic table)" id="board">
        {board.error && <p className="text-destructive">{board.error}</p>}
        <div className="grid grid-cols-4 gap-3">
          {QUEUES.map(q => (
            <div key={q} className="rounded-lg border p-2">
              <p className="mb-2 font-mono text-sm font-semibold">{q}</p>
              <div className="space-y-1.5">
                {board.tickets.filter(t => t.QUEUE === q).map(t => (
                  <button key={t.TICKET_ID} data-testid={`ticket-${t.TICKET_ID}`} onClick={() => setSel(Number(t.TICKET_ID))} className={`block w-full rounded-md border p-2 text-left text-xs transition hover:border-primary ${Number(sel) === Number(t.TICKET_ID) ? 'border-primary bg-accent' : ''} ${t.STATUS === 'CLAIMED' ? 'bg-[#eef8f2]' : ''}`}>
                    <span className="font-mono font-semibold">T-{t.TICKET_ID}</span> <span className="rounded bg-muted px-1">{t.REPORTS} report{Number(t.REPORTS) > 1 ? 's' : ''}</span>
                    {t.STATUS === 'CLAIMED' && <span className="ml-1 rounded bg-[#13804b] px-1 text-white">{t.CLAIMED_BY}</span>}
                    <span className="mt-1 block line-clamp-2 text-muted-foreground">{t.TITLE}</span>
                  </button>
                ))}
              </div>
            </div>
          ))}
        </div>
        <CodePanel sql={board.sql} />
      </Card>

      {sel && (
        <Card title={`T-${sel}: every agent report merged into it`} id="drill">
          <div data-testid="drill" className="space-y-1.5 text-sm">
            {members.rows.map(m => (
              <div key={m.REPORT_ID} className="flex gap-3 rounded border p-2">
                <span className="w-28 shrink-0 font-mono text-xs">{m.FILED_BY_AGENT}</span>
                <span className="flex-1">{m.BODY}</span>
                <span className="w-24 shrink-0 text-right font-mono text-xs">{Number(m.SIMILARITY) >= 0.9999 ? 'root' : `cos ${Number(m.SIMILARITY).toFixed(2)}`}</span>
              </div>
            ))}
          </div>
          <CodePanel sql={members.sql} />
        </Card>
      )}

      <Card title="What if: change the merge threshold" id="whatif">
        <div className="flex items-center gap-4">
          <input data-testid="threshold" type="range" min={0.3} max={1} step={0.05} value={th} onChange={e => setTh(Number(e.target.value))} className="w-80 accent-[#6d5bd0]" />
          <span className="font-mono text-lg font-semibold">cosine &gt;= {th.toFixed(2)}</span>
        </div>
        {merge.quality && (
          <div data-testid="merge-quality" className="mt-3 grid grid-cols-4 gap-3 text-center">
            <div className="rounded-lg border p-3"><p className="text-xs text-muted-foreground">Tickets</p><p data-testid="mq-tickets" className="text-2xl font-bold">{merge.quality.TICKETS}</p></div>
            <div className="rounded-lg border p-3"><p className="text-xs text-muted-foreground">Repeat jobs avoided</p><p className="text-2xl font-bold text-[#13804b]">{merge.quality.REPEAT_WORK_AVOIDED}</p></div>
            <div className="rounded-lg border p-3"><p className="text-xs text-muted-foreground">Duplicates missed</p><p className="text-2xl font-bold text-[#b4532e]">{merge.quality.SPLIT_ISSUES}</p></div>
            <div className="rounded-lg border p-3"><p className="text-xs text-muted-foreground">Wrong merges</p><p className={`text-2xl font-bold ${Number(merge.quality.MIXED_TICKETS) ? 'text-[#b4232e]' : ''}`}>{merge.quality.MIXED_TICKETS}</p></div>
          </div>
        )}
        <p className="mt-2 text-xs text-muted-foreground">Re-runs MERGE_AT over the stored fingerprints: no model calls{merge.ms !== undefined ? `, ${merge.ms} ms` : ''}. 12 real issues in the seed.</p>
        <CodePanel sql={merge.sql} />
      </Card>

      <Card title="Try it live: file a new agent report" id="try">
        <div className="mb-2 flex flex-wrap gap-2">
          {SAMPLES.map((s, i) => <button key={i} data-testid={`sample-${i}`} onClick={() => setText(s)} className="rounded-full border px-3 py-0.5 text-xs hover:border-primary">Sample {i + 1}</button>)}
        </div>
        <textarea data-testid="try-text" value={text} maxLength={4000} onChange={e => setText(e.target.value)} rows={2} className="w-full rounded-md border bg-background p-2 text-sm" />
        <div className="mt-2 flex items-center gap-3">
          <button data-testid="try-run" disabled={busy} onClick={file} className="rounded-md bg-primary px-4 py-1.5 font-medium text-primary-foreground disabled:opacity-60">{busy ? 'Triaging...' : 'File it'}</button>
          <span className="text-xs text-muted-foreground">2 AI calls: AI_CLASSIFY + AI_EMBED. Nothing is saved.</span>
        </div>
        {busy && <p className="mt-3 animate-pulse text-sm text-muted-foreground">Classifying the queue and fingerprinting the report...</p>}
        {res?.error && <p className="mt-3 text-destructive">{res.error}</p>}
        {res?.matches && (
          <div data-testid="try-result" className="mt-4 space-y-2">
            <p className="text-sm">Queue <span className="rounded bg-accent px-2 py-0.5 font-mono font-semibold">{res.queue}</span> in {res.ms} ms. Verdict: {res.verdict === 'duplicate'
              ? <span data-testid="try-verdict" className="rounded bg-[#dff3e8] px-2 py-0.5 font-semibold text-[#13804b]">duplicate of T-{res.matches[0]?.TICKET_ID}, merge it</span>
              : <span data-testid="try-verdict" className="rounded bg-[#fdf0e3] px-2 py-0.5 font-semibold text-[#b4532e]">new ticket</span>}</p>
            {res.matches.map(m => (
              <div key={m.TICKET_ID} className="flex gap-3 rounded border p-2 text-sm"><span className="font-mono font-semibold">T-{m.TICKET_ID}</span><span className="flex-1 text-muted-foreground">{m.TITLE}</span><span className="font-mono">cos {Number(m.SIMILARITY).toFixed(2)}</span></div>
            ))}
            <CodePanel sql={res.sql} />
          </div>
        )}
      </Card>

      <Card title="Race: all 4 agents claim from one queue at the same moment" id="race">
        <div className="flex items-center gap-3">
          <select data-testid="race-queue" value={raceQ} onChange={e => setRaceQ(e.target.value)} className="rounded border bg-background p-1 font-mono">{QUEUES.map(q => <option key={q}>{q}</option>)}</select>
          <button data-testid="race-run" disabled={racing} onClick={runRace} className="rounded-md bg-primary px-4 py-1.5 font-medium text-primary-foreground disabled:opacity-60">{racing ? 'Claiming...' : 'Claim at once'}</button>
          <button data-testid="reset" onClick={reset} className="rounded-md border px-3 py-1.5 text-sm">Reset claims</button>
        </div>
        {race?.error && <p className="mt-3 text-destructive">{race.error}</p>}
        {race?.results && (
          <div data-testid="race-result" className="mt-3 space-y-1.5">
            {race.results.map(c => (
              <div key={c.agent} className="flex gap-3 rounded border p-2 text-sm"><span className="w-32 font-mono">{c.agent}</span>
                {c.claimed ? <span className="font-semibold text-[#13804b]">claimed T-{c.ticket_id}</span> : <span className="text-[#b4532e]">no ticket: {c.reason}</span>}</div>
            ))}
            <p data-testid="race-doubles" className="text-sm font-semibold">Double claims: {doubles}</p>
            <CodePanel sql={race.results[0]?.sql} />
          </div>
        )}
      </Card>

      <Card title="How it works" id="how"><HowItWorks /></Card>

      <footer className="flex flex-wrap gap-2 text-xs" data-testid="built-with">
        <span className="font-semibold">Built with:</span>
        {BUILT_WITH.map(b => <a key={b.name} href={b.url} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:border-primary">{b.name}</a>)}
        <span className="ml-auto text-muted-foreground">Tests: 10/10 SQL, app tests via vitest</span>
      </footer>
    </main>
  );
}

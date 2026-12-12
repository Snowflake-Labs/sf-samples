'use client';
import { useEffect, useState } from 'react';
import { CodePanel, HowItWorks } from '@/components/demo';
import { CLAIM_FIELDS } from '@/lib/domain';

type Board = { FIELD_NAME: string; FIELDS: number; CORRECT: number; AVG_SCORE: number; MIN_SCORE: number };
type Cell = { COL: string; IS_EMPTY_CELL: boolean; CELLS: number; CORRECT: number };
type F = { field: string; value: string; expected?: string; score: number | null; correct?: boolean };
type TCell = { col: string; value: string; expected: string; correct: boolean; empty: boolean };
type Q = { FORM_ID: number; FIELD_NAME: string; EXTRACTED_VALUE: string; SCORE: number; IS_CORRECT: boolean };
type D = { FORM_ID: number; EXPECTED_VALUE: string; EXTRACTED_VALUE: string; SCORE: number; IS_CORRECT: boolean };

const BUILT = [
  ['AI_EXTRACT (GA accuracy update)', 'https://docs.snowflake.com/en/release-notes/2026/other/2026-12-10-ai-extract-accuracy-ga'],
  ['AI_EXTRACT scores', 'https://docs.snowflake.com/en/sql-reference/functions/ai_extract'],
  ['Document extraction guide', 'https://docs.snowflake.com/en/user-guide/snowflake-cortex/document-extraction'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices'],
];
const LABEL: Record<string, string> = { claim_number: 'Claim no.', customer_name: 'Customer (handwritten)', purchase_date: 'Purchase date (handwritten)', product: 'Product (checkbox)', issues: 'Issues (checkboxes)', express_shipping: 'Express shipping (checkbox)', total: 'Total (handwritten)' };
const SAMPLE = "Hi team, writing about claim WC-2026-1101. The tablet I bought on March 3rd 2026 has a cracked screen and the battery barely lasts. The shop quoted around $211.50 all in. Can you send it back express? Thanks, Dana Ruiz";
const post = (u: string, b: unknown) => fetch(u, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(b) }).then((r) => r.json());
const Pill = ({ ok, children }: { ok: boolean; children: React.ReactNode }) => <span className={'rounded px-1.5 py-0.5 text-[11px] font-semibold ' + (ok ? 'bg-emerald-100 text-emerald-800' : 'bg-red-100 text-red-800')}>{children}</span>;
const Score = ({ s, t }: { s: number | null; t: number }) => s == null ? null : <span data-testid="score" className={'font-mono text-xs ' + (s < t ? 'rounded bg-amber-100 px-1 text-amber-800' : 'text-muted-foreground')}>{s.toFixed(2)}{s < t ? ' · review' : ''}</span>;

export default function Page() {
  const [tab, setTab] = useState<'form' | 'board' | 'text' | 'how'>('form');
  const [board, setBoard] = useState<Board[]>([]);
  const [cells, setCells] = useState<Cell[]>([]);
  const [formId, setFormId] = useState(1);
  const [fields, setFields] = useState<string[]>([...CLAIM_FIELDS]);
  const [parts, setParts] = useState(true);
  const [res, setRes] = useState<{ fields: F[]; table: { score: number | null; rows: TCell[][] } | null; ms: number } | null>(null);
  const [text, setText] = useState(SAMPLE);
  const [tres, setTres] = useState<{ fields: F[]; ms: number } | null>(null);
  const [threshold, setThreshold] = useState(0.95);
  const [queue, setQueue] = useState<Q[]>([]);
  const [detail, setDetail] = useState<{ name: string; rows: D[] } | null>(null);
  const [sql, setSql] = useState<string>();
  const [showCode, setShowCode] = useState(false);
  const [busy, setBusy] = useState('');
  const [err, setErr] = useState<string>();
  const [calls, setCalls] = useState(0);

  useEffect(() => { fetch('/api/board').then((r) => r.json()).then((j) => { if (j.error) setErr(j.error); else { setBoard(j.board); setCells(j.cells); setSql(j.sql); } }); }, []);
  useEffect(() => { const t = setTimeout(() => post('/api/queue', { threshold }).then((j) => { if (!j.error) { setQueue(j.rows); setSql(j.sql); } }), 150); return () => clearTimeout(t); }, [threshold]);

  async function extract() {
    setErr(undefined); setRes(null); setBusy('AI_EXTRACT is reading the scan: fields, checkboxes, the parts table and a score per field…');
    const j = await post('/api/extract', { formId, fields, parts }); setBusy('');
    if (j.error) return setErr(j.error); setRes(j); setSql(j.sql); setCalls((c) => c + 1);
  }
  async function extractText() {
    setErr(undefined); setTres(null); setBusy('AI_EXTRACT is reading your text…');
    const j = await post('/api/extract-text', { text, fields }); setBusy('');
    if (j.error) return setErr(j.error); setTres(j); setSql(j.sql); setCalls((c) => c + 1);
  }
  async function drill(name: string) {
    if (detail?.name === name) return setDetail(null);
    const j = await fetch('/api/field?name=' + name).then((r) => r.json()); if (!j.error) { setDetail({ name, rows: j.rows }); setSql(j.sql); }
  }
  const totalF = board.reduce((a, b) => a + Number(b.FIELDS), 0), okF = board.reduce((a, b) => a + Number(b.CORRECT), 0);
  const totalC = cells.reduce((a, b) => a + Number(b.CELLS), 0), okC = cells.reduce((a, b) => a + Number(b.CORRECT), 0);
  const empty = cells.find((c) => c.IS_EMPTY_CELL);
  const toggle = (f: string) => setFields((x) => (x.includes(f) ? x.filter((y) => y !== f) : CLAIM_FIELDS.filter((y) => x.includes(y) || y === f)));

  const Fields = (
    <div className="flex flex-wrap gap-1.5" data-testid="field-toggles">
      {CLAIM_FIELDS.map((f) => (
        <button key={f} data-testid={'fld-' + f} onClick={() => toggle(f)} className={'rounded-full border px-2.5 py-1 text-xs ' + (fields.includes(f) ? 'border-[var(--brand)] bg-[var(--brand)] text-white' : 'hover:bg-muted')}>{LABEL[f]}</button>
      ))}
    </div>
  );

  return (
    <main className="mx-auto max-w-6xl space-y-4 p-6">
      <header className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-2xl font-bold tracking-tight">Messy forms to rows</h1>
          <p className="text-sm text-muted-foreground">Scanned warranty claims with ticked boxes, handwriting and half-empty tables, turned into rows by one AI_EXTRACT call per form.</p>
        </div>
        <nav className="flex gap-1 rounded-lg border p-1 text-sm">
          {(['form', 'board', 'text', 'how'] as const).map((t) => (
            <button key={t} data-testid={'tab-' + t} onClick={() => setTab(t)} className={'rounded-md px-3 py-1.5 ' + (tab === t ? 'bg-[var(--brand)] text-white' : 'hover:bg-muted')}>
              {{ form: 'Extract a form', board: 'Scoreboard', text: 'Try your text', how: 'How it works' }[t]}
            </button>
          ))}
        </nav>
      </header>

      <div className="grid gap-3 md:grid-cols-4" data-testid="kpis">
        <div className="rounded-xl border p-3"><div className="text-xs text-muted-foreground">Claim fields correct (12 forms)</div><div data-testid="kpi-fields" className="text-2xl font-bold">{okF}/{totalF}</div></div>
        <div className="rounded-xl border p-3"><div className="text-xs text-muted-foreground">Parts-table cells correct</div><div className="text-2xl font-bold">{okC}/{totalC}</div></div>
        <div className="rounded-xl border p-3"><div className="text-xs text-muted-foreground">Blank cells kept blank</div><div className="text-2xl font-bold">{empty ? `${empty.CORRECT}/${empty.CELLS}` : '…'}</div></div>
        <div className="rounded-xl border p-3"><div className="text-xs text-muted-foreground">Review threshold: <b className="font-mono">{threshold.toFixed(2)}</b></div>
          <input data-testid="threshold" type="range" min={0.9} max={0.99} step={0.01} value={threshold} onChange={(e) => setThreshold(Number(e.target.value))} className="w-full accent-[var(--brand)]" />
          <div className="text-xs"><b data-testid="queue-count">{queue.length}</b> of {totalF} fields go to a human ({queue.filter((q) => !q.IS_CORRECT).length} of them wrong)</div></div>
      </div>
      {err && <div className="rounded-lg border border-red-300 bg-red-50 p-3 text-sm text-red-800">{err}</div>}
      {busy && <div data-testid="busy" className="animate-pulse text-sm text-muted-foreground">{busy}</div>}

      {tab === 'form' && (
        <section className="grid gap-4 md:grid-cols-[minmax(0,5fr)_minmax(0,7fr)]">
          <div className="space-y-2">
            <div className="flex flex-wrap gap-1">{Array.from({ length: 12 }, (_, i) => i + 1).map((i) => (
              <button key={i} data-testid={'form-' + i} onClick={() => { setFormId(i); setRes(null); }} className={'h-7 w-8 rounded border text-xs ' + (formId === i ? 'border-[var(--brand)] bg-[var(--brand)] text-white' : 'hover:bg-muted')}>{i}</button>))}</div>
            {/* eslint-disable-next-line @next/next/no-img-element */}
            <img data-testid="scan" src={`/forms/claim_${String(formId).padStart(2, '0')}.png`} alt={`Scanned claim ${formId}`} className="w-full rounded-lg border shadow-sm" />
          </div>
          <div className="space-y-3">
            {Fields}
            <label className="flex items-center gap-2 text-sm"><input data-testid="parts-toggle" type="checkbox" checked={parts} onChange={(e) => setParts(e.target.checked)} className="h-4 w-4 accent-[var(--brand)]" /> Also extract the parts table (column_ordering)</label>
            <button data-testid="extract" onClick={extract} disabled={!!busy} className="rounded-lg bg-[var(--brand)] px-4 py-2 text-sm font-semibold text-white disabled:opacity-60">Extract claim {formId} live</button>
            {res && (
              <div data-testid="extract-result" className="space-y-3">
                <table className="w-full text-sm"><thead className="text-left text-xs text-muted-foreground"><tr><th className="py-1">Field</th><th>AI_EXTRACT value</th><th>Score</th><th>Answer key</th></tr></thead>
                  <tbody>{res.fields.map((f) => (
                    <tr key={f.field} className="border-t"><td className="py-1.5 pr-2 text-xs">{LABEL[f.field]}</td><td className="font-mono text-[13px]">{f.value || '—'}</td><td><Score s={f.score} t={threshold} /></td><td><Pill ok={!!f.correct}>{f.correct ? 'match' : 'expected ' + f.expected}</Pill></td></tr>))}</tbody></table>
                {res.table && (
                  <div className="rounded-lg border p-2"><div className="mb-1 flex justify-between text-xs text-muted-foreground"><span>Parts table</span><span>table score {res.table.score?.toFixed(2)}</span></div>
                    <table data-testid="parts-table" className="w-full font-mono text-[12px]"><thead className="text-left text-muted-foreground"><tr><th>part</th><th>qty</th><th>unit_price</th><th>line_total</th></tr></thead>
                      <tbody>{res.table.rows.map((r, i) => <tr key={i} className="border-t">{r.map((c) => <td key={c.col} className={'py-1 ' + (c.correct ? '' : 'text-red-700')}>{c.empty ? <span className="rounded bg-emerald-100 px-1 text-emerald-800">{c.value === '' ? 'blank ✓' : c.value}</span> : c.value || '—'}</td>)}</tr>)}</tbody></table></div>)}
                <div className="text-xs text-muted-foreground">1 AI_EXTRACT call · {(res.ms / 1000).toFixed(1)} s · {calls} live calls this session</div>
              </div>)}
          </div>
        </section>
      )}

      {tab === 'board' && (
        <section className="space-y-3">
          <p className="text-sm text-muted-foreground">FIELD_VERDICT is a dynamic table that grades every extracted value against the answer key in plain SQL. Click a field to drill down.</p>
          <table className="w-full overflow-hidden rounded-xl border text-sm"><thead className="bg-muted/50 text-left"><tr><th className="p-2">Field</th><th>Correct</th><th>Avg score</th><th>Min score</th></tr></thead>
            <tbody>{board.map((b) => [
              <tr key={b.FIELD_NAME} data-testid={'board-' + b.FIELD_NAME} onClick={() => drill(b.FIELD_NAME)} className="cursor-pointer border-t hover:bg-muted/40"><td className="p-2">{LABEL[b.FIELD_NAME]}</td><td className="font-mono">{b.CORRECT}/{b.FIELDS}</td><td className="font-mono">{Number(b.AVG_SCORE).toFixed(3)}</td><td className="font-mono">{Number(b.MIN_SCORE).toFixed(2)}</td></tr>,
              detail?.name === b.FIELD_NAME && <tr key={b.FIELD_NAME + 'd'} data-testid="drilldown" className="bg-muted/30"><td colSpan={4} className="p-2"><div className="grid gap-1 font-mono text-[12px] md:grid-cols-2">{detail.rows.map((d) => <div key={d.FORM_ID}>#{d.FORM_ID} {d.EXTRACTED_VALUE} <span className="text-muted-foreground">({Number(d.SCORE).toFixed(2)})</span> {d.IS_CORRECT ? '✓' : '✗ ' + d.EXPECTED_VALUE}</div>)}</div></td></tr>,
            ])}</tbody></table>
          <div className="rounded-xl border p-3 text-sm"><b>Review queue at {threshold.toFixed(2)}</b>: {queue.length} fields<div className="mt-1 flex flex-wrap gap-1">{queue.slice(0, 24).map((q) => <span key={q.FORM_ID + q.FIELD_NAME} className="rounded bg-amber-50 px-1.5 font-mono text-[11px]">#{q.FORM_ID} {q.FIELD_NAME} {Number(q.SCORE).toFixed(2)}</span>)}</div></div>
        </section>
      )}

      {tab === 'text' && (
        <section className="space-y-3">
          <p className="text-sm text-muted-foreground">Paste a claim email or note. The same fields, the same function, text instead of a file.</p>
          {Fields}
          <textarea data-testid="claim-text" value={text} maxLength={4000} onChange={(e) => setText(e.target.value)} rows={4} className="w-full rounded-lg border p-3 text-sm" />
          <button data-testid="extract-text" onClick={extractText} disabled={!!busy} className="rounded-lg bg-[var(--brand)] px-4 py-2 text-sm font-semibold text-white disabled:opacity-60">Extract from my text</button>
          {tres && (<div data-testid="text-result" className="grid gap-2 md:grid-cols-2">{tres.fields.map((f) => (
            <div key={f.field} className="flex items-center justify-between rounded-lg border p-2 text-sm"><span className="text-xs text-muted-foreground">{LABEL[f.field]}</span><span className="font-mono">{f.value || '—'}</span><Score s={f.score} t={threshold} /></div>))}
            <div className="text-xs text-muted-foreground md:col-span-2">1 AI_EXTRACT call · {(tres.ms / 1000).toFixed(1)} s · vague wording gets a lower score and lands in review</div></div>)}
        </section>
      )}

      {tab === 'how' && <HowItWorks />}

      <div className="space-y-2">
        <button data-testid="show-code" onClick={() => setShowCode(!showCode)} className="rounded-lg border px-3 py-1.5 text-sm hover:bg-muted">{showCode ? 'Hide' : 'Show me the code'} (last statement that ran)</button>
        {showCode && <CodePanel sql={sql} />}
      </div>
      <footer className="flex flex-wrap items-center gap-2 border-t pt-3 text-xs text-muted-foreground">
        Built with {BUILT.map(([n, u]) => <a key={n} href={u} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:bg-muted">{n}</a>)}
        <span className="ml-auto">12 scans · 12 batch AI_EXTRACT calls · tests: SQL 6/6, app 14/14, python 2/2</span>
      </footer>
    </main>
  );
}

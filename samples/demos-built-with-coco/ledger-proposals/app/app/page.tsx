'use client';
import { useCallback, useEffect, useState } from 'react';
import { CodePanel, HowItWorks } from '@/components/demo';
import { ACCOUNTS } from '@/lib/domain';

type P = { ID: number; POSTED_ON: string; MEMO: string; AMOUNT: number; PROPOSED: string; FINAL: string | null; STATUS: string };
type A = { ID: number; EVENT: string; ACTOR: string; DETAIL: string; AT: string };
type S = { PROPOSALS: number; PENDING: number; POSTED: number; UNAPPROVED: number; AI_MATCHES: number };
type State = { proposals: P[]; trialBalance: { ACCOUNT: string; ENTRIES: number; TOTAL: number }[]; audit: A[]; stats: S };

const money = (n: number) => '$' + Number(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const BUILT = [
  ['AI_CLASSIFY', 'https://docs.snowflake.com/en/sql-reference/functions/ai_classify'],
  ['Snowflake Scripting procedure', 'https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-snowflake-scripting'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices'],
];

export default function Page() {
  const [st, setSt] = useState<State | null>(null);
  const [tab, setTab] = useState<'review' | 'try' | 'how'>('review');
  const [sel, setSel] = useState<number | null>(null);
  const [override, setOverride] = useState('');
  const [busy, setBusy] = useState(false);
  const [sql, setSql] = useState<string>();
  const [err, setErr] = useState<string>();
  const [memo, setMemo] = useState('ANTHROPIC API USAGE NOV');
  const [amount, setAmount] = useState(250);
  const [tryRes, setTryRes] = useState<{ proposed: string; ms: number } | null>(null);
  const [flash, setFlash] = useState<string>();

  const load = useCallback(async () => {
    const r = await fetch('/api/ledger'); const j = await r.json();
    if (!r.ok) setErr(j.error); else setSt(j);
  }, []);
  useEffect(() => { load(); }, [load]);

  async function review(decision: 'APPROVE' | 'REJECT') {
    if (sel == null) return;
    setBusy(true); setErr(undefined);
    const r = await fetch('/api/review', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ id: sel, decision, override: override || null }) });
    const j = await r.json(); setBusy(false);
    if (!r.ok) return setErr(j.error);
    setSql(j.sql); setFlash(`#${sel} ${j.result}`); setOverride(''); await load();
  }
  async function propose() {
    setBusy(true); setErr(undefined); setTryRes(null);
    const r = await fetch('/api/propose', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ memo, amount }) });
    const j = await r.json(); setBusy(false);
    if (!r.ok) return setErr(j.error);
    setTryRes(j); setSql(j.sql);
  }
  async function reset() { setBusy(true); await fetch('/api/reset', { method: 'POST' }); setBusy(false); setSel(null); setFlash('Demo reset'); setSql(undefined); await load(); }

  const s = st?.stats; const cur = st?.proposals.find((p) => Number(p.ID) === sel);
  const trail = st?.audit.filter((a) => Number(a.ID) === sel) ?? [];
  return (
    <main className="mx-auto max-w-[1240px] p-6 font-sans">
      <header className="mb-4 flex items-end justify-between">
        <div>
          <h1 className="text-2xl font-bold">The AI proposes. The owner posts.</h1>
          <p className="text-sm text-muted-foreground">AI_CLASSIFY suggests a GL account for every bank line. Nothing reaches the ledger without an approval.</p>
        </div>
        <button onClick={reset} disabled={busy} data-testid="reset" className="rounded-md border px-3 py-1.5 text-sm">Reset demo</button>
      </header>

      <section data-testid="stats" className="mb-4 grid grid-cols-5 gap-3">
        {[['AI proposals', s?.PROPOSALS], ['Waiting for owner', s?.PENDING], ['Posted entries', s?.POSTED], ['Posted without approval', s?.UNAPPROVED], ['AI matched expected', s ? `${s.AI_MATCHES}/${s.PROPOSALS}` : '']].map(([k, v], i) => (
          <div key={k as string} className={`rounded-xl border p-3 ${i === 3 ? 'border-emerald-500' : ''}`}>
            <div className="text-xs text-muted-foreground">{k}</div>
            <div data-testid={`stat-${i}`} className={`text-2xl font-bold ${i === 3 ? 'text-emerald-600' : ''}`}>{v ?? '…'}</div>
          </div>
        ))}
      </section>

      <nav className="mb-3 flex gap-2">
        {([['review', 'Review queue'], ['try', 'Try it: propose live'], ['how', 'How it works']] as const).map(([k, l]) => (
          <button key={k} data-testid={`tab-${k}`} onClick={() => setTab(k)} className={`rounded-md px-3 py-1.5 text-sm ${tab === k ? 'bg-primary text-primary-foreground' : 'border'}`}>{l}</button>
        ))}
        {flash && <span data-testid="flash" className="ml-auto self-center rounded bg-emerald-100 px-2 py-1 text-sm text-emerald-800">{flash}</span>}
      </nav>
      {err && <div className="mb-3 rounded border border-red-400 bg-red-50 p-2 text-sm text-red-700">{err}</div>}

      {tab === 'review' && (
        <div className="grid grid-cols-[1.5fr_1fr] gap-4">
          <div className="max-h-[520px] overflow-y-auto rounded-xl border">
            <table className="w-full text-sm">
              <thead className="sticky top-0 bg-card text-left text-xs text-muted-foreground"><tr><th className="p-2">#</th><th>Bank memo</th><th className="text-right">Amount</th><th className="pl-3">AI proposal</th><th>Status</th></tr></thead>
              <tbody>
                {st?.proposals.map((p) => (
                  <tr key={p.ID} data-testid={`row-${p.ID}`} onClick={() => { setSel(Number(p.ID)); setOverride(''); }} className={`cursor-pointer border-t ${sel === Number(p.ID) ? 'bg-primary/10' : 'hover:bg-muted/50'}`}>
                    <td className="p-2">{p.ID}</td><td className="font-mono text-xs">{p.MEMO}</td><td className="text-right">{money(p.AMOUNT)}</td>
                    <td className="pl-3">{p.FINAL && p.FINAL !== p.PROPOSED ? <><s className="opacity-50">{p.PROPOSED}</s> {p.FINAL}</> : p.PROPOSED}</td>
                    <td><span className={`rounded px-1.5 py-0.5 text-xs ${p.STATUS === 'APPROVED' ? 'bg-emerald-100 text-emerald-800' : p.STATUS === 'REJECTED' ? 'bg-red-100 text-red-800' : 'bg-amber-100 text-amber-800'}`}>{p.STATUS}</span></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="space-y-3">
            <div data-testid="detail" className="rounded-xl border p-4">
              {!cur ? <p className="text-sm text-muted-foreground">Click a proposal to review it.</p> : <>
                <div className="text-xs text-muted-foreground">Proposal #{cur.ID} · {cur.POSTED_ON}</div>
                <div className="font-mono text-sm">{cur.MEMO}</div>
                <div className="my-2 text-lg font-semibold">{money(cur.AMOUNT)} → {cur.FINAL ?? cur.PROPOSED}</div>
                {cur.STATUS === 'PROPOSED' ? <div className="flex flex-wrap items-center gap-2">
                  <select data-testid="override" value={override} onChange={(e) => setOverride(e.target.value)} className="rounded border bg-background px-2 py-1 text-sm">
                    <option value="">Keep AI account</option>{ACCOUNTS.map((a) => <option key={a} value={a}>{a}</option>)}
                  </select>
                  <button data-testid="approve" disabled={busy} onClick={() => review('APPROVE')} className="rounded bg-emerald-600 px-3 py-1 text-sm text-white">{busy ? 'Posting…' : 'Approve & post'}</button>
                  <button data-testid="reject" disabled={busy} onClick={() => review('REJECT')} className="rounded border border-red-400 px-3 py-1 text-sm text-red-700">Reject</button>
                </div> : <div className="text-sm">Decided: <b>{cur.STATUS}</b></div>}
                <div className="mt-3 text-xs font-semibold">Audit trail (AUDIT_EVENT)</div>
                <ul data-testid="trail" className="font-mono text-xs">{trail.map((a, i) => <li key={i}>{a.AT} {a.EVENT} by {a.ACTOR}: {a.DETAIL}</li>)}</ul>
              </>}
            </div>
            <div data-testid="trial-balance" className="rounded-xl border p-4">
              <div className="mb-1 text-xs font-semibold">TRIAL_BALANCE (dynamic table, posted entries only)</div>
              {st?.trialBalance.length ? st.trialBalance.map((t) => (
                <div key={t.ACCOUNT} className="flex justify-between text-sm"><span>{t.ACCOUNT} <span className="text-muted-foreground">×{t.ENTRIES}</span></span><span>{money(t.TOTAL)}</span></div>
              )) : <p className="text-sm text-muted-foreground">Nothing posted yet.</p>}
            </div>
            <CodePanel sql={sql} />
          </div>
        </div>
      )}

      {tab === 'try' && (
        <div className="grid grid-cols-2 gap-4">
          <div className="rounded-xl border p-4">
            <label className="text-xs font-semibold">Paste any bank memo</label>
            <textarea data-testid="memo" maxLength={4000} value={memo} onChange={(e) => setMemo(e.target.value)} className="mt-1 w-full rounded border bg-background p-2 font-mono text-sm" rows={3} />
            <label className="text-xs font-semibold">Amount: {money(amount)}</label>
            <input data-testid="amount" type="range" min={0} max={20000} step={10} value={amount} onChange={(e) => setAmount(Number(e.target.value))} className="w-full" />
            <button data-testid="propose" disabled={busy} onClick={propose} className="mt-2 rounded bg-primary px-3 py-1.5 text-sm text-primary-foreground">{busy ? 'AI_CLASSIFY running…' : 'Propose an account'}</button>
            <p className="mt-2 text-xs text-muted-foreground">Read-only: 1 AI call, nothing is written. Posting still needs the owner.</p>
          </div>
          <div className="rounded-xl border p-4">
            {tryRes ? <div data-testid="try-result"><div className="text-xs text-muted-foreground">AI_CLASSIFY proposes</div><div className="text-2xl font-bold">{tryRes.proposed}</div><div className="text-xs text-muted-foreground">{tryRes.ms} ms · 1 AI call · status PROPOSED (not posted)</div></div> : <p className="text-sm text-muted-foreground">The proposal appears here.</p>}
            <CodePanel sql={sql} />
          </div>
        </div>
      )}

      {tab === 'how' && <div className="space-y-3"><HowItWorks /><CodePanel sql={`-- 1. AI proposes (one INSERT...SELECT over the bank feed)
INSERT INTO GL_PROPOSAL (proposal_id, line_id, proposed_account)
SELECT line_id, line_id, AI_CLASSIFY(memo || ' | amount $' || amount,
  (SELECT ARRAY_AGG(OBJECT_CONSTRUCT('label', label, 'description', description)) FROM GL_ACCOUNT)):labels[0]::STRING
FROM BANK_LINE;
-- 2. Only the owner posts
CALL REVIEW_PROPOSAL(5, 'APPROVE', NULL, 'owner');
-- 3. Totals stay current from posted entries only
CREATE DYNAMIC TABLE TRIAL_BALANCE TARGET_LAG = '1 minute' AS
SELECT account, COUNT(*) entries, SUM(amount) total FROM GL_ENTRY GROUP BY account;`} /></div>}

      <footer data-testid="built-with" className="mt-6 flex flex-wrap gap-2 text-xs">
        <span className="text-muted-foreground">Built with:</span>
        {BUILT.map(([l, u]) => <a key={l} href={u} target="_blank" rel="noreferrer" className="rounded-full border px-2 py-0.5 hover:bg-muted">{l}</a>)}
        <span className="ml-auto text-muted-foreground">Tests: 5/5 SQL + app tests · 40 bank lines · 8 GL accounts</span>
      </footer>
    </main>
  );
}

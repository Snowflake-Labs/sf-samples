'use client';
import { useEffect, useState } from 'react';
import { HowItWorks } from '@/components/qci/how-it-works';
import { CodePanel } from '@/components/qci/code-panel';

type Finding = Record<string, string | number | boolean>;
type Inv = { years: number; ms: number; findings: Finding[]; total: number; vulnerable: number; exposed: number; accuracy: { total: number; correct: number }; sql: string; error?: string };
type Cls = { family: string; ms: number; quantumVulnerable: boolean; sql: string; error?: string };

const EXAMPLES = ['ssl_ecdh_curve prime256v1; ssl_certificate ecdsa-p256.pem', 'ssl_ecdh_curve X25519MLKEM768:X25519', 'jwt.encode(payload, key, algorithm="RS256")'];
const BUILT = [
  ['AI_CLASSIFY', 'https://docs.snowflake.com/en/sql-reference/functions/ai_classify'],
  ['Dynamic tables', 'https://docs.snowflake.com/en/user-guide/dynamic-tables/best-practices'],
  ['Data metric functions', 'https://docs.snowflake.com/en/user-guide/data-quality-custom-dmfs'],
];
const famColor: Record<string, string> = { RSA: '#e05d5d', ECC: '#e0975d', POST_QUANTUM: '#3fae7a', SYMMETRIC: '#6d8bd0' };

export default function Page() {
  const [tab, setTab] = useState<'inventory' | 'try' | 'how'>('inventory');
  const [years, setYears] = useState(10);
  const [inv, setInv] = useState<Inv | null>(null);
  const [sel, setSel] = useState<Finding | null>(null);
  const [showCode, setShowCode] = useState(false);
  const [snippet, setSnippet] = useState(EXAMPLES[0]);
  const [cls, setCls] = useState<Cls | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    const t = setTimeout(() => fetch(`/api/inventory?years=${years}`).then((r) => r.json()).then(setInv), 150);
    return () => clearTimeout(t);
  }, [years]);

  async function classify() {
    setBusy(true); setCls(null);
    const r = await fetch('/api/classify', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ snippet }) });
    setCls(await r.json()); setBusy(false);
  }

  const card = 'rounded-xl border bg-card p-4';
  return (
    <main className="mx-auto max-w-6xl space-y-5 p-6">
      <header className="flex items-end justify-between">
        <div>
          <h1 className="text-3xl font-bold">Quantum-risk crypto inventory</h1>
          <p className="text-muted-foreground">Which encrypted data could be harvested today and decrypted once quantum arrives?</p>
        </div>
        <nav className="flex gap-2">
          {(['inventory', 'try', 'how'] as const).map((t) => (
            <button key={t} data-testid={`tab-${t}`} onClick={() => setTab(t)}
              className={`rounded-lg px-4 py-2 font-medium ${tab === t ? 'bg-[var(--brand)] text-white' : 'border'}`}>
              {t === 'inventory' ? 'Backlog' : t === 'try' ? 'Try it' : 'How it works'}
            </button>
          ))}
        </nav>
      </header>

      {inv && !inv.error && (
        <section className="grid grid-cols-4 gap-3">
          <div className={card}><div className="text-sm text-muted-foreground">Findings scanned</div><div className="text-3xl font-bold">{inv.total}</div></div>
          <div className={card}><div className="text-sm text-muted-foreground">AI_CLASSIFY accuracy</div><div className="text-3xl font-bold">{inv.accuracy.correct}/{inv.accuracy.total}</div></div>
          <div className={card}><div className="text-sm text-muted-foreground">Quantum-vulnerable (RSA/ECC)</div><div className="text-3xl font-bold">{inv.vulnerable}</div></div>
          <div className={`${card} border-[#e05d5d]`}><div className="text-sm text-muted-foreground">Exposed at {inv.years}y horizon</div><div data-testid="exposed-count" className="text-3xl font-bold text-[#e05d5d]">{inv.exposed}</div></div>
        </section>
      )}
      {inv?.error && <div className="rounded-lg border border-red-400 p-3">{inv.error}</div>}

      {tab === 'inventory' && inv && !inv.error && (
        <section className="space-y-3">
          <div className={`${card} flex items-center gap-4`}>
            <label htmlFor="years" className="font-medium">Years until a quantum computer breaks RSA/ECC:</label>
            <input id="years" data-testid="years-slider" type="range" min={1} max={30} value={years} onChange={(e) => setYears(Number(e.target.value))} className="w-72 accent-[var(--brand)]" />
            <span data-testid="years-value" className="w-12 text-2xl font-bold">{years}</span>
            <span className="text-sm text-muted-foreground">query {inv.ms} ms</span>
            <button data-testid="toggle-code" onClick={() => setShowCode(!showCode)} className="ml-auto rounded-lg border px-3 py-1">{showCode ? 'Hide' : 'Show me the code'}</button>
          </div>
          {showCode && <CodePanel sql={inv.sql} label="Ran just now" />}
          <div className="grid grid-cols-[1fr_360px] gap-3">
            <div className={`${card} max-h-[460px] overflow-auto p-0`}>
              <table className="w-full text-sm">
                <thead className="sticky top-0 bg-card"><tr className="text-left"><th className="p-2">System</th><th>Algorithm</th><th>Data</th><th>Needs (y)</th><th>Status</th></tr></thead>
                <tbody>
                  {inv.findings.map((f) => (
                    <tr key={String(f.finding_id)} data-testid="finding-row" onClick={() => setSel(f)} className={`cursor-pointer border-t hover:bg-muted ${sel?.finding_id === f.finding_id ? 'bg-muted' : ''}`}>
                      <td className="p-2 font-medium">{String(f.system_name)}</td>
                      <td><span className="rounded px-2 py-0.5 text-xs font-semibold text-white" style={{ background: famColor[String(f.predicted_family)] }}>{String(f.predicted_family)}</span></td>
                      <td>{String(f.data_class)}</td>
                      <td>{String(f.years_protection_needed)}</td>
                      <td>{f.exposed ? <b className="text-[#e05d5d]">EXPOSED</b> : f.quantum_vulnerable ? 'migrate' : 'ok'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <aside data-testid="drilldown" className={card}>
              {sel ? (
                <div className="space-y-2">
                  <div className="text-xl font-bold">{String(sel.system_name)}</div>
                  <div className="font-mono text-xs text-muted-foreground">{String(sel.source_path)}</div>
                  <pre className="whitespace-pre-wrap rounded bg-muted p-2 font-mono text-sm">{String(sel.snippet)}</pre>
                  <div>AI_CLASSIFY label: <b>{String(sel.predicted_family)}</b></div>
                  <div>Data shelf life: <b>{String(sel.data_shelf_life_years)}y</b> + migration: <b>{String(sel.migration_years)}y</b> = <b>{String(sel.years_protection_needed)}y</b></div>
                  <div className={sel.exposed ? 'font-bold text-[#e05d5d]' : ''}>{sel.exposed ? `Exposed: needs ${sel.years_protection_needed}y of secrecy, quantum in ${years}y.` : sel.quantum_vulnerable ? 'Vulnerable, but migrates in time at this horizon.' : 'Not breakable by Shor\'s algorithm.'}</div>
                </div>
              ) : <div className="text-muted-foreground">Click a finding to see the snippet, the AI label and the exposure math.</div>}
            </aside>
          </div>
        </section>
      )}

      {tab === 'try' && (
        <section className={`${card} space-y-3`}>
          <div className="font-medium">Paste any crypto config or code line. AI_CLASSIFY labels it live (1 AI call).</div>
          <div className="flex gap-2">{EXAMPLES.map((e) => <button key={e} onClick={() => setSnippet(e)} className="rounded border px-2 py-1 font-mono text-xs">{e.slice(0, 34)}…</button>)}</div>
          <textarea data-testid="snippet-input" value={snippet} maxLength={4000} onChange={(e) => setSnippet(e.target.value)} className="h-24 w-full rounded-lg border bg-background p-3 font-mono" />
          <button data-testid="classify-btn" onClick={classify} disabled={busy} className="rounded-lg bg-[var(--brand)] px-5 py-2 font-semibold text-white">{busy ? 'Classifying…' : 'Classify with AI_CLASSIFY'}</button>
          {cls && !cls.error && (
            <div data-testid="classify-result" className="space-y-3">
              <div className="text-2xl">Label: <b style={{ color: famColor[cls.family] }}>{cls.family}</b> · {cls.quantumVulnerable ? <b className="text-[#e05d5d]">quantum-vulnerable</b> : <b className="text-[#3fae7a]">quantum-safe</b>} <span className="text-sm text-muted-foreground">({cls.ms} ms)</span></div>
              <CodePanel sql={cls.sql} label="The exact SQL that ran" />
            </div>
          )}
          {cls?.error && <div className="text-red-500">{cls.error}</div>}
        </section>
      )}

      {tab === 'how' && <section className={card}><HowItWorks /></section>}

      <footer className="flex gap-3 text-sm text-muted-foreground">Built with: {BUILT.map(([n, u]) => <a key={n} href={u} className="underline">{n}</a>)} · synthetic data</footer>
    </main>
  );
}

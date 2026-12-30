'use client';
// "Why this number?": any number on the stage can open a drawer with the exact SQL that produced it,
// a receipt (rows, time, model calls) and the first rows. Replaces the "Show me the code" toggle.
import { createContext, useCallback, useContext, useEffect, useState, type ReactNode } from 'react';
import { Sql } from './sql';

export type Inspect = { title: string; sql: string; receipt?: string; rows?: Record<string, unknown>[]; note?: string; eyebrow?: string; sqlLabel?: string };
const Ctx = createContext<(x: Inspect) => void>(() => {});
export const useInspect = () => useContext(Ctx);

export function InspectorProvider({ children }: { children: ReactNode }) {
  const [x, setX] = useState<Inspect | null>(null);
  const [copied, setCopied] = useState(false);
  const close = useCallback(() => setX(null), []);
  useEffect(() => {
    const on = (e: KeyboardEvent) => { if (e.key === 'Escape') close(); };
    window.addEventListener('keydown', on);
    return () => window.removeEventListener('keydown', on);
  }, [close]);
  const cols = x?.rows?.length ? Object.keys(x.rows[0]).slice(0, 6) : [];
  return (
    <Ctx.Provider value={(v) => { setCopied(false); setX(v); }}>
      {children}
      {x && (
        <div className="fixed inset-0 z-40 flex justify-end bg-black/50" onClick={close} data-testid="inspector">
          <div className="stage-drawer h-full w-full max-w-[560px] overflow-auto border-l border-[var(--stage-line)] bg-[var(--stage-panel)] p-6 text-[var(--stage-text)]"
            onClick={(e) => e.stopPropagation()} role="dialog" aria-label={x.title}>
            <div className="flex items-start justify-between gap-4">
              <div>
                <div className="text-[11px] font-semibold uppercase tracking-[.2em] stage-accent">{x.eyebrow ?? 'Why this number?'}</div>
                <h2 className="mt-1 text-xl font-bold">{x.title}</h2>
              </div>
              <button className="stage-kbd" onClick={close} aria-label="Close">esc</button>
            </div>
            {x.note && <p className="mt-3 text-sm leading-relaxed stage-dim">{x.note}</p>}
            {x.receipt && <div className="mt-4 rounded-lg border border-[var(--stage-line)] px-3 py-2 font-mono text-xs stage-accent">{x.receipt}</div>}
            <div className="mt-4 flex items-center justify-between text-xs stage-dim">
              <span>{x.sqlLabel ?? 'SQL that produced it'}</span>
              <button className="underline" onClick={() => navigator.clipboard?.writeText(x.sql).then(() => setCopied(true))}>{copied ? 'copied' : 'copy'}</button>
            </div>
            <Sql sql={x.sql} />
            {cols.length > 0 && (
              <div className="mt-4 overflow-x-auto">
                <table className="w-full text-xs">
                  <thead><tr className="text-left stage-dim">{cols.map((c) => <th key={c} className="py-1 pr-3 font-mono font-normal">{c}</th>)}</tr></thead>
                  <tbody>{x.rows!.slice(0, 8).map((r, k) => (
                    <tr key={k} className="border-t border-[var(--stage-line)]">{cols.map((c) => <td key={c} className="py-1 pr-3 font-mono">{String(r[c]).slice(0, 40)}</td>)}</tr>))}</tbody>
                </table>
              </div>
            )}
          </div>
        </div>
      )}
    </Ctx.Provider>
  );
}

/** Wrap a number: clicking it opens the inspector. */
export function Why({ what, children }: { what: Inspect; children: ReactNode }) {
  const open = useInspect();
  return <button type="button" className="stage-why" onClick={() => open(what)} title="Why this number?">{children}</button>;
}

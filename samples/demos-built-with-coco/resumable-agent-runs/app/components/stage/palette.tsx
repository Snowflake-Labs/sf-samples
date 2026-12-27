'use client';
// Command palette (Cmd/Ctrl+K) and toasts. Toasts carry a receipt for every action that touched
// Snowflake ("UPDATE + REFRESH in 812 ms · 0 model calls"), so the cost of each click is visible.
import { createContext, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react';

export type Action = { id: string; label: string; hint?: string; run: () => void };
type Toast = { id: number; title: string; detail?: string; tone?: 'good' | 'bad' };
const ToastCtx = createContext<(t: Omit<Toast, 'id'>) => void>(() => {});
export const useToast = () => useContext(ToastCtx);

export function Toaster({ children }: { children: ReactNode }) {
  const [list, setList] = useState<Toast[]>([]);
  const seq = useRef(0);
  const push = (t: Omit<Toast, 'id'>) => {
    const id = ++seq.current;
    setList((l) => [...l.slice(-2), { ...t, id }]);
    setTimeout(() => setList((l) => l.filter((x) => x.id !== id)), 4500);
  };
  return (
    <ToastCtx.Provider value={push}>
      {children}
      <div className="pointer-events-none fixed bottom-5 right-5 z-50 flex w-[360px] flex-col gap-2" aria-live="polite">
        {list.map((t) => (
          <div key={t.id} data-testid="toast" className="stage-pop pointer-events-auto rounded-xl border border-[var(--stage-line)] bg-[var(--stage-raise)] px-4 py-3 text-[var(--stage-text)] shadow-2xl">
            <div className={`text-sm font-semibold ${t.tone === 'bad' ? 'text-[var(--bad)]' : ''}`}>{t.title}</div>
            {t.detail && <div className="mt-0.5 font-mono text-xs stage-accent">{t.detail}</div>}
          </div>
        ))}
      </div>
    </ToastCtx.Provider>
  );
}

export function CommandPalette({ actions }: { actions: Action[] }) {
  const [open, setOpen] = useState(false), [q, setQ] = useState(''), [sel, setSel] = useState(0);
  useEffect(() => {
    const on = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); setOpen((o) => !o); setQ(''); setSel(0); }
      else if (e.key === 'Escape') setOpen(false);
    };
    window.addEventListener('keydown', on);
    return () => window.removeEventListener('keydown', on);
  }, []);
  const shown = useMemo(() => actions.filter((a) => a.label.toLowerCase().includes(q.toLowerCase())), [actions, q]);
  if (!open) return null;
  const run = (a?: Action) => { if (a) { setOpen(false); a.run(); } };
  return (
    <div className="fixed inset-0 z-50 grid place-items-start bg-black/50 pt-[14vh]" onClick={() => setOpen(false)} data-testid="palette">
      <div className="stage-pop mx-auto w-[560px] overflow-hidden rounded-2xl border border-[var(--stage-line)] bg-[var(--stage-panel)] text-[var(--stage-text)] shadow-2xl" onClick={(e) => e.stopPropagation()}>
        <input autoFocus value={q} onChange={(e) => { setQ(e.target.value); setSel(0); }} placeholder="Jump to a step or run an action…"
          onKeyDown={(e) => { if (e.key === 'ArrowDown') setSel((s) => Math.min(s + 1, shown.length - 1)); if (e.key === 'ArrowUp') setSel((s) => Math.max(s - 1, 0)); if (e.key === 'Enter') run(shown[sel]); }}
          className="w-full border-b border-[var(--stage-line)] bg-transparent px-5 py-4 text-base outline-none placeholder:text-[var(--stage-dim)]" />
        <ul className="max-h-80 overflow-auto p-2">
          {shown.map((a, k) => (
            <li key={a.id}><button onClick={() => run(a)} onMouseEnter={() => setSel(k)}
              className={`flex w-full justify-between rounded-lg px-3 py-2 text-left text-sm ${k === sel ? 'bg-white/[.06]' : ''}`}>
              <span>{a.label}</span>{a.hint && <span className="stage-kbd">{a.hint}</span>}</button></li>))}
          {!shown.length && <li className="px-3 py-2 text-sm stage-dim">No match</li>}
        </ul>
      </div>
    </div>
  );
}

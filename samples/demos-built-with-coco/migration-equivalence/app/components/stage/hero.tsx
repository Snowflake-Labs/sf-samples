'use client';
// Outcome hero: the value first. One big animated number, the claim in plain words, and a
// before/after bar pair so the size of the win is visible at a glance.
import { useEffect, useRef, useState, type ReactNode } from 'react';

export function CountUp({ value, ms = 900, format = (n: number) => Math.round(n).toLocaleString() }: {
  value: number; ms?: number; format?: (n: number) => string;
}) {
  const [n, setN] = useState(value);
  const from = useRef(value);
  useEffect(() => {
    const a = from.current, b = value;
    if (a === b || typeof window === 'undefined' || window.matchMedia('(prefers-reduced-motion: reduce)').matches) { setN(b); from.current = b; return; }
    let raf = 0; const t0 = performance.now();
    const tick = (t: number) => {
      const p = Math.min(1, (t - t0) / ms), e = 1 - Math.pow(1 - p, 3);
      setN(a + (b - a) * e);
      if (p < 1) raf = requestAnimationFrame(tick); else from.current = b;
    };
    raf = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(raf);
  }, [value, ms]);
  return <span className="tabular-nums">{format(n)}</span>;
}

export type Compare = { label: string; value: number; display: string; tone?: 'good' | 'bad' | 'dim' };

export function OutcomeHero({ eyebrow, big, claim, compare, foot }: {
  eyebrow: string; big: ReactNode; claim: ReactNode; compare: Compare[]; foot?: ReactNode;
}) {
  const max = Math.max(...compare.map((c) => c.value), 1);
  return (
    <section className="stage-panel stage-glow grid gap-6 p-6 md:grid-cols-[minmax(0,1fr)_minmax(0,1.1fr)]" data-testid="hero">
      <div>
        <div className="text-[11px] font-semibold uppercase tracking-[.2em] stage-dim">{eyebrow}</div>
        <div className="mt-2 text-6xl font-extrabold leading-none tracking-tight stage-accent">{big}</div>
        <p className="mt-3 max-w-md text-lg leading-snug">{claim}</p>
      </div>
      <div className="flex flex-col justify-center gap-3">
        {compare.map((c) => (
          <div key={c.label}>
            <div className="mb-1 flex justify-between text-sm"><span className="stage-dim">{c.label}</span><span className="font-semibold tabular-nums">{c.display}</span></div>
            <div className="h-3 overflow-hidden rounded-full bg-white/[.06]">
              <div className="h-full rounded-full transition-[width] duration-700 ease-out"
                style={{ width: `${(c.value / max) * 100}%`, background: c.tone === 'good' ? 'var(--accent-stage)' : c.tone === 'bad' ? 'var(--bad)' : 'var(--stage-dim)' }} />
            </div>
          </div>
        ))}
        {foot && <div className="pt-1 text-xs stage-dim">{foot}</div>}
      </div>
    </section>
  );
}

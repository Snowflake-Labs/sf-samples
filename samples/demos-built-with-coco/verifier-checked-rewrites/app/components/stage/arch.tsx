'use client';
// Architecture, one click away. Pass `arch` to StoryShell and the shell gives every app:
//  - the rail mini-map as a button that opens the full diagram over any step (also: A key, openArch()),
//  - an overlay with the full Flow, the current step's nodes lit, and a 3-part overview (in / Snowflake / out),
//  - an overview strip under the stop-1 outcome: 4-5 boxes joined by arrows, also opening the overlay.
// The tour stays outcome-first; the big picture is always available without waiting for the last step.
import { useEffect, useState, type ReactNode } from 'react';
import { Flow, type FlowEdge, type FlowNode } from './flow';

export type ArchStop = { label: string; sub: string; both?: boolean }; // `both`: the link to the NEXT stop runs both ways
export type Arch = {
  nodes: FlowNode[]; edges: FlowEdge[];
  active: Record<string, string[]>;           // step id -> nodes that step touches
  overview: { input: ReactNode; snowflake: ReactNode; output: ReactNode };
  strip: ArchStop[];
};

const EVT = 'stage:arch';
export const openArch = () => window.dispatchEvent(new Event(EVT));

// The always-visible entry point: sits under the app title at the top of the rail, so it never moves.
// It pulses for the first few seconds of a visit so a first-time viewer notices it.
export function ArchButton() {
  const [hint, setHint] = useState(true);
  useEffect(() => { const t = setTimeout(() => setHint(false), 4000); return () => clearTimeout(t); }, []);
  return (
    <button onClick={openArch} data-testid="arch-button" title="Open the architecture (A)"
      className={`stage-btn mt-4 w-full justify-center gap-2 ${hint ? 'stage-pulse' : ''}`}>
      <Diagram /> Architecture <span className="stage-kbd">A</span>
    </button>
  );
}

export function ArchMap({ arch, active }: { arch: Arch; active?: string[] }) {
  return (
    <button onClick={openArch} data-testid="arch-map" title="Open the architecture (A)"
      className="group stage-panel block w-full p-3 text-left transition-colors hover:border-[var(--accent-stage)]">
      <div className="mb-2 flex items-center text-[10px] font-semibold uppercase tracking-[.18em] stage-dim">
        Where this step runs
        <span className="ml-auto flex items-center gap-1 normal-case tracking-normal group-hover:text-[var(--accent-stage)]">
          <Expand /> Architecture <span className="stage-kbd">A</span>
        </span>
      </div>
      <Flow nodes={arch.nodes} edges={arch.edges} active={active} compact />
    </button>
  );
}

export function ArchOverlay({ arch, active, stepTitle }: { arch: Arch; active?: string[]; stepTitle: string }) {
  const [open, setOpen] = useState(false);
  useEffect(() => {
    const show = () => setOpen(true);
    const key = (e: KeyboardEvent) => {
      const t = e.target as HTMLElement | null;
      if (e.key === 'Escape') { setOpen(false); return; }
      if (e.metaKey || e.ctrlKey || e.altKey || (t && /INPUT|TEXTAREA|SELECT/.test(t.tagName))) return;
      if (e.key === 'a' || e.key === 'A') setOpen((o) => !o);
    };
    window.addEventListener(EVT, show); window.addEventListener('keydown', key);
    return () => { window.removeEventListener(EVT, show); window.removeEventListener('keydown', key); };
  }, []);
  if (!open) return null;
  const parts: [string, ReactNode][] = [['Goes in', arch.overview.input], ['Snowflake does', arch.overview.snowflake], ['Comes out', arch.overview.output]];
  return (
    <div className="fixed inset-0 z-50 grid place-items-center bg-black/70 p-6 backdrop-blur-sm" onClick={() => setOpen(false)} data-testid="arch-overlay">
      <div className="stage-pop stage-panel w-full max-w-[1180px] p-6" onClick={(e) => e.stopPropagation()} role="dialog" aria-label="Architecture">
        <div className="flex items-start">
          <div>
            <div className="text-[11px] font-semibold uppercase tracking-[.2em] stage-accent">Architecture</div>
            <div className="mt-1 text-sm stage-dim">Lit: what <span className="text-[var(--stage-text)]">{stepTitle}</span> touches. Arrows show which way data moves.</div>
          </div>
          <button className="stage-btn stage-ghost ml-auto" onClick={() => setOpen(false)}>Close <span className="stage-kbd">Esc</span></button>
        </div>
        <div className="mt-4 grid gap-3 md:grid-cols-3">
          {parts.map(([h, b], k) => (
            <div key={h} className="stage-raise rounded-xl p-4">
              <div className="flex items-center gap-2 text-[10px] font-semibold uppercase tracking-[.18em] stage-accent">
                <span className="grid h-5 w-5 place-items-center rounded-full bg-[var(--accent-stage)] text-[10px] text-[#0a0c10]">{k + 1}</span>{h}
              </div>
              <div className="mt-2 text-[13.5px] leading-snug">{b}</div>
            </div>
          ))}
        </div>
        <div className="mt-5"><Flow nodes={arch.nodes} edges={arch.edges} active={active} /></div>
      </div>
    </div>
  );
}

export function ArchStrip({ strip }: { strip: ArchStop[] }) {
  return (
    <button onClick={openArch} data-testid="arch-strip" title="Open the architecture (A)"
      className="group stage-panel stage-in block w-full p-4 text-left transition-colors hover:border-[var(--accent-stage)]">
      <div className="mb-3 flex items-center text-[10px] font-semibold uppercase tracking-[.18em] stage-dim">
        How it fits
        <span className="ml-auto flex items-center gap-1 normal-case tracking-normal group-hover:text-[var(--accent-stage)]"><Expand /> Full architecture <span className="stage-kbd">A</span></span>
      </div>
      <div className="flex items-stretch">
        {strip.map((s, k) => (
          <div key={s.label} className="flex min-w-0 flex-1 items-center">
            <div className="stage-raise min-w-0 flex-1 rounded-xl px-3 py-2.5">
              <div className="truncate font-mono text-[12px] font-bold stage-accent">{s.label}</div>
              <div className="truncate text-[11.5px] stage-dim">{s.sub}</div>
            </div>
            {k < strip.length - 1 && <Arrow both={s.both} />}
          </div>
        ))}
      </div>
    </button>
  );
}

// Connector between strip boxes: always an arrowhead (two for a request/response link).
function Arrow({ both }: { both?: boolean }) {
  return (
    <svg width="34" height="14" viewBox="0 0 34 14" className="shrink-0" aria-hidden data-dir={both ? 'both' : 'one'}>
      <path d={both ? 'M9,7 L25,7' : 'M4,7 L25,7'} stroke="var(--accent-stage)" strokeWidth="2" />
      <path d="M23,1.5 L32,7 L23,12.5 L25.5,7 z" fill="var(--accent-stage)" />
      {both && <path d="M11,1.5 L2,7 L11,12.5 L8.5,7 z" fill="var(--accent-stage)" />}
    </svg>
  );
}

function Diagram() {
  return <svg width="14" height="14" viewBox="0 0 14 14" aria-hidden><rect x="1" y="1" width="5" height="4" rx="1" fill="none" stroke="currentColor" strokeWidth="1.4" /><rect x="8" y="9" width="5" height="4" rx="1" fill="none" stroke="currentColor" strokeWidth="1.4" /><path d="M3.5 5v4.5h3.2" fill="none" stroke="currentColor" strokeWidth="1.4" /><path d="M6.2 8 8 9.5 6.2 11z" fill="currentColor" /></svg>;
}

function Expand() {
  return <svg width="11" height="11" viewBox="0 0 12 12" aria-hidden><path d="M7 1h4v4M5 11H1V7M11 1 7 5M1 11l4-4" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" /></svg>;
}

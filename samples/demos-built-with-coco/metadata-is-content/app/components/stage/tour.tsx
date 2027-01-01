'use client';
// Presenter mode: ?tour=auto plays the story by itself. Each step shows its caption, runs its scripted
// actions with a visible cursor (click, set a value, wait for a result), dwells, then advances.
// Space pauses or resumes, Esc stops. Recordings become one deterministic take; booths can loop it.
import { useEffect, useRef, useState } from 'react';

export type TourAction =
  | { click: string; say?: string; wait?: number; waitFor?: string }  // CSS selector to click; optionally wait for a result
  | { set: string; value: string | number; say?: string; wait?: number } // set an <input>/<select>/<textarea> value as a user would
  | { wait: number; say?: string };
export type Tour = Record<string, TourAction[]>; // step id -> actions

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function find(sel: string, ms = 20000) {
  const t0 = Date.now();
  while (Date.now() - t0 < ms) { const e = document.querySelector<HTMLElement>(sel); if (e) return e; await sleep(150); }
  return null;
}
// React tracks input values itself: set through the native setter, then fire the events React listens to.
function setValue(el: HTMLElement, v: string) {
  const proto = el instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : el instanceof HTMLSelectElement ? HTMLSelectElement.prototype : HTMLInputElement.prototype;
  Object.getOwnPropertyDescriptor(proto, 'value')?.set?.call(el, v);
  el.dispatchEvent(new Event('input', { bubbles: true })); el.dispatchEvent(new Event('change', { bubbles: true }));
}

/** Reload into presenter mode from the first step (e.g. a CommandPalette action). */
export const startTour = () => { const u = new URL(window.location.href); u.searchParams.set('tour', 'auto'); u.searchParams.delete('step'); window.location.href = u.toString(); };

export function useTourMode() {
  const [on, setOn] = useState(false);
  useEffect(() => { setOn(new URLSearchParams(window.location.search).get('tour') === 'auto'); }, []);
  return on;
}

export function Presenter({ steps, i, go, tour, dwell = 3500, loop = false }: {
  steps: { id: string; title: string; body: string }[]; i: number; go: (k: number) => void; tour?: Tour; dwell?: number; loop?: boolean;
}) {
  const [caption, setCaption] = useState(steps[i]?.body ?? '');
  const [cursor, setCursor] = useState<{ x: number; y: number; down: boolean } | null>(null);
  const [paused, setPaused] = useState(false);
  const [stopped, setStopped] = useState(false);
  const pausedRef = useRef(false); pausedRef.current = paused;
  const stopRef = useRef(false); stopRef.current = stopped;

  useEffect(() => {
    const key = (e: KeyboardEvent) => { if (e.key === ' ') { e.preventDefault(); setPaused((p) => !p); } if (e.key === 'Escape') setStopped(true); };
    window.addEventListener('keydown', key); return () => window.removeEventListener('keydown', key);
  }, []);

  useEffect(() => {
    let cancelled = false;
    const hold = async (ms: number) => { let left = ms; while (left > 0 && !cancelled) { await sleep(100); if (!pausedRef.current) left -= 100; } };
    const point = async (el: HTMLElement) => {
      el.scrollIntoView({ block: 'center', behavior: 'smooth' }); await hold(450);
      const r = el.getBoundingClientRect(); setCursor({ x: r.left + r.width / 2, y: r.top + r.height / 2, down: false }); await hold(650);
      setCursor((c) => c && { ...c, down: true }); await hold(160); setCursor((c) => c && { ...c, down: false });
    };
    (async () => {
      if (stopRef.current) return;
      const s = steps[i]; setCaption(s.body); await hold(1200);
      for (const a of tour?.[s.id] ?? []) {
        if (cancelled || stopRef.current) return;
        if (a.say) setCaption(a.say);
        if ('click' in a) { const el = await find(a.click); if (el) { await point(el); el.click(); } if (a.waitFor) await find(a.waitFor, 60000); }
        else if ('set' in a) { const el = await find(a.set); if (el) { await point(el); setValue(el, String(a.value)); } }
        await hold(a.wait ?? 1200);
      }
      await hold(dwell);
      if (cancelled || stopRef.current) return;
      if (i < steps.length - 1) go(i + 1); else if (loop) go(0); else setStopped(true);
    })();
    return () => { cancelled = true; };
  }, [i]); // eslint-disable-line react-hooks/exhaustive-deps

  if (stopped) return null;
  return (
    <>
      <div className="fixed inset-x-0 top-0 z-[60] h-1 bg-white/10" aria-hidden>
        <div className="h-full bg-[var(--accent-stage)] transition-[width] duration-700" style={{ width: `${((i + 1) / steps.length) * 100}%` }} />
      </div>
      <div className="pointer-events-none fixed inset-x-0 bottom-6 z-[60] flex justify-center px-6" data-testid="tour-caption">
        <div key={caption} className="stage-in stage-glass max-w-[860px] rounded-2xl px-5 py-3 text-center text-[17px] font-medium leading-snug">
          <span className="mr-2 font-mono text-xs stage-accent">{i + 1}/{steps.length}</span>{caption}
          {paused && <span className="ml-2 stage-kbd">paused · space</span>}
        </div>
      </div>
      {cursor && (
        <div className="pointer-events-none fixed left-0 top-0 z-[70] transition-transform duration-[600ms] ease-[cubic-bezier(.2,.7,.2,1)]"
          style={{ transform: `translate(${cursor.x - 4}px, ${cursor.y - 3}px)` }} data-testid="tour-cursor" aria-hidden>
          <span className={`absolute -left-3 -top-3 h-8 w-8 rounded-full border-2 border-[var(--accent-stage)] transition-all duration-150 ${cursor.down ? 'scale-75 opacity-100' : 'scale-125 opacity-0'}`} />
          <svg width="26" height="26" viewBox="0 0 24 24"><path d="M3 2l7.5 19 2.4-7.6L20.5 11z" fill="#fff" stroke="#0a0c10" strokeWidth="1.4" strokeLinejoin="round" /></svg>
        </div>
      )}
    </>
  );
}

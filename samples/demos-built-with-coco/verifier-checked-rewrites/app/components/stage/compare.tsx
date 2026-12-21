'use client';
// Before/after slider: drag (or use arrow keys on) the handle to wipe between two views of the same thing,
// e.g. a raw scan and the rows extracted from it. Both sides render at full size; the "after" side is clipped.
import { useRef, useState, type ReactNode } from 'react';

export function BeforeAfter({ before, after, beforeLabel = 'Before', afterLabel = 'After', start = 50, height }: {
  before: ReactNode; after: ReactNode; beforeLabel?: string; afterLabel?: string; start?: number; height?: number | string;
}) {
  const [pos, setPos] = useState(start);
  const box = useRef<HTMLDivElement>(null);
  const at = (clientX: number) => { const r = box.current!.getBoundingClientRect(); setPos(Math.max(0, Math.min(100, ((clientX - r.left) / r.width) * 100))); };
  return (
    <div ref={box} className="relative select-none overflow-hidden rounded-2xl border border-[var(--stage-line)]" style={{ height }} data-testid="before-after"
      onPointerDown={(e) => { (e.target as HTMLElement).setPointerCapture?.(e.pointerId); at(e.clientX); }}
      onPointerMove={(e) => { if (e.buttons) at(e.clientX); }}>
      <div className={height ? 'absolute inset-0' : 'relative'}>{before}</div>
      <div className="absolute inset-0" style={{ clipPath: `inset(0 0 0 ${pos}%)` }}>{after}</div>
      <span className="stage-glass absolute left-3 top-3 rounded-full px-2.5 py-1 text-[11px] font-semibold uppercase tracking-[.14em]">{beforeLabel}</span>
      <span className="stage-glass absolute right-3 top-3 rounded-full px-2.5 py-1 text-[11px] font-semibold uppercase tracking-[.14em] stage-accent">{afterLabel}</span>
      <div className="absolute inset-y-0 w-0.5 bg-[var(--accent-stage)]" style={{ left: `${pos}%` }} aria-hidden />
      <button role="slider" aria-label={`${beforeLabel} / ${afterLabel}`} aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.round(pos)} data-testid="before-after-handle"
        onKeyDown={(e) => { if (e.key === 'ArrowLeft') setPos((p) => Math.max(0, p - 5)); if (e.key === 'ArrowRight') setPos((p) => Math.min(100, p + 5)); }}
        className="stage-glass absolute top-1/2 grid h-10 w-10 -translate-x-1/2 -translate-y-1/2 cursor-ew-resize place-items-center rounded-full border-[var(--accent-stage)]"
        style={{ left: `${pos}%` }}>
        {/* Two-way arrow: the handle moves both ways. */}
        <svg width="20" height="12" viewBox="0 0 20 12" aria-hidden><path d="M6 1 1 6l5 5M14 1l5 5-5 5M1 6h18" fill="none" stroke="var(--accent-stage)" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" /></svg>
      </button>
    </div>
  );
}

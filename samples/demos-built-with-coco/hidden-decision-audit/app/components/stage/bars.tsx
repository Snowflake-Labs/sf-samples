// Animated horizontal bars with a change badge: what-ifs show what moved, not just the new state.
export type Bar = { label: string; value: number; prev?: number; tone?: 'good' | 'bad' };

export function Bars({ rows, unit = '', format = (n: number) => String(n) }: { rows: Bar[]; unit?: string; format?: (n: number) => string }) {
  const max = Math.max(...rows.map((r) => Math.max(r.value, r.prev ?? 0)), 1);
  return (
    <div className="grid grid-cols-[max-content_1fr_max-content] items-center gap-x-3 gap-y-2.5 text-sm" data-testid="bars">
      {rows.map((r) => {
        const d = r.prev === undefined ? 0 : r.value - r.prev;
        return (
          <div key={r.label} className="contents">
            <span className="truncate font-mono text-xs">{r.label}</span>
            <div className="h-6 overflow-hidden rounded-md bg-white/[.05]">
              <div className="h-full rounded-md transition-[width] duration-700 ease-out"
                style={{ width: `${(r.value / max) * 100}%`, background: r.tone === 'bad' ? 'var(--bad)' : 'var(--accent-stage)', opacity: d ? 1 : 0.75 }} />
            </div>
            <span className="whitespace-nowrap text-right tabular-nums">
              {format(r.value)}{unit}
              {d !== 0 && <span key={`${r.label}${r.value}`} className={`stage-pop ml-1.5 text-xs font-bold ${d > 0 ? 'text-[var(--good)]' : 'text-[var(--bad)]'}`}>{d > 0 ? `+${format(d)}` : `-${format(-d)}`}</span>}
            </span>
          </div>
        );
      })}
    </div>
  );
}

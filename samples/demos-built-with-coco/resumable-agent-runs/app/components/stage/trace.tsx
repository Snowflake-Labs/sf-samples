'use client';
// Live trace: the phases of one AI run as a vertical timeline, filled in as real events stream in.
export type Phase = { id: string; label: string; detail?: string; ms?: number; state: 'wait' | 'run' | 'done' | 'fail' };

export function Trace({ phases }: { phases: Phase[] }) {
  return (
    <ol className="space-y-0" data-testid="trace">
      {phases.map((p, k) => (
        <li key={p.id} className="relative flex gap-3 pb-4 last:pb-0">
          {k < phases.length - 1 && <span className={`absolute left-[9px] top-5 h-[calc(100%-12px)] w-px ${p.state === 'done' ? 'bg-[var(--accent-stage)]' : 'bg-[var(--stage-line)]'}`} />}
          <span className={`relative mt-0.5 grid h-[19px] w-[19px] shrink-0 place-items-center rounded-full border text-[10px] font-bold
            ${p.state === 'done' ? 'border-[var(--accent-stage)] bg-[var(--accent-stage)] text-[#0a0c10]'
              : p.state === 'run' ? 'stage-pulse border-[var(--accent-stage)]'
              : p.state === 'fail' ? 'border-[var(--bad)] text-[var(--bad)]' : 'border-[var(--stage-line)]'}`}>
            {p.state === 'done' ? '✓' : p.state === 'fail' ? '!' : ''}
          </span>
          <div className="min-w-0 flex-1">
            <div className="flex justify-between gap-3 text-sm">
              <span className={p.state === 'wait' ? 'stage-dim' : 'font-semibold'}>{p.label}</span>
              {p.ms !== undefined && <span className="font-mono text-xs stage-dim">{`${p.ms} ms`}</span>}
            </div>
            {p.detail && <div className="stage-in mt-0.5 font-mono text-xs stage-dim">{p.detail}</div>}
          </div>
        </li>
      ))}
    </ol>
  );
}

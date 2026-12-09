const BOXES = [
  { name: 'TRACE_SPAN', feature: 'Table: OTel-shaped spans (VARIANT attributes)' },
  { name: 'RUN_SHAPE', feature: 'View: span patterns as booleans per run' },
  { name: 'TICKET_OUTCOME', feature: 'Table: reopened, CSAT, refund' },
  { name: 'PATTERN_OUTCOME', feature: 'Dynamic table: reopen lift per pattern' },
  { name: 'REPLY_LABEL', feature: 'AI_CLASSIFY on each final reply' },
  { name: 'This app', feature: 'Next.js server routes, bound params' },
];

export function HowItWorks() {
  return (
    <div data-testid="how-it-works">
      <p className="mb-4 text-sm text-muted-foreground">
        Agent traces are just rows. One JOIN of TRACE_SPAN to TICKET_OUTCOME, kept current by a Dynamic table, shows which agent behavior causes reopened tickets; AI_CLASSIFY labels what each reply actually did.
      </p>
      <div className="flex flex-wrap items-stretch gap-2">
        {BOXES.map((b, i) => (
          <div key={b.name} className="flex items-center gap-2">
            <div className="w-44 rounded-lg border-2 border-[var(--brand)] bg-card p-3">
              <div className="font-mono text-xs font-semibold">{b.name}</div>
              <div className="mt-1 text-xs text-muted-foreground">{b.feature}</div>
            </div>
            {i < BOXES.length - 1 && <span className="text-xl text-[var(--brand)]">&rarr;</span>}
          </div>
        ))}
      </div>
    </div>
  );
}

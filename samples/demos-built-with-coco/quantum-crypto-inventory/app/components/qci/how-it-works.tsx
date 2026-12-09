const BOXES = [
  { t: 'Crypto findings', o: 'CRYPTO_FINDING', f: 'Table · 48 config/code lines' },
  { t: 'Label the algorithm', o: 'ALGORITHM_LABEL', f: 'AI_CLASSIFY · one INSERT…SELECT' },
  { t: 'Quality check', o: 'UNLABELED_FINDINGS', f: 'Data metric function' },
  { t: 'Migration backlog', o: 'MIGRATION_BACKLOG', f: 'Dynamic table · Mosca exposure' },
  { t: 'What-if horizon', o: 'EXPOSED_COUNT(years)', f: 'SQL UDF · bound parameter' },
  { t: 'This app', o: 'Next.js (local)', f: 'Server routes · no creds in browser' },
];
export function HowItWorks() {
  return (
    <div data-testid="how-it-works" className="space-y-4">
      <p className="text-lg"><b>One INSERT…SELECT with AI_CLASSIFY</b> turns scattered crypto configs into a ranked post-quantum migration backlog.</p>
      <div className="grid grid-cols-3 gap-3">
        {BOXES.map((b, i) => (
          <div key={b.o} className="relative rounded-lg border-2 border-[var(--brand)] bg-card p-3">
            <div className="text-xs text-muted-foreground">Step {i + 1}</div>
            <div className="font-semibold">{b.t}</div>
            <div className="font-mono text-sm">{b.o}</div>
            <div className="text-sm text-muted-foreground">{b.f}</div>
          </div>
        ))}
      </div>
      <p className="text-sm text-muted-foreground">Exposed = RSA/ECC AND data shelf life + migration years &gt; years until a quantum computer (Mosca&apos;s inequality). All objects live in COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.</p>
    </div>
  );
}

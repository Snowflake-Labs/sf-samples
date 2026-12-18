import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES, LENSES, summarize, ACCENT } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';
import { splitNdjson } from '@/lib/ndjson';

describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['GENE_NOTES', 'LENSES', 'AI_COMPLETE', 'PROPOSE_CONJECTURES', 'CONJECTURES', 'EXPRESSION', 'GENE_CORRELATION', 'CONJECTURE_VERDICTS', 'dynamic table', 'LEAD_SCOREBOARD']) expect(html).toContain(n);
    expect(NODES.filter((n) => n.kind === 'app').length).toBe(1);
  });
  it('story shell renders every step in the rail', () => {
    const steps = [{ id: 'a', title: 'First', body: 'one' }, { id: 'b', title: 'Second', body: 'two' }];
    const html = renderToString(<StoryShell kicker="k" title="t" accent={ACCENT} steps={steps} i={1} go={() => {}}><p>stage-b</p></StoryShell>);
    expect(html).toContain('step-a'); expect(html).toContain('step-b'); expect(html).toContain('stage-b');
  });
  it('summarize counts confirmed, dead ends and distinct leads', () => {
    const s = summarize([{ GENE: 'ORX2', CONFIRMED: true }, { GENE: 'ORX2', CONFIRMED: true }, { GENE: 'SULF9', CONFIRMED: false }, { GENE: 'TMB4', CONFIRMED: 'true' as unknown as boolean }]);
    expect(s).toMatchObject({ total: 4, confirmed: 3, deadEnds: 1, leads: ['ORX2', 'TMB4'] }); expect(s.counts.SULF9).toBe(1);
  });
  it('lens labels match the 4 seeded lenses; accent is never Snowflake Blue', () => {
    expect(Object.keys(LENSES)).toEqual(['L1', 'L2', 'L3', 'L4']); expect(ACCENT.toLowerCase()).not.toBe('#29b5e8');
  });
  it('ndjson splits complete lines only', () => {
    const r = splitNdjson('{"a":1}\n{"b"');
    expect(r.events).toEqual([{ a: 1 }]); expect(r.rest).toBe('{"b"');
  });
});

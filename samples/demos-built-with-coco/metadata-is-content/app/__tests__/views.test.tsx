import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';

describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['SESSION_METADATA', 'AI_CLASSIFY', 'AI_REDACT', 'METADATA_FINDINGS', 'VENDOR_FEED', 'AI_FILTER', 'LEAK_CHECKS', 'EXPORT_SCOREBOARD']) expect(html).toContain(n);
    expect(NODES.filter((n) => n.kind === 'app').length).toBe(1);
  });
  it('story shell renders every step in the rail and only the current one on stage', () => {
    const steps = [{ id: 'a', title: 'First', body: 'one' }, { id: 'b', title: 'Second', body: 'two' }];
    const html = renderToString(<StoryShell kicker="k" title="t" accent="#f97316" steps={steps} i={1} go={() => {}}><p>stage-b</p></StoryShell>);
    expect(html).toContain('step-a'); expect(html).toContain('step-b'); expect(html).toContain('stage-b'); expect(html).not.toContain('>one<');
  });
});

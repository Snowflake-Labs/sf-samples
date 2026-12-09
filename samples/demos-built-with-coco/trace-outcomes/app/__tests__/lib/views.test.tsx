import { describe, expect, it } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import { HowItWorks } from '@/components/how-it-works';
import { CodePanel } from '@/components/code-panel';
import { Waterfall } from '@/components/waterfall';

describe('tech story views', () => {
  it('How it works names the real objects and features', () => {
    const html = renderToStaticMarkup(<HowItWorks />);
    for (const s of ['TRACE_SPAN', 'TICKET_OUTCOME', 'RUN_SHAPE', 'PATTERN_OUTCOME', 'AI_CLASSIFY', 'Dynamic table']) expect(html).toContain(s);
  });
  it('Code panel renders the SQL that ran', () => {
    expect(renderToStaticMarkup(<CodePanel sql={'SELECT 1'} title="t" />)).toContain('SELECT');
  });
  it('Waterfall draws one bar per span', () => {
    const html = renderToStaticMarkup(<Waterfall spans={[{ SEQ: 1, SPAN_KIND: 'llm', NAME: 'plan', STATUS: 'ok', LATENCY_MS: 500 }, { SEQ: 2, SPAN_KIND: 'tool', NAME: 'refund_api', STATUS: 'error', LATENCY_MS: 2000 }]} />);
    expect((html.match(/data-testid="span-bar"/g) ?? []).length).toBe(2);
  });
});

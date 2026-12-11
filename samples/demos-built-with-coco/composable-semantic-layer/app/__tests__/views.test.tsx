import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { CodePanel, HowItWorks } from '@/components/demo';

describe('tech story views', () => {
  it('renders How it works with the real object names and features', () => {
    const html = renderToString(<HowItWorks />);
    for (const s of ['SALES_ORDER', 'REVENUE_RULE', 'SV_CORE_REVENUE', 'IMPORTS', 'SV_FINANCE', 'SV_SALES', 'SV_SALES_COPIED', 'Cortex Analyst', 'NULL_COUNT']) expect(html).toContain(s);
  });
  it('renders the code panel only with SQL', () => {
    expect(renderToString(<CodePanel sql="SELECT 1" />)).toContain('code-panel');
    expect(renderToString(<CodePanel />)).toBe('');
  });
});

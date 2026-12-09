import { describe, expect, it } from 'vitest';
import { clampYears, fillBinds, isExposed, validateSnippet, MAX_SNIPPET, BACKLOG_SQL } from '@/lib/inventory';

describe('domain rules', () => {
  it('clamps the quantum horizon', () => {
    expect(clampYears(0)).toBe(1); expect(clampYears(99)).toBe(30); expect(clampYears('abc')).toBe(10); expect(clampYears('7')).toBe(7);
  });
  it('rejects empty and oversized snippets', () => {
    expect(validateSnippet('').ok).toBe(false);
    expect(validateSnippet(42).ok).toBe(false);
    expect(validateSnippet('x'.repeat(MAX_SNIPPET + 1)).ok).toBe(false);
    expect(validateSnippet('ssh-keygen -t rsa').ok).toBe(true);
  });
  it('applies Mosca only to RSA/ECC', () => {
    expect(isExposed('RSA', 10, 3, 10)).toBe(true);
    expect(isExposed('RSA', 5, 3, 10)).toBe(false);
    expect(isExposed('POST_QUANTUM', 30, 0, 1)).toBe(false);
  });
  it('binds, never interpolates, user input', () => {
    expect(BACKLOG_SQL).toContain('?');
    expect(fillBinds('SELECT ?', ["it's"])).toBe("SELECT 'it''s'");
    expect(fillBinds("SELECT ?, 'why?'", ['x'])).toBe("SELECT 'x', 'why?'");
  });
});

import { describe, expect, it } from 'vitest';
import { applyContract, parseMode, parseProbe, stripQuery } from '@/lib/domain';
describe('domain helpers', () => {
  it('stripQuery keeps only the path', () => {
    expect(stripQuery('https://a.example/chat/9?user=x%40y.com&ref=1')).toBe('/chat/9');
    expect(stripQuery('not a url')).toBe('');
  });
  it('applyContract withholds revealing titles and keeps safe ones redacted', () => {
    expect(applyContract({ topic: 'money', redacted: 'Debt help', url: 'https://a.example/c/1?acct=9' })).toBe('title=[WITHHELD] | path=/c/1');
    expect(applyContract({ topic: 'none', redacted: 'Recipe for [NAME]', url: 'https://a.example/c/2' })).toBe('title=Recipe for [NAME] | path=/c/2');
  });
  it('parseMode allow-lists modes', () => {
    expect(parseMode('raw')).toBe('raw'); expect(parseMode('label')).toBe('label'); expect(parseMode('x')).toBe('feed'); expect(parseMode(null)).toBe('feed');
  });
  it('parseProbe caps input length', () => {
    const p = parseProbe({ title: 'a'.repeat(5000) }); expect(p.ok && p.value.title.length).toBe(4000);
  });
});

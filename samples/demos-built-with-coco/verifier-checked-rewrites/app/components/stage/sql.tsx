// SQL with keywords tinted and AI functions in the demo's accent. Server- and client-safe.
const KW = ['SELECT', 'FROM', 'WHERE', 'AS', 'JOIN', 'USING', 'ON', 'ORDER BY', 'GROUP BY', 'UPDATE', 'SET', 'ALTER', 'REFRESH', 'INSERT INTO',
  'VALUES', 'CREATE', 'DYNAMIC TABLE', 'VIEW', 'AND', 'OR', 'NOT', 'NULL', 'TRUE', 'FALSE', 'CASE', 'WHEN', 'THEN', 'ELSE', 'END', 'LIMIT', 'DESC', 'ASC'];
const TOKEN = new RegExp(`\\b(${KW.join('|')})\\b|\\b((?:AI_[A-Z_]+|SEMANTIC_VIEW|TO_FILE|SNOWFLAKE\\.CORTEX\\.[A-Z_]+)(?=\\s*\\())`, 'g');

export function sqlTokens(sql: string): { text: string; kind: 'kw' | 'ai' | 'text' }[] {
  const out: { text: string; kind: 'kw' | 'ai' | 'text' }[] = [];
  let at = 0;
  for (const m of sql.matchAll(TOKEN)) {
    if (m.index! > at) out.push({ text: sql.slice(at, m.index), kind: 'text' });
    out.push({ text: m[0], kind: m[1] ? 'kw' : 'ai' });
    at = m.index! + m[0].length;
  }
  if (at < sql.length) out.push({ text: sql.slice(at), kind: 'text' });
  return out;
}

export function Sql({ sql }: { sql: string }) {
  return (
    <pre data-testid="sql" className="mt-2 max-h-96 overflow-auto whitespace-pre-wrap rounded-xl border border-[var(--stage-line)] bg-black/40 p-4 font-mono text-[12.5px] leading-relaxed">
      {sqlTokens(sql).map((t, i) => t.kind === 'ai' ? <span key={i} className="font-semibold stage-accent">{t.text}</span>
        : t.kind === 'kw' ? <span key={i} className="text-[#9aa4ff]">{t.text}</span> : <span key={i}>{t.text}</span>)}
    </pre>
  );
}

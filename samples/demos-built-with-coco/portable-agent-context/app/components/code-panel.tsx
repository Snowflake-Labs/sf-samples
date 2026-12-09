'use client';
import { useState } from 'react';

const KW = /\b(SELECT|FROM|WHERE|ORDER BY|LIMIT|CALL|INSERT INTO|VALUES|DELETE FROM|NOT EXISTS|CREATE ROW ACCESS POLICY|RETURNS|AS|DESC|NULL)\b/g;

function highlight(sql: string) {
  return sql.split('\n').map((line, i) => {
    const [code, comment] = line.split(/(?=--)/);
    const parts = code.split(KW);
    return (
      <div key={i}>
        {parts.map((p, j) => (new RegExp(`^(${KW.source})$`).test(p) ? <span key={j} className="text-[#8b7cf0] font-semibold">{p}</span> : <span key={j}>{p}</span>))}
        {comment && <span className="text-emerald-500">{comment}</span>}
      </div>
    );
  });
}

export function CodePanel({ title, sql, defaultOpen = false }: { title: string; sql: string; defaultOpen?: boolean }) {
  const [open, setOpen] = useState(defaultOpen);
  return (
    <div data-testid="code-panel" className="mt-3 rounded-lg border bg-muted/40">
      <button data-testid="code-toggle" onClick={() => setOpen(!open)} className="w-full px-3 py-2 text-left text-sm font-medium">
        {open ? '▾' : '▸'} Show me the code: {title}
      </button>
      {(open || typeof window === 'undefined') && (
        <pre className={`overflow-x-auto px-3 pb-3 font-mono text-[13px] leading-relaxed ${open ? '' : 'hidden'}`}>{highlight(sql)}</pre>
      )}
    </div>
  );
}

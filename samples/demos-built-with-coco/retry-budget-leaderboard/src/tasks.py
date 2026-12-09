"""Coding tasks for the retry-budget eval: predict a snippet's printed output.
Expected answers are computed by executing each snippet (no model involved)."""
import io, contextlib, json

SNIPPETS = {
 "T01": "x=[3,1,2]\nx.sort(reverse=True)\nprint(x[1]*10+x[0])",
 "T02": "print(sum(i*i for i in range(1,8) if i%2))",
 "T03": "s='snowflake'\nprint(s[::-2])",
 "T04": "d={}\nfor c in 'mississippi': d[c]=d.get(c,0)+1\nprint(d['s']*d['i']-d['p'])",
 "T05": "a=[1,2,3]\nb=a\nb+= [4]\nprint(len(a)+sum(b))",
 "T06": "print(len(set('abracadabra'))*7%5)",
 "T07": "def f(n): return 1 if n<2 else f(n-1)+f(n-2)\nprint(f(10))",
 "T08": "print(int('101',2)+int('17',8)+int('1f',16))",
 "T09": "x=0\nfor i in range(10):\n    if i%3==0: continue\n    x+=i\nprint(x)",
 "T10": "print(sorted('banana', key=lambda c:(c!='n',c))[:3])",
 "T11": "print(7//-2, -7%3)",
 "T12": "print(''.join(str(i) for i in range(12))[8:13])",
 "T13": "import itertools\nprint(sum(1 for p in itertools.permutations('abcd') if p[0]<p[-1]))",
 "T14": "print(round(2.675,2), round(0.5)+round(1.5))",
}

def expected(code: str) -> str:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        exec(code, {})
    return buf.getvalue().strip()

import re

def normalize_answer(text: str) -> str:
    """Mirror of the SQL UDF NORMALIZE_ANSWER: drop code fences, backticks, an 'Output:' prefix, trim."""
    t = re.sub(r"```[a-z]*", "", text or "")
    t = t.replace("`", "")
    t = re.sub(r"^\s*(output|answer)\s*:\s*", "", t.strip(), flags=re.I)
    return t.strip()

def rows():
    return [(k, v, expected(v)) for k, v in SNIPPETS.items()]

if __name__ == "__main__":
    print(json.dumps(rows(), indent=1))

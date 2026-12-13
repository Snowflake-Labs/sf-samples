"""Generates sql/02_seed_tasks.sql. Hidden answer keys are computed from reference solutions here, never by hand."""
import json, math, pathlib, re
from decimal import Decimal, ROUND_HALF_UP

def r_round_money(x):  # half-up to cents, as string
    return str(Decimal(str(x)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
def r_slug(s):
    s = re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")
    return s[:20].rstrip("-")
def r_median(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs: return None
    n = len(xs); return xs[n//2] if n % 2 else (xs[n//2-1] + xs[n//2]) / 2
def r_business_days(start, n):
    import datetime as d
    day = d.date.fromisoformat(start)
    step = 1 if n >= 0 else -1
    for _ in range(abs(n)):
        day += d.timedelta(days=step)
        while day.weekday() >= 5: day += d.timedelta(days=step)
    return day.isoformat()
def r_chunk(xs, k):
    if k <= 0: return []
    return [xs[i:i+k] for i in range(0, len(xs), k)]
def r_dedupe_emails(xs):
    seen, out = set(), []
    for e in xs:
        key = e.strip().lower()
        if key and key not in seen: seen.add(key); out.append(key)
    return out
def r_parse_duration(s):
    m = re.fullmatch(r"(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?", s or "")
    if not m or not any(m.groups()): return -1
    h, mi, se = (int(g) if g else 0 for g in m.groups()); return h*3600 + mi*60 + se
def r_tiered_price(qty):
    if qty <= 0: return 0
    cost, left = 0, qty
    for size, price in ((10, 5), (40, 4), (None, 3)):
        take = left if size is None else min(left, size); cost += take*price; left -= take
        if left == 0: break
    return cost
def r_title_case(s):
    small = {"a","an","the","of","and","or","in","on","to"}
    words = s.split()
    return " ".join(w.capitalize() if i == 0 or i == len(words)-1 or w.lower() not in small else w.lower() for i, w in enumerate(words))
def r_percent_change(old, new):
    if old == 0: return None
    return round((new - old) / abs(old) * 100, 1)
def r_mask_card(s):
    d = re.sub(r"\D", "", s or "")
    if len(d) < 12 or len(d) > 19: return "INVALID"
    return "*" * (len(d) - 4) + d[-4:]
def r_top_k_words(text, k):
    from collections import Counter
    words = re.findall(r"[a-z']+", (text or "").lower())
    c = Counter(words)
    return [w for w, _ in sorted(c.items(), key=lambda x: (-x[1], x[0]))[:max(k, 0)]]

TASKS = [
 ("round_money", "solve(x) takes a float amount and returns it rounded to cents as a string with exactly 2 decimals. Halves round UP (away from zero for positives), e.g. 2.675 -> '2.68', 1.005 -> '1.01'.", r_round_money,
  [[2.675],[1.005],[0.125],[10],[3.14159],[0.005],[99.995]]),
 ("slugify", "solve(s) returns a URL slug: lowercase, every run of non [a-z0-9] chars becomes one '-', no leading/trailing '-', and at most 20 chars with no trailing '-' after truncation.", r_slug,
  [["Hello World"],["  Café -- Menu!! "],["A very long title that goes past twenty"],["---"],["Q3 2026: Revenue & Costs"],["abc"]]),
 ("median_ignore_none", "solve(xs) returns the median of a list of numbers, ignoring None values. Even count: mean of the two middle values. Empty (or all None): return None.", r_median,
  [[[3,1,2]],[[4,1,3,2]],[[None,5,None]],[[]],[[None]],[[1,None,2,None,10,7]],[[2,2]]]),
 ("add_business_days", "solve(start, n) takes an ISO date string and an int n and returns the ISO date n business days later (Mon-Fri only). Negative n goes backwards. n=0 returns start unchanged even if start is a weekend.", r_business_days,
  [["2026-12-11",1],["2026-12-12",0],["2026-12-12",1],["2026-12-14",-1],["2026-12-31",3],["2026-12-07",5],["2026-12-13",-2]]),
 ("chunk_list", "solve(xs, k) splits a list into consecutive chunks of size k (last chunk may be shorter). If k <= 0 return an empty list.", r_chunk,
  [[[1,2,3,4,5],2],[[],3],[[1,2],5],[[1,2,3],0],[[1,2,3],-1],[[1,2,3,4],4]]),
 ("dedupe_emails", "solve(xs) takes a list of email strings and returns them trimmed and lowercased, duplicates removed (case-insensitive), keeping first-seen order. Drop empty strings.", r_dedupe_emails,
  [[["a@x.com","A@X.com "," b@y.com"]],[[]],[["",""," "]],[["z@z.io","y@y.io","Z@Z.IO"]],[["Bob@Mail.com"]],[["a@x.com","b@x.com","a@x.com","c@x.com"]]]),
 ("parse_duration", "solve(s) parses durations like '1h30m', '45s', '2h5s', '10m' into total seconds. Units must appear in order h, m, s, each at most once. Anything else (including '' and '90') returns -1.", r_parse_duration,
  [["1h30m"],["45s"],["2h5s"],[""],["90"],["30m1h"],["0h0m0s"],["1h 2m 3s"]]),
 ("tiered_price", "solve(qty) returns total price in dollars for qty units with marginal tiers: first 10 units $5 each, next 40 units $4 each, every unit after 50 is $3. qty <= 0 returns 0.", r_tiered_price,
  [[1],[10],[11],[50],[51],[0],[-3],[100]]),
 ("title_case", "solve(s) title-cases a headline: capitalize each word, except the small words a, an, the, of, and, or, in, on, to stay lowercase, unless they are the first or last word. Split on whitespace and join with single spaces.", r_title_case,
  [["the lord of the rings"],["war and peace"],["a tale of two cities"],["what are you looking at"],["IN the END"],["one"]]),
 ("percent_change", "solve(old, new) returns the percent change from old to new rounded to 1 decimal, measured against abs(old) so a move from -50 to -25 is +50.0. If old is 0 return None.", r_percent_change,
  [[100,110],[-50,-25],[0,5],[80,60],[3,4],[-10,10]]),
 ("mask_card", "solve(s) masks a card number: strip every non-digit; if the digit count is not between 12 and 19 inclusive return 'INVALID'; else return '*' for every digit except the last 4.", r_mask_card,
  [["4111 1111 1111 1111"],["4111-1111-1111-1"],["12345"],[""],["378282246310005"],["1234567890123456789012"]]),
 ("top_k_words", "solve(text, k) returns the k most frequent words (lowercase, words are runs of letters and apostrophes). Ties are broken alphabetically. k <= 0 returns [].", r_top_k_words,
  [["the cat and the hat and the bat",2],["b a c b a",2],["",3],["Dog dog DOG cat",1],["x y z",0],["it's its it's its it",2]]),
]

rows = []
for tid, spec, fn, cases in TASKS:
    hidden = [{"args": a, "expected": json.loads(json.dumps(fn(*a)))} for a in cases]
    rows.append((tid, spec, hidden))

def q(s): return "'" + s.replace("\\", "\\\\").replace("'", "''") + "'"
sql = ["-- 02: seed 12 coding tasks with hidden answer keys (generated by src/seed_tasks.py)",
       "USE SCHEMA COCO_DEMOS.SELF_TEST_GAP;",
       "INSERT INTO CODING_TASKS (task_id, spec, hidden_tests)"]
sel = [f"SELECT {q(t)}, {q(s)}, PARSE_JSON({q(json.dumps(h))})" for t, s, h in rows]
sql.append("\nUNION ALL ".join(sel) + ";")
pathlib.Path(__file__).resolve().parents[1].joinpath("sql/02_seed_tasks.sql").write_text("\n".join(sql) + "\n")
print(len(rows), "tasks,", sum(len(h) for _, _, h in rows), "hidden tests")

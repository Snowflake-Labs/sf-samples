"""Generate the synthetic StreamCo files used by the notebook.

The Quickstart reads a pre-generated copy of these files from
s3://sfquickstarts/pyspark-iceberg-churn-snowpark-connect/. Run this script to
regenerate them locally (same seed, same output), for example to host them in
your own bucket:

    python generate_data.py [output_dir]
"""
import sys
from pathlib import Path

OUT = Path(sys.argv[1] if len(sys.argv) > 1 else "data")
N_CUSTOMERS = 50_000   # synthetic customers
DAYS = 60              # days of viewing history

import csv
import io
import json
import random
from datetime import date, datetime, timedelta

random.seed(42)
START = date(2026, 8, 1)
PLANS = [("basic", 7.99), ("standard", 15.49), ("premium", 22.99)]
DEVICES = ["tv", "mobile", "web", "tablet"]
SUB_HEADER = ["customer_id", "plan_tier", "mrr", "start_date", "cancel_date", "country"]


def risk(cid):
    return random.Random(cid).random()  # stable per customer


def put(path, text):
    p = OUT / path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)


def to_csv(header, rows):
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(header)
    w.writerows(rows)
    return buf.getvalue()


def usage_day(d):
    day = START + timedelta(days=d)
    rows = []
    for cid in random.sample(range(1, N_CUSTOMERS + 1), int(N_CUSTOMERS * 0.16)):
        r = risk(cid)
        base = 120 * (1 - r) * (1 - 0.6 * r * d / DAYS)  # risky users fade out
        ts = datetime.combine(day, datetime.min.time()) + timedelta(seconds=random.randint(0, 86_399))
        rows.append(json.dumps({"customer_id": f"C{cid:06d}", "event_ts": ts.isoformat(sep=" "),
                                "minutes_watched": max(1, int(random.gauss(base, 25))),
                                "device": random.choice(DEVICES)}))
    return rows


# Subscriptions
subs = []
for cid in range(1, N_CUSTOMERS + 1):
    plan, mrr = random.choice(PLANS)
    start = START - timedelta(days=random.randint(30, 900))
    cancel = (START + timedelta(days=random.randint(10, DAYS - 1))).isoformat() if risk(cid) > 0.82 else ""
    subs.append([f"C{cid:06d}", plan, mrr, start.isoformat(), cancel, random.choice(["US", "CA", "UK", "DE", "IN"])])
put("initial/subscriptions/subscriptions.csv", to_csv(SUB_HEADER, subs))

# Usage events, 10 days per file, plus one incremental day
for f in range(0, DAYS, 10):
    lines = [l for d in range(f, min(f + 10, DAYS)) for l in usage_day(d)]
    put(f"initial/usage_events/usage_{f // 10:03d}.json", "\n".join(lines))
put("increment/usage_events/usage_000.json", "\n".join(usage_day(DAYS)))

# Support tickets
tickets = []
for _ in range(int(N_CUSTOMERS * 0.6)):
    cid = random.randint(1, N_CUSTOMERS)
    r = risk(cid)
    if random.random() > 0.3 + r * 0.7:
        continue
    ts = datetime.combine(START + timedelta(days=random.randint(0, DAYS - 1)), datetime.min.time())
    tickets.append([f"C{cid:06d}", ts.isoformat(sep=" "), random.choice(["billing", "playback", "account", "content"]),
                    round(max(-1, min(1, random.gauss(0.4 - r, 0.3))), 2)])
put("initial/support_tickets/support_tickets.csv", to_csv(["customer_id", "ticket_ts", "category", "sentiment"], tickets))


# Two incoming batches for WAP: one broken billing export, one clean
def wap_batch(bad):
    rows = []
    for i in range(500):
        plan, mrr = random.choice(PLANS)
        cid = f"C{N_CUSTOMERS + i + 1:06d}"
        if bad and i % 7 == 0:
            cid = ""      # missing customer_id
        if bad and i % 11 == 0:
            mrr = -mrr    # negative revenue
        rows.append([cid, plan, mrr, (START + timedelta(days=DAYS)).isoformat(), "", "US"])
    return rows


put("wap_bad/subscriptions.csv", to_csv(SUB_HEADER, wap_batch(True)))
put("wap_good/subscriptions.csv", to_csv(SUB_HEADER, wap_batch(False)))

for f in sorted(OUT.rglob("*")):
    if f.is_file():
        print(f"{f.stat().st_size:>10,}  {f.relative_to(OUT)}")

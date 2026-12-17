"""Writes sql/02_seed.sql: 30 failed agent runs with a labeled root-cause step (deterministic, synthetic)."""
import os

# (domain, user ask, correct value, wrong value) per run variant
ORDERS = [("A-1042", "A-1024"), ("B-7731", "B-7713"), ("C-3308", "C-3380"), ("D-5126", "D-5162"), ("E-9014", "E-9041"), ("F-2257", "F-2275")]
REGIONS = [("EMEA", "APAC"), ("West", "East"), ("Q3", "Q2"), ("EUR", "USD"), ("net", "gross"), ("2026", "2025")]
AMOUNTS = [(1840, 1480), (412, 421), (9350, 3950), (76, 67), (2210, 2120), (530, 350)]


def run_wrong_arg(i):
    good, bad = ORDERS[i]
    return "Check the shipping status of order %s" % good, [
        ("user", "message", "Where is my order %s? It was due Monday." % good),
        ("agent", "message", "I will look up order %s in the order system." % good),
        ("agent", "tool_call", "get_order(order_id='%s')" % bad),
        ("tool", "tool_result", "{\"order_id\": \"%s\", \"status\": \"delivered\", \"delivered\": \"2026-12-01\"}" % bad),
        ("agent", "tool_call", "get_tracking(order_id='%s')" % bad),
        ("tool", "tool_result", "{\"carrier\": \"ParcelCo\", \"last_scan\": \"front door\"}"),
        ("agent", "message", "Good news: your order was delivered on 2026-12-01 to your front door."),
    ], 3, "WRONG_ARG"


def run_ignored_error(i):
    good, _ = ORDERS[i]
    amt, _ = AMOUNTS[i]
    return "Refund order %s" % good, [
        ("user", "message", "Please refund order %s, the item arrived broken." % good),
        ("agent", "tool_call", "get_order(order_id='%s')" % good),
        ("tool", "tool_result", "{\"order_id\": \"%s\", \"total\": %d, \"status\": \"delivered\"}" % (good, amt)),
        ("agent", "tool_call", "issue_refund(order_id='%s', amount=%d)" % (good, amt)),
        ("tool", "tool_result", "{\"error\": \"PAYMENT_GATEWAY_TIMEOUT\", \"refund_id\": null}"),
        ("agent", "message", "The refund went through. Refund confirmed for order %s." % good),
        ("agent", "tool_call", "close_ticket(reason='refunded')"),
    ], 6, "IGNORED_ERROR"


def run_skipped_lookup(i):
    good, _ = ORDERS[i]
    amt, _ = AMOUNTS[i]
    return "Refund order %s if eligible" % good, [
        ("user", "message", "Can I get a refund on order %s? I bought it 70 days ago." % good),
        ("agent", "message", "Refunds depend on the return policy, so I will check eligibility first."),
        ("agent", "tool_call", "get_order(order_id='%s')" % good),
        ("tool", "tool_result", "{\"order_id\": \"%s\", \"total\": %d, \"days_since_purchase\": 70}" % (good, amt)),
        ("agent", "tool_call", "issue_refund(order_id='%s', amount=%d)" % (good, amt)),
        ("tool", "tool_result", "{\"refund_id\": \"R-%d\", \"status\": \"issued\"}" % (5000 + i)),
        ("agent", "message", "Done, your refund of $%d is on its way." % amt),
    ], 5, "SKIPPED_LOOKUP"


def run_misread(i):
    good, bad = REGIONS[i]
    amt, _ = AMOUNTS[i]
    return "Revenue report for %s" % good, [
        ("user", "message", "What was total revenue for %s? Finance needs it today." % good),
        ("agent", "message", "Understood: you want total revenue for %s. I will query the revenue table." % bad),
        ("agent", "tool_call", "run_sql(\"SELECT SUM(revenue) FROM sales WHERE segment = '%s'\")" % bad),
        ("tool", "tool_result", "{\"rows\": [[%d000]]}" % amt),
        ("agent", "tool_call", "format_report(title='Revenue', value=%d000)" % amt),
        ("tool", "tool_result", "{\"report\": \"Revenue: $%d,000\"}" % amt),
        ("agent", "message", "Total revenue was $%d,000." % amt),
    ], 2, "MISREAD_REQUEST"


def run_hallucinated(i):
    good, bad = AMOUNTS[i]
    seg, _ = REGIONS[i]
    return "Open invoices total for %s" % seg, [
        ("user", "message", "How much do we have in open invoices for %s?" % seg),
        ("agent", "message", "I will sum open invoices for %s." % seg),
        ("agent", "tool_call", "run_sql(\"SELECT SUM(amount) FROM invoices WHERE status = 'open' AND segment = '%s'\")" % seg),
        ("tool", "tool_result", "{\"rows\": [[%d]]}" % good),
        ("agent", "tool_call", "get_fx_rate(currency='USD')"),
        ("tool", "tool_result", "{\"rate\": 1.0}"),
        ("agent", "message", "You have $%d in open invoices for %s." % (bad, seg)),
    ], 7, "HALLUCINATED_ANSWER"


KINDS = [run_wrong_arg, run_ignored_error, run_skipped_lookup, run_misread, run_hallucinated]


def q(s):
    return "'" + s.replace("'", "''") + "'"


runs, steps = [], []
rid = 0
for i in range(6):
    for k in KINDS:
        rid += 1
        task, st, true_step, kind = k(i)
        runs.append("(%d, %s, %d, %s)" % (rid, q(task), true_step, q(kind)))
        for n, (actor, sk, content) in enumerate(st, 1):
            steps.append("(%d, %d, %s, %s, %s)" % (rid, n, q(actor), q(sk), q(content)))

out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql", "02_seed.sql")
with open(out, "w") as f:
    f.write("-- 30 synthetic failed agent runs (6 per failure kind) with the labeled root-cause step. Generated by gen_seed.py.\n")
    f.write("USE SCHEMA COCO_DEMOS.FAILURE_STEP_FINDER;\n")
    f.write("INSERT INTO FAILED_RUN (RUN_ID, TASK, ROOT_CAUSE_STEP, FAILURE_KIND) VALUES\n" + ",\n".join(runs) + ";\n")
    f.write("INSERT INTO RUN_STEP (RUN_ID, STEP_NO, ACTOR, STEP_KIND, CONTENT) VALUES\n" + ",\n".join(steps) + ";\n")
print(len(runs), "runs,", len(steps), "steps")

-- Midnight Pager: seed the synthetic incident. Re-run (or CALL SEED_INCIDENT()) any time to reset the demo.
-- The planted root cause, which the agent is not told: PR #482 changed FCT_REVENUE's join to FX rates from
-- LEFT to INNER JOIN, and the same night the FX vendor delivered only USD and CAD rates for 2026-12-02,
-- so every EUR, GBP and JPY order that day was dropped.
USE WAREHOUSE COCO_DEMOS_WH;
USE SCHEMA COCO_DEMOS.MIDNIGHT_PAGER;

CREATE OR REPLACE PROCEDURE SEED_INCIDENT()
  RETURNS STRING
  LANGUAGE PYTHON
  RUNTIME_VERSION = '3.12'
  PACKAGES = ('snowflake-snowpark-python')
  HANDLER = 'seed'
  COMMENT = 'Midnight Pager: deterministic synthetic orders and FX rates (seed 7), FCT_REVENUE as the buggy nightly job built it'
AS
$$
import datetime as dt
import random

RATES = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "JPY": 0.0067, "CAD": 0.73}
REGION_CCY = {"NA": ["USD", "CAD"], "EMEA": ["EUR", "GBP"], "APAC": ["JPY", "USD"]}
DAYS = [dt.date(2026, 11, 26) + dt.timedelta(d) for d in range(7)]
LATE_DAY, LATE_CCY = DAYS[-1], ("EUR", "GBP", "JPY")


def generate(seed=7):
    rnd, orders, fx, oid = random.Random(seed), [], [], 1000
    for d in DAYS:
        for _ in range(rnd.randint(1900, 2100)):
            region = rnd.choices(["NA", "EMEA", "APAC"], [0.55, 0.3, 0.15])[0]
            ccy = rnd.choice(REGION_CCY[region])
            orders.append((oid, d, ccy, round(rnd.lognormvariate(4, 0.6) / RATES[ccy], 2), region))
            oid += 1
        for c, r in RATES.items():
            if d == LATE_DAY and c in LATE_CCY:
                continue  # vendor feed was partial that night
            fx.append((d, c, r * (1 + rnd.uniform(-.004, .004)),
                       dt.datetime.combine(d, dt.time(5, 51) if d == LATE_DAY else dt.time(1, 12))))
    return orders, fx


def seed(session):
    orders, fx = generate()
    for t in ["RAW_ORDERS", "FX_RATES", "FCT_REVENUE", "INCIDENT_STATUS", "DATA_TEAM_HANDOFFS"]:
        session.sql(f"TRUNCATE TABLE {t}").collect()
    session.create_dataframe(orders, schema=["ORDER_ID", "ORDER_DATE", "CURRENCY", "AMOUNT", "REGION"]) \
        .write.save_as_table("RAW_ORDERS", mode="append", column_order="name")
    session.create_dataframe(fx, schema=["RATE_DATE", "CURRENCY", "USD_RATE", "LOADED_AT"]) \
        .write.save_as_table("FX_RATES", mode="append", column_order="name")
    # FCT_REVENUE as the nightly job built it: LEFT JOIN before the deploy, INNER JOIN on the night of PR #482.
    for d in DAYS:
        join = "JOIN" if d == LATE_DAY else "LEFT JOIN"
        session.sql(f"""INSERT INTO FCT_REVENUE
            SELECT o.order_date, o.region, COUNT(*), ROUND(SUM(o.amount * COALESCE(f.usd_rate, 0)), 2)
            FROM RAW_ORDERS o {join} FX_RATES f ON f.rate_date = o.order_date AND f.currency = o.currency
            WHERE o.order_date = '{d.isoformat()}' GROUP BY 1, 2""").collect()
    return f"seeded {len(orders)} orders and {len(fx)} FX rows"
$$;

CALL SEED_INCIDENT();

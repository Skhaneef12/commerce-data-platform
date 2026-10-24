"""Create and populate the Oracle ERP source schema.

    commerce-job seed_oracle --env dev                 # create tables + initial load
    commerce-job seed_oracle --env dev --incremental   # simulate a day of changes
    commerce-job seed_oracle --env dev --reset         # drop and reload

The incremental mode updates existing rows (order status moves forward, some
customers change segment or email) and inserts new orders. That exercises the
watermark extraction, the MERGE upserts and the SCD2 customer dimension.
"""
from __future__ import annotations

import argparse
import contextlib
import random
from datetime import date, datetime, timedelta, timezone
from importlib import resources

from commerce_platform.config import load_config
from commerce_platform.generators import synthetic as syn
from commerce_platform.log import get_logger

TABLES = ["subscriptions", "quotes", "order_lines", "orders", "price_list", "products", "customers"]
log = get_logger("commerce.seed_oracle", job="seed_oracle")


def ddl_statements() -> list[str]:
    text = resources.files("commerce_platform").joinpath("resources/sql/oracle_ddl.sql").read_text()
    body = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    return [s.strip() for s in body.split("\n/") if s.strip().strip("/")]


def bind_types(rows: list[dict]) -> dict:
    """Explicit bind types per column. Without them, a None in the first row
    makes the driver guess the wrong type for the whole batch."""
    import oracledb

    types = {}
    for col in rows[0]:
        v = next((r[col] for r in rows if r[col] is not None), None)
        if isinstance(v, datetime):
            types[col] = oracledb.DB_TYPE_TIMESTAMP
        elif isinstance(v, date):
            types[col] = oracledb.DB_TYPE_DATE
        elif isinstance(v, (int, float)):
            types[col] = oracledb.DB_TYPE_NUMBER
        else:
            types[col] = 400  # max VARCHAR2 length used in the DDL
    return types


def insert_rows(cur, table: str, rows: list[dict], batch: int = 5000) -> None:
    if not rows:
        return
    cols = list(rows[0])
    cur.setinputsizes(**bind_types(rows))
    sql = f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(':' + c for c in cols)})"
    for i in range(0, len(rows), batch):
        cur.executemany(sql, rows[i : i + batch])
    log.info("inserted", extra={"table": table, "rows": len(rows)})


def create_schema(cur, reset: bool) -> None:
    if reset:
        for t in TABLES:
            with contextlib.suppress(Exception):  # table may not exist yet
                cur.execute(f"DROP TABLE {t} CASCADE CONSTRAINTS PURGE")
    for stmt in ddl_statements():
        try:
            cur.execute(stmt)
        except Exception as exc:
            if "ORA-00955" not in str(exc) and "ORA-01408" not in str(exc):  # already exists
                raise


def initial_load(cur, args, now: datetime) -> None:
    cur.execute("SELECT COUNT(*) FROM customers")
    if cur.fetchone()[0] > 0:
        log.info("tables already populated; use --reset or --incremental")
        return
    rng = random.Random(args.seed)
    customers = syn.make_customers(args.customers, now, rng)
    products = syn.make_products(now)
    ids = [c["customer_id"] for c in customers]
    orders, lines = syn.make_orders(args.orders, ids, products, now, args.days, rng)
    insert_rows(cur, "customers", customers)
    insert_rows(cur, "products", products)
    insert_rows(cur, "price_list", syn.make_price_list(products, now))
    insert_rows(cur, "orders", orders)
    insert_rows(cur, "order_lines", lines)
    insert_rows(cur, "quotes", syn.make_quotes(args.orders // 4, ids, products, now, rng))
    insert_rows(cur, "subscriptions", syn.make_subscriptions(args.customers // 3, ids, products, now, rng))


def incremental(cur, args, now: datetime) -> None:
    rng = random.Random()
    # 1) move open orders forward in their lifecycle
    flow = syn.ORDER_FLOW
    # newest stage first, so an order moved this run isn't moved again in the same run
    for current, nxt in reversed(list(zip(flow, flow[1:], strict=False))):
        cur.execute(
            "UPDATE orders SET status = :nxt, updated_at = :now "
            "WHERE status = :cur AND MOD(order_id, 3) = :m",
            {"nxt": nxt, "now": now, "cur": current, "m": rng.randint(0, 2)},
        )
    # 2) a few customers change segment and email -> new SCD2 versions downstream
    cur.execute("SELECT customer_id FROM customers SAMPLE (2)")
    for (cid,) in cur.fetchall():
        cur.execute(
            "UPDATE customers SET segment = :seg, email = LOWER(first_name || '.' || last_name || "
            "customer_id || '@newmail.example'), updated_at = :now WHERE customer_id = :cid",
            {"seg": rng.choice(syn.SEGMENTS), "now": now, "cid": cid},
        )
    # 3) new orders during the last few hours
    cur.execute("SELECT NVL(MAX(order_id), 0), (SELECT NVL(MAX(order_line_id), 0) FROM order_lines) FROM orders")
    max_order, max_line = cur.fetchone()
    cur.execute("SELECT customer_id FROM customers")
    ids = [r[0] for r in cur.fetchall()]
    products = syn.make_products(now)
    orders, lines = syn.make_orders(args.new_orders, ids, products, now, 0.25, rng,
                                    first_order_id=max_order + 1, first_line_id=max_line + 1)
    insert_rows(cur, "orders", orders)
    insert_rows(cur, "order_lines", lines)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--env", default=None)
    p.add_argument("--customers", type=int, default=2000)
    p.add_argument("--orders", type=int, default=20000)
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--new-orders", type=int, default=800)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--reset", action="store_true")
    p.add_argument("--incremental", action="store_true")
    args = p.parse_args(argv)

    import oracledb  # thin mode: no Oracle client install needed

    cfg = load_config(args.env)
    now = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)  # Oracle TIMESTAMP is naive UTC
    with oracledb.connect(user=cfg.oracle.user, password=cfg.oracle.password, dsn=cfg.oracle.dsn) as conn:
        cur = conn.cursor()
        create_schema(cur, args.reset)
        if args.incremental:
            incremental(cur, args, now)
        else:
            initial_load(cur, args, now - timedelta(minutes=5))
        conn.commit()
    log.info("done", extra={"mode": "incremental" if args.incremental else "initial"})


if __name__ == "__main__":
    main()

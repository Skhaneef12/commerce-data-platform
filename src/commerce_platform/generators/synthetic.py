"""Deterministic synthetic commerce data.

Pure functions (no I/O), so they're unit-testable and every generator
(Oracle seed, CRM export, Kafka producer) sees the same customers for a given seed.

Built-in realism that the pipeline has to handle:
  * skew: ~5% of customers place ~30% of orders (hot keys for the Spark skew demo)
  * the CRM holds the same people as the ERP, but with messy emails/phones (MDM matching)
  * some CRM records are duplicated within the CRM itself
  * incremental batches update existing rows (status changes), not just insert
"""
from __future__ import annotations

import random
from datetime import date, datetime, timedelta

FIRST = ["Ana", "Bruno", "Carla", "Diego", "Elena", "Fabio", "Gabriela", "Hugo", "Ines", "Javier",
         "Karin", "Lucas", "Maria", "Nicolas", "Olivia", "Pablo", "Rosa", "Santiago", "Tomas", "Valeria",
         "William", "Ximena", "Yusuf", "Zoe", "Arjun", "Priya", "Chen", "Mei", "Omar", "Fatima"]
LAST = ["Silva", "Gomez", "Rodriguez", "Fernandez", "Lopez", "Martinez", "Perez", "Sanchez", "Ramirez",
        "Torres", "Flores", "Rivera", "Castro", "Ortiz", "Morales", "Smith", "Johnson", "Brown", "Patel",
        "Khan", "Nguyen", "Kim", "Mueller", "Rossi", "Dubois", "Haneef", "Reddy", "Sato", "Costa", "Lima"]
DOMAINS = ["example.com", "mail.example.org", "corp.example.net", "acme.example"]
COUNTRIES = ["US", "US", "US", "UY", "BR", "AR", "MX", "IN", "DE", "ES"]
SEGMENTS = ["ENTERPRISE", "SMB", "SMB", "CONSUMER", "CONSUMER", "CONSUMER"]
CATEGORIES = {
    "Networking": ["Switch 24p", "Switch 48p", "Router Edge", "Firewall S", "Firewall M", "Access Point"],
    "Security": ["Endpoint Suite", "SIEM Seat", "VPN License", "MFA Token"],
    "Collaboration": ["Video Room Kit", "Headset Pro", "Desk Phone", "Webinar Plan"],
    "Cloud": ["Storage 1TB", "Compute Credits", "Backup Plan", "CDN Plan"],
}
CHANNELS = ["WEB", "WEB", "PARTNER", "DIRECT", "MARKETPLACE"]
ORDER_FLOW = ["CREATED", "PAID", "SHIPPED", "DELIVERED"]
QUOTE_STATUSES = ["OPEN", "OPEN", "ACCEPTED", "EXPIRED", "REJECTED"]
PLANS = {"MONTHLY": 1.0, "ANNUAL": 0.85}


def phone_digits(rng: random.Random) -> str:
    return f"{rng.randint(200, 989)}{rng.randint(200, 999)}{rng.randint(1000, 9999)}"


def format_phone(digits: str, style: int) -> str:
    styles = [
        f"+1 {digits[:3]}-{digits[3:6]}-{digits[6:]}",
        f"({digits[:3]}) {digits[3:6]} {digits[6:]}",
        f"001{digits}",
        digits,
    ]
    return styles[style % len(styles)]


def make_customers(n: int, now: datetime, rng: random.Random) -> list[dict]:
    rows = []
    for cid in range(1, n + 1):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        created = now - timedelta(days=rng.randint(30, 900), minutes=rng.randint(0, 1440))
        rows.append({
            "customer_id": cid,
            "first_name": first,
            "last_name": last,
            "email": f"{first}.{last}{cid}@{rng.choice(DOMAINS)}".lower(),
            "phone": format_phone(phone_digits(rng), 0),
            "country_code": rng.choice(COUNTRIES),
            "segment": rng.choice(SEGMENTS),
            "created_at": created,
            "updated_at": created + timedelta(days=rng.randint(0, 25)),
        })
    return rows


def make_products(now: datetime) -> list[dict]:
    rows, pid = [], 1
    for category, names in CATEGORIES.items():
        for name in names:
            rows.append({
                "product_id": pid,
                "sku": f"{category[:3].upper()}-{pid:04d}",
                "product_name": name,
                "category": category,
                "list_price": round(40 + (pid * 37) % 900, 2),
                "is_active": 1,
                "updated_at": now - timedelta(days=60),
            })
            pid += 1
    return rows


def make_price_list(products: list[dict], now: datetime) -> list[dict]:
    rows, price_id = [], 1
    for p in products:
        for currency, fx in (("USD", 1.0), ("EUR", 0.92)):
            rows.append({
                "price_id": price_id,
                "product_id": p["product_id"],
                "currency": currency,
                "unit_price": round(p["list_price"] * fx, 2),
                "valid_from": (now - timedelta(days=365)).date(),
                "valid_to": None,
                "updated_at": now - timedelta(days=60),
            })
            price_id += 1
    return rows


def pick_customer(customer_ids: list[int], rng: random.Random) -> int:
    """Skewed: the first 5% of customers ("whales") get ~30% of orders."""
    whales = customer_ids[: max(1, len(customer_ids) // 20)]
    return rng.choice(whales) if rng.random() < 0.30 else rng.choice(customer_ids)


def make_orders(
    n_orders: int,
    customer_ids: list[int],
    products: list[dict],
    end: datetime,
    days: int,
    rng: random.Random,
    first_order_id: int = 1,
    first_line_id: int = 1,
) -> tuple[list[dict], list[dict]]:
    orders, lines = [], []
    line_id = first_line_id
    for oid in range(first_order_id, first_order_id + n_orders):
        ts = end - timedelta(days=rng.uniform(0, days))
        age_days = (end - ts).days
        status = ORDER_FLOW[min(age_days // 2, len(ORDER_FLOW) - 1)] if rng.random() > 0.05 else "CANCELLED"
        orders.append({
            "order_id": oid,
            "customer_id": pick_customer(customer_ids, rng),
            "order_ts": ts,
            "status": status,
            "currency": "USD" if rng.random() < 0.85 else "EUR",
            "channel": rng.choice(CHANNELS),
            "updated_at": ts + timedelta(hours=rng.randint(0, 48)) if status != "CREATED" else ts,
        })
        for _ in range(rng.randint(1, 4)):
            p = rng.choice(products)
            lines.append({
                "order_line_id": line_id,
                "order_id": oid,
                "product_id": p["product_id"],
                "quantity": rng.randint(1, 10),
                "unit_price": p["list_price"],
                "discount_pct": rng.choice([0, 0, 0, 5, 10, 15]),
                "updated_at": ts,
            })
            line_id += 1
    return orders, lines


def make_quotes(n: int, customer_ids: list[int], products: list[dict], end: datetime,
                rng: random.Random) -> list[dict]:
    rows = []
    for qid in range(1, n + 1):
        created = end - timedelta(days=rng.uniform(0, 60))
        p = rng.choice(products)
        rows.append({
            "quote_id": qid,
            "customer_id": rng.choice(customer_ids),
            "product_id": p["product_id"],
            "quantity": rng.randint(1, 50),
            "quoted_price": round(p["list_price"] * rng.uniform(0.8, 1.0), 2),
            "status": rng.choice(QUOTE_STATUSES),
            "created_at": created,
            "expires_at": created + timedelta(days=30),
            "updated_at": created + timedelta(days=rng.randint(0, 5)),
        })
    return rows


def make_subscriptions(n: int, customer_ids: list[int], products: list[dict], end: datetime,
                       rng: random.Random) -> list[dict]:
    cloud = [p for p in products if p["category"] in ("Cloud", "Security")]
    rows = []
    for sid in range(1, n + 1):
        p = rng.choice(cloud)
        plan = rng.choice(list(PLANS))
        start = (end - timedelta(days=rng.randint(10, 700))).date()
        cancelled = rng.random() < 0.15
        rows.append({
            "subscription_id": sid,
            "customer_id": rng.choice(customer_ids),
            "product_id": p["product_id"],
            "plan": plan,
            "mrr": round(p["list_price"] * PLANS[plan] / 10, 2),
            "status": "CANCELLED" if cancelled else "ACTIVE",
            "start_date": start,
            "end_date": start + timedelta(days=rng.randint(30, 300)) if cancelled else None,
            "updated_at": end - timedelta(days=rng.randint(0, 10)),
        })
    return rows


def crm_records(customers: list[dict], rng: random.Random, as_of: date, overlap: float = 0.6,
                crm_only: int = 40, internal_dupes: float = 0.05) -> list[dict]:
    """CRM export: overlapping people with messy data, plus CRM-only prospects."""
    rows, n = [], 1

    def rec(first, last, email, phone, country, updated):
        nonlocal n
        r = {"crm_id": f"CRM-{n:06d}", "first_name": first, "last_name": last, "email": email,
             "phone": phone, "country": country, "lead_source": rng.choice(["webinar", "partner", "ads"]),
             "last_modified": updated.isoformat(sep=" ", timespec="seconds")}
        n += 1
        return r

    for c in customers:
        if rng.random() > overlap:
            continue
        digits = "".join(ch for ch in c["phone"] if ch.isdigit())[-10:]
        email = c["email"]
        style = rng.random()
        if style < 0.3:
            email = f"  {email.upper()} "                    # same email, different case/whitespace
        elif style < 0.45:
            email = None                                     # missing email -> phone + last name rule
        first = c["first_name"][0] + "." if rng.random() < 0.2 else c["first_name"]
        phone = format_phone(digits, rng.randint(0, 3)) if rng.random() > 0.1 else None
        updated = datetime.combine(as_of, datetime.min.time()) - timedelta(days=rng.randint(0, 20))
        r = rec(first, c["last_name"].upper() if rng.random() < 0.2 else c["last_name"], email, phone,
                c["country_code"], updated)
        rows.append(r)
        if rng.random() < internal_dupes:
            rows.append({**r, "crm_id": f"CRM-{n:06d}", "phone": None})
            n += 1

    for _ in range(crm_only):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        rows.append(rec(first, last, f"{first}.{last}.lead{n}@prospect.example".lower(),
                        format_phone(phone_digits(rng), 1), rng.choice(COUNTRIES),
                        datetime.combine(as_of, datetime.min.time())))
    return rows

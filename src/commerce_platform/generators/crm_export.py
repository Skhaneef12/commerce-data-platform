"""Drop a CRM customer export (CSV) into the landing zone.

    commerce-job export_crm --env dev --date 2026-10-12

Uses the same seed as seed_oracle, so the CRM contains many of the same people
as the ERP, with messy emails/phones that the MDM job has to match. One file per
day lands in <lake>/landing/crm/, just like a nightly SFTP or vendor drop.
"""
from __future__ import annotations

import argparse
import csv
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from commerce_platform.config import load_config
from commerce_platform.generators import synthetic as syn
from commerce_platform.log import get_logger

FIELDS = ["crm_id", "first_name", "last_name", "email", "phone", "country", "lead_source", "last_modified"]


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--env", default=None)
    p.add_argument("--date", default=(datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat())
    p.add_argument("--customers", type=int, default=2000)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--corrupt-rows", type=int, default=3, help="malformed rows to exercise quarantine")
    args = p.parse_args(argv)

    cfg = load_config(args.env)
    log = get_logger("commerce.export_crm", env=cfg.env, job="export_crm")
    as_of = date.fromisoformat(args.date)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    customers = syn.make_customers(args.customers, now, random.Random(args.seed))
    rows = syn.crm_records(customers, random.Random(args.seed + as_of.toordinal()), as_of)

    out_dir = Path(cfg.lake.landing) / "crm"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"crm_customers_{as_of:%Y%m%d}.csv"
    with out.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
        for i in range(args.corrupt_rows):  # wrong column count / bad timestamp
            f.write(f"CRM-BAD{i},only,three\n" if i % 2 == 0 else f"CRM-BAD{i},A,B,a@b.c,1,US,ads,not-a-date\n")
    log.info("crm export written", extra={"path": str(out), "rows": len(rows)})


if __name__ == "__main__":
    main()

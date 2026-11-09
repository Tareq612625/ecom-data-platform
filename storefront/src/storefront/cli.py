"""`python -m storefront <command>` — what the containers, Airflow and CI call."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path


def _print_json(obj: object) -> None:
    # last stdout line is pushed to XCom by Airflow's DockerOperator
    print(json.dumps(obj, default=str))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="storefront", description="Simulated marketplace store")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init-db", help="create database, logins and missing tables (idempotent)")

    seed = sub.add_parser("seed", help="drop, recreate and load N days of history (CDC must be off)")
    seed.add_argument("--days", type=int, default=60)
    seed.add_argument("--orders-per-day", type=int, default=300)
    seed.add_argument("--customers", type=int, default=10_000)
    seed.add_argument("--sellers", type=int, default=50)
    seed.add_argument("--products", type=int, default=250)
    seed.add_argument("--seed", type=int, default=7)
    seed.add_argument("--chaos-multiplier", type=float, default=1.0,
                      help="scale of injected data-quality faults (0 = none)")

    sub.add_parser("run", help="run the live store")
    sub.add_parser("cdc-enable", help="enable CDC on the database and all captured tables")
    sub.add_parser("cdc-disable", help="disable CDC on the database")
    sub.add_parser("cdc-status", help="print CDC state and order count as JSON")

    reports = sub.add_parser("reports", help="write settlement and remittance files")
    reports.add_argument("--day", type=date.fromisoformat, help="one Dhaka day (default: all missing days)")

    gen = sub.add_parser("generate", help="regenerate DDL and connector configs from schema.py")
    gen.add_argument("--root", type=Path, default=Path.cwd())
    gen.add_argument("--check", action="store_true", help="fail if generated files are out of date")

    args = parser.parse_args(argv)

    if args.command == "generate":  # no settings or database needed
        from storefront.ddl import generate

        stale = generate(args.root, check=args.check)
        if args.check and stale:
            print("out of date (run `python -m storefront generate`):\n  " + "\n  ".join(stale))
            return 1
        print("\n".join(f"wrote {p}" for p in stale) or "generated files are up to date")
        return 0

    from storefront.config import get_settings

    settings = get_settings()
    logging.basicConfig(level=settings.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.command == "init-db":
        from storefront.admin import init_db

        init_db(settings)
    elif args.command == "seed":
        from storefront.seed import SeedPlan, run_seed

        plan = SeedPlan(args.days, args.orders_per_day, args.customers, args.sellers, args.products, args.seed,
                        args.chaos_multiplier)
        _print_json(run_seed(settings, plan))
    elif args.command == "run":
        from storefront.simulator import Simulator

        Simulator(settings).run()
    elif args.command == "cdc-enable":
        from storefront.admin import cdc_enable

        _print_json({"enabled_now": cdc_enable(settings)})
    elif args.command == "cdc-disable":
        from storefront.admin import cdc_disable

        cdc_disable(settings)
    elif args.command == "cdc-status":
        from storefront.admin import cdc_status

        _print_json(cdc_status(settings))
    elif args.command == "reports":
        from storefront.db import make_engine, utcnow
        from storefront.ids import Ids
        from storefront.reports import ReportWriter, dhaka_date

        engine = make_engine(settings)
        with engine.connect() as conn:
            ids = Ids.from_db(conn)
        writer = ReportWriter(engine, Path(settings.data_dir) / "landing", ids)
        for day in [args.day] if args.day else writer.pending_days(dhaka_date(utcnow())):
            writer.write_day(day)
    return 0


if __name__ == "__main__":
    sys.exit(main())

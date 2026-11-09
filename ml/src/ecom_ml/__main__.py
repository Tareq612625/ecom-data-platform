"""python -m ecom_ml <command>. The last stdout line is JSON (Airflow pushes it to XCom)."""

from __future__ import annotations

import argparse
import json
import logging
import sys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ecom_ml")
    sub = parser.add_subparsers(dest="command", required=True)
    fc = sub.add_parser("forecast")
    fc.add_argument("--horizon", type=int, default=30)
    fc.add_argument("--backtest-weeks", type=int, default=4)
    tr = sub.add_parser("train-rto")
    tr.add_argument("--model-name", default="rto_risk")
    pr = sub.add_parser("promote-rto")
    pr.add_argument("--model-name", default="rto_risk")
    args = parser.parse_args(argv)
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.command == "forecast":
        from ecom_ml.forecast import run

        result = run(args.horizon, args.backtest_weeks)
    elif args.command == "train-rto":
        from ecom_ml.rto import train

        result = train(args.model_name)
    else:
        from ecom_ml.rto import promote

        result = promote(args.model_name)
    print(json.dumps(result, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())

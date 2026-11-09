"""Create .env from .env.example, replacing every CHANGE_ME with a random secret.

    python tools/make_env.py            # refuses to overwrite an existing .env
    python tools/make_env.py --force
    python tools/make_env.py --update   # add keys that are new in .env.example, keep the rest

Secrets use letters, digits, '-' and '_' only (safe in JSON, SQL and shell) and always include
upper, lower, digit and symbol, which SQL Server requires for sa.
"""

from __future__ import annotations

import argparse
import base64
import os
import secrets
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def password() -> str:
    return secrets.token_urlsafe(18).replace("_", "x") + "-Aa7"


def fernet_key() -> str:
    return base64.urlsafe_b64encode(os.urandom(32)).decode()


def filled(line: str) -> str:
    key, sep, value = line.partition("=")
    if sep and value.strip() == "CHANGE_ME":
        value = fernet_key() if key == "AIRFLOW_FERNET_KEY" else password()
        return f"{key}={value}"
    return line


def keys(text: str) -> set[str]:
    return {line.partition("=")[0].strip() for line in text.splitlines() if "=" in line and not line.startswith("#")}


def main() -> int:
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--force", action="store_true")
    mode.add_argument("--update", action="store_true")
    args = parser.parse_args()
    target = ROOT / ".env"
    example = (ROOT / ".env.example").read_text(encoding="utf-8")

    if args.update and target.exists():
        current = target.read_text(encoding="utf-8")
        have = keys(current)
        new = [filled(line) for line in example.splitlines()
               if "=" in line and not line.startswith("#") and line.partition("=")[0].strip() not in have]
        if not new:
            print(".env is up to date")
            return 0
        added = "\n".join(new)
        target.write_text(current.rstrip("\n") + "\n\n# added by make_env.py --update\n" + added + "\n",
                          encoding="utf-8", newline="\n")
        print("added to .env: " + ", ".join(line.partition("=")[0] for line in new))
        return 0

    if target.exists() and not args.force:
        print(".env already exists (use --force to overwrite, --update to add new keys)")
        return 1
    lines = [filled(line) for line in example.splitlines()]
    target.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote {target}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

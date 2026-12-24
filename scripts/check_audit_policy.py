#!/usr/bin/env python3
"""Keep the cargo-audit policy strict: deny warnings, and only dated ignores.

`cargo audit` exits 0 on yanked crates and informational advisories unless warnings are denied, so
a yanked or unsound lockfile pin shipped silently. .cargo/audit.toml denies warnings; each ignored
advisory needs a `# ignore: <ID> expires <YYYY-MM-DD> <reason>` line, and the ignore stops being
valid on that date, which fails this check until someone re-evaluates it.
"""

from __future__ import annotations

import datetime
import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENTRY = re.compile(r"^#\s*ignore:\s*(?P<id>RUSTSEC-\d{4}-\d{4})\s+expires\s+(?P<date>\d{4}-\d{2}-\d{2})\s+\S.*$", re.MULTILINE)


def violations(audit_toml: str, today: datetime.date) -> list[str]:
    problems: list[str] = []
    config = tomllib.loads(audit_toml)
    if "warnings" not in config.get("output", {}).get("deny", []):
        problems.append('.cargo/audit.toml must set [output] deny = ["warnings"] so yanked and flagged crates fail the audit')
    ignored = config.get("advisories", {}).get("ignore", [])
    expiries = {m.group("id"): m.group("date") for m in ENTRY.finditer(audit_toml)}
    for advisory in ignored:
        if advisory not in expiries:
            problems.append(f"{advisory} is ignored without a `# ignore: {advisory} expires YYYY-MM-DD <reason>` line")
            continue
        try:
            expires = datetime.date.fromisoformat(expiries[advisory])
        except ValueError:
            problems.append(f"{advisory} has an invalid expiry date {expiries[advisory]}")
            continue
        if expires < today:
            problems.append(f"the ignore for {advisory} expired on {expires}; fix the dependency or renew it with a new justification")
    return problems


def main() -> int:
    problems = violations((ROOT / ".cargo" / "audit.toml").read_text(encoding="utf-8"), datetime.date.today())
    for problem in problems:
        print(f"audit policy: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

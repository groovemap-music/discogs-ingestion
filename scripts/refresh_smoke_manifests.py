#!/usr/bin/env python3
"""Pin the extractor-smoke manifests to the files they describe.

Each manifest under contracts/extractor-smoke/v1 records the sha256 of its input, of the
catalog event schema and of its expected event stream, and the stream's event count. After
`bless_the_pinned_event_streams` rewrites the streams (`just smoke-fixtures`), this writes
those values back, keeping each manifest's key order and layout. `--check` only reports
manifests that are out of date and changes nothing.

It refuses to write in CI: CI compares the pinned fixtures and never regenerates them.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = ROOT / "contracts" / "extractor-smoke" / "v1"
MANIFESTS = ("manifest-artists.json", "manifest-labels.json", "manifest-masters.json", "manifest.json")


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def refreshed(manifest: dict, contract: Path) -> dict:
    """The manifest with every pinned digest and the event count recomputed from disk."""
    result = json.loads(json.dumps(manifest))
    events = result["catalog_event_contract"]
    events["schema_sha256"] = sha256(contract / events["schema"])
    result["input"]["sha256"] = sha256(contract / result["input"]["path"])
    stream = result["expected_event_stream"]
    path = contract / stream["path"]
    stream["sha256"] = sha256(path)
    stream["events"] = sum(1 for line in path.read_text(encoding="utf-8").splitlines() if line.strip())
    return result


def render(manifest: dict) -> str:
    return json.dumps(manifest, indent=2) + "\n"


def stale(contract: Path = CONTRACT) -> dict[Path, str]:
    """Each manifest whose pinned values differ from the files, with its refreshed text."""
    out: dict[Path, str] = {}
    for name in MANIFESTS:
        path = contract / name
        text = path.read_text(encoding="utf-8")
        new = render(refreshed(json.loads(text), contract))
        if new != text:
            out[path] = new
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="report stale manifests and change nothing")
    args = parser.parse_args(argv)
    out = stale()
    if args.check:
        for path in out:
            sys.stderr.write(f"stale smoke manifest: {path.relative_to(ROOT)}\n")
        return 1 if out else 0
    if os.environ.get("CI"):
        sys.stderr.write("refusing to rewrite the smoke manifests in CI\n")
        return 1
    for path, text in out.items():
        path.write_text(text, encoding="utf-8")
        print(f"refreshed {path.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

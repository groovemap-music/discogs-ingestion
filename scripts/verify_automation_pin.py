#!/usr/bin/env python3
"""Verify that every groovemap-music/automation pin names the release its comment claims.

A pin reads `uses: groovemap-music/automation/.github/workflows/<file>.yml@<40 hex> # vX.Y.Z`.
The comment is only trustworthy if the SHA is the commit the tag peels to in that repository's
own refs, so this script asks `git ls-remote` about the tag (never about the SHA, which would
also resolve fork commits) and compares.

Parsing fails closed: any line that names the repository in any case, but is not exactly the
canonical shape, is an error, and so is any construct that could hide a reference from line
matching (backslashes, carriage returns, quoted or flow `uses`, anchors, tags, non-ASCII).

Standard library only, portable across macOS and Linux (runs on the CI runner's python3).

    verify_automation_pin.py [--workflows DIR] [--verify] [--print-pin WORKFLOW_FILE]
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

REPOSITORY = "groovemap-music/automation"
REMOTE_URL = f"https://github.com/{REPOSITORY}.git"
DEFAULT_WORKFLOWS = Path(__file__).resolve().parents[1] / ".github" / "workflows"

AUTOMATION_USES = re.compile(
    r"[ \t]*(?:-[ \t]+)?uses:[ \t]+"
    r"groovemap-music/automation/\.github/workflows/([A-Za-z0-9_.-]+\.ya?ml)"
    r"@([0-9a-f]{40}) # (v[0-9]+\.[0-9]+\.[0-9]+)"
)
# Other repositories' actions must also be full-SHA pinned; a trailing comment is free text.
OTHER_USES = re.compile(
    r"[ \t]*(?:-[ \t]+)?uses:[ \t]+[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_./-]+)?@[0-9a-f]{40}"
    r"(?:[ \t]+#[^\n]*)?"
)
USES_KEY = re.compile(r"""["']?\buses["']?[ \t]*:""", re.IGNORECASE)
SHA = re.compile(r"[0-9a-f]{40}")

# (workflow file, line number, called workflow, sha, tag)
Pin = tuple[str, int, str, str, str]
LsRemote = Callable[[str], str]


class PinError(Exception):
    """A pin, or the file holding it, is not acceptable."""


def parse_workflow(name: str, data: bytes) -> list[Pin]:
    """Return every automation pin in one workflow file, or raise PinError."""
    try:
        text = data.decode("ascii")
    except UnicodeDecodeError as error:
        raise PinError(f"{name}: non-ASCII content is not allowed ({error})") from error
    if "\\" in text:
        raise PinError(f"{name}: backslashes are not allowed in workflow files")
    if "\r" in text:
        raise PinError(f"{name}: carriage returns are not allowed in workflow files")
    if re.search(r"[\x00-\x08\x0b-\x1f\x7f]", text):
        raise PinError(f"{name}: control characters are not allowed in workflow files")

    pins: list[Pin] = []
    for number, line in enumerate(text.split("\n"), start=1):
        if re.match(r"[ ]*\t", line):
            raise PinError(f"{name}:{number}: tab indentation is not allowed")
        if line.startswith("%"):
            raise PinError(f"{name}:{number}: YAML directives are not allowed")
        if line.lstrip(" \t").startswith("#"):
            continue
        names_automation = REPOSITORY in line.lower()
        match = AUTOMATION_USES.fullmatch(line)
        if match:
            pins.append((name, number, match.group(1), match.group(2), match.group(3)))
            continue
        if names_automation:
            raise PinError(
                f"{name}:{number}: a line naming {REPOSITORY} must be exactly "
                f"'uses: {REPOSITORY}/.github/workflows/<file>.yml@<40 lowercase hex> # vX.Y.Z': {line.strip()!r}"
            )
        if USES_KEY.search(line) and OTHER_USES.fullmatch(line) is None:
            raise PinError(
                f"{name}:{number}: 'uses' must be a plain 'uses: owner/repo@<40 lowercase hex>' line "
                f"(no quoting, flow style, anchors, aliases, tags or continuation): {line.strip()!r}"
            )
    return pins


def parse_workflows(directory: Path) -> list[Pin]:
    files = sorted([*directory.glob("*.yml"), *directory.glob("*.yaml")])
    pins: list[Pin] = []
    for path in files:
        pins.extend(parse_workflow(path.name, path.read_bytes()))
    return pins


def peeled_commit(output: str, tag: str) -> str:
    """Return the commit `refs/tags/<tag>` peels to from `git ls-remote` output, or raise."""
    direct = f"refs/tags/{tag}"
    peeled = f"{direct}^{{}}"
    refs: dict[str, str] = {}
    for line in output.splitlines():
        parts = line.split("\t")
        if len(parts) != 2 or SHA.fullmatch(parts[0]) is None:
            raise PinError(f"unparseable ls-remote line for {tag}: {line!r}")
        if parts[1] not in (direct, peeled):
            raise PinError(f"unexpected ref in ls-remote output for {tag}: {parts[1]!r}")
        if parts[1] in refs:
            raise PinError(f"duplicate ref in ls-remote output for {tag}: {parts[1]!r}")
        refs[parts[1]] = parts[0]
    if peeled in refs:  # annotated tag: the ^{} line is the commit
        if direct not in refs:
            raise PinError(f"ls-remote output for {tag} has a peeled line without the tag line")
        return refs[peeled]
    if direct in refs:  # lightweight tag: the tag line is the commit
        return refs[direct]
    raise PinError(f"tag {tag} does not exist in {REPOSITORY}")


def git_ls_remote(tag: str) -> str:
    try:
        result = subprocess.run(
            ["git", "ls-remote", REMOTE_URL, f"refs/tags/{tag}", f"refs/tags/{tag}^{{}}"],
            check=False,
            capture_output=True,
            text=True,
            timeout=120,
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise PinError(f"git ls-remote {REMOTE_URL} could not run: {error}") from error
    if result.returncode != 0:
        raise PinError(f"git ls-remote {REMOTE_URL} failed: {result.stderr.strip()}")
    return result.stdout


def verify(pins: list[Pin], ls_remote: LsRemote = git_ls_remote) -> None:
    """Check every distinct (sha, tag) pair against the repository's own tag."""
    resolved: dict[str, str] = {}
    for name, number, _workflow, sha, tag in pins:
        if tag not in resolved:
            resolved[tag] = peeled_commit(ls_remote(tag), tag)
        if resolved[tag] != sha:
            raise PinError(
                f"{name}:{number}: pinned {sha} is not {tag} ({resolved[tag]}); "
                f"the comment does not describe the pinned commit"
            )


def pin_for(pins: list[Pin], workflow: str) -> str:
    shas = sorted({sha for _name, _number, called, sha, _tag in pins if called == workflow})
    if len(shas) != 1:
        raise PinError(f"workflows must pin {workflow} to exactly one commit; found {len(shas)}")
    return shas[0]


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--workflows", type=Path, default=DEFAULT_WORKFLOWS)
    parser.add_argument("--verify", action="store_true", help="check each pin against its tag over the network")
    parser.add_argument("--print-pin", metavar="WORKFLOW_FILE", help="print the single pinned SHA of that reusable workflow")
    args = parser.parse_args(argv)
    try:
        pins = parse_workflows(args.workflows)
        if not pins:
            raise PinError(f"no {REPOSITORY} pins found in {args.workflows}")
        if args.verify:
            verify(pins)
        if args.print_pin:
            print(pin_for(pins, args.print_pin))
        elif args.verify:
            for name, number, called, sha, tag in pins:
                print(f"ok {name}:{number} {called}@{sha} # {tag}")
    except PinError as error:
        print(f"ERROR {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

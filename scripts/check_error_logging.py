#!/usr/bin/env python3
"""Fail on a log call that formats an error with plain `{}` or `{:?}`.

An `anyhow::Error` printed with `{}` shows only its outermost context ("Failed to establish AMQP
connection") and loses the cause ("connection refused"). `{:#}` prints the whole chain. The check is
by variable name because the lint cannot see types: an error binding named `e`, `err`, `error` or
`*_err`/`*_error` must be formatted with `{:#}` (or `{:#?}`) in every `error!`/`warn!`/`info!`/
`debug!`/`trace!` call. `{:#}` is also correct for std errors, so the rule is safe to apply uniformly.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOG_CALL = re.compile(r"\b(?:error|warn|info|debug|trace)!\(")
ERROR_NAME = re.compile(r"^(?:e|err|error|\w+_err|\w+_error)$")
PLACEHOLDER = re.compile(r"\{\{|\}\}|\{([^{}]*)\}")


def call_body(text: str, start: int) -> str:
    """Return the text between the parentheses of the call whose `(` precedes `start`."""
    depth, index, in_string = 1, start, False
    while index < len(text) and depth:
        char = text[index]
        if in_string:
            if char == "\\":
                index += 1
            elif char == '"':
                in_string = False
        elif char == '"':
            in_string = True
        elif char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        index += 1
    return text[start : index - 1]


def top_level_args(body: str) -> list[str]:
    args, depth, in_string, current, index = [], 0, False, [], 0
    while index < len(body):
        char = body[index]
        if in_string:
            current.append(char)
            if char == "\\":
                index += 1
                current.append(body[index])
            elif char == '"':
                in_string = False
        elif char == '"':
            in_string = True
            current.append(char)
        elif char in "([{":
            depth += 1
            current.append(char)
        elif char in ")]}":
            depth -= 1
            current.append(char)
        elif char == "," and depth == 0:
            args.append("".join(current).strip())
            current = []
        else:
            current.append(char)
        index += 1
    if "".join(current).strip():
        args.append("".join(current).strip())
    return args


def spec_ok(spec: str) -> bool:
    return spec.startswith("#")


def violations_in_call(body: str) -> list[str]:
    args = top_level_args(body)
    fmt_index = next((i for i, arg in enumerate(args) if arg.startswith('"')), None)
    if fmt_index is None:
        return []
    found = []
    positional = []
    for match in PLACEHOLDER.finditer(args[fmt_index][1:-1]):
        if match.group(1) is None:
            continue
        name, _, spec = match.group(1).partition(":")
        if name and not name.isdigit():
            if ERROR_NAME.match(name) and not spec_ok(spec):
                found.append(f"{{{match.group(1)}}} formats `{name}`")
        else:
            positional.append(spec)
    values = args[fmt_index + 1 :]
    for position, value in enumerate(values):
        if ERROR_NAME.match(value) and position < len(positional) and not spec_ok(positional[position]):
            found.append(f"`{value}` is formatted with {{{':' + positional[position] if positional[position] else ''}}}")
    return found


def violations(text: str) -> list[tuple[int, str]]:
    result = []
    for match in LOG_CALL.finditer(text):
        for problem in violations_in_call(call_body(text, match.end())):
            result.append((text.count("\n", 0, match.start()) + 1, problem))
    return result


def is_test_file(path: Path) -> bool:
    return "tests" in path.parts or path.name.endswith("_tests.rs") or path.name.endswith("_test.rs")


def main() -> int:
    failures = []
    for path in sorted((ROOT / "src").rglob("*.rs")):
        if is_test_file(path):
            continue
        for line, problem in violations(path.read_text(encoding="utf-8")):
            failures.append(f"{path.relative_to(ROOT)}:{line}: {problem}; use {{:#}} so the whole error chain is logged")
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

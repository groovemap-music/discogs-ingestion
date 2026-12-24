#!/usr/bin/env python3
"""Keep the container builder on the toolchain `just check` runs.

`just check` (format, lint, test) runs on rust-toolchain.toml's channel. The image's builder stage
compiles with whatever Rust its base image carries, and Cargo.toml denies all warnings, so the two
must be one pinned version: otherwise the shipped binary comes from a compiler nothing checked, and
a lint new to it breaks the image build at release time after `just check` passed. The builder must
be pinned by digest, and the Dockerfile must verify the digest's compiler at build time.
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXACT_VERSION = re.compile(r"\d+\.\d+\.\d+")
BUILDER = re.compile(
    r"^FROM\s+rust:(?P<version>[^\s@-]+)(?P<variant>-[^\s@]+)?(?:@sha256:(?P<digest>[0-9a-f]{64}))?\s+AS\s+builder\s*$",
    re.MULTILINE | re.IGNORECASE,
)
TOOLCHAIN_VERIFICATION = "COPY rust-toolchain.toml /tmp/rust-toolchain.toml"


def toolchain_channel(rust_toolchain: str) -> str | None:
    return tomllib.loads(rust_toolchain).get("toolchain", {}).get("channel")


def violations(dockerfile: str, rust_toolchain: str) -> list[str]:
    problems: list[str] = []

    channel = toolchain_channel(rust_toolchain)
    if channel is None or EXACT_VERSION.fullmatch(channel) is None:
        problems.append(f"rust-toolchain.toml must pin an exact x.y.z channel, not {channel!r}")

    builders = BUILDER.findall(dockerfile)
    builder = BUILDER.search(dockerfile)
    if len(builders) != 1 or builder is None:
        problems.append("the Dockerfile must have exactly one `FROM rust:<version>-slim@sha256:<digest> AS builder` stage")
    else:
        if builder.group("version") != channel:
            problems.append(
                f"the Dockerfile builder is rust:{builder.group('version')} but rust-toolchain.toml pins {channel}; "
                "the image would ship a binary from a compiler `just check` did not run (bump both together)"
            )
        if builder.group("digest") is None:
            problems.append("the Dockerfile builder image must be pinned by sha256 digest")
    if TOOLCHAIN_VERIFICATION not in dockerfile or "rustc --version" not in dockerfile:
        problems.append("the Dockerfile builder must copy rust-toolchain.toml and verify its rustc against it")

    return problems


def main() -> int:
    problems = violations(
        (ROOT / "Dockerfile").read_text(encoding="utf-8"),
        (ROOT / "rust-toolchain.toml").read_text(encoding="utf-8"),
    )
    for problem in problems:
        print(f"image toolchain: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

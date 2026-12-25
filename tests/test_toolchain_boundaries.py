"""Keep repository-pinned non-Rust tools behind explicit Mise boundaries."""

from __future__ import annotations

import re
import unittest
from pathlib import Path

from scripts import check_bump_preview


ROOT = Path(__file__).resolve().parents[1]
REQUIRED_TOOL = re.compile(r"(?<![\w./-])(python(?:3(?:\.\d+)*)?|uvx?|gitleaks)(?=\s|$)")
MISE_BOUNDARY = re.compile(r"\bmise\s+exec\s+--\s*$")

# The publication-hygiene recipe from automation docs/interfaces.md ("Run publication hygiene
# locally"), with its sed pin extraction replaced by scripts/verify_automation_pin.py, which
# proves the pinned SHA is the release its `# vX.Y.Z` comment names. Its `python3 -I -B` is
# exempt from the mise rule: the recipe mirrors the interpreter choice reusable-ci.yml makes on
# the runner, and the scripts it runs are stdlib-only, so routing them through `mise exec`
# locally would make local and CI runs differ. The exemption applies only while the Justfile
# contains this recipe byte for byte; any edit to it, or any other bare interpreter, still
# fails the rule.
HYGIENE_RECIPE = r"""# CI's required publication-hygiene step, at the revision this repository pins reusable-ci.yml to.
# `--fetch` first proves the pinned SHA is the commit its `# vX.Y.Z` tag peels to in
# groovemap-music/automation, and fetches exactly that verified SHA (needs network).
hygiene *args:
    #!/usr/bin/env bash
    set -euo pipefail
    set -- {{args}}
    if [[ "${1:-}" == --fetch ]]; then
      pin="$(python3 -I -B scripts/verify_automation_pin.py --verify --print-pin reusable-ci.yml)"
    else
      pin="$(python3 -I -B scripts/verify_automation_pin.py --print-pin reusable-ci.yml)"
    fi
    cache="$(git rev-parse --git-common-dir)/publication-hygiene"
    script="$cache/$pin.py"
    if [[ "${1:-}" == --fetch ]]; then
      if [[ ! -s "$script" ]]; then
        mkdir -p "$cache"
        work="$(mktemp -d "$cache/fetch.XXXXXX")"
        trap 'rm -rf "$work"' EXIT
        git init --quiet --bare "$work/source"
        git --git-dir="$work/source" fetch --quiet --depth=1 --no-tags https://github.com/groovemap-music/automation.git "$pin"
        git --git-dir="$work/source" show "$pin:scripts/publication-hygiene.py" > "$work/script.py"
        mv "$work/script.py" "$script"
      fi
      exit 0
    fi
    if [[ ! -s "$script" ]]; then
      echo "ERROR publication hygiene for $pin is not fetched; run: just hygiene --fetch" >&2
      exit 2
    fi
    exec python3 -I -B "$script" "$@"
"""


class ToolchainBoundaryTests(unittest.TestCase):
    """Reject ambient Python, UV, or Gitleaks fallback in executable shell sources."""

    def test_just_and_shell_invocations_cross_mise_boundary(self) -> None:
        shell_sources = (
            *ROOT.rglob("Justfile"),
            *ROOT.rglob("*.just"),
            *(ROOT / "scripts").rglob("*.sh"),
        )

        for path in shell_sources:
            text = path.read_text(encoding="utf-8")
            exempt = set()
            if path == ROOT / "Justfile" and HYGIENE_RECIPE in text:
                start = text.index(HYGIENE_RECIPE)
                first = text.count("\n", 0, start) + 1
                exempt = set(range(first, first + HYGIENE_RECIPE.count("\n")))
            for line_number, line in enumerate(text.splitlines(), start=1):
                if line.lstrip().startswith("#") or line_number in exempt:
                    continue
                for invocation in REQUIRED_TOOL.finditer(line):
                    with self.subTest(path=path.relative_to(ROOT), line=line_number, tool=invocation.group()):
                        self.assertRegex(
                            line[: invocation.start()],
                            MISE_BOUNDARY,
                            "repository-pinned tool invocation must follow `mise exec --`",
                        )

    def test_hygiene_recipe_exemption_requires_the_documented_recipe(self) -> None:
        justfile = (ROOT / "Justfile").read_text(encoding="utf-8")
        self.assertIn(HYGIENE_RECIPE, justfile, "the Justfile must carry the documented hygiene recipe unchanged")
        tampered = HYGIENE_RECIPE.replace("exec python3 -I -B", "exec python3 -B", 1)
        self.assertNotEqual(tampered, HYGIENE_RECIPE)
        self.assertNotIn(tampered, justfile)

    def test_bump_preview_runs_uvx_through_mise(self) -> None:
        self.assertEqual(check_bump_preview.COMMAND[:4], ("mise", "exec", "--", "uvx"))


if __name__ == "__main__":
    unittest.main()

"""Offline tests for scripts/verify_automation_pin.py on recorded `git ls-remote` output."""

from __future__ import annotations

import unittest
from pathlib import Path

from scripts import verify_automation_pin as pin

ROOT = Path(__file__).resolve().parents[1]
SHA = "8e00573c94eac5e4f9a5cad6b989b51f6572fde5"
OTHER = "233a6a1d" + "0" * 32
TAG_OBJECT = "1127a8f8a7e9a9202bbe69aed94aa52ffb01795a"
ANNOTATED = f"{TAG_OBJECT}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.0^{{}}\n"
LIGHTWEIGHT = f"{SHA}\trefs/tags/v0.1.0\n"
CI = f"    uses: groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0\n"


def workflow(uses_line: str = CI) -> bytes:
    return f"name: CI\njobs:\n  required:\n{uses_line}    with:\n      runner: x\n".encode()


class PeeledCommitTests(unittest.TestCase):
    def test_annotated_tag_uses_the_peeled_line(self) -> None:
        self.assertEqual(pin.peeled_commit(ANNOTATED, "v0.1.0"), SHA)

    def test_lightweight_tag_uses_the_direct_line(self) -> None:
        self.assertEqual(pin.peeled_commit(LIGHTWEIGHT, "v0.1.0"), SHA)

    def test_missing_tag_fails(self) -> None:
        with self.assertRaisesRegex(pin.PinError, "does not exist"):
            pin.peeled_commit("", "v0.1.0")

    def test_malformed_or_unexpected_output_fails_closed(self) -> None:
        for output in (
            f"{SHA} refs/tags/v0.1.0\n",
            f"{SHA}\trefs/heads/main\n",
            f"{SHA}\trefs/tags/other/v0.1.0\n",
            f"{SHA}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.0\n",
            f"{SHA}\trefs/tags/v0.1.0^{{}}\n",
            "not-a-sha\trefs/tags/v0.1.0\n",
        ):
            with self.subTest(output=output), self.assertRaises(pin.PinError):
                pin.peeled_commit(output, "v0.1.0")


class VerifyTests(unittest.TestCase):
    def pins(self, sha: str = SHA) -> list[pin.Pin]:
        return [("ci.yml", 5, "reusable-ci.yml", sha, "v0.1.0")]

    def test_matching_pin_passes_for_annotated_and_lightweight(self) -> None:
        for recorded in (ANNOTATED, LIGHTWEIGHT):
            with self.subTest(recorded=recorded):
                pin.verify(self.pins(), lambda tag, recorded=recorded: recorded)

    def test_mismatched_sha_fails(self) -> None:
        with self.assertRaisesRegex(pin.PinError, "is not v0.1.0"):
            pin.verify(self.pins(OTHER), lambda tag: ANNOTATED)

    def test_tag_object_sha_is_not_the_commit(self) -> None:
        with self.assertRaises(pin.PinError):
            pin.verify(self.pins(TAG_OBJECT), lambda tag: ANNOTATED)

    def test_missing_tag_fails(self) -> None:
        with self.assertRaisesRegex(pin.PinError, "does not exist"):
            pin.verify(self.pins(), lambda tag: "")

    def test_each_tag_is_looked_up_once(self) -> None:
        calls: list[str] = []
        pins = [*self.pins(), ("release.yml", 9, "reusable-release.yml", SHA, "v0.1.0")]
        pin.verify(pins, lambda tag: calls.append(tag) or ANNOTATED)
        self.assertEqual(calls, ["v0.1.0"])


class ParseTests(unittest.TestCase):
    def test_canonical_pin_parses(self) -> None:
        self.assertEqual(
            pin.parse_workflow("ci.yml", workflow()),
            [("ci.yml", 4, "reusable-ci.yml", SHA, "v0.1.0")],
        )

    def test_list_item_form_and_other_pinned_actions_parse(self) -> None:
        text = (
            f"- uses: groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v1.2.3\n"
            f"- uses: actions/checkout@{SHA} # v7.0.1\n"
            "# a comment may mention groovemap-music/automation freely\n"
        )
        self.assertEqual(len(pin.parse_workflow("ci.yml", text.encode())), 1)

    def test_rejected_shapes(self) -> None:
        base = "groovemap-music/automation/.github/workflows/reusable-ci.yml"
        cases = {
            "no comment": f"    uses: {base}@{SHA}\n",
            "no space before hash": f"    uses: {base}@{SHA}# v0.1.0\n",
            "two spaces before hash": f"    uses: {base}@{SHA}  # v0.1.0\n",
            "trailing text": f"    uses: {base}@{SHA} # v0.1.0 extra\n",
            "trailing space": f"    uses: {base}@{SHA} # v0.1.0 \n",
            "tag without v": f"    uses: {base}@{SHA} # 0.1.0\n",
            "partial tag": f"    uses: {base}@{SHA} # v0.1\n",
            "uppercase sha": f"    uses: {base}@{SHA.upper()} # v0.1.0\n",
            "short sha": f"    uses: {base}@{SHA[:7]} # v0.1.0\n",
            "branch ref": f"    uses: {base}@main # v0.1.0\n",
            "tab before hash": f"    uses: {base}@{SHA}\t# v0.1.0\n",
            "mixed case name": f"    uses: Groovemap-Music/Automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0\n",
            "double quoted value": f'    uses: "{base}@{SHA}" # v0.1.0\n',
            "single quoted value": f"    uses: '{base}@{SHA}' # v0.1.0\n",
            "quoted key": f'    "uses": {base}@{SHA} # v0.1.0\n',
            "flow mapping": f"    {{uses: {base}@{SHA} # v0.1.0}}\n",
            "flow job": f"  required: {{uses: {base}@{SHA}}}\n",
            "anchor": f"    uses: &pin {base}@{SHA} # v0.1.0\n",
            "alias": "    uses: *pin\n",
            "tag handle": f"    uses: !!str {base}@{SHA} # v0.1.0\n",
            "value on next line": f"    uses:\n      {base}@{SHA} # v0.1.0\n",
            "split value": "    uses: groovemap-music/\n      automation/.github/workflows/reusable-ci.yml\n",
            "complex key": f"    ? uses\n    : {base}@{SHA} # v0.1.0\n",
            "name in with": f"    with:\n      note: {base}\n",
            "other action unpinned": "    uses: actions/checkout@v7\n",
            "expression": "    uses: ${{ inputs.workflow }}\n",
        }
        for label, line in cases.items():
            with self.subTest(label=label), self.assertRaises(pin.PinError):
                pin.parse_workflow("ci.yml", workflow(line))

    def test_escape_and_hiding_characters_are_rejected_anywhere(self) -> None:
        for label, extra in {
            "backslash in run body": "    run: |\n      echo a\\\n",
            "backslash escape in string": '    name: "groovemap\\x2dmusic"\n',
            "bare CR": "    name: a\rb\n",
            "CRLF": "    name: a\r\n",
            "non-ascii": "    name: caf\u00e9\n",
            "NUL": "    name: a\x00b\n",
            "tab indentation": "\tname: a\n",
            "directive": "%TAG ! tag:example.com,2000:\n",
        }.items():
            with self.subTest(label=label), self.assertRaises(pin.PinError):
                pin.parse_workflow("ci.yml", workflow(CI + extra))

    def test_block_scalar_text_cannot_hide_a_bad_reference(self) -> None:
        bad = "groovemap-music/automation/.github/workflows/reusable-ci.yml@main"
        for header in ("|", "|2", "|-", ">+", ">"):
            with self.subTest(header=header), self.assertRaises(pin.PinError):
                pin.parse_workflow("ci.yml", workflow(f"    run: {header}\n      echo\n    uses: {bad}\n"))

    def test_pin_for_requires_exactly_one_commit(self) -> None:
        pins: list[pin.Pin] = [
            ("a.yml", 1, "reusable-ci.yml", SHA, "v0.1.0"),
            ("b.yml", 1, "reusable-ci.yml", OTHER, "v0.1.0"),
        ]
        with self.assertRaises(pin.PinError):
            pin.pin_for(pins, "reusable-ci.yml")
        with self.assertRaises(pin.PinError):
            pin.pin_for(pins, "reusable-release.yml")
        self.assertEqual(pin.pin_for(pins[:1], "reusable-ci.yml"), SHA)


class RepositoryTests(unittest.TestCase):
    def test_repository_workflows_carry_valid_pins(self) -> None:
        pins = pin.parse_workflows(ROOT / ".github" / "workflows")
        self.assertEqual({p[2] for p in pins}, {"reusable-ci.yml", "reusable-release.yml"})
        for _name, _number, _workflow, sha, tag in pins:
            self.assertRegex(sha, r"^[0-9a-f]{40}$")
            self.assertRegex(tag, r"^v\d+\.\d+\.\d+$")

    def test_codeowners_cover_workflows_and_the_verifier(self) -> None:
        owners = (ROOT / "CODEOWNERS").read_text(encoding="utf-8").splitlines()
        patterns = {line.split()[0] for line in owners if line.strip() and not line.startswith("#")}
        self.assertTrue({"/.github/workflows/", "/scripts/verify_automation_pin.py"} <= patterns)


if __name__ == "__main__":
    unittest.main()

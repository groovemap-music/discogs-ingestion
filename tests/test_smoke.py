"""Guard the quick-start smoke: the README must point at a recipe that binds queues."""

from __future__ import annotations

import re
import unittest
from pathlib import Path

from scripts import smoke_events

ROOT = Path(__file__).resolve().parents[1]
JUSTFILE = (ROOT / "Justfile").read_text(encoding="utf-8")
README = (ROOT / "README.md").read_text(encoding="utf-8")
TYPES = ("artists", "labels", "masters", "releases")


def recipe(name: str) -> str:
    match = re.search(rf"(?ms)^{name}:.*?(?=^\S)", JUSTFILE)
    assert match, f"no {name} recipe"
    return match.group(0)


class SmokeRecipeTests(unittest.TestCase):
    def test_readme_quick_start_runs_the_smoke_recipe(self) -> None:
        self.assertIn("just smoke", README)

    def test_readme_does_not_run_a_manifest_against_an_unbound_broker(self) -> None:
        """The old quick start ran a manifest on a bare broker: NO_ROUTE, then a 600 s cooldown."""
        for block in re.findall(r"```bash\n(.*?)```", README, re.S):
            self.assertFalse("--local-manifest" in block, f"README runs a manifest by hand:\n{block}")

    def test_readme_data_root_is_outside_the_repo_and_repo_data_is_ignored(self) -> None:
        """A quick start that writes dumps into an un-ignored ./data invites committing them."""
        for block in re.findall(r"```bash\n(.*?)```", README, re.S):
            self.assertNotIn("DISCOGS_ROOT=./", block, f"README keeps dumps inside the repo:\n{block}")
        ignored = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
        self.assertIn("/data/", ignored)

    def test_recipe_binds_a_queue_to_each_exchange_and_runs_all_four_manifests(self) -> None:
        smoke = recipe("smoke")
        for data_type in TYPES:
            self.assertIn(data_type, smoke)
        for manifest in ("manifest-artists.json", "manifest-labels.json", "manifest-masters.json", "manifest.json"):
            self.assertIn(manifest, smoke)
        self.assertIn("/queues/%2F/", smoke)
        self.assertIn("/bindings/%2F/e/", smoke)

    def test_recipe_fails_fast_and_cleans_up(self) -> None:
        smoke = recipe("smoke")
        self.assertIn("FAILURE_COOLDOWN_SECS=0", smoke)
        self.assertRegex(smoke, r"trap '.*docker rm -f -v")


class SmokeEventsTests(unittest.TestCase):
    def observed(self, data_type: str) -> list[dict]:
        events = smoke_events.expected_events(data_type)
        for event in events:
            if event["type"] == "file_complete":
                event["timestamp"] = "2026-12-15T10:11:12Z"
        return [*events, {"type": "extraction_complete", "version": smoke_events.VERSION}]

    def test_the_fixture_events_plus_one_completion_pass(self) -> None:
        for data_type in TYPES:
            self.assertEqual(smoke_events.problems(data_type, self.observed(data_type), smoke_events.expected_events(data_type)), [])

    def test_a_queue_with_no_completion_fails(self) -> None:
        observed = self.observed("releases")[:-1]
        self.assertTrue(smoke_events.problems("releases", observed, smoke_events.expected_events("releases")))

    def test_an_empty_queue_fails(self) -> None:
        self.assertTrue(smoke_events.problems("labels", [], smoke_events.expected_events("labels")))

    def test_a_wrong_version_fails(self) -> None:
        observed = self.observed("masters")
        observed[-1]["version"] = "20991231"
        self.assertTrue(smoke_events.problems("masters", observed, smoke_events.expected_events("masters")))


if __name__ == "__main__":
    unittest.main()

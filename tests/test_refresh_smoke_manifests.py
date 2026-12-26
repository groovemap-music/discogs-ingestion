"""The smoke-manifest refresher pins the files' digests and never writes in CI."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts import refresh_smoke_manifests as refresh


class RefreshSmokeManifestsTests(unittest.TestCase):
    def test_repository_manifests_are_current(self) -> None:
        self.assertEqual(refresh.stale(), {})
        self.assertEqual(refresh.main(["--check"]), 0)

    def test_reports_a_stream_that_changed_and_keeps_the_layout(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            contract = Path(scratch) / "contracts" / "extractor-smoke" / "v1"
            shutil.copytree(refresh.CONTRACT, contract)
            schema = contract / "../../catalog-events/v1/schemas"
            schema.mkdir(parents=True)
            shutil.copy(refresh.ROOT / "contracts/catalog-events/v1/schemas/event.schema.json", schema)
            stream = contract / "expected-events-masters.ndjson"
            stream.write_text(stream.read_text(encoding="utf-8") + '{"type":"data"}\n', encoding="utf-8")

            out = refresh.stale(contract)
            self.assertEqual(list(out), [contract / "manifest-masters.json"])
            manifest = json.loads(out[contract / "manifest-masters.json"])
            self.assertEqual(manifest["expected_event_stream"]["events"], 3)
            self.assertEqual(manifest["expected_event_stream"]["sha256"], refresh.sha256(stream))
            old = json.loads((contract / "manifest-masters.json").read_text(encoding="utf-8"))
            self.assertEqual(list(manifest), list(old), "key order is kept")

    def test_refuses_to_write_in_ci(self) -> None:
        with mock.patch.dict(os.environ, {"CI": "true"}), mock.patch.object(refresh, "stale", return_value={Path("x"): "y"}):
            self.assertEqual(refresh.main([]), 1)


if __name__ == "__main__":
    unittest.main()

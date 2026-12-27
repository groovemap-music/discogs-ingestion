"""`just contract-check` guards the additive v1 fields of the hand-maintained event schema.

`dump_version` (data), `skipped_lines` (file_complete) and `skipped_line_counts`
(extraction_complete) must stay declared, so consumers read their type from the schema, and
optional, so an event published before each existed still validates. The same holds for
`rule_skipped_records` and `rule_skipped_record_counts`.
"""

from __future__ import annotations

import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from contracts import generate

SHIPPED = json.loads(generate.SCHEMA_PATH.read_text(encoding="utf-8"))


def errors_for(schema: dict) -> list[str]:
    with tempfile.TemporaryDirectory() as scratch:
        path = Path(scratch) / "event.schema.json"
        path.write_text(json.dumps(schema), encoding="utf-8")
        with mock.patch.object(generate, "SCHEMA_PATH", path):
            return generate.schema_errors()


class ContractSchemaTests(unittest.TestCase):
    def test_shipped_schema_declares_every_additive_field(self) -> None:
        self.assertEqual(generate.schema_errors(), [])

    def test_shipped_schema_declares_dump_version_as_a_non_empty_string(self) -> None:
        data = SHIPPED["$defs"]["data"]
        self.assertEqual(data["properties"]["dump_version"], {"minLength": 1, "pattern": "^[0-9]{8}$", "type": "string"})
        self.assertNotIn("dump_version", data["required"])

    def test_rejects_a_schema_that_drops_dump_version(self) -> None:
        schema = copy.deepcopy(SHIPPED)
        del schema["$defs"]["data"]["properties"]["dump_version"]
        self.assertEqual(errors_for(schema), ["data events do not declare dump_version"])

    def test_rejects_a_schema_that_requires_dump_version(self) -> None:
        schema = copy.deepcopy(SHIPPED)
        schema["$defs"]["data"]["required"].append("dump_version")
        self.assertEqual(errors_for(schema), ["dump_version must stay optional so the change is additive within v1"])

    def test_rejects_a_schema_that_drops_skipped_lines(self) -> None:
        schema = copy.deepcopy(SHIPPED)
        del schema["$defs"]["file_complete"]["properties"]["skipped_lines"]
        self.assertEqual(errors_for(schema), ["file_complete events do not declare skipped_lines"])


if __name__ == "__main__":
    unittest.main()

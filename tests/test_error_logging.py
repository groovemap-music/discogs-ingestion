"""The error-logging check rejects plain `{}`/`{:?}` on error bindings and accepts `{:#}`."""

from __future__ import annotations

import unittest

from scripts import check_error_logging


class ErrorLoggingCheckTests(unittest.TestCase):
    def test_rejects_plain_display_and_debug(self) -> None:
        for call in (
            'warn!("failed: {}", e);',
            'error!("failed {:?}: {}", path, err);',
            'error!("failed: {e}");',
            'error!("failed: {error:?}");',
            'warn!(\n    "multi {}",\n    join_err\n);',
        ):
            with self.subTest(call=call):
                self.assertTrue(check_error_logging.violations(call))

    def test_accepts_alternate_chain_format(self) -> None:
        for call in (
            'warn!("failed: {:#}", e);',
            'error!("failed {:?}: {:#}", path, err);',
            'error!("failed: {e:#}");',
            'error!("{} records, {} skipped", total, skipped);',
            'error!("path {:?}", path);',
        ):
            with self.subTest(call=call):
                self.assertEqual(check_error_logging.violations(call), [])

    def test_source_tree_is_clean(self) -> None:
        self.assertEqual(check_error_logging.main(), 0)


if __name__ == "__main__":
    unittest.main()

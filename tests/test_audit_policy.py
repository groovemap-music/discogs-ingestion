"""The cargo-audit policy fails on yanked and flagged crates, and ignores expire."""

from __future__ import annotations

import datetime
import unittest

from scripts import check_audit_policy

TODAY = datetime.date(2026, 12, 24)
STRICT = '[output]\ndeny = ["warnings"]\n'
IGNORE = '[advisories]\nignore = ["RUSTSEC-2026-0543"]\n'
ENTRY = "# ignore: RUSTSEC-2026-0543 expires 2027-03-24 chrono is unmaintained\n"


class AuditPolicyTests(unittest.TestCase):
    def test_strict_policy_with_dated_ignore_passes(self) -> None:
        self.assertEqual(check_audit_policy.violations(IGNORE + STRICT + ENTRY, TODAY), [])

    def test_rejects_policy_that_lets_warnings_pass(self) -> None:
        # The defect: cargo audit exited 0 with "8 allowed warnings" on yanked and unsound pins.
        problems = check_audit_policy.violations("[advisories]\n", TODAY)
        self.assertEqual(len(problems), 1)
        self.assertIn("deny", problems[0])

    def test_rejects_undated_ignore(self) -> None:
        problems = check_audit_policy.violations(IGNORE + STRICT, TODAY)
        self.assertEqual(len(problems), 1)
        self.assertIn("without a", problems[0])

    def test_rejects_expired_ignore(self) -> None:
        later = datetime.date(2027, 3, 25)
        problems = check_audit_policy.violations(IGNORE + STRICT + ENTRY, later)
        self.assertEqual(len(problems), 1)
        self.assertIn("expired on 2027-03-24", problems[0])

    def test_repository_policy_is_valid(self) -> None:
        self.assertEqual(check_audit_policy.main(), 0)


if __name__ == "__main__":
    unittest.main()

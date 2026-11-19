"""Regression tests for the release archive boundary checks."""

from __future__ import annotations

import runpy
import unittest
from pathlib import Path

GUARD = runpy.run_path(
    str(Path(__file__).resolve().parents[1] / ".github" / "scripts" / "verify_distributions.py")
)


class DistributionGuardTests(unittest.TestCase):
    def test_explicit_submission_file_set_is_accepted(self) -> None:
        allowed = GUARD["SUBMISSION_TRACKED_FILES"] | GUARD["SDIST_OMITTED_TRACKED_FILES"]
        GUARD["_check_tracked_file_set"](allowed)

    def test_new_owner_file_is_not_implicitly_public(self) -> None:
        allowed = GUARD["SUBMISSION_TRACKED_FILES"] | GUARD["SDIST_OMITTED_TRACKED_FILES"]
        with self.assertRaisesRegex(SystemExit, "explicit public submission allowlist"):
            GUARD["_check_tracked_file_set"](allowed | {"docs/owner-notes.md"})

    def test_duplicate_archive_member_path_is_rejected(self) -> None:
        member = "chunkfence-0.1.0/README.md"
        with self.assertRaisesRegex(SystemExit, "duplicate archive member paths"):
            GUARD["_check_unique_archive_paths"]([member, member], "sample archive")


if __name__ == "__main__":
    unittest.main()

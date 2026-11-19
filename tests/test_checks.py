import json
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from chunkfence.checks import (
    SCENARIO_TIMEOUT_SECONDS,
    SCENARIOS,
    _classify_error,
    _compare_arrays,
    _run_scenario,
    run_suite,
)


class ClassifyErrorTests(unittest.TestCase):
    def test_array_comparison_requires_matching_shape_dtype_and_values(self):
        import numpy as np

        exact, count, dtype_matches = _compare_arrays(
            np.array([1], dtype="i4"), np.array([1], dtype="i4"), np
        )
        self.assertTrue(exact)
        self.assertEqual(count, 0)
        self.assertTrue(dtype_matches)

        exact, count, dtype_matches = _compare_arrays(
            np.array([1], dtype="i4"), np.array([1], dtype="i8"), np
        )
        self.assertFalse(exact)
        self.assertEqual(count, 0)
        self.assertFalse(dtype_matches)

        exact, count, _ = _compare_arrays(
            np.array([1, 2], dtype="i4"), np.array([1, 3], dtype="i4"), np
        )
        self.assertFalse(exact)
        self.assertEqual(count, 1)

        exact, count, _ = _compare_arrays(
            np.array([1, 2], dtype="i4"), np.array([1], dtype="i4"), np
        )
        self.assertFalse(exact)
        self.assertIsNone(count)

    def test_xarray_refusal_is_not_assumed_to_be_a_safe_write(self):
        outcome, detail = _classify_error(
            "xarray-rectilinear-append",
            operation_started=True,
            store_unchanged=True,
        )
        self.assertEqual(outcome, "FAIL")
        self.assertIn("not verified", detail)

    def test_any_error_remains_unverified_even_when_store_is_unchanged(self):
        for scenario in SCENARIOS:
            with self.subTest(scenario=scenario):
                outcome, _ = _classify_error(
                    scenario,
                    operation_started=True,
                    store_unchanged=True,
                )
                self.assertEqual(outcome, "FAIL")

    def test_shard_and_dask_errors_are_not_guessed_as_safe_rejections(self):
        for scenario in ("xarray-shards-auto", "dask-misaligned-chunks"):
            with self.subTest(scenario=scenario):
                outcome, _ = _classify_error(
                    scenario,
                    operation_started=True,
                    store_unchanged=True,
                )
                self.assertEqual(outcome, "FAIL")

    def test_unexpected_exception_does_not_become_a_pass(self):
        outcome, _ = _classify_error(
            "xarray-shards-auto",
            operation_started=True,
            store_unchanged=True,
        )
        self.assertEqual(outcome, "FAIL")

    def test_exception_before_write_is_not_a_safe_rejection(self):
        outcome, detail = _classify_error(
            "xarray-rectilinear-append",
            operation_started=False,
            store_unchanged=True,
        )
        self.assertEqual(outcome, "FAIL")
        self.assertIn("before reaching", detail)

    def test_mutated_store_after_exception_fails(self):
        outcome, detail = _classify_error(
            "dask-misaligned-chunks",
            operation_started=True,
            store_unchanged=False,
        )
        self.assertEqual(outcome, "FAIL")
        self.assertIn("changed", detail)

    def test_positive_control_exception_always_fails(self):
        outcome, _ = _classify_error(
            "dask-aligned-control",
            operation_started=True,
            store_unchanged=True,
        )
        self.assertEqual(outcome, "FAIL")

    def test_store_snapshot_is_relative_and_content_sensitive(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / "store.zarr"
            root.mkdir()
            file = root / "c" / "0"
            file.parent.mkdir()
            file.write_bytes(b"known value")
            from chunkfence.checks import _snapshot

            first = _snapshot(root)
            self.assertEqual(list(first), ["c/0"])
            file.write_bytes(b"changed value")
            self.assertNotEqual(first, _snapshot(root))

    def test_scenario_timeout_fails_closed_and_is_bounded(self):
        partial = (
            b'{"id":"xarray-rectilinear-append","index":1,'
            b'"run":{"outcome":"PASS","detail":"matched"}}\n'
        )
        timeout = subprocess.TimeoutExpired(
            ["python", "-m", "chunkfence._worker"],
            SCENARIO_TIMEOUT_SECONDS,
            output=partial,
        )
        captured: dict[str, Path] = {}

        def expire(command, **kwargs):
            captured["root"] = Path(command[-1])
            raise timeout

        with patch("chunkfence.checks.subprocess.run", side_effect=expire) as run_mock:
            result = _run_scenario("xarray-rectilinear-append", repeats=2)

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(len(result["runs"]), 2)
        self.assertEqual(result["runs"][0]["outcome"], "PASS")
        self.assertEqual(result["runs"][1]["error_type"], "TimeoutExpired")
        self.assertIn("not verified", result["runs"][1]["detail"])
        self.assertEqual(run_mock.call_args.kwargs["timeout"], SCENARIO_TIMEOUT_SECONDS)
        self.assertNotIn("shell", run_mock.call_args.kwargs)
        self.assertFalse(captured["root"].exists())

    def test_nonzero_worker_exit_cannot_pass_after_reporting_success(self):
        name = "dask-aligned-control"
        stdout = "\n".join(
            json.dumps(
                {"id": name, "index": index, "run": {"outcome": "PASS", "detail": "matched"}}
            )
            for index in (1, 2)
        )
        completed = subprocess.CompletedProcess(
            args=["python", "-m", "chunkfence._worker"],
            returncode=7,
            stdout=stdout,
            stderr="",
        )
        with patch("chunkfence.checks.subprocess.run", return_value=completed):
            result = _run_scenario(name, repeats=2)

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["worker_exit_code"], 7)
        self.assertEqual(result["runs"][0]["outcome"], "PASS")
        self.assertEqual(result["runs"][1]["outcome"], "FAIL")
        self.assertEqual(result["runs"][1]["error_type"], "WorkerExitError")


class SuiteIntegrationTests(unittest.TestCase):
    def test_suite_runs_known_answers_and_control(self):
        report = run_suite(repeats=1)
        self.assertEqual([case["id"] for case in report["scenarios"]], list(SCENARIOS))
        self.assertEqual(report["scheduler"], "threads")
        self.assertIn(report["platform"], {"Windows", "Linux", "Darwin"})
        self.assertEqual(report["repeats_per_scenario"], 1)
        control = report["scenarios"][-1]
        self.assertEqual(control["id"], "dask-aligned-control")
        self.assertEqual(control["status"], "PASS")
        self.assertEqual(control["runs"][0]["outcome"], "PASS")
        expected_exit = 0 if all(case["status"] == "PASS" for case in report["scenarios"]) else 1
        self.assertEqual(report["exit_code"], expected_exit)
        self.assertEqual(set(report["package_versions"]), {"numpy", "dask", "xarray", "zarr"})


if __name__ == "__main__":
    unittest.main()

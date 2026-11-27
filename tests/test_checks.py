import io
import json
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from chunkfence.checks import (
    MAX_WORKER_OUTPUT_BYTES,
    SCENARIO_TIMEOUT_SECONDS,
    SCENARIOS,
    _capture_worker_output,
    _classify_error,
    _compare_arrays,
    _parse_worker_output,
    _run_scenario,
    _WorkerCapture,
    run_suite,
)


def _pass_frame(name: str, index: int) -> str:
    if name == "xarray-rectilinear-append":
        shape, dtype = [4], "float32"
    elif name == "xarray-shards-auto":
        shape, dtype = [10], "float32"
    else:
        shape, dtype = [10, 10], "int64"
    chunks = {"dask-misaligned-chunks": [4, 4], "dask-aligned-control": [2, 2]}.get(name)
    return (
        json.dumps(
            {
                "id": name,
                "index": index,
                "run": {
                    "outcome": "PASS",
                    "detail": "shape, dtype, and values equal the known answer",
                    "shape_matches": True,
                    "dtype_matches": True,
                    "mismatch_count": 0,
                    "array": {
                        "zarr_format": 3,
                        "shape": shape,
                        "dtype": dtype,
                        "chunks": chunks,
                        "read_chunk_sizes": None,
                        "shards": None,
                    },
                },
            },
            separators=(",", ":"),
        )
        + "\n"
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
        name = "xarray-rectilinear-append"
        partial = _pass_frame(name, 1).encode("utf-8")
        captured = _WorkerCapture(
            partial,
            -9,
            timed_out=True,
        )

        with patch("chunkfence.checks._capture_worker_output", return_value=captured) as run_mock:
            result = _run_scenario(name, repeats=2)

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(len(result["runs"]), 2)
        self.assertEqual(result["runs"][0]["outcome"], "PASS")
        self.assertEqual(result["runs"][1]["error_type"], "TimeoutExpired")
        self.assertIn("not verified", result["runs"][1]["detail"])
        self.assertEqual(run_mock.call_args.kwargs["timeout_seconds"], SCENARIO_TIMEOUT_SECONDS)
        self.assertEqual(run_mock.call_args.kwargs["max_output_bytes"], MAX_WORKER_OUTPUT_BYTES)
        command = run_mock.call_args.args[0]
        self.assertEqual(command[:4], [sys.executable, "-P", "-m", "chunkfence._worker"])
        worker_root = Path(command[-1])
        self.assertFalse(worker_root.exists())

    def test_nonzero_worker_exit_cannot_pass_after_reporting_success(self):
        name = "dask-aligned-control"
        captured = _WorkerCapture(
            (_pass_frame(name, 1) + _pass_frame(name, 2)).encode("utf-8"),
            7,
        )
        with patch("chunkfence.checks._capture_worker_output", return_value=captured):
            result = _run_scenario(name, repeats=2)

        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["worker_exit_code"], 7)
        self.assertEqual(result["runs"][0]["outcome"], "PASS")
        self.assertEqual(result["runs"][1]["outcome"], "FAIL")
        self.assertEqual(result["runs"][1]["error_type"], "WorkerExitError")

    def test_extra_or_malformed_worker_frames_cannot_pass(self):
        name = "dask-aligned-control"
        valid = _pass_frame(name, 1)
        cases = {
            "trailing text": valid + "unexpected output\n",
            "empty line": valid + "\n",
            "duplicate frame": valid + valid,
            "duplicate JSON key": valid.replace(
                '"outcome":"PASS"', '"outcome":"FAIL","outcome":"PASS"', 1
            ),
            "unexpected PASS field": valid.replace(
                '"outcome":"PASS"', '"outcome":"PASS","extra":true', 1
            ),
            "unexpected PASS array field": valid.replace(
                '"shards":null', '"shards":null,"extra":true', 1
            ),
            "nested duplicate JSON key": valid.replace(
                '"shards":null',
                '"shards":null,"shards":null',
                1,
            ),
            "NaN JSON constant": valid.replace('"shards":null', '"shards":[NaN]', 1),
            "positive infinity JSON constant": valid.replace(
                '"shards":null', '"shards":[Infinity]', 1
            ),
            "negative infinity JSON constant": valid.replace(
                '"shards":null', '"shards":[-Infinity]', 1
            ),
            "wrong Dask storage chunks": valid.replace('"chunks":[2,2]', '"chunks":[4,4]', 1),
            "absent Dask storage chunks": valid.replace('"chunks":[2,2]', '"chunks":null', 1),
            "non-integer Dask storage chunks": valid.replace(
                '"chunks":[2,2]', '"chunks":[2.0,2]', 1
            ),
            "unexpected PASS shape": valid.replace('"shape":[10,10]', '"shape":[10,9]', 1),
            "non-integer PASS dimension": valid.replace('"shape":[10,10]', '"shape":["bad",10]', 1),
            "empty PASS dtype": valid.replace('"dtype":"int64"', '"dtype":""', 1),
            "wrong PASS Zarr format": valid.replace('"zarr_format":3', '"zarr_format":2', 1),
            "wrong index": _pass_frame(name, 2),
        }

        for label, output in cases.items():
            with self.subTest(label=label):
                captured = _WorkerCapture(output.encode("utf-8"), 0)
                with patch("chunkfence.checks._capture_worker_output", return_value=captured):
                    result = _run_scenario(name, repeats=1)
                self.assertEqual(result["status"], "FAIL")
                self.assertEqual(result["runs"][-1]["outcome"], "FAIL")
                self.assertEqual(result["runs"][-1]["error_type"], "WorkerProtocolError")

    def test_output_limit_forces_failure_and_cleans_temporary_root(self):
        name = "dask-aligned-control"
        captured = _WorkerCapture(
            (_pass_frame(name, 1) + _pass_frame(name, 2)).encode("utf-8"),
            -9,
            output_limited=True,
        )
        with patch("chunkfence.checks._capture_worker_output", return_value=captured) as run_mock:
            result = _run_scenario(name, repeats=2)

        self.assertEqual(result["status"], "FAIL")
        self.assertTrue(result["worker_output_limited"])
        self.assertEqual(result["output_limit_bytes"], MAX_WORKER_OUTPUT_BYTES)
        self.assertEqual([run["outcome"] for run in result["runs"]], ["FAIL", "FAIL"])
        self.assertEqual(result["runs"][0]["error_type"], "WorkerOutputLimitError")
        worker_root = Path(run_mock.call_args.args[0][-1])
        self.assertFalse(worker_root.exists())

    def test_worker_output_is_capped_and_overflow_terminates_process(self):
        script = "import sys\nwhile True:\n sys.stdout.write('x' * 8192)\n sys.stdout.flush()"
        captured = _capture_worker_output(
            [sys.executable, "-c", script], timeout_seconds=3, max_output_bytes=2048
        )
        self.assertTrue(captured.output_limited)
        self.assertFalse(captured.timed_out)
        self.assertLessEqual(len(captured.stdout), 2048)
        self.assertNotEqual(captured.returncode, 0)

    def test_worker_timeout_kills_and_reaps_child_process(self):
        script = (
            "import sys, time; "
            "sys.stdout.buffer.write(b'started\\n'); "
            "sys.stdout.flush(); time.sleep(5)"
        )
        captured = _capture_worker_output(
            [sys.executable, "-c", script],
            timeout_seconds=0.2,
            max_output_bytes=MAX_WORKER_OUTPUT_BYTES,
        )
        self.assertTrue(captured.timed_out)
        self.assertFalse(captured.output_limited)
        self.assertFalse(captured.output_stream_stalled)
        self.assertEqual(captured.stdout, b"started\n")
        self.assertNotEqual(captured.returncode, 0)

    def test_worker_termination_stays_bounded_when_kill_fails(self):
        class UnkillableProcess:
            def __init__(self):
                self.stdout = io.BytesIO()
                self.kill_calls = 0
                self.wait_timeouts = []

            def poll(self):
                return None

            def kill(self):
                self.kill_calls += 1
                raise OSError("simulated operating-system refusal")

            def wait(self, timeout=None):
                if timeout is None:
                    raise AssertionError("worker wait must always have a timeout")
                self.wait_timeouts.append(timeout)
                raise subprocess.TimeoutExpired("worker", timeout)

        process = UnkillableProcess()
        with patch("chunkfence.checks.subprocess.Popen", return_value=process):
            captured = _capture_worker_output([sys.executable, "worker"], timeout_seconds=0)

        self.assertTrue(captured.timed_out)
        self.assertTrue(captured.termination_failed)
        self.assertIsNone(captured.returncode)
        self.assertEqual(process.kill_calls, 2)
        self.assertEqual(len(process.wait_timeouts), 2)
        self.assertTrue(all(timeout == 0.5 for timeout in process.wait_timeouts))

    def test_unconfirmed_worker_termination_is_reported_as_failure(self):
        captured = _WorkerCapture(
            stdout=b"",
            returncode=None,
            timed_out=True,
            termination_failed=True,
        )
        with patch("chunkfence.checks._capture_worker_output", return_value=captured):
            result = _run_scenario("dask-aligned-control", repeats=2)

        self.assertEqual(result["status"], "FAIL")
        self.assertTrue(result["worker_termination_failed"])
        self.assertTrue(result["temporary_cleanup_may_be_incomplete"])
        self.assertEqual(
            [run["error_type"] for run in result["runs"]],
            ["WorkerTerminationError", "WorkerTerminationError"],
        )

    def test_worker_stdout_exactly_at_limit_is_retained(self):
        limit = MAX_WORKER_OUTPUT_BYTES
        script = f"import sys; sys.stdout.buffer.write(b'x' * {limit})"
        captured = _capture_worker_output(
            [sys.executable, "-c", script], timeout_seconds=3, max_output_bytes=limit
        )
        self.assertFalse(captured.output_limited)
        self.assertEqual(captured.stdout, b"x" * limit)
        self.assertEqual(captured.returncode, 0)

    def test_worker_stderr_is_discarded_instead_of_buffered(self):
        script = (
            "import sys; sys.stderr.buffer.write(b'x' * 1000000); "
            "sys.stderr.flush(); sys.stdout.buffer.write(b'ok\\n')"
        )
        captured = _capture_worker_output(
            [sys.executable, "-c", script], timeout_seconds=3, max_output_bytes=16
        )
        self.assertFalse(captured.output_limited)
        self.assertEqual(captured.stdout, b"ok\n")
        self.assertEqual(captured.returncode, 0)

    def test_worker_parser_requires_exact_ordered_frames(self):
        name = "dask-aligned-control"
        valid = (_pass_frame(name, 1) + _pass_frame(name, 2)).encode("utf-8")
        runs, is_valid = _parse_worker_output(valid, name, repeats=2)
        self.assertTrue(is_valid)
        self.assertEqual(len(runs), 2)
        runs, is_valid = _parse_worker_output(valid + b"junk\n", name, repeats=2)
        self.assertFalse(is_valid)
        self.assertEqual(len(runs), 2)
        runs, is_valid = _parse_worker_output(valid[:-1] + b"\xff\n", name, repeats=2)
        self.assertFalse(is_valid)
        self.assertLess(len(runs), 2)
        runs, is_valid = _parse_worker_output(valid[:-1], name, repeats=2)
        self.assertFalse(is_valid)
        self.assertLess(len(runs), 2)


class SuiteIntegrationTests(unittest.TestCase):
    def test_invalid_selection_and_repeat_are_rejected_before_importing_stack(self):
        with patch("chunkfence.checks._load_stack") as load_stack:
            invalid = (
                {"scenario": ""},
                {"scenario": "unknown"},
                {"repeats": True},
                {"timeout_seconds": 0},
                {"timeout_seconds": 121},
            )
            for arguments in invalid:
                with self.subTest(arguments=arguments), self.assertRaises(ValueError):
                    run_suite(**arguments)
        load_stack.assert_not_called()

    def test_selected_control_runs_on_its_own(self):
        report = run_suite(repeats=1, scenario="dask-aligned-control", timeout_seconds=60)
        self.assertEqual([case["id"] for case in report["scenarios"]], ["dask-aligned-control"])
        self.assertEqual(report["scenarios"][0]["status"], "PASS")
        self.assertEqual(report["exit_code"], 0)
        self.assertEqual(report["scenario_timeout_seconds"], 60)

    def test_suite_runs_known_answers_and_control(self):
        report = run_suite(repeats=1, timeout_seconds=60)
        self.assertEqual([case["id"] for case in report["scenarios"]], list(SCENARIOS))
        self.assertEqual(report["scheduler"], "threads")
        self.assertIn(report["platform"], {"Windows", "Linux", "Darwin"})
        self.assertEqual(report["repeats_per_scenario"], 1)
        self.assertIn("cleanup is attempted", report["storage_scope"])
        self.assertIn("files may remain", report["storage_scope"])
        control = report["scenarios"][-1]
        self.assertEqual(control["id"], "dask-aligned-control")
        self.assertEqual(control["status"], "PASS")
        self.assertEqual(control["runs"][0]["outcome"], "PASS")
        self.assertEqual(control["runs"][0]["array"]["chunks"], [2, 2])
        expected_exit = 0 if all(case["status"] == "PASS" for case in report["scenarios"]) else 1
        self.assertEqual(report["exit_code"], expected_exit)
        self.assertEqual(set(report["package_versions"]), {"numpy", "dask", "xarray", "zarr"})


if __name__ == "__main__":
    unittest.main()

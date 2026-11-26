import contextlib
import io
import json
import unittest
from unittest.mock import patch

from chunkfence.checks import MissingDependencyError
from chunkfence.cli import main


class CliTests(unittest.TestCase):
    def test_json_output_and_exit_code_follow_suite_report(self):
        fake_report = {
            "tool_version": "0.2.0",
            "python_version": "3.12.0",
            "platform": "Windows",
            "scheduler": "threads",
            "package_versions": {
                "numpy": "2.5.5",
                "dask": "2026.8.0",
                "xarray": "2026.9.0",
                "zarr": "3.4.2",
            },
            "scenarios": [],
            "exit_code": 1,
        }
        output = io.StringIO()
        with patch("chunkfence.cli.run_suite", return_value=fake_report) as run:
            with contextlib.redirect_stdout(output):
                code = main(["run", "--format", "json", "--repeat", "3"])
        self.assertEqual(code, 1)
        run.assert_called_once_with(repeats=3, scenario=None, timeout_seconds=15)
        self.assertEqual(json.loads(output.getvalue()), fake_report)

    def test_named_scenario_is_forwarded_and_unknown_name_has_exit_two(self):
        with patch("chunkfence.cli.run_suite", return_value={"exit_code": 0}) as run:
            with contextlib.redirect_stdout(io.StringIO()):
                code = main(
                    [
                        "run",
                        "--scenario",
                        "dask-aligned-control",
                        "--timeout-seconds",
                        "60",
                        "--format",
                        "json",
                    ]
                )
            self.assertEqual(code, 0)
            run.assert_called_once_with(
                repeats=3, scenario="dask-aligned-control", timeout_seconds=60
            )
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                main(["run", "--scenario", "unknown"])
            self.assertEqual(error.exception.code, 2)
            self.assertEqual(run.call_count, 1)

    def test_configuration_error_is_json_and_exit_two(self):
        output = io.StringIO()
        with patch(
            "chunkfence.cli.run_suite",
            side_effect=ValueError(r"failure at C:\Users\Alice\AppData\Local\Temp\private"),
        ):
            with contextlib.redirect_stdout(output):
                code = main(["run", "--format", "json"])
        report = json.loads(output.getvalue())
        self.assertEqual(code, 2)
        self.assertEqual(report["status"], "ERROR")
        self.assertEqual(report["error"]["type"], "ValueError")
        self.assertNotIn("Alice", output.getvalue())
        self.assertNotIn("private", output.getvalue())

    def test_missing_dependency_reports_install_command_without_raw_error(self):
        output = io.StringIO()
        with (
            patch("chunkfence.cli.run_suite", side_effect=MissingDependencyError("private")),
            contextlib.redirect_stdout(output),
        ):
            code = main(["run", "--format", "json"])
        report = json.loads(output.getvalue())
        self.assertEqual(code, 2)
        self.assertEqual(report["error"]["type"], "MissingDependencyError")
        self.assertIn('python -m pip install ".[check]"', report["error"]["message"])
        self.assertNotIn("private", output.getvalue())

    def test_invalid_limits_explain_the_range_in_json(self):
        for option, maximum in (("--repeat", 10), ("--timeout-seconds", 120)):
            output = io.StringIO()
            with self.subTest(option=option), contextlib.redirect_stdout(output):
                code = main(["run", option, str(maximum + 1), "--format", "json"])
                report = json.loads(output.getvalue())
                self.assertEqual(code, 2)
                self.assertEqual(report["error"]["type"], "ValueError")
                self.assertIn(option, report["error"]["message"])
                self.assertIn(str(maximum), report["error"]["message"])

    def test_unexpected_runtime_error_is_reported_without_false_success(self):
        output = io.StringIO()
        with patch("chunkfence.cli.run_suite", side_effect=RuntimeError("unexpected")):
            with contextlib.redirect_stdout(output):
                code = main(["run", "--format", "json"])
        report = json.loads(output.getvalue())
        self.assertEqual(code, 2)
        self.assertEqual(report["status"], "ERROR")
        self.assertEqual(report["error"]["type"], "RuntimeError")


if __name__ == "__main__":
    unittest.main()

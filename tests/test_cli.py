import contextlib
import io
import json
import unittest
from unittest.mock import patch

from chunkfence.cli import main


class CliTests(unittest.TestCase):
    def test_json_output_and_exit_code_follow_suite_report(self):
        fake_report = {
            "tool_version": "0.1.0",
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
        with patch("chunkfence.cli.run_suite", return_value=fake_report):
            with contextlib.redirect_stdout(output):
                code = main(["run", "--format", "json", "--repeat", "3"])
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(output.getvalue()), fake_report)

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

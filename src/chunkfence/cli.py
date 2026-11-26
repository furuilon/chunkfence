"""Command-line interface for ChunkFence."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence

from . import __version__
from .checks import (
    SCENARIO_TIMEOUT_LIMITS,
    SCENARIO_TIMEOUT_SECONDS,
    SCENARIOS,
    MissingDependencyError,
    RunOptionError,
    run_suite,
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="chunkfence",
        description="Run local synthetic Zarr write checks.",
    )
    parser.add_argument("--version", action="version", version=f"ChunkFence {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)
    run_parser = commands.add_parser("run", help="run the synthetic write/read scenarios")
    run_parser.add_argument("--format", choices=("text", "json"), default="text")
    run_parser.add_argument(
        "--scenario", choices=SCENARIOS, help="run only the named scenario (default: run all)"
    )
    run_parser.add_argument(
        "--repeat",
        type=int,
        default=3,
        help="repetitions per scenario (1 to 10; default: 3)",
    )
    low, high = SCENARIO_TIMEOUT_LIMITS
    run_parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=SCENARIO_TIMEOUT_SECONDS,
        help=f"worker time limit per scenario ({low} to {high}; default: %(default)s)",
    )
    return parser


def _error_report(error_type: str, message: str | None = None) -> dict[str, object]:
    return {
        "schema_version": 1,
        "tool": "ChunkFence",
        "tool_version": __version__,
        "status": "ERROR",
        "error": {
            "type": error_type,
            "message": message or "The check could not complete. See the error type.",
        },
        "exit_code": 2,
    }


def _print_text(report: dict[str, object]) -> None:
    if report.get("status") == "ERROR":
        error = report["error"]
        print(f"ERROR {error['type']}: {error['message']}")  # type: ignore[index]
        return
    print(
        "ChunkFence "
        f"{report['tool_version']} | Python {report['python_version']} | "
        f"{report['platform']} | scheduler={report['scheduler']}"
    )
    versions = report["package_versions"]
    print("Packages: " + ", ".join(f"{name}={version}" for name, version in versions.items()))
    for scenario in report["scenarios"]:  # type: ignore[assignment]
        print(f"{scenario['status']:4} {scenario['id']}")
        for index, run in enumerate(scenario["runs"], 1):
            print(f"     run {index}: {run['outcome']} - {run['detail']}")
            if "mismatch_count" in run:
                print(f"              mismatches: {run['mismatch_count']}")
            if "error_type" in run:
                print(
                    f"              exception: {run['error_type']} "
                    "(message omitted to avoid exposing local paths)"
                )


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        report = run_suite(
            repeats=args.repeat,
            scenario=args.scenario,
            timeout_seconds=args.timeout_seconds,
        )
    except MissingDependencyError:
        report = _error_report(
            "MissingDependencyError",
            'From the project directory, run python -m pip install ".[check]".',
        )
    except RunOptionError as exc:
        report = _error_report("ValueError", str(exc))
    except Exception as exc:
        report = _error_report(type(exc).__name__)
    if args.format == "json":
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        _print_text(report)
    return int(report["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())

"""Child-process entry point for killable synthetic write scenarios."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from .checks import (
    DASK_WORKERS,
    SCENARIOS,
    ZARR_ASYNC_CONCURRENCY,
    ZARR_THREADING_MAX_WORKERS,
    _load_stack,
    _run_once,
)


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 3:
        return 2

    name, repeat_text, root_text = args
    if name not in SCENARIOS:
        return 2
    try:
        repeats = int(repeat_text)
    except ValueError:
        return 2
    if not 1 <= repeats <= 10:
        return 2

    completed_count = 0
    try:
        stack = _load_stack()
        with (
            stack["dask"].config.set(scheduler="threads", num_workers=DASK_WORKERS),
            stack["zarr"].config.set(
                {
                    "async.concurrency": ZARR_ASYNC_CONCURRENCY,
                    "threading.max_workers": ZARR_THREADING_MAX_WORKERS,
                }
            ),
        ):
            for run_index in range(1, repeats + 1):
                try:
                    run = _run_once(name, stack, Path(root_text) / f"run-{run_index}")
                except Exception as exc:
                    run = {
                        "outcome": "FAIL",
                        "detail": "scenario worker could not verify the write",
                        "error_type": type(exc).__name__,
                    }
                print(
                    json.dumps({"id": name, "index": run_index, "run": run}, sort_keys=True),
                    flush=True,
                )
                completed_count = run_index
    except Exception as exc:
        for error_index in range(completed_count + 1, repeats + 1):
            run = {
                "outcome": "FAIL",
                "detail": "scenario worker could not verify the write",
                "error_type": type(exc).__name__,
            }
            print(
                json.dumps({"id": name, "index": error_index, "run": run}, sort_keys=True),
                flush=True,
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

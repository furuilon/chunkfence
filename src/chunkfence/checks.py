"""Synthetic, disposable write/read checks for the installed array stack."""

from __future__ import annotations

import hashlib
import importlib
import importlib.metadata
import json
import platform
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from . import __version__

SCENARIOS = (
    "xarray-rectilinear-append",
    "xarray-shards-auto",
    "dask-misaligned-chunks",
    "dask-aligned-control",
)
REPEAT_LIMITS = (1, 10)
SCENARIO_TIMEOUT_SECONDS = 15
DASK_WORKERS = 2
ZARR_ASYNC_CONCURRENCY = 2
ZARR_THREADING_MAX_WORKERS = 2
_DISTRIBUTIONS = ("numpy", "dask", "xarray", "zarr")


class MissingDependencyError(RuntimeError):
    """Raised when an optional array-stack dependency is unavailable."""


def _load_stack() -> dict[str, Any]:
    modules: dict[str, Any] = {}
    imports = {
        "numpy": "numpy",
        "dask": "dask",
        "dask.array": "dask.array",
        "xarray": "xarray",
        "zarr": "zarr",
    }
    missing: list[str] = []
    for key, module_name in imports.items():
        try:
            modules[key] = importlib.import_module(module_name)
        except ImportError as exc:
            if exc.name:
                missing.append(exc.name)
            else:
                missing.append(module_name)
    if missing:
        unique = ", ".join(sorted(set(missing)))
        raise MissingDependencyError(
            f"Required checker dependencies are missing: {unique}. "
            "Install ChunkFence with the [check] extra, or install it with --no-deps "
            "inside an environment that already contains NumPy, Dask Array, Xarray, and Zarr."
        )
    return modules


def _snapshot(root: Path) -> dict[str, str]:
    """Hash the small temporary store to detect mutation after a failed write."""
    if not root.exists():
        return {}
    return {
        item.relative_to(root).as_posix(): hashlib.sha256(item.read_bytes()).hexdigest()
        for item in root.rglob("*")
        if item.is_file()
    }


def _classify_error(
    scenario: str,
    *,
    operation_started: bool,
    store_unchanged: bool,
) -> tuple[str, str]:
    """Fail closed; an exception never proves that a write was safe."""
    if scenario == "dask-aligned-control":
        return "FAIL", "positive control must write and read back successfully"
    if not operation_started:
        return "FAIL", "scenario failed before reaching the write operation"
    if not store_unchanged:
        return "FAIL", "the store changed before the operation raised an error"
    return "FAIL", "the operation raised an error; its write outcome was not verified"


def _array_info(array: Any) -> dict[str, object]:
    """Return the storage facts needed to interpret a synthetic result."""
    metadata = getattr(array, "metadata", None)

    def read_optional(name: str) -> Any:
        try:
            return getattr(array, name, None)
        except NotImplementedError:
            return None

    def to_json_value(value: Any) -> object:
        if isinstance(value, (tuple, list)):
            return [to_json_value(item) for item in value]
        if hasattr(value, "tolist"):
            return to_json_value(value.tolist())
        return value

    chunks = read_optional("chunks")
    chunk_sizes = read_optional("read_chunk_sizes") if chunks is None else None
    shards = read_optional("shards")
    return {
        "zarr_format": getattr(metadata, "zarr_format", None),
        "shape": to_json_value(array.shape),
        "dtype": str(array.dtype),
        "chunks": to_json_value(chunks),
        "read_chunk_sizes": to_json_value(chunk_sizes),
        "shards": to_json_value(shards),
    }


def _compare_arrays(expected: Any, actual: Any, np: Any) -> tuple[bool, int | None, bool]:
    """Require identical shape, dtype, and values for a known-answer check."""
    same_shape = actual.shape == expected.shape
    same_dtype = actual.dtype == expected.dtype
    mismatch_count = int(np.count_nonzero(actual != expected)) if same_shape else None
    values_match = same_shape and bool(np.array_equal(actual, expected))
    return values_match and same_dtype, mismatch_count, same_dtype


def _run_once(name: str, stack: dict[str, Any], root: Path) -> dict[str, object]:
    np = stack["numpy"]
    xr = stack["xarray"]
    zarr = stack["zarr"]
    da = stack["dask.array"]
    root.mkdir(parents=True, exist_ok=True)
    store = root / f"{name}.zarr"
    array_path = store
    before: dict[str, str] = {}
    operation_started = False
    try:
        if name == "xarray-rectilinear-append":
            expected = np.array([1, 2, 1, 2], dtype="f4")
            with zarr.config.set({"array.rectilinear_chunks": True}):
                group = zarr.open_group(str(store), mode="w", zarr_format=3)
                array = group.create(
                    "var",
                    shape=(2,),
                    chunks=((1, 1),),
                    dtype="f4",
                    dimension_names=("x",),
                )
                array[:] = np.array([1, 2], dtype="f4")
                before = _snapshot(store)
                array_path = store / "var"
                dataset = xr.open_zarr(str(store), zarr_format=3, consolidated=False)
                try:
                    operation_started = True
                    dataset.to_zarr(
                        str(store),
                        append_dim="x",
                        zarr_format=3,
                        consolidated=False,
                    )
                finally:
                    dataset.close()
                actual_array = zarr.open_array(str(array_path), mode="r")
                actual = actual_array[:]
        elif name == "xarray-shards-auto":
            expected = np.arange(1, 11, dtype="f4")
            dataset = xr.Dataset({"v": ("x", expected)}).chunk(x=5)
            dataset["v"].encoding = {"chunks": 1, "shards": "auto"}
            before = _snapshot(store)
            try:
                operation_started = True
                dataset.to_zarr(str(store), zarr_format=3, mode="w")
            finally:
                dataset.close()
            array_path = store / "v"
            actual_array = zarr.open_array(str(array_path), mode="r")
            actual = actual_array[:]
        elif name in {"dask-misaligned-chunks", "dask-aligned-control"}:
            expected = np.arange(100).reshape((10, 10))
            source = da.arange(100).reshape((10, 10)).rechunk((2, 2))
            chunks = (4, 4) if name == "dask-misaligned-chunks" else (2, 2)
            before = _snapshot(store)
            operation_started = True
            da.to_zarr(source, str(store), chunks=chunks, overwrite=True)
            actual_array = zarr.open_array(str(store), mode="r")
            actual = actual_array[:]
        else:
            raise ValueError(f"Unknown scenario: {name}")
    except Exception as exc:
        unchanged = before == _snapshot(store)
        outcome, detail = _classify_error(
            name,
            operation_started=operation_started,
            store_unchanged=unchanged,
        )
        return {
            "outcome": outcome,
            "detail": detail,
            "error_type": type(exc).__name__,
            "store_unchanged": unchanged,
        }

    equal, mismatch_count, same_dtype = _compare_arrays(expected, actual, np)
    same_shape = actual.shape == expected.shape
    result: dict[str, object] = {
        "outcome": "PASS" if equal else "FAIL",
        "detail": (
            "shape, dtype, and values equal the known answer"
            if equal
            else "shape, dtype, or values differ from the known answer"
        ),
        "shape_matches": same_shape,
        "dtype_matches": same_dtype,
        "mismatch_count": mismatch_count,
        "array": _array_info(actual_array),
    }
    if not equal:
        result["expected_shape"] = list(expected.shape)
        result["actual_shape"] = list(actual.shape)
    return result


def _run_scenario(name: str, repeats: int) -> dict[str, object]:
    """Run one scenario in a killable child process with parent-owned temp storage."""

    def parse_completed_runs(output: str | bytes | None) -> list[dict[str, object]]:
        if output is None:
            return []
        text = output.decode("utf-8", errors="replace") if isinstance(output, bytes) else output
        runs: list[dict[str, object]] = []
        for line in text.splitlines():
            try:
                item = json.loads(line)
                run = item["run"]
                if (
                    item.get("id") != name
                    or item.get("index") != len(runs) + 1
                    or run.get("outcome") not in {"PASS", "FAIL"}
                ):
                    break
            except (json.JSONDecodeError, AttributeError, KeyError, TypeError):
                break
            runs.append(run)
        return runs

    def fill_missing_runs(
        runs: list[dict[str, object]], *, detail: str, error_type: str
    ) -> list[dict[str, object]]:
        return runs + [
            {"outcome": "FAIL", "detail": detail, "error_type": error_type}
            for _ in range(repeats - len(runs))
        ]

    with tempfile.TemporaryDirectory(prefix="chunkfence-") as directory:
        command = [
            sys.executable,
            "-m",
            "chunkfence._worker",
            name,
            str(repeats),
            directory,
        ]
        try:
            completed = subprocess.run(
                command,
                check=False,
                capture_output=True,
                text=True,
                timeout=SCENARIO_TIMEOUT_SECONDS,
            )
        except subprocess.TimeoutExpired as exc:
            runs = parse_completed_runs(exc.stdout)
            runs = fill_missing_runs(
                runs,
                detail="the write outcome was not verified before the worker time limit",
                error_type="TimeoutExpired",
            )
            return {
                "id": name,
                "status": "FAIL",
                "worker_timed_out": True,
                "timeout_seconds": SCENARIO_TIMEOUT_SECONDS,
                "runs": runs,
            }
        except OSError as exc:
            return {
                "id": name,
                "status": "FAIL",
                "runs": [
                    {
                        "outcome": "FAIL",
                        "detail": "scenario worker could not be started",
                        "error_type": type(exc).__name__,
                    }
                    for _ in range(repeats)
                ],
            }

    runs = parse_completed_runs(completed.stdout)
    worker_exit_code = completed.returncode
    if worker_exit_code != 0:
        runs = fill_missing_runs(
            runs,
            detail="scenario worker exited before returning a verifiable result",
            error_type="WorkerExitError",
        )
        if runs and runs[-1]["outcome"] == "PASS":
            runs[-1] = {
                **runs[-1],
                "outcome": "FAIL",
                "detail": "scenario worker exited with a nonzero status",
                "error_type": "WorkerExitError",
            }
    else:
        runs = fill_missing_runs(
            runs,
            detail="scenario worker returned an invalid or incomplete result",
            error_type="WorkerProtocolError",
        )

    return {
        "id": name,
        "worker_exit_code": worker_exit_code,
        "status": "PASS"
        if len(runs) == repeats and all(run["outcome"] == "PASS" for run in runs)
        else "FAIL",
        "runs": runs,
    }


def run_suite(repeats: int = 3) -> dict[str, object]:
    """Run all synthetic cases against the currently imported dependency stack."""
    if not isinstance(repeats, int) or not REPEAT_LIMITS[0] <= repeats <= REPEAT_LIMITS[1]:
        raise ValueError(f"repeats must be between {REPEAT_LIMITS[0]} and {REPEAT_LIMITS[1]}")
    _load_stack()
    versions = {name: importlib.metadata.version(name) for name in _DISTRIBUTIONS}
    scenarios = [_run_scenario(name, repeats) for name in SCENARIOS]
    exit_code = 0 if all(item["status"] == "PASS" for item in scenarios) else 1
    return {
        "schema_version": 1,
        "tool": "ChunkFence",
        "tool_version": __version__,
        "python_version": platform.python_version(),
        "platform": platform.system(),
        "package_versions": versions,
        "scheduler": "threads",
        "scheduler_workers": DASK_WORKERS,
        "zarr_async_concurrency": ZARR_ASYNC_CONCURRENCY,
        "zarr_threading_max_workers": ZARR_THREADING_MAX_WORKERS,
        "scenario_timeout_seconds": SCENARIO_TIMEOUT_SECONDS,
        "repeats_per_scenario": repeats,
        "storage_scope": "temporary local directories; deleted after each scenario run",
        "scenarios": scenarios,
        "exit_code": exit_code,
    }

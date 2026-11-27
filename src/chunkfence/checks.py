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
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, NoReturn

from . import __version__

SCENARIOS = (
    "xarray-rectilinear-append",
    "xarray-shards-auto",
    "dask-misaligned-chunks",
    "dask-aligned-control",
)
REPEAT_LIMITS = (1, 10)
SCENARIO_TIMEOUT_SECONDS = 15
SCENARIO_TIMEOUT_LIMITS = (1, 120)
MAX_WORKER_OUTPUT_BYTES = 64 * 1024
_WORKER_READ_CHUNK_BYTES = 8 * 1024
_WORKER_TERMINATION_GRACE_SECONDS = 0.5
_WORKER_KILL_ATTEMPTS = 2
DASK_WORKERS = 2
ZARR_ASYNC_CONCURRENCY = 2
ZARR_THREADING_MAX_WORKERS = 2
_DISTRIBUTIONS = ("numpy", "dask", "xarray", "zarr")
_DASK_STORAGE_CHUNKS = {
    "dask-misaligned-chunks": (4, 4),
    "dask-aligned-control": (2, 2),
}
_PASS_ARRAY_LAYOUTS = {
    "xarray-rectilinear-append": ((4,), "float32"),
    "xarray-shards-auto": ((10,), "float32"),
    "dask-misaligned-chunks": ((10, 10), "int64"),
    "dask-aligned-control": ((10, 10), "int64"),
}
_PASS_RUN_FIELDS = {
    "outcome",
    "detail",
    "shape_matches",
    "dtype_matches",
    "mismatch_count",
    "array",
}
_PASS_ARRAY_FIELDS = {
    "zarr_format",
    "shape",
    "dtype",
    "chunks",
    "read_chunk_sizes",
    "shards",
}


class MissingDependencyError(RuntimeError):
    """Raised when an optional array-stack dependency is unavailable."""


class RunOptionError(ValueError):
    """A caller-supplied option did not match the configured scenario or range."""


@dataclass(frozen=True)
class _WorkerCapture:
    stdout: bytes
    returncode: int | None
    timed_out: bool = False
    output_limited: bool = False
    output_stream_stalled: bool = False
    termination_failed: bool = False


def _terminate_worker(process: subprocess.Popen[bytes]) -> tuple[int | None, bool]:
    """Bound worker termination even if the operating system rejects kill()."""
    for _ in range(_WORKER_KILL_ATTEMPTS):
        try:
            process.kill()
        except OSError:
            pass
        try:
            return process.wait(timeout=_WORKER_TERMINATION_GRACE_SECONDS), False
        except subprocess.TimeoutExpired:
            continue
        except OSError:
            return process.poll(), True
    return process.poll(), True


def _capture_worker_output(
    command: list[str],
    *,
    timeout_seconds: float = SCENARIO_TIMEOUT_SECONDS,
    max_output_bytes: int = MAX_WORKER_OUTPUT_BYTES,
) -> _WorkerCapture:
    """Run a worker while bounding retained stdout and discarding unused stderr."""
    process = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        bufsize=0,
    )
    if process.stdout is None:
        raise OSError("worker stdout pipe could not be opened")

    captured = bytearray()
    capture_lock = threading.Lock()
    output_exceeded = threading.Event()
    stdout_pipe = process.stdout

    def drain_stdout() -> None:
        try:
            while chunk := stdout_pipe.read(_WORKER_READ_CHUNK_BYTES):
                with capture_lock:
                    remaining = max_output_bytes - len(captured)
                    if len(chunk) > remaining:
                        output_exceeded.set()
                    if remaining > 0:
                        captured.extend(chunk[:remaining])
        except OSError:
            # The parent may close the pipe after terminating an over-limit worker.
            pass
        finally:
            stdout_pipe.close()

    reader = threading.Thread(target=drain_stdout, name="chunkfence-worker-stdout", daemon=True)
    reader.start()
    deadline = time.monotonic() + timeout_seconds
    timed_out = False
    output_limited = False
    output_stream_stalled = False
    termination_failed = False

    while process.poll() is None:
        if output_exceeded.is_set():
            output_limited = True
            break

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            timed_out = True
            break

        try:
            process.wait(timeout=min(0.05, remaining))
        except subprocess.TimeoutExpired:
            continue

    if timed_out or output_exceeded.is_set():
        returncode, termination_failed = _terminate_worker(process)
    else:
        # The polling loop ended naturally, so the child has already exited.
        returncode = process.wait()
    reader.join(timeout=1)
    if reader.is_alive():
        output_stream_stalled = True
        if process.poll() is None and not termination_failed:
            returncode, termination_failed = _terminate_worker(process)
        elif process.poll() is not None:
            returncode = process.wait()

    with capture_lock:
        stdout = bytes(captured)
    output_limited = output_limited or output_exceeded.is_set()
    return _WorkerCapture(
        stdout,
        returncode,
        timed_out=timed_out,
        output_limited=output_limited,
        output_stream_stalled=output_stream_stalled,
        termination_failed=termination_failed,
    )


def _decode_unambiguous_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Decode JSON object pairs only when each key appears once."""
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON object key")
    return result


def _reject_json_constant(value: str) -> NoReturn:
    """Reject Python's non-standard NaN and Infinity JSON extensions."""
    raise ValueError(f"non-standard JSON constant: {value}")


def _matches_storage_chunks(scenario: str, metadata: dict[str, object]) -> bool:
    expected = _DASK_STORAGE_CHUNKS.get(scenario)
    if expected is None:
        return True
    chunks = metadata.get("chunks")
    return (
        isinstance(chunks, list)
        and all(type(size) is int for size in chunks)
        and tuple(chunks) == expected
    )


def _parse_worker_output(
    output: bytes,
    scenario: str,
    repeats: int,
) -> tuple[list[dict[str, object]], bool]:
    """Parse only complete, ordered worker frames; reject every extra or malformed line."""
    runs: list[dict[str, object]] = []
    protocol_valid = output.endswith(b"\n")
    if scenario not in _PASS_ARRAY_LAYOUTS:
        return runs, False

    try:
        lines = output.splitlines(keepends=True)
    except (AttributeError, TypeError):
        return runs, False

    for index, raw_line in enumerate(lines):
        if not raw_line.endswith(b"\n"):
            protocol_valid = False
            break
        line = raw_line[:-2] if raw_line.endswith(b"\r\n") else raw_line[:-1]
        if index >= repeats or not line:
            protocol_valid = False
            break

        try:
            item = json.loads(
                line.decode("utf-8"),
                object_pairs_hook=_decode_unambiguous_object,
                parse_constant=_reject_json_constant,
            )
        except (UnicodeDecodeError, ValueError, RecursionError):
            protocol_valid = False
            break

        if (
            not isinstance(item, dict)
            or set(item) != {"id", "index", "run"}
            or item.get("id") != scenario
            or type(item.get("index")) is not int
            or item.get("index") != index + 1
        ):
            protocol_valid = False
            break

        run = item.get("run")
        if (
            not isinstance(run, dict)
            or not isinstance(run.get("outcome"), str)
            or run.get("outcome") not in {"PASS", "FAIL"}
            or not isinstance(run.get("detail"), str)
        ):
            protocol_valid = False
            break

        if run["outcome"] == "PASS":
            array = run.get("array")
            expected_shape, expected_dtype = _PASS_ARRAY_LAYOUTS[scenario]
            shape = array.get("shape") if isinstance(array, dict) else None
            if (
                set(run) != _PASS_RUN_FIELDS
                or run.get("shape_matches") is not True
                or run.get("dtype_matches") is not True
                or type(run.get("mismatch_count")) is not int
                or run.get("mismatch_count") != 0
                or not isinstance(array, dict)
                or set(array) != _PASS_ARRAY_FIELDS
                or type(array.get("zarr_format")) is not int
                or array.get("zarr_format") != 3
                or not isinstance(shape, list)
                or any(type(dimension) is not int or dimension < 0 for dimension in shape)
                or tuple(shape) != expected_shape
                or array.get("dtype") != expected_dtype
                or not _matches_storage_chunks(scenario, array)
            ):
                protocol_valid = False
                break

        runs.append(run)

    if len(runs) != repeats or len(lines) != repeats:
        protocol_valid = False
    return runs, protocol_valid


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
        elif name in _DASK_STORAGE_CHUNKS:
            expected = np.arange(100).reshape((10, 10))
            source = da.arange(100).reshape((10, 10)).rechunk((2, 2))
            before = _snapshot(store)
            operation_started = True
            da.to_zarr(source, str(store), chunks=_DASK_STORAGE_CHUNKS[name], overwrite=True)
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
    metadata = _array_info(actual_array)
    layout_matches = _matches_storage_chunks(name, metadata)
    passed = equal and layout_matches
    detail = "shape, dtype, and values equal the known answer"
    if not equal:
        detail = "shape, dtype, or values differ from the known answer"
    elif not layout_matches:
        detail = "stored chunks differ from the scenario's expected chunk shape"
    result: dict[str, object] = {
        "outcome": "PASS" if passed else "FAIL",
        "detail": detail,
        "shape_matches": same_shape,
        "dtype_matches": same_dtype,
        "mismatch_count": mismatch_count,
        "array": metadata,
    }
    if not equal:
        result["expected_shape"] = list(expected.shape)
        result["actual_shape"] = list(actual.shape)
    return result


def _run_scenario(
    name: str, repeats: int, *, timeout_seconds: int = SCENARIO_TIMEOUT_SECONDS
) -> dict[str, object]:
    """Run one scenario in a killable child process with parent-owned temp storage."""

    def fill_missing_runs(
        runs: list[dict[str, object]], *, detail: str, error_type: str
    ) -> list[dict[str, object]]:
        return runs + [
            {"outcome": "FAIL", "detail": detail, "error_type": error_type}
            for _ in range(repeats - len(runs))
        ]

    with tempfile.TemporaryDirectory(prefix="chunkfence-", ignore_cleanup_errors=True) as directory:
        command = [
            sys.executable,
            "-P",
            "-m",
            "chunkfence._worker",
            name,
            str(repeats),
            directory,
        ]
        try:
            captured = _capture_worker_output(
                command,
                timeout_seconds=timeout_seconds,
                max_output_bytes=MAX_WORKER_OUTPUT_BYTES,
            )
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

        if captured.termination_failed:
            runs = fill_missing_runs(
                [],
                detail=(
                    "scenario worker could not be confirmed stopped within the termination limit"
                ),
                error_type="WorkerTerminationError",
            )
            return {
                "id": name,
                "status": "FAIL",
                "worker_termination_failed": True,
                "temporary_cleanup_may_be_incomplete": True,
                "runs": runs,
            }

        if captured.output_limited:
            runs = fill_missing_runs(
                [],
                detail="scenario worker exceeded the output limit",
                error_type="WorkerOutputLimitError",
            )
            return {
                "id": name,
                "status": "FAIL",
                "worker_output_limited": True,
                "output_limit_bytes": MAX_WORKER_OUTPUT_BYTES,
                "runs": runs,
            }

        if captured.output_stream_stalled:
            runs = fill_missing_runs(
                [],
                detail="scenario worker did not close its output stream",
                error_type="WorkerProtocolError",
            )
            return {
                "id": name,
                "status": "FAIL",
                "worker_output_stream_stalled": True,
                "runs": runs,
            }

        runs, protocol_valid = _parse_worker_output(captured.stdout, name, repeats)
        if captured.timed_out:
            runs = fill_missing_runs(
                runs,
                detail="the write outcome was not verified before the worker time limit",
                error_type="TimeoutExpired",
            )
            return {
                "id": name,
                "status": "FAIL",
                "worker_timed_out": True,
                "timeout_seconds": timeout_seconds,
                "runs": runs,
            }

    worker_exit_code = captured.returncode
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
    elif not protocol_valid:
        runs = fill_missing_runs(
            runs,
            detail="scenario worker returned an invalid, incomplete, or extra result frame",
            error_type="WorkerProtocolError",
        )
        if len(runs) == repeats and all(run["outcome"] == "PASS" for run in runs):
            runs[-1] = {
                **runs[-1],
                "outcome": "FAIL",
                "detail": "scenario worker returned an invalid or extra result frame",
                "error_type": "WorkerProtocolError",
            }

    return {
        "id": name,
        "worker_exit_code": worker_exit_code,
        "status": "PASS"
        if protocol_valid
        and worker_exit_code == 0
        and len(runs) == repeats
        and all(run["outcome"] == "PASS" for run in runs)
        else "FAIL",
        "runs": runs,
    }


def run_suite(
    repeats: int = 3,
    *,
    scenario: str | None = None,
    timeout_seconds: int = SCENARIO_TIMEOUT_SECONDS,
) -> dict[str, object]:
    """Run the selected case, or the full suite when no scenario is specified."""
    if type(repeats) is not int or not REPEAT_LIMITS[0] <= repeats <= REPEAT_LIMITS[1]:
        raise RunOptionError(
            f"--repeat must be an integer between {REPEAT_LIMITS[0]} and {REPEAT_LIMITS[1]}."
        )
    if scenario is not None and scenario not in SCENARIOS:
        raise RunOptionError(f"Choose a --scenario from {', '.join(SCENARIOS)}.")
    low, high = SCENARIO_TIMEOUT_LIMITS
    if type(timeout_seconds) is not int or not low <= timeout_seconds <= high:
        raise RunOptionError(f"--timeout-seconds must be an integer between {low} and {high}.")
    selected = SCENARIOS if scenario is None else (scenario,)
    _load_stack()
    versions = {name: importlib.metadata.version(name) for name in _DISTRIBUTIONS}
    scenarios = [_run_scenario(name, repeats, timeout_seconds=timeout_seconds) for name in selected]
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
        "scenario_timeout_seconds": timeout_seconds,
        "repeats_per_scenario": repeats,
        "storage_scope": (
            "temporary local directories; cleanup is attempted after each scenario; "
            "files may remain if worker termination cannot be confirmed"
        ),
        "scenarios": scenarios,
        "exit_code": exit_code,
    }

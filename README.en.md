# ChunkFence

**Check a few known write-boundary cases in your installed Dask, Xarray, and Zarr stack using disposable synthetic data.**

ChunkFence is a local smoke-check command. It creates small known-answer arrays, exercises selected chunk, shard, and append paths in temporary directories, reads the values back from Zarr, and compares them element by element. The report includes package versions, per-scenario outcomes, and a CI-friendly exit status.

> ChunkFence covers only its listed synthetic cases. A pass does not validate your data, code, storage backend, or complete production workflow.

[中文 README](README.md) · [Scope and limits](PROJECT_SPEC.en.md) · [Architecture](ARCHITECTURE.en.md) · [Sources and neighboring tests](docs/REFERENCES.md) · [Changelog](CHANGELOG.md)

## When to use it

- Check selected write boundaries before upgrading Dask, Xarray, or Zarr.
- Run a short local stack smoke check in a scientific-data project's CI.
- Capture JSON output with package versions to compare dependency changes.

## Install

Python 3.11 or newer is required. ChunkFence is not published on PyPI yet; install it from the project source directory:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[check]"
```

If PowerShell blocks environment activation, use the environment's interpreter directly; there is no need to change the system execution policy:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[check]"
```

To check the **exact dependency combination already installed** in an environment without letting pip upgrade or replace the packages being checked, install only ChunkFence:

```powershell
python -m pip install --no-deps -e .
```

That environment must already provide NumPy, Dask Array, Xarray, and Zarr.

## Run

```powershell
chunkfence run
chunkfence run --format json
```

You can also run the module directly:

```powershell
python -m chunkfence run --format json
```

JSON is written to standard output. Use shell redirection to keep a report; the command does not currently accept a report-file path.

The command creates only small synthetic arrays and temporary Zarr stores. It does not read or modify data in the current directory, and it does not connect to the network or remote storage. Each scenario runs three times by default with two Dask threads; Zarr async concurrency and its internal thread pool are each limited to two. Each scenario runs in its own child process with a 15-second worker execution limit. On timeout or output overflow, the parent makes at most two termination attempts, each with a 0.5-second wait, and waits at most one second for stdout to drain. If the parent still cannot confirm that the worker stopped, the scenario fails and the report warns that temporary cleanup may be incomplete. At most 64 KiB of worker stdout is retained; stderr is discarded. Timeouts, output-limit violations, duplicate JSON object keys at any depth, non-standard `NaN`/`Infinity` constants, missing, malformed, duplicate, out-of-order, or extra worker records, and PASS metadata that differs from the scenario's known answer are reported as `FAIL`. The report includes scheduler settings. Exception reports omit raw third-party messages and show only the error type and a safe summary, so local paths are not copied into CI logs.

## Read the result

- `PASS` means a write completed and the readback shape, dtype, and every value exactly match the known answer.
- `FAIL` means readback differs, any exception leaves the write outcome unverified, a scenario times out, a worker exits unexpectedly, output exceeds its limit, or its result protocol is invalid. This version does not treat an apparent upstream refusal as a pass.
- Exit code `0` means every scenario passed; `1` means a risk or unverifiable scenario was found, including a scenario exception, timeout, or worker failure; `2` means a command-level error, such as invalid arguments, dependency loading failure, or an unhandled error that cannot be attributed to one scenario. Ordinary scenario errors are reported as `FAIL` and return `1`.

ChunkFence does not repair anything it finds. Check the affected package versions and the upstream project's fix status for the specific scenario.

## Latest local verification

On 2026-11-20, all 27 unittest cases passed on Windows with CPython 3.12.13, NumPy 2.5.5, Dask 2026.8.0, Xarray 2026.9.0, and Zarr 3.4.2. Ruff 0.17.5 lint/format, `compileall`, offline wheel/sdist builds, the exact distribution-file guard, installed-wheel tests, and `uv pip check` all passed. In one installed-wheel run with the default three repetitions, all three risk-scenario summaries were `FAIL`; the aligned control matched in all 3/3 repetitions. The command returned `1`, matching the observed risk results. This is one snapshot on one Windows machine; dependency versions and scheduling can change the outcomes. GitHub Actions is configured but has no hosted run yet. A restricted sandbox may block the local socket pair required by Python asyncio, so the checker must run where local inter-process communication is available. You can reproduce the checks with the install, test, and CLI commands above.

## Initial scenarios

| Scenario | Check |
|---|---|
| Xarray rectilinear append | Both original and appended values must read back exactly; any exception means the write outcome was not verified. |
| Xarray `shards="auto"` | Automatic sharding must write successfully and read back exactly; any exception is a failure. |
| Dask misaligned chunks | The misaligned write must write successfully and read back exactly; any exception is a failure. |
| Dask aligned control | The write must succeed and every value must read back exactly; an error or skip is a failure. |

The parameter layouts in these cases reproduce public reports: [Xarray #11674](https://github.com/pydata/xarray/issues/11674) and [Dask #12583](https://github.com/dask/dask/issues/12583). ChunkFence rewrites the test code and creates its own small inputs and known-answer assertions; it does not copy upstream implementations, test code, or issue attachments.

## Development and tests

```powershell
python -m pip install -e ".[dev,check]"
python -m unittest discover -s tests -v
```

Read [CONTRIBUTING.md](CONTRIBUTING.md) before contributing.

## Limits

The current checks cover only listed local temporary-store paths. They do not validate Zarr v2, S3/GCS/HTTP, NFS, multi-process writes, or arbitrary pipelines. This checker does not replace application-level input/output comparisons, backups, restore drills, upstream tests, or scientific review.

## License

This project is released under the MIT License. See [LICENSE](LICENSE) for the full text.

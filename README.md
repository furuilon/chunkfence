# ChunkFence

<p align="center"><img src="assets/chunkfence-icon.svg" alt="ChunkFence project icon" width="112"></p>

**Check a few known write-boundary cases in your installed Dask, Xarray, and Zarr stack using disposable synthetic data.**

ChunkFence is a local smoke-check command. It creates small known-answer arrays, exercises selected chunk, shard, and append paths in temporary directories, reads the values back from Zarr, and compares them element by element. The report includes package versions, per-scenario outcomes, and a CI-friendly exit status.

> ChunkFence covers only its listed synthetic cases. A pass does not validate your data, code, storage backend, or complete production workflow.

[简体中文](README.zh-CN.md) · [繁體中文](docs/i18n/README.zh-TW.md) · [日本語](docs/i18n/README.ja.md) · [한국어](docs/i18n/README.ko.md) · [Español](docs/i18n/README.es.md) · [Português (Brasil)](docs/i18n/README.pt-BR.md) · [Français](docs/i18n/README.fr.md) · [Deutsch](docs/i18n/README.de.md) · [Русский](docs/i18n/README.ru.md)

[Scope and limits](PROJECT_SPEC.en.md) · [Architecture](ARCHITECTURE.en.md) · [Sources and neighboring tests](docs/REFERENCES.md) · [Changelog](CHANGELOG.md)

## When to use it

- Check selected write boundaries before upgrading Dask, Xarray, or Zarr.
- Run a short local stack smoke check in a scientific-data project's CI.
- Capture JSON output with package versions to compare dependency changes.

## Install

Use Python 3.12 or later. The supported check stack requires Zarr 3.4.2 or later. ChunkFence is not published on PyPI yet; install it from the project source directory:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[check]"
```

If PowerShell blocks environment activation, use the environment's interpreter directly; there is no need to change the system execution policy:

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[check]"
.\.venv\Scripts\python.exe -m chunkfence run --scenario dask-aligned-control --repeat 1 --timeout-seconds 60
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

After installation, use the aligned control to check that temporary storage can be written and read. A successful run lists just this scenario and exits with 0. Run the full suite above to inspect the three risk cases. See `chunkfence run --help` for all scenario IDs.

```powershell
chunkfence run --scenario dask-aligned-control --repeat 1 --timeout-seconds 60
```

You can also run the module directly:

```powershell
python -m chunkfence run --format json
```

JSON is written to standard output. Use shell redirection to keep a report; the command does not currently accept a report-file path.

The checks use scratch Zarr stores. By default each scenario runs three times in a worker with a 15-second limit. Use the options above for a slower runner. For the worker protocol and resource limits, see [Architecture](ARCHITECTURE.en.md).

On Windows, the Zarr asyncio event loop needs local loopback sockets. If the aligned control times out in a restricted environment, check that the runner permits loopback and retry before interpreting the risk cases.

## Read the result

- `PASS` means a write completed and the readback shape, dtype, and every value exactly match the known answer.
- `FAIL` means readback differs, any exception leaves the write outcome unverified, a scenario times out, a worker exits unexpectedly, output exceeds its limit, or its result protocol is invalid. This version does not treat an apparent upstream refusal as a pass.
- Exit code `0` means every selected scenario passed; `1` means a risk or unverifiable scenario was found, including a scenario exception, timeout, or worker failure; `2` means a command-level error, such as invalid arguments, dependency loading failure, or an unhandled error that cannot be attributed to one scenario. Ordinary scenario errors are reported as `FAIL` and return `1`.

ChunkFence does not repair anything it finds. Check the affected package versions and the upstream project's fix status for the specific scenario.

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

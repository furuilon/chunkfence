# Contributing

Thanks for helping improve ChunkFence. Keep changes focused on the documented local smoke-check scope.

## Development setup

Use Python 3.12 or newer. To install the project and its checker dependencies in a clean environment:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev,check]"
```

To test the exact dependency stack already installed in an environment without asking pip to change it, install only this package:

```powershell
python -m pip install --no-deps -e .
```

Then run:

```powershell
python -m unittest discover -s tests -v
chunkfence run --format json
```

The smoke check writes only generated arrays to system temporary directories and attempts cleanup when scenarios finish. If a worker cannot be confirmed stopped, temporary files may remain and the report marks that condition. Never add private scientific data, cloud credentials, or files copied from user datasets to tests or examples.

## Change expectations

- Add deterministic tests for exact readback, corrupted readback, and exception paths where relevant.
- A positive control must actually write and read back the exact known answer; an exception or skip is not a pass.
- Risk scenarios pass only on exact readback. An exception remains unverified and must fail closed, even if the temporary store appears unchanged.
- Keep package versions, Dask worker count, Zarr concurrency settings, scenario shape and expected output explicit in reports.
- Update the English `README.md` and Chinese `README.zh-CN.md` and any affected examples under `docs/i18n/` when user-facing behavior changes.
- Cite upstream reports or specifications that motivate a scenario. Do not copy upstream implementation code or issue attachments.
- Keep unverified operating systems and storage backends out of support claims.

## Pull requests

State which scenario changes, the array-stack versions you tested, and the observed write and readback. Include the control result for each integration run.

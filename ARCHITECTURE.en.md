# ChunkFence Architecture

## Data flow

```text
CLI arguments
  → load NumPy / Dask / Xarray / Zarr from the active Python environment
  → run fixed-size synthetic scenarios
  → give each scenario a separate temporary Zarr store
  → read each write back through Zarr's native API
  → compare shape, dtype, and every value with an independent known answer
  → print text or JSON and return a CI-friendly exit status
```

The entry point is `src/chunkfence/cli.py`. Scenario definitions, dependency versions, store snapshots, and exact array comparison live in `src/chunkfence/checks.py`. Tests use synthetic arrays and do not read scientific datasets.

## Scenarios and outcomes

`SCENARIOS` lists three risk paths and one Dask aligned positive control. Each scenario runs three times by default with two Dask `threads` workers; Zarr async concurrency and its internal thread pool are each limited to two. The parent creates a temporary root for each scenario and starts `chunkfence._worker` with an argument array and Python’s `-P` option, which skips the implicit current-directory import entry. The default worker execution limit is 15 seconds. The CLI accepts a per-scenario limit of 1–120 seconds and records it in the report. A reader thread drains stdout while retaining at most 64 KiB; stderr is discarded so unexpected logs cannot consume unbounded memory. On timeout or output overflow, the parent makes at most two termination attempts with a 0.5-second wait each, and waits at most one second for stdout to drain. If it still cannot confirm that the worker stopped, the result is `FAIL` and reports that temporary cleanup may be incomplete; the parent cleans the temporary root after a confirmed exit or termination. The report records these scheduler settings.

Each worker repetition emits one strict JSON line. The parent checks the scenario name, sequential index, result structure, exact record count, and rejects duplicate JSON object keys at any depth and Python's non-standard `NaN`/`Infinity` constants. Trailing text, blank lines, duplicate or out-of-order frames, missing frames, invalid UTF-8/JSON, truncated lines, and other extra output fail the scenario. A `PASS` frame must have the exact schema and match its scenario's expected Zarr format, shape, and dtype; dimensions must be non-negative integers, dtype must match exactly, and the mismatch count must be zero. Both Dask cases also require the stored chunk dimensions specified by the scenario. Every scenario passes only when every repetition completes the write and reads back the exact known answer. Any exception means the result was not verified and fails, even if the temporary store appears unchanged. The aligned control must also complete a real write and exact readback; an exception or skip never counts as success. This version does not infer a safe refusal from third-party exception text.

Array comparison checks shape, dtype, and values separately. A shape mismatch is not compared through broadcasting; a dtype mismatch is not considered exact even when values could be converted. JSON reports include a schema version, dependency versions, per-run outcomes, and exit code. Raw exception text is omitted because third-party messages may contain local temporary paths; the report includes only the exception type and a safe classification summary.

## Safety and non-goals

ChunkFence accepts no data paths, does not traverse the current project, does not connect to networks or remote object stores, does not use user credentials, and does not modify existing data. It cannot establish the safety of third-party dependencies and does not replace upstream tests, application-level data comparisons, backups, or restore drills. Synthetic data is small and limited to the listed local paths.

## Versioning and extension

The first version intentionally fixes four scenarios and does not execute arbitrary user-supplied test configuration. Before adding a scenario, establish a reproducible synthetic known-answer oracle, a positive control, and error semantics; then update tests, both READMEs, the scope spec, references, and changelog together. Any newly accepted safety refusal must cite an exact upstream contract and include regression coverage proving that similar unexpected errors cannot pass.

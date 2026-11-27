# Changelog

## 0.2.0 — unreleased

- Confirm the stored chunk dimensions in each Dask scenario before accepting a passing readback.
- Explain missing check dependencies and invalid option ranges in text and JSON errors.
- Include localized guides in the verified source archive.
- Let slow runners set a bounded per-scenario timeout while preserving the default and reporting the chosen limit.
- Require Python 3.12 or later to match the declared Zarr dependency.

- Run a single known case with `--scenario`. The aligned control provides a short installation check.
- Start each Python worker with safe-path mode to skip the implicit current-directory import entry.
- Test the installed wheel and its aligned-control entry point in CI.

- Reject worker JSON objects with duplicate keys so ambiguous fields cannot be accepted as a valid PASS result.
- Reject non-standard `NaN` and `Infinity` constants in worker JSON frames.
- Require passing worker frames to match the scenario's known shape, dtype and Zarr format.
- Require the exact PASS schema, including non-negative integer dimensions and exact scenario-specific shape and dtype.
- Add a regression case for a repeated outcome field that attempts to replace FAIL with PASS.
- Cover duplicate keys inside nested JSON objects as well as the outer result object.
- Reject malformed pass metadata and unexpected protocol fields.
- Exercise a real timed-out worker process and test the exact production stdout limit.
- Keep timeout termination bounded if the operating system rejects worker termination, and report when temporary cleanup cannot be confirmed.
- Describe temporary-directory cleanup as best-effort so the JSON environment summary does not promise deletion after an unconfirmed worker termination.

## 0.1.0 — unreleased

- Initial local smoke-check scope for Xarray and Dask writes to temporary Zarr stores.
- Add repeated synthetic known-answer checks and a Dask aligned control.
- Report installed package versions and machine-readable results.
- Require exact shape, dtype, and value matches; fail closed when any write raises an exception instead of treating error text as proof of a safe refusal.
- Omit raw exception text from reports to avoid exposing local temporary paths.
- Run each scenario in a bounded child process and fail closed on timeout.
- Retain no more than 64 KiB of worker stdout, discard stderr, and terminate a worker that exceeds its output limit.
- Validate the complete ordered JSON-lines protocol; reject malformed, incomplete, duplicate, out-of-order, and extra result frames.
- Bound Dask and Zarr worker concurrency and include those settings in results.
- Fail the scenario if its worker exits nonzero, even after reporting passing repetitions.

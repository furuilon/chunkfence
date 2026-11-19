# References and scope distinction

Checked on 2026-11-20. These sources establish the test scenarios and neighboring coverage; they are not code or data bundled with ChunkFence. Mutable upstream `main` links describe the files inspected at that date; review issue and fix state again before each release.

## Problem reports

- [Xarray issue #11674](https://github.com/pydata/xarray/issues/11674) reports silent readback corruption in a rectilinear append path and an Xarray `shards="auto"` path.
- [Dask issue #12583](https://github.com/dask/dask/issues/12583) reports silent readback corruption when Dask input blocks and requested Zarr output chunks/shards are misaligned.

The scenario parameter layouts are adapted from these public reproductions. ChunkFence independently implements the write calls, creates small arrays and known answers, and checks readback values. It does not include issue attachments, upstream test code, or upstream implementation code.

## Neighboring tests and tools

- [Xarray Zarr backend tests](https://github.com/pydata/xarray/blob/main/xarray/tests/backends/test_zarr.py) include chunk/shard alignment checks. The source snapshot reviewed for this project did not include the exact `shards="auto"` or rectilinear append parameter paths used here.
- [Dask Zarr tests](https://github.com/dask/dask/blob/main/dask/array/tests/test_array_core.py) include Zarr round-trip and sharding cases. The exact misaligned write case also appears in the open [Dask PR #12587](https://github.com/dask/dask/pull/12587), so this project does not claim to replace or outpace that upstream fix.
- [zarr_implementations](https://github.com/zarr-developers/zarr_implementations) tests writer-to-reader format and codec interoperability. That is useful adjacent coverage; it is not the same as checking concurrent write correctness for a user's installed Xarray/Dask/Zarr combination.
- [Zarr concurrency guidance](https://zarr.readthedocs.io/en/stable/user-guide/performance/) describes how Dask thread counts interact with Zarr async I/O and its internal thread pool. ChunkFence uses a small, reported two-worker configuration to bound these synthetic probes; this does not model every user's workload.

The current project is an executable, local-stack smoke check for a short list of known-answer operations. Its value should be reassessed if the upstream fixes make these scenarios safe or if a more direct downstream tool covers the same workflow.

## Current upstream status rechecked 2026-11-20

- Xarray [#11674](https://github.com/pydata/xarray/issues/11674) remained open when checked.
- Dask [#12583](https://github.com/dask/dask/issues/12583) and its linked proposals [#12587](https://github.com/dask/dask/pull/12587) and [#12588](https://github.com/dask/dask/pull/12588) remained open when checked. This is active upstream work and a direct alternative to a standalone Dask-only implementation.
- This status check does not prove broad adoption, comprehensive originality, or legal clearance. The project contains its own synthetic fixtures and does not redistribute upstream source or issue attachments.

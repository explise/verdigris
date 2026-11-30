# Dedicated MinIO I/O benchmark

For the local benchmark fixture, start `vdg serve` with
`VDG_BENCH_ISOLATE_S3_IO=1` and configure the endpoint as
`http://minio:9000`. Omit the flag for the shared-runtime control.
The flag defaults off and is limited to that fixture.

The paired replays used 40,000 offered rows/s for 120 seconds with a
fragmented 12M-row preload and a 3+1 CPU budget. Receipt-to-visible p95
fell from 2.73 s to 0.41 s when the shared arm ran first, and from
3.00 s to 0.55 s when the dedicated arm ran first.

- [Shared first](https://github.com/explise/verdigris/actions/runs/46363859279)
- [Dedicated first](https://github.com/explise/verdigris/actions/runs/46366607040)
- [200k reference-host gate](https://github.com/explise/verdigris/issues/21)
- [Regional S3 validation](https://github.com/explise/verdigris/issues/11)

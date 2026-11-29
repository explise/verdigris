# Configuration

Verdigris is configured by a single TOML file. Everything that touches the outside world is
selected here, so the **same binary** runs fully offline against the local filesystem or
against S3/MinIO or Google Cloud Storage with only a config change — no recompile.

## Where the config comes from

`vdg` resolves the config file in this order:

1. an explicit `--config <path>`,
2. else the `VERDIGRIS_CONFIG` environment variable,
3. else `./config/verdigris.toml` if it exists,
4. else built-in defaults.

Print the fully resolved config (defaults filled in) with:

```bash
vdg config
```

Every section is optional; omit a section to take its defaults. The sections are `[storage]`,
`[query]`, `[routing]`, `[lifecycle]`, and `[auth]`.

## Storage (`[storage]`)

Selected by a `backend` tag. Four backends:

=== "Local (default)"

    ```toml
    [storage]
    backend = "local"
    path = "./data"        # defaults to ./data
    ```

    Fully offline; no S3 needed.

=== "S3 / MinIO"

    ```toml
    [storage]
    backend = "s3"
    bucket = "my-company-logs"
    region = "us-east-1"           # optional
    endpoint = "http://minio:9000" # optional — set for MinIO
    allow_http = true              # optional — needed for local MinIO over plain HTTP
    prefix = "logs"                # optional key prefix within the bucket
    # Credentials are optional here — prefer the AWS env chain / IRSA:
    access_key_id = "…"            # optional
    secret_access_key = "…"        # optional
    ```

    Any S3-compatible endpoint works. On EKS, leave the credentials out and use IRSA; on
    MinIO, set `endpoint` + `allow_http`.

=== "Google Cloud Storage"

    ```toml
    [storage]
    backend = "gcs"
    bucket = "my-company-logs"
    service_account = "/etc/verdigris/gcs.json"  # optional — service-account key file
    endpoint = "http://localhost:4443"           # optional — GCS emulator
    prefix = "logs"                              # optional key prefix within the bucket
    ```

    Credentials resolve through the standard Google chain, so on GCE/GKE you normally
    leave `service_account` unset: application default credentials, the metadata server
    (workload identity), or `GOOGLE_APPLICATION_CREDENTIALS`. Naming a key file here
    overrides that chain. `prefix` is honoured — every key is namespaced under it.

    Against a local emulator, point `endpoint` at it **and** give `service_account` a
    key file containing `"disable_oauth": true`; otherwise the client still tries to mint
    an OAuth token before it ever sends a request.

    The manifest commit relies on conditional writes; `object_store`'s GCS client maps a
    create put to `ifGenerationMatch: 0` and an update put to a generation precondition,
    so concurrent writers get a precondition error and retry rather than silently
    overwriting each other.

    !!! note "Not yet exercised end-to-end"
        Config parsing is covered by tests, and the bundled `object_store` GCS client maps
        create/update puts to generation preconditions, but this backend has not been run
        against a real GCS bucket. Validate a first deployment yourself: `vdg check`
        round-trips a probe object, then run two concurrent ingests to confirm a CAS
        conflict is retried rather than lost.

=== "Memory"

    ```toml
    [storage]
    backend = "memory"
    ```

    In-memory store, for tests and ephemeral runs.

## Query (`[query]`)

The compute dial — decoupled from storage on purpose (query speed is provisioned
separately). These knobs drive the modeled executor and the `scanMs` figure in the cost
estimate.

```toml
[query]
modeled_mibps_per_core = 250.0   # modeled per-core scan throughput (MiB/s)
cores = 4                        # provisioned query cores
metadata_cache_mib = 64          # shared Parquet footer/bloom/page-index cache
max_concurrent = 4               # node query-admission slots
admission_wait_ms = 250          # heavy-query wait before 429
cheap_limit_rows = 1000          # LIMIT <= this is required only if a LIMIT exists
cheap_scan_mib = 8               # planned scan must be <= this (or a selective point lookup)
max_scan_gib = 100.0             # pre-execution scan budget (0 disables)
```

Provisioned throughput used by the estimator is `cores × modeled_mibps_per_core`.

`metadata_cache_mib` bounds the process-wide cache of immutable Parquet metadata
(footer, row groups, bloom filters, page index). It is shared across requests while
each query keeps its own execution memory pool; set it to `0` to disable
cross-request reuse. The object-store client is also built once per process rather
than per request.

### Minute summaries

Enable the two settings on the processes that write and query the table:

```toml
[ingest]
minute_summaries = true

[query]
minute_summaries = true
```

Both default to `false`. The ingest setting adds bounded summary metadata when
Verdigris writes or compacts Parquet files. Existing files can remain without
summaries until rewritten. The query setting enables the [exact minute query
fast path](querying.md#exact-minute-summaries) where every selected file has valid
coverage. On split deployments, configure the writer and query replicas separately.

## Routing (`[routing]`)

Severity → tier placement, decided at write time. **Severity decides placement, never
price.** Defaults:

```toml
[routing]
error = "hot"
warn  = "warm"
info  = "warm"
debug = "cold"
```

Each value is one of `hot` / `warm` / `cold`.

## Lifecycle (`[lifecycle]`)

Age-based transitions, rendered into an S3 lifecycle policy by `vdg lifecycle`. Defaults:

```toml
[lifecycle]
hot_to_warm_days  = 3
warm_to_cold_days = 30
expire_days       = 400
```

These are applied as per-tier lifecycle rules after write-time routing sets the initial
storage class; metadata prefixes are excluded. They move data through colder classes as it
ages, then expire it. See [Cost & tiering](cost.md#the-lifecycle-policy).

## Authentication (`[auth]`)

An optional bearer-token gate on the `/v1/*` HTTP API. **Off by default** so a fresh install
comes up without friction; turn it on for any real deployment.

```toml
[auth]
enabled = true
token   = "your-secret"   # or set VERDIGRIS_API_TOKEN (env overrides config)
```

Behavior when enabled:

- Every `/v1/*` request must carry `Authorization: Bearer <token>`; a missing or wrong token
  returns **401** `{ "error": ... }`.
- The static frontend and `/config.json` stay **open** so the UI can boot pre-auth;
  `/healthz` is also never gated (so kubelet probes work).
- The effective token is `VERDIGRIS_API_TOKEN` if set (non-empty), otherwise `auth.token` —
  so the secret needn't live in a config file in production.
- If `enabled` is true but no token resolves, `vdg serve` refuses to start.

!!! warning "Live tail + auth"
    The live-tail SSE endpoint is consumed by the browser's `EventSource`, which can't send
    an `Authorization` header. Front it with a query-param token or ingress auth when
    `[auth]` is on.

## Environment overrides

| Variable | Effect |
|---|---|
| `VERDIGRIS_CONFIG` | path to the config file (see resolution order above) |
| `VERDIGRIS_API_TOKEN` | overrides `auth.token` (preferred way to supply the secret) |
| Standard AWS chain (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, IRSA web-identity, …) | resolves S3 credentials for the `s3` backend when they aren't set inline |
| `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT`, `GOOGLE_BUCKET`, `GOOGLE_BASE_URL` | GCS credential file, bucket and endpoint for the `gcs` backend; a `service_account` set in config overrides them, and without one the chain falls back to application-default credentials / workload identity |

## A complete example

```toml
[storage]
backend = "s3"
bucket = "my-company-logs"
region = "us-east-1"

[query]
cores = 8

[routing]
error = "hot"
warn  = "warm"
info  = "warm"
debug = "cold"

[lifecycle]
hot_to_warm_days  = 3
warm_to_cold_days = 30
expire_days       = 400

[auth]
enabled = true
# token supplied via VERDIGRIS_API_TOKEN, not here
```

On EKS you normally don't hand-write this: the Helm chart renders `verdigris.toml` from its
`storage.*`, `query.*`, `routing.*`, and `lifecycle.*` values. See [Install](install.md).

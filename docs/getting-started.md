# Quickstart

Try the console with sample logs, run the SQL engine on your machine, or [deploy to EKS](#1-install-into-your-cluster). Both local options work without an AWS account.

## Evaluate locally

Start in a fresh checkout of the [Verdigris repository](https://github.com/explise/verdigris). Run the commands from the repository root.

=== "Console demo"

    With Node.js 20 and npm installed, start the web app.

    ```bash
    npm --prefix web ci
    npm --prefix web run dev
    ```

    Open the local URL printed by Vite. Look for **Demo data** in the navigation. The explorer uses sample events and simulated costs.

=== "Local SQL engine"

    You'll need Node.js 20, npm and a Rust toolchain. The first build compiles DataFusion and needs additional disk space. With the default configuration, Verdigris writes Parquet files under `./data`.

    ```bash
    npm --prefix web ci
    npm --prefix web run build
    cargo run -p vdg --features serve -- ingest --table logs --generate 2000
    cargo run -p vdg --features serve -- serve --table logs --frontend web/dist
    ```

    Open [the local console](http://localhost:8080). The ingest command generates one batch. Use Ctrl+C to stop the server.

=== "Helm"

    To evaluate the chart on a Kubernetes cluster, [build the image](install.md#build-push-the-image) and set the registry name. This deployment uses a single pod and a local volume.

    ```bash
    helm install vdg deploy/helm/verdigris \
      --set image.repository=<registry>/verdigris --set image.tag=0.0.1
    kubectl port-forward svc/vdg-verdigris 8080:8080
    ```

    Open [the local console](http://localhost:8080) to inspect the seeded logs.

### Investigate the sample logs

1. In **Logs**, choose **Examples → Errors** and run the query.
2. Open a message to inspect its attributes, trace ID and raw event.
3. Choose **Examples → Errors by service** to see the counts in a SQL results table.

The console demo supports the built-in SQL example. Use the local SQL engine for custom queries.

## Deploy to EKS

You’ll need an EKS cluster, an S3 bucket, a container image and an IAM role for the service account. See the [installation guide](install.md) for the exact permissions.

### 1. Install into your cluster

Point the chart at your bucket and attach an IRSA role:

```bash
helm install vdg deploy/helm/verdigris \
  --set image.repository=<registry>/verdigris --set image.tag=0.0.1 \
  --set storage.backend=s3 \
  --set storage.s3.bucket=my-company-logs \
  --set storage.s3.region=us-east-1 \
  --set replicaCount=3 \
  --set-string serviceAccount.annotations."eks\.amazonaws\.com/role-arn"=arn:aws:iam::<acct>:role/verdigris-s3
```

The chart splits a single-writer **ingest** tier from a freely-scaled **query** tier, and — on
an `s3` install — auto-applies the S3 lifecycle policy that ages logs hot → warm → cold. See
[Install on EKS](install.md) for IAM, MinIO, and every value you can set.

### 2. Point your log pipeline at it

Verdigris ingests what your apps already emit — you don't change how they log. Turn on the
bundled Vector DaemonSet that tails every pod's stdout/stderr:

```bash
helm upgrade vdg deploy/helm/verdigris --reuse-values --set vector.enabled=true
```

Already running Vector, Fluent Bit, or an OpenTelemetry Collector? Just add Verdigris as a
sink — `POST /v1/ingest` for NDJSON, `POST /v1/otlp/logs` for native OTLP. See
[Sending logs](sending-logs.md).

### 3. Query in place

Reach the UI/API through your ingress (or a quick port-forward):

```bash
kubectl port-forward svc/vdg-verdigris 8080:8080
# UI + API at http://localhost:8080
```

The query bar takes **either** a concise search DSL **or** raw SQL — Verdigris detects which
and compiles the DSL to SQL. Try the DSL:

```text
service:auth status>=500 | last 1h
```

…or raw SQL against the same table:

```sql
SELECT level, service, count(*)
FROM logs
GROUP BY level, service
ORDER BY 3 DESC
```

Both read Parquet **in place** from your bucket. Restore archived objects before querying them.
Records are routed by severity to hot/warm/cold prefixes at write time, and queries scan only
the files the manifest lists. See [Querying](querying.md) for the full surface and
[Cost & tiering](cost.md) for how the cold-scan estimator keeps queries cheap.

## Where to next

<div class="grid cards" markdown>

- :material-kubernetes: **[Install on EKS](install.md)** — IAM/IRSA, the ingest/query split,
  lifecycle auto-apply, and every chart value.
- :material-upload-network: **[Sending logs](sending-logs.md)** — Vector, Fluent Bit, and
  native OTLP/HTTP.
- :material-database-search: **[Querying](querying.md)** — the search DSL, SQL, Arrow vs JSON,
  and the live tail.
- :material-cash-multiple: **[Cost & tiering](cost.md)** — storage, the compute dial, and the
  cold-scan cost estimator.

</div>

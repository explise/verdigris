#!/usr/bin/env bash
# Run #21 against a fresh, disk-backed MinIO volume using the release binaries.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
: "${VDG_IMAGE:?set VDG_IMAGE to the release benchmark image}"
: "${LOADGEN:?set LOADGEN to the absolute release loadgen binary path}"
vdg_cpus=${VDG_CPUS:-8}
minio_cpus=${MINIO_CPUS:-4}
if [[ ! "$vdg_cpus" =~ ^[1-9][0-9]*$ || ! "$minio_cpus" =~ ^[1-9][0-9]*$ ]]; then
  echo 'CPU limits must be positive integers' >&2
  exit 2
fi
if [[ "${REQUIRE_REFERENCE_PROFILE:-0}" == 1 ]]; then
  if [[ "$vdg_cpus" != 8 || "$minio_cpus" != 4 ]] || (( $(nproc) < 14 )); then
    echo "reference profile requires 8 Verdigris CPUs, 4 MinIO CPUs and at least 2 host CPUs for the driver" >&2
    exit 2
  fi
fi
query_cores=$(( vdg_cpus < 4 ? vdg_cpus : 4 ))
out=$(realpath -m "${OUT:-$(mktemp -d)}")
mkdir -p "$out"
minio_image=cgr.dev/chainguard/minio@sha256:634c989a2f1029162fc2676c263caa181213b9410449968532f750a6fb77532d
mc=cgr.dev/chainguard/minio-client@sha256:36ac7ab6d181f259ab62defe0bb55ad1dbf89b152f0b8f49b1c63049374d812f
busybox=busybox:1.37@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec
nonce="vdg-sustained-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')"
net=
vol=
minio=
vdg=
stop_put_trace() { docker rm -f "$nonce-trace" >/dev/null 2>&1 || true; }
cleanup() {
  stop_put_trace
  if [[ -n "$vdg" ]]; then
    docker inspect --format 'OOMKilled={{.State.OOMKilled}} restarts={{.RestartCount}}' "$vdg" > "$out/vdg-state.txt" || true
    docker logs "$vdg" > "$out/vdg.log" 2>&1 || true
    docker rm -f "$vdg" >/dev/null || true
  fi
  if [[ -n "$minio" ]]; then
    docker inspect --format 'OOMKilled={{.State.OOMKilled}} restarts={{.RestartCount}}' "$minio" > "$out/minio-state.txt" || true
    docker logs "$minio" > "$out/minio.log" 2>&1 || true
    docker rm -f "$minio" >/dev/null || true
  fi
  if [[ -n "$vol" ]]; then docker volume rm "$vol" >/dev/null || true; fi
  if [[ -n "$net" ]]; then docker network rm "$net" >/dev/null || true; fi
}
trap cleanup EXIT
net=$(docker network create "$nonce")
vol=$(docker volume create "$nonce")
docker run --rm -v "$vol:/data" "$busybox" chown 65532:65532 /data
minio=$(docker run -d --network "$net" --network-alias minio \
  --cpus="$minio_cpus" --memory=2g -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
  -e MINIO_UPDATE=off -v "$vol:/data" "$minio_image" server /data)
mc_run() {
  docker run --rm -i --network "$net" \
    -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 "$mc" "$@"
}
for attempt in {1..30}; do
  if mc_run mb --ignore-existing local/verdigris; then break; fi
  if [[ "$attempt" == 30 ]]; then exit 1; fi
  sleep 1
done
# Check writes before generating the corpus. MinIO can serve reads below its
# minimum free-drive threshold while every upload is rejected.
printf 'fixture preflight\n' | mc_run pipe local/verdigris/_benchmark_probe
mc_run rm local/verdigris/_benchmark_probe
project_put_trace() {
  python3 -u -c '
import json
import sys

def events():
    lines = []
    length = 0
    for line in sys.stdin:
        if line.startswith("{"):
            lines = []
            length = 0
        elif not lines:
            continue
        length += len(line)
        if length > 65536:
            lines = []
            continue
        lines.append(line)
        if line.rstrip() == "}" or len(lines) == 1 and line.rstrip().endswith("}"):
            try:
                value = json.loads("".join(lines))
            except ValueError:
                value = None
            lines = []
            if isinstance(value, dict):
                yield value

for index, value in enumerate(events()):
    if index >= 100000:
        continue
    record = value.get("trace", value)
    if not isinstance(record, dict):
        continue
    operation = record.get("api") or record.get("funcname") or ""
    duration = record.get("duration")
    path = record.get("path")
    if operation.rsplit(".", 1)[-1] in ("PutObject", "PutObject-fm") and isinstance(path, str) and type(duration) is int:
        print(json.dumps({k: record.get(k) for k in ("time", "path", "duration", "statusCode")}))
'
}
start_put_trace() {
# Scope server tracing to the measurement window. Never use verbose output.
docker run -d --name "$nonce-trace" --network "$net" --log-driver json-file --log-opt max-size=8m --log-opt max-file=4 \
  -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 "$mc" \
  --json admin trace local >/dev/null
  docker logs -f "$nonce-trace" 2>&1 | project_put_trace > "$out/minio-put-trace.jsonl" &
  trace_pid=$!

# Prove the pinned client is receiving the PUT stream before starting timed load.
for attempt in {1..10}; do
  printf 'trace fixture preflight\n' > "$out/_trace_probe"
  docker run --rm --network "$net" \
    --mount "type=bind,src=$out/_trace_probe,dst=/trace-probe,readonly" \
    -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 "$mc" \
    cp /trace-probe local/verdigris/_trace_probe >/dev/null
  if grep -F _trace_probe "$out/minio-put-trace.jsonl" >/dev/null; then break; fi
  if [[ "$attempt" == 10 ]]; then
    echo 'No MinIO trace event arrived for the fixture PUT.' >&2
    docker inspect --format '{{.State.Status}} exit={{.State.ExitCode}}' "$nonce-trace" >&2
    docker logs --tail 30 "$nonce-trace" 2>&1 | grep -E '"(api|path|duration|statusCode)"' >&2 || true; exit 1; fi
  sleep 1
done
mc_run rm local/verdigris/_trace_probe >/dev/null
rm -f "$out/_trace_probe"
}
if [[ ${VDG_TRACE_FIXTURE_ONLY:-0} == 1 ]]; then
  start_put_trace
  echo 'MinIO stream captured the trace fixture PUT.'
  exit 0
fi
sed "s/^cores = .*/cores = $query_cores/" bench/config/loadtest.toml > "$out/config.toml"
if [[ "${PROFILE_INGEST_PHASES:-0}" == 1 ]]; then
  sed -i '/^\[ingest\]$/a profile_phases = true' "$out/config.toml"
fi
chmod 644 "$out/config.toml"
start_vdg() {
  vdg=$(docker run -d --pull never --network "$net" --cpus="$vdg_cpus" --memory=4g -p 127.0.0.1::8080 \
    -e VERDIGRIS_CONFIG=/app/config/bench.toml -e TOKIO_WORKER_THREADS="$vdg_cpus" -e VDG_BENCH_ISOLATE_S3_IO="${VDG_BENCH_ISOLATE_S3_IO:-0}" -e RUST_LOG=warn,object_store::client::retry=info \
    --mount "type=bind,src=$out/config.toml,dst=/app/config/bench.toml,readonly" \
    "$VDG_IMAGE" serve --port 8080 --table logs --role all)
}
wait_ready() {
  port=$(docker port "$vdg" 8080/tcp | awk -F: '{print $NF}')
  url="http://127.0.0.1:$port"
  for attempt in {1..60}; do
    if curl -fsS --max-time 1 "$url/healthz" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  return 1
}
corpus_args=()
if [[ -n "${CORPUS_START_MS:-}" ]]; then
  corpus_args+=(--corpus-start-ms="$CORPUS_START_MS")
fi
start_vdg
wait_ready
if [[ -n "${PRELOAD_COMPACT_MIB:-}" ]]; then
  [[ "$PRELOAD_COMPACT_MIB" =~ ^[0-9]+$ && "${VDG_BENCH_PRELOAD_ROWS:-}" =~ ^[1-9][0-9]*$ ]]
  [[ "${VDG_BENCH_ALLOW_PRELOAD:-0}" == 1 ]]
  docker stop "$vdg" >/dev/null
  docker rm "$vdg" >/dev/null
  vdg=
  cp "$out/config.toml" "$out/measured-config.toml"
  sed -i '/^\[compaction\]/,$s/^enabled = true$/enabled = false/' "$out/config.toml"
  start_vdg
  wait_ready
  VDG_BENCH_PRELOAD_ONLY=1 "$LOADGEN" --url "$url" --table logs "${corpus_args[@]}" \
    --sustain-rows-per-sec "${ROWS_PER_S:-220000}" --duration-secs "${DURATION_SECS:-600}" \
    --batch-rows "${BATCH_ROWS:-10000}" --out "$out/preload.json" > "$out/preload.log" 2>&1
  if [[ "$PRELOAD_COMPACT_MIB" != 0 ]]; then
    timeout 300 docker exec "$vdg" vdg compact --table logs --target-mb "$PRELOAD_COMPACT_MIB" \
      > "$out/preload-compaction.txt"
  fi
  docker exec "$vdg" vdg manifest --table logs > "$out/preload-manifest.txt"
  curl -fsS --max-time 10 "$url/v1/storage/tiers" > "$out/preload-storage.json"
  docker stop "$vdg" >/dev/null
  docker rm "$vdg" >/dev/null
  vdg=
  mv "$out/measured-config.toml" "$out/config.toml"
  start_vdg
  wait_ready
  unset VDG_BENCH_PRELOAD_ROWS
fi
{
  echo "source_commit=$(git rev-parse HEAD)"
  echo "vdg_image=$(docker image inspect "$VDG_IMAGE" --format '{{.Id}}')"
  echo "minio_image=$minio_image"
  echo "budget=vdg ${vdg_cpus} CPU / 4 GiB, disk-backed MinIO ${minio_cpus} CPU / 2 GiB"
  echo "driver=shared host"
  uname -srm
  lscpu
} > "$out/machine.txt"
capture_phases() {
  curl -fsS --max-time 5 "$url/metrics" > "$out/phases-$1.prom"
}
if [[ "${PROFILE_INGEST_PHASES:-0}" == 1 ]]; then
  capture_phases initial
fi
start_put_trace
"$LOADGEN" --url "$url" --table logs "${corpus_args[@]}" --sustain-rows-per-sec "${ROWS_PER_S:-220000}" \
  --duration-secs "${DURATION_SECS:-600}" --batch-rows "${BATCH_ROWS:-10000}" \
  --concurrency "${LOADGEN_CONCURRENCY:-16}" --out "$out/run.json" > "$out/loadgen.log" 2>&1 &
load_pid=$!
vdg_pid=$(docker inspect --format '{{.State.Pid}}' "$vdg")
minio_pid=$(docker inspect --format '{{.State.Pid}}' "$minio")
(
  vdg_cgroup=$(sed -n 's/^0:://p' "/proc/$vdg_pid/cgroup")
  minio_cgroup=$(sed -n 's/^0:://p' "/proc/$minio_pid/cgroup")
  while kill -0 "$load_pid" 2>/dev/null; do
    printf 'sample %s\n' "$(date +%s%3N)"
    for name in vdg minio; do
      case "$name" in
        vdg) container_cgroup="$vdg_cgroup" ;;
        minio) container_cgroup="$minio_cgroup" ;;
      esac
      if [[ -n "$container_cgroup" ]]; then
        for stat in cpu.stat io.stat io.pressure; do
          file="/sys/fs/cgroup${container_cgroup}/$stat"
          if [[ -r "$file" ]]; then sed "s/^/$name $stat /" "$file"; fi
        done
      fi
    done
    for stat in cpu io; do
      file="/proc/pressure/$stat"
      if [[ -r "$file" ]]; then sed "s/^/host $stat /" "$file"; fi
    done
    sleep 1
  done
) > "$out/pressure.txt" &
pressure_pid=$!
(
  while kill -0 "$load_pid" 2>/dev/null; do
    printf 'sample %s\n' "$(date +%s%3N)"
    if command -v ss >/dev/null && command -v nsenter >/dev/null; then
      sudo -n nsenter -t "$vdg_pid" -n ss -tin '( dport = :9000 )' || true
    fi
    sleep 1
  done
) > "$out/client-tcp.txt" 2>&1 &
tcp_sampler_pid=$!

while kill -0 "$load_pid" 2>/dev/null; do
  if [[ "${PROFILE_INGEST_PHASES:-0}" == 1 ]]; then
    capture_phases "$(date -u +%s)" || true
  fi
  date -u +%FT%TZ >> "$out/containers.txt"
  docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' "$vdg" "$minio" \
    >> "$out/containers.txt" || true
  sleep 10
done
wait "$load_pid"
wait "$pressure_pid"
wait "$tcp_sampler_pid"
docker stop -t 1 "$nonce-trace" >/dev/null || true
wait "$trace_pid" || true
stop_put_trace

if [[ "${PROFILE_INGEST_PHASES:-0}" == 1 ]]; then
  capture_phases final
  grep -qE '^verdigris_ingest_phase_observations_total\{phase="manifest_cas"\} [1-9][0-9]*$' "$out/phases-final.prom"
fi
snapshot_args=()
if [[ "${VDG_BENCH_ALLOW_PRELOAD:-0}" == 1 ]]; then
  snapshot_args+=(--allow-preload)
fi
python3 -B bench/loadgen/check-sustained.py snapshot --url "$url" --table logs "${snapshot_args[@]}" --out "$out/before.json"
docker kill --signal KILL "$vdg" >/dev/null
docker start "$vdg" >/dev/null
wait_ready
python3 -B bench/loadgen/check-sustained.py snapshot --url "$url" --table logs "${snapshot_args[@]}" --out "$out/after.json"
python3 -B bench/loadgen/check-sustained.py verify --run "$out/run.json" --before "$out/before.json" \
  --after "$out/after.json" --out "$out/recovery.json"

python3 - "$out" <<'TRACE_COVERAGE'
import json
import pathlib
import re
import sys

root = pathlib.Path(sys.argv[1])
with (root / "minio-put-trace.jsonl").open() as trace:
    records = [json.loads(line) for line in trace]
manifest = [event for event in records if event["path"].endswith("/_metadata/manifest.json")]
phases = (root / "phases-final.prom").read_text()
commit_puts = int(re.search(
    r'^verdigris_ingest_phase_observations_total\{phase="manifest_put"\} (\d+)$',
    phases, re.MULTILINE,
)[1])
print(f"traced manifest PUTs={len(manifest)}, recorded foreground manifest PUTs={commit_puts}")
assert any(event["path"].endswith("/_trace_probe") for event in records), "trace beginning was lost"
assert commit_puts > 0 and len(manifest) >= commit_puts, "trace does not cover foreground commit count"
TRACE_COVERAGE

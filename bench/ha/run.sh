#!/usr/bin/env bash
# Fresh, ephemeral Docker fixtures for a three-process MinIO admission/commit test.
set -euo pipefail
: "${VDG_IMAGE:?release image required}" "${OUT:?result directory required}"
mkdir -p "$OUT"
OUT=$(realpath "$OUT")
export OUT
minio_image=cgr.dev/chainguard/minio@sha256:634c989a2f1029162fc2676c263caa181213b9410449968532f750a6fb77532d
mc=cgr.dev/chainguard/minio-client@sha256:36ac7ab6d181f259ab62defe0bb55ad1dbf89b152f0b8f49b1c63049374d812f
busybox=busybox:1.37@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec
fixture=$(python3 -c 'from uuid import uuid4; print("vdg-19-"+uuid4().hex[:10])')
servers=()
net=
vol=
minio=
proxy=
cleanup() {
  for id in "${servers[@]}"; do
    docker logs "$id" > "$OUT/$id.log" 2>&1 || true
    docker rm -f "$id" >/dev/null || true
  done
  if [[ -n "$proxy" ]]; then kill "$proxy" || true; fi
  if [[ -n "$minio" ]]; then docker rm -f "$minio" >/dev/null || true; fi
  if [[ -n "$vol" ]]; then docker volume rm "$vol" >/dev/null || true; fi
  if [[ -n "$net" ]]; then docker network rm "$net" >/dev/null || true; fi
}
trap cleanup EXIT
net=$(docker network create "$fixture")
gateway=$(docker network inspect "$net" -f '{{(index .IPAM.Config 0).Gateway}}')
vol=$(docker volume create "$fixture")
docker run --rm -v "$vol:/data" "$busybox" chown 65532:65532 /data
minio=$(docker run -d --network "$net" --network-alias minio --cpus=1 --memory=1g -p 127.0.0.1::9000 \
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin -e MINIO_UPDATE=off -v "$vol:/data" "$minio_image" server /data)
for attempt in {1..45}; do
  if docker run --rm --network "$net" -e MC_HOST_test=http://minioadmin:minioadmin@minio:9000 "$mc" mb --ignore-existing test/verdigris; then break; fi
  if [[ "$attempt" == 45 ]]; then exit 1; fi
  sleep 1
done
minio_port=$(docker port "$minio" 9000/tcp | awk -F: '{print $NF}')
node bench/ha/proxy.cjs "$gateway" "$minio_port" "$OUT" > "$OUT/proxy.log" 2>&1 &
proxy=$!
for attempt in {1..50}; do [[ -s "$OUT/proxy-port" ]] && break; sleep .1; done
proxy_port=$(cat "$OUT/proxy-port")
for writer in 0 1 2; do
  config="$OUT/config-$writer.toml"
  sed -e 's/^cores = .*/cores = 1/' -e '/^\[ingest\]$/a profile_phases = true' \
    -e '/^\[compaction\]/,$s/^enabled = true$/enabled = false/' bench/config/loadtest.toml > "$config"
  if [[ "$writer" == 0 ]]; then sed -i "s|minio:9000|$gateway:$proxy_port|" "$config"; fi
  chmod 644 "$config"
  id=$(docker run -d --network "$net" --cpus=1 --memory=2g -p 127.0.0.1::8080 \
    -e VERDIGRIS_CONFIG=/app/config/bench.toml -e TOKIO_WORKER_THREADS=1 -e RUST_LOG=warn \
    --mount "type=bind,src=$config,dst=/app/config/bench.toml,readonly" "$VDG_IMAGE" serve --port 8080 --table logs --role all)
  servers+=("$id")
done
git rev-parse HEAD > "$OUT/commit.txt"
python3 -B bench/ha/failover.py "$OUT" "${servers[@]}"

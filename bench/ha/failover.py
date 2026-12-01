"""Kill one of three actual writers between its data PUT and manifest CAS."""
import concurrent.futures
import http.client
import json
import random
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

ROWS = 1000
BATCHES = 100
SEED = 19
STOP_BATCH = random.Random(SEED).randrange(4, 12)


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def http(port, path, body=None, content_type="application/json"):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=45)
    try:
        conn.request("GET" if body is None else "POST", path, body, {"Content-Type": content_type})
        reply = conn.getresponse()
        raw = reply.read()
        if reply.status != 200:
            raise ValueError(f"{path} returned {reply.status}: {raw[:250]}")
        return raw
    finally:
        conn.close()


def wait_ready(container):
    port = int(docker("port", container, "8080/tcp").split(":")[-1])
    for _ in range(60):
        try:
            http(port, "/healthz")
            return port
        except (OSError, http.client.HTTPException, ValueError):
            time.sleep(.5)
    raise RuntimeError(f"writer {container[:12]} failed readiness")


def query(port, sql):
    return json.loads(http(port, "/v1/query", json.dumps({"sql": sql, "histogram": False})))["rows"]


def counters(port):
    metrics = http(port, "/metrics").decode()
    def get(name):
        match = re.search("^" + re.escape(name) + r" (\d+)$", metrics, re.M)
        if not match:
            raise RuntimeError(f"missing {name}")
        return int(match[1])
    return {"cas_attempts": get('verdigris_ingest_phase_observations_total{phase="manifest_cas"}'),
            "cas_conflicts": get("verdigris_ingest_manifest_cas_conflicts_total"),
            "data_puts": get('verdigris_ingest_phase_observations_total{phase="object_put"}')}


def service(writer, batch):
    return f"w{writer}-b{batch:03}"


def row_id(writer, batch, offset):
    return f"{service(writer, batch)}-{offset:04}"


def main():
    directory = Path(sys.argv[1])
    containers = sys.argv[2:]
    assert len(containers) == 3
    ports = [wait_ready(c) for c in containers]
    epoch = int(time.time() * 1000) - 120_000
    started = time.monotonic()
    start = threading.Barrier(4, timeout=45)
    down = threading.Event()
    resumed = threading.Event()
    survivors = [threading.Event() for _ in ports]
    down_counts = [0, 0, 0]
    outcomes = [[] for _ in ports]

    def submit(writer, batch, replay=False):
        data = b"".join((json.dumps({
            "ts_millis": epoch + batch * ROWS + i, "level": "INFO", "service": service(writer, batch),
            "message": "writer contention", "trace_id": row_id(writer, batch, i),
        }, separators=(",", ":")) + "\n").encode() for i in range(ROWS))
        offset = time.monotonic() - started
        record = {"batch": batch, "start_s": offset, "replay": replay}
        try:
            parsed = json.loads(http(ports[writer], "/v1/ingest", data, "application/x-ndjson"))
            assert parsed["ingested"] == ROWS, parsed
            record["ack_rows"] = parsed["ingested"]
        except (OSError, http.client.HTTPException) as error:
            record["ambiguous"] = type(error).__name__
            if writer != 0 or batch != STOP_BATCH or replay:
                raise
        finally:
            record["end_s"] = time.monotonic() - started
            outcomes[writer].append(record)
        return record

    def write(writer):
        start.wait()
        for batch in range(BATCHES):
            # Bound survivor lead if the proxy or victim starts unusually slowly.
            if writer and batch == 30 and not down.wait(45):
                raise TimeoutError("victim did not reach its kill point")
            if writer == 0 and batch == STOP_BATCH:
                (directory / "arm").touch()
            during = down.is_set() and not resumed.is_set()
            result = submit(writer, batch)
            if writer == 0 and batch == STOP_BATCH:
                assert "ambiguous" in result, result
                if not resumed.wait(60):
                    raise TimeoutError("victim restart timed out")
                assert submit(writer, batch, replay=True)["ack_rows"] == ROWS
                # Also replay a known ACK; it must leave the logical row set unchanged.
                assert submit(writer, 0, replay=True)["ack_rows"] == ROWS
            elif writer and during and not resumed.is_set():
                down_counts[writer] += 1
                if down_counts[writer] == 3:
                    survivors[writer].set()

    def json_file(name, obj):
        (directory / name).write_text(json.dumps(obj, indent=2))

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            writers = [pool.submit(write, i) for i in range(3)]
            start.wait()
            for _ in range(600):
                if (directory / "hit").exists():
                    break
                for future in writers:
                    if future.done():
                        future.result()
                time.sleep(.05)
            hit = json.loads((directory / "hit").read_text())
            assert hit["conditional"], hit
            before_kill = counters(ports[0])
            assert before_kill["data_puts"] == STOP_BATCH + 1, before_kill
            docker("kill", "--signal=KILL", containers[0])
            dead = json.loads(docker("inspect", "-f", "{{json .State}}", containers[0]))
            assert dead["ExitCode"] == 137 and not dead["OOMKilled"], dead
            down.set()
            if not all(survivors[i].wait(30) for i in (1, 2)):
                raise RuntimeError("both survivors must ACK new batches while the victim is down")
            inside = query(ports[1], f"SELECT COUNT(*) AS n FROM logs WHERE service = '{service(0, STOP_BATCH)}'")
            assert inside == [{"n": 0}], inside
            (directory / "arm").unlink()
            docker("start", containers[0])
            ports[0] = wait_ready(containers[0])
            resumed.set()
            for future in writers:
                future.result()
        measured = time.monotonic() - started
        observed = [before_kill] + [counters(port) for port in ports]
        # Restart the independent observer so reconciliation reads persisted state.
        docker("restart", containers[2])
        ports[2] = wait_ready(containers[2])
        for w in range(3):
            rows = query(ports[2], f"SELECT trace_id FROM logs WHERE service LIKE 'w{w}-%' ORDER BY trace_id LIMIT 100001")
            expected = [row_id(w, b, i) for b in range(BATCHES) for i in range(ROWS)]
            assert [r["trace_id"] for r in rows] == expected, f"row identity mismatch for writer {w}"
        assert query(ports[2], "SELECT COUNT(*) AS n FROM logs") == [{"n": 300000}]
        conflicts = sum(c["cas_conflicts"] for c in observed)
        attempts = sum(c["cas_attempts"] for c in observed)
        summary = {"passed": True, "seed": SEED, "victim_batch": STOP_BATCH,
                   "durable_unique_rows": 300000, "acknowledged_unique_batches": 300,
                   "ambiguous_disconnects": 1, "ambiguous_batch_retry_acks": 1,
                   "known_ack_replay_acks": 1, "confirmed_survivor_acks_during_outage": down_counts[1:],
                   "elapsed_load_s": measured, "unique_rows_per_s_including_failover": 300000 / measured,
                   "completed_cas_attempts": attempts, "cas_conflicts": conflicts,
                   "cas_conflicts_per_completed_attempt": conflicts / attempts,
                   "counter_epochs": observed, "victim_exit_code": dead["ExitCode"]}
        json_file("result.json", summary)
        print(json.dumps(summary, indent=2))
    finally:
        resumed.set()
        json_file("ack-ledger.json", outcomes)


if __name__ == "__main__":
    main()

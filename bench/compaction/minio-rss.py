"""Measure the production compact subprocess on the disposable CI MinIO fixture."""
import base64
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile

MIB = 1024 * 1024


def run(args):
    return subprocess.check_output(args, text=True).strip()


def measure(directory):
    table = "compact_bench"
    bucket = "s3://vdg-memory-test"
    endpoint = "http://127.0.0.1:19000"
    aws = ["aws", "--endpoint-url", endpoint, "s3"]
    run([*aws, "mb", bucket])
    cfg = directory / "config.toml"
    cfg.write_text(f'''[storage]
backend = "s3"
bucket = "vdg-memory-test"
region = "us-east-1"
endpoint = "{endpoint}"
allow_http = true

[routing]
info = "hot"
''')
    vdg = [os.environ["VDG_BIN"], "--config", str(cfg)]
    prefix = f"{bucket}/{table}/_metadata"
    src = directory / "batch.ndjson"
    seed = random.Random(32)
    planned_bytes = rows = 0
    while planned_bytes < 1152 * MIB:
        # Bound the seed process independently of the compact process. Random
        # message bytes prevent dictionary compression from shrinking the fixture.
        with src.open("w") as out:
            for i in range(8192):
                msg = base64.b64encode(seed.randbytes(2048)).decode("ascii")
                print(json.dumps(dict(ts_millis=1700000000000 + rows + i, service="bench",
                                      level="INFO", message=msg)), file=out)
        run([*vdg, "ingest", "--table", table, "--from", str(src), "--max-rows", "8192"])
        manifest = json.loads(run([*aws, "cp", f"{prefix}/manifest.json", "-"]))
        new_bytes = sum(f["bytes"] for f in manifest["files"])
        assert new_bytes > planned_bytes
        planned_bytes = new_bytes
        rows += 8192
    print(f"Seeded {rows} rows / {planned_bytes} active Parquet bytes", flush=True)
    for name in ["manifest.json", "trigrams.json"]:
        run([*aws, "cp", f"{prefix}/{name}", str(directory / name)])
    reports = []
    for target in [64, 256, 1024]:
        # Replay the identical immutable inputs in this job's private bucket.
        for name in ["manifest.json", "trigrams.json"]:
            run([*aws, "cp", str(directory / name), f"{prefix}/{name}"])
        rss = directory / "rss.txt"
        run(["/usr/bin/time", "-f", "%M", "-o", str(rss), *vdg, "compact",
             "--table", table, "--target-mb", str(target)])
        active = json.loads(run([*aws, "cp", f"{prefix}/manifest.json", "-"]))["files"]
        assert sum(f["rows"] for f in active) == rows
        largest = max(f["bytes"] for f in active)
        assert largest >= int(target * MIB * 0.70), (target, largest)
        result = dict(target_mib=target, largest_output_bytes=largest, peak_rss_kib=int(rss.read_text()),
                      input_bytes=planned_bytes, rows=rows, active_files=len(active))
        print(json.dumps(result), flush=True)
        reports.append(result)
        Path(sys.argv[1]).write_text(json.dumps(reports, indent=2))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        measure(Path(work))

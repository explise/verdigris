"""Screen recent-search timestamp pruning using the benchmark snapshot's Parquet footers."""
import heapq
import json
import time
import sys
from pathlib import Path

import pyarrow
from pyarrow import compute, fs, parquet

from compare import expected_search, ts_for
from recent_continuation import fixtures

endpoint, manifest_path, row_count = sys.argv[1:]
rows = int(row_count)
manifest = json.loads(Path(manifest_path).read_text())
store = fs.S3FileSystem(
    access_key="minioadmin",
    secret_key="minioadmin",
    endpoint_override=endpoint,
    scheme="http",
    region="us-east-1",
)
_, _, older_matches = fixtures(rows)
expected = {"dense": expected_search(rows), "sparse": older_matches}
cutoffs = {case: values[-1][0] for case, values in expected.items()}
readers = {}
footer_start = time.perf_counter()
groups = []
for file in manifest["files"]:
    key = f"verdigris/{file['path']}"
    source = store.open_input_file(key)
    reader = parquet.ParquetFile(source)
    ts = reader.schema.names.index("ts")
    if reader.schema_arrow.field("ts").type != pyarrow.timestamp("ms"):
        raise ValueError(f"Unexpected fixture timestamp type for {key}")
    if reader.metadata.num_rows != file["rows"]:
        raise ValueError(f"Manifest row count disagrees with footer for {key}")
    for number in range(reader.num_row_groups):
        group = reader.metadata.row_group(number)
        stats = group.column(ts).statistics
        groups.append({
            "file": file["path"],
            "group": number,
            "rows": group.num_rows,
            "max_ts": stats.max_raw if stats and stats.has_min_max else None,
            "compressed_bytes": sum(group.column(i).total_compressed_size for i in range(group.num_columns)),
        })
    readers[file["path"]] = (source, reader)
footer_ms = (time.perf_counter() - footer_start) * 1000

if sum(group["rows"] for group in groups) != rows:
    raise ValueError("Fixture row count disagrees with committed footers")
summary = {}
for case, cutoff in cutoffs.items():
    required = [group for group in groups if group["max_ts"] is None or group["max_ts"] >= cutoff]
    summary[case] = {
        "exact_kth_ts_ms": cutoff,
        "required_groups": len(required),
        "total_groups": len(groups),
        "required_compressed_bytes": sum(group["compressed_bytes"] for group in required),
        "total_compressed_bytes": sum(group["compressed_bytes"] for group in groups),
    }
def search(case):
    """Exercise the stop condition with the fixture's two exact predicates."""
    started = time.perf_counter()
    pending = [
        (-(group["max_ts"] if group["max_ts"] is not None else float("inf")), index)
        for index, group in enumerate(groups)
    ]
    heapq.heapify(pending)
    best = []
    consumed = []
    sparse_upper_ms = ts_for(rows - 1, rows) - 300_000
    while pending:
        unseen_max = -pending[0][0]
        if len(best) >= 200 and unseen_max < best[0][0]:
            break
        _, index = heapq.heappop(pending)
        group = groups[index]
        _, reader = readers[group["file"]]
        table = reader.read_row_group(group["group"], columns=["ts", "level", "service", "message"])
        ts = compute.cast(table["ts"], pyarrow.int64())
        matches = compute.and_(compute.equal(table["level"], "ERROR"), compute.equal(table["service"], "checkout"))
        if case == "sparse":
            matches = compute.and_(
                matches,
                compute.or_(compute.less(ts, sparse_upper_ms), compute.equal(
                    table["message"], "benchmark sparse-fixture sentinel")),
            )
        picked = pyarrow.table({"ts": ts, "message": table["message"]}).filter(matches)
        for value, message in zip(picked["ts"].to_pylist(), picked["message"].to_pylist()):
            item = (value, message)
            if len(best) < 200:
                heapq.heappush(best, item)
            elif value >= best[0][0]:
                if value == best[0][0]:
                    raise ValueError("The simulation requires distinct fixture match timestamps")
                heapq.heapreplace(best, item)
        consumed.append(index)
    result = sorted(best, reverse=True)
    reference = [(row[0], row[4]) for row in expected[case]]
    if result != reference:
        raise ValueError(f"Row-group iterator returned different {case} results")
    return {
        "groups_read": len(consumed),
        "compressed_group_bytes": sum(groups[i]["compressed_bytes"] for i in consumed),
        "elapsed_ms": (time.perf_counter() - started) * 1000,
        "exact": True,
    }

try:
    iterator = {case: search(case) for case in expected}
finally:
    for source, _ in readers.values():
        source.close()

json.dump({"rows": rows, "oracle": summary, "row_groups": groups, "iterator": iterator,
           "footer_ms": footer_ms}, sys.stdout, indent=2)

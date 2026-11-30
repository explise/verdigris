"""Screen recent-search timestamp pruning using the benchmark snapshot's Parquet footers."""
import json
import sys
from pathlib import Path

import pyarrow
from pyarrow import fs, parquet

from compare import expected_search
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
cutoffs = {"dense": expected_search(rows)[-1][0], "sparse": older_matches[-1][0]}
groups = []
for file in manifest["files"]:
    key = f"verdigris/{file['path']}"
    with store.open_input_file(key) as source:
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
json.dump({"rows": rows, "oracle": summary, "row_groups": groups}, sys.stdout, indent=2)

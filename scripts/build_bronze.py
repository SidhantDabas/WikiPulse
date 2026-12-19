import json
import os
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from bronze import SCHEMA, to_bronze_row

SRC = "data/raw_stream_sample.jsonl"
DST = "data/bronze.parquet"

ingest_time = datetime.now(timezone.utc)
rows, rejected = [], 0

with open(SRC, encoding="utf-8") as f:
    for line in f:
        try:
            rows.append(to_bronze_row(json.loads(line), ingest_time))
        except (json.JSONDecodeError, KeyError):
            rejected += 1

table = pa.Table.from_pylist(rows, schema=SCHEMA)
pq.write_table(table, DST, compression="snappy")

print(table.schema)
print("rows:", table.num_rows, "| rejected:", rejected)
for name in table.column_names:
    n = table.column(name).null_count
    if n:
        print(f"{name:<16}{n:>6} nulls ({n / table.num_rows:.1%})")
print(f"size: {os.path.getsize(DST):,} bytes")
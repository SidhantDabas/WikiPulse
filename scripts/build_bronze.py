import json
import os
from datetime import datetime, timezone
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from bronze import SCHEMA, to_bronze_row

SRC = sys.argv[1]
DST = "data/bronze.parquet"

ingest_time = datetime.now(timezone.utc)
rows, canaries, quarantined = [], 0, 0
with open(SRC, encoding="utf-8") as f, open("data/quarantine.jsonl", "w", encoding="utf-8") as q:
    for lineno, line in enumerate(f, start=1):
        try:
            e = json.loads(line)
            if e["meta"].get("domain") == "canary":
                canaries += 1          # known heartbeat, not data
                continue
            rows.append(to_bronze_row(e, ingest_time))
        except (KeyError, TypeError, ValueError) as err:
            q.write(json.dumps({"line": lineno, "error": repr(err), "raw": line.rstrip("\n")}) + "\n")
            quarantined += 1

assert len(rows) + canaries + quarantined == lineno, "rows were lost"
print(f"rows: {len(rows)} | canaries: {canaries} | quarantined: {quarantined} | total lines: {lineno}")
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

import json
import os

import pyarrow as pa
import pyarrow.parquet as pq

SRC = "data/raw_stream_sample.jsonl"


def flatten(e):
    length = e.get("length") or {}
    rev = e.get("revision") or {}
    return {
        "event_id": e["meta"]["id"],
        "event_time": e["meta"]["dt"],
        "domain": e["meta"]["domain"],
        "wiki": e.get("wiki"),
        "type": e.get("type"),
        "namespace": e.get("namespace"),
        "title": e.get("title"),
        "user": e.get("user"),
        "is_bot": e.get("bot"),
        "is_minor": e.get("minor"),
        "comment": e.get("comment"),
        "len_old": length.get("old"),
        "len_new": length.get("new"),
        "rev_old": rev.get("old"),
        "rev_new": rev.get("new"),
    }


rows_a, rows_b = [], []
with open(SRC, encoding="utf-8") as f:
    for line in f:
        e = json.loads(line)
        row = flatten(e)
        rows_a.append(row)
        rows_b.append({**row, "raw_json": line.rstrip("\n")})

pq.write_table(pa.Table.from_pylist(rows_a), "data/bronze_a.parquet", compression="snappy")
pq.write_table(pa.Table.from_pylist(rows_b), "data/bronze_b.parquet", compression="snappy")

raw = os.path.getsize(SRC)
for name in ("bronze_a", "bronze_b"):
    size = os.path.getsize(f"data/{name}.parquet")
    print(f"{name}: {size:,} bytes | {raw / size:.1f}x smaller than raw JSONL")
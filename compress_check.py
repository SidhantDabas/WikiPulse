import gzip
import os
import shutil

SRC = "data/raw_stream_sample.jsonl"
DST = "data/raw_stream_sample.jsonl.gz"

with open(SRC, "rb") as f_in, gzip.open(DST, "wb") as f_out:
    shutil.copyfileobj(f_in, f_out)

raw = os.path.getsize(SRC)
gz = os.path.getsize(DST)
print(f"raw: {raw:,} bytes | gzip: {gz:,} bytes | ratio: {raw / gz:.1f}x")

import gzip
import json

import pyarrow.parquet as pq
import pytest

from scripts.build_bronze import build_bronze


@pytest.mark.parametrize("compressed", [False, True], ids=["jsonl", "jsonl-gz"])
def test_build_bronze_reads_plain_and_gzip_jsonl(tmp_path, compressed):
    event = {
        "meta": {
            "id": "event-1",
            "dt": "2026-12-19T07:06:23.514Z",
            "domain": "en.wikipedia.org",
        },
        "timestamp": 1797663982,
        "wiki": "enwiki",
        "type": "edit",
        "namespace": 0,
        "title": "Example",
    }
    source = tmp_path / ("events.jsonl.gz" if compressed else "events.jsonl")
    opener = gzip.open if compressed else open
    with opener(source, "wt", encoding="utf-8") as f:
        f.write(json.dumps(event) + "\n")

    output = tmp_path / "bronze.parquet"
    quarantine = tmp_path / "quarantine.jsonl"
    table = build_bronze(source, output, quarantine)

    assert table.num_rows == 1
    assert pq.read_table(output)["event_id"].to_pylist() == ["event-1"]
    assert quarantine.read_text(encoding="utf-8") == ""

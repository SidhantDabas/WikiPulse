import gzip
import json
from datetime import datetime, timezone

import pyarrow.parquet as pq

from scripts.build_bronze import build_pageviews_bronze


def test_build_pageviews_bronze_preserves_source_grain_and_quarantines_bad_rows(tmp_path):
    source = tmp_path / "pageviews-20261222-100000.gz"
    with gzip.open(source, "wt", encoding="utf-8") as output:
        output.write(
            "en Page_A 10 0\n"
            "en.m Page_A 5 0\n"
            " Page_B 2 0\n"
            "en Missing_count nope 0\n"
        )

    result = build_pageviews_bronze(
        source,
        output_dir=str(tmp_path / "bronze"),
        quarantine_dir=str(tmp_path / "quarantine"),
        batch_size=2,
    )

    table = pq.read_table(result["output_path"])
    assert result["rows"] == 3
    assert result["missing_domain_code"] == 1
    assert result["quarantined"] == 1
    assert result["input_lines"] == 4
    assert table["domain_code"].to_pylist() == ["en", "en.m", None]
    assert table["page_title"].to_pylist() == ["Page_A", "Page_A", "Page_B"]
    assert table["source_row_number"].to_pylist() == [1, 2, 3]
    expected_hour_end = int(datetime(2026, 12, 22, 10, tzinfo=timezone.utc).timestamp())
    assert str(table.schema.field("hour_end").type) == "timestamp[ms, tz=UTC]"
    assert table["hour_end"].cast("int64").to_pylist() == [expected_hour_end * 1000] * 3
    with open(result["quarantine_path"], encoding="utf-8") as quarantine:
        quarantine_row = json.loads(quarantine.read())
    assert quarantine_row["line"] == 4
    assert quarantine_row["invalid_fields"] == ["view_count"]

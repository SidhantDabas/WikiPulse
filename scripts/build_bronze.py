import gzip
import json
import os
import re
from datetime import datetime, timezone
import sys

import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .bronze import (
        PAGEVIEWS_SCHEMA,
        SCHEMA,
        parse_pageview_line,
        profile_pageviews,
        to_bronze_row,
    )
else:
    from bronze import PAGEVIEWS_SCHEMA, SCHEMA, parse_pageview_line, profile_pageviews, to_bronze_row

DST = "data/bronze.parquet"
QUARANTINE = "data/quarantine.jsonl"
PAGEVIEWS_BRONZE_DIR = "data/bronze/pageviews"
PAGEVIEWS_QUARANTINE_DIR = "data/quarantine/pageviews"


def open_source(src):
    opener = gzip.open if str(src).lower().endswith(".gz") else open
    return opener(src, "rt", encoding="utf-8")


def build_bronze(src, dst=DST, quarantine_path=QUARANTINE):
    ingest_time = datetime.now(timezone.utc)
    rows, canaries, quarantined, total_lines = [], 0, 0, 0
    os.makedirs(os.path.dirname(dst) or ".", exist_ok=True)
    os.makedirs(os.path.dirname(quarantine_path) or ".", exist_ok=True)

    with open_source(src) as f, open(quarantine_path, "w", encoding="utf-8") as q:
        for lineno, line in enumerate(f, start=1):
            total_lines = lineno
            try:
                e = json.loads(line)
                if e["meta"].get("domain") == "canary":
                    canaries += 1
                    continue
                rows.append(to_bronze_row(e, ingest_time))
            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as err:
                q.write(json.dumps({"line": lineno, "error": repr(err), "raw": line.rstrip("\n")}) + "\n")
                quarantined += 1

    assert len(rows) + canaries + quarantined == total_lines, "rows were lost"
    print(f"rows: {len(rows)} | canaries: {canaries} | quarantined: {quarantined} | total lines: {total_lines}")
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    pq.write_table(table, dst, compression="snappy")

    print(table.schema)
    for name in table.column_names:
        n = table.column(name).null_count
        if n:
            print(f"{name:<16}{n:>6} nulls ({n / table.num_rows:.1%})")
    print(f"size: {os.path.getsize(dst):,} bytes")
    return table


def pageviews_hour_end(src):
    filename = os.path.basename(os.fspath(src))
    match = re.fullmatch(r"pageviews-(\d{8})-(\d{2})0000\.gz", filename)
    if not match:
        raise ValueError(f"Expected hourly Pageviews filename, got: {filename}")
    return datetime.strptime("".join(match.groups()), "%Y%m%d%H").replace(tzinfo=timezone.utc)


def build_pageviews_bronze(
    src,
    output_dir=PAGEVIEWS_BRONZE_DIR,
    quarantine_dir=PAGEVIEWS_QUARANTINE_DIR,
    batch_size=50000,
):
    if batch_size < 1:
        raise ValueError("batch_size must be positive")

    hour_end = pageviews_hour_end(src)
    source_file = os.path.basename(os.fspath(src))
    partition = os.path.join(f"date={hour_end:%Y-%m-%d}", f"hour={hour_end:%H}")
    output_folder = os.path.join(output_dir, partition)
    quarantine_folder = os.path.join(quarantine_dir, partition)
    os.makedirs(output_folder, exist_ok=True)
    os.makedirs(quarantine_folder, exist_ok=True)
    output_path = os.path.join(output_folder, "part-00000.parquet")
    quarantine_path = os.path.join(quarantine_folder, "part-00000.jsonl")
    temporary_output = output_path + ".tmp"
    temporary_quarantine = quarantine_path + ".tmp"

    ingest_time = datetime.now(timezone.utc)
    total_lines = valid_rows = quarantined = missing_domain = 0
    batch = []
    try:
        with pq.ParquetWriter(
            temporary_output,
            PAGEVIEWS_SCHEMA,
            compression="snappy",
        ) as writer, open(temporary_quarantine, "w", encoding="utf-8") as q:
            with gzip.open(src, "rt", encoding="utf-8") as source:
                for total_lines, line in enumerate(source, start=1):
                    row, missing, invalid, error = parse_pageview_line(line)
                    if error:
                        q.write(json.dumps({
                            "line": total_lines,
                            "error": error,
                            "invalid_fields": invalid,
                            "raw": line.rstrip("\r\n"),
                        }, ensure_ascii=False) + "\n")
                        quarantined += 1
                        continue

                    if "domain_code" in missing:
                        missing_domain += 1
                    batch.append({
                        **row,
                        "hour_end": hour_end,
                        "ingest_time": ingest_time,
                        "source_file": source_file,
                        "source_row_number": total_lines,
                    })
                    valid_rows += 1

                    if len(batch) >= batch_size:
                        writer.write_table(pa.Table.from_pylist(batch, schema=PAGEVIEWS_SCHEMA))
                        batch.clear()

            if batch:
                writer.write_table(pa.Table.from_pylist(batch, schema=PAGEVIEWS_SCHEMA))

        assert valid_rows + quarantined == total_lines, "rows were lost"
        os.replace(temporary_output, output_path)
        os.replace(temporary_quarantine, quarantine_path)
    except Exception:
        for temporary_path in (temporary_output, temporary_quarantine):
            if os.path.exists(temporary_path):
                os.remove(temporary_path)
        raise

    return {
        "hour_end": hour_end.isoformat(),
        "rows": valid_rows,
        "missing_domain_code": missing_domain,
        "quarantined": quarantined,
        "input_lines": total_lines,
        "output_path": output_path,
        "quarantine_path": quarantine_path,
        "parquet_size_bytes": os.path.getsize(output_path),
    }


if __name__ == "__main__":
    arguments = sys.argv[1:]
    if arguments and arguments[0] == "profile-pageviews":
        if len(arguments) not in (2, 4) or (len(arguments) == 4 and arguments[2] != "--report"):
            raise SystemExit(
                "Usage: python scripts/build_bronze.py profile-pageviews <input.gz> [--report <output.json>]"
            )
        report_path = arguments[3] if len(arguments) == 4 else os.path.splitext(arguments[1])[0] + ".profile.json"
        report = profile_pageviews(arguments[1])
        with open(report_path, "w", encoding="utf-8") as output:
            json.dump(report, output, ensure_ascii=False, indent=2)
        domain_rows = report["domain_row_counts"]
        print(json.dumps({
            "profile_json": report_path,
            "rows": report["rows"],
            "missing_field_counts": report["missing_field_counts"],
            "missing_field_fractions": report["missing_field_fractions"],
            "invalid_value_counts": report["invalid_value_counts"],
            "domain_code_count": len(domain_rows) - int("<missing>" in domain_rows),
            "top_domains": sorted(
                ((domain, count) for domain, count in domain_rows.items() if domain != "<missing>"),
                key=lambda item: item[1],
                reverse=True,
            )[:12],
            "duplicates": report["duplicates_by_domain_and_title"],
            "view_count": {key: value for key, value in report["view_count"].items()
                           if key != "frequency_buckets"},
            "view_count_frequency": report["view_count"]["frequency_buckets"],
            "response_bytes": {key: value for key, value in report["response_bytes"].items()
                               if key != "frequency_buckets"},
            "response_bytes_frequency": report["response_bytes"]["frequency_buckets"],
            "missing_field_examples": report["missing_field_examples"],
            "malformed_examples": report["malformed_examples"],
        }, indent=2))
    elif arguments and arguments[0] == "pageviews":
        if len(arguments) != 2:
            raise SystemExit("Usage: python scripts/build_bronze.py pageviews <input.gz>")
        print(json.dumps(build_pageviews_bronze(arguments[1]), indent=2))
    elif arguments and arguments[0] == "recentchanges" and len(arguments) == 2:
        build_bronze(arguments[1])
    elif len(arguments) == 1:
        build_bronze(arguments[0])
    else:
        raise SystemExit(
            "Usage: python scripts/build_bronze.py [recentchanges] <input.jsonl[.gz]>\n"
            "   or: python scripts/build_bronze.py profile-pageviews <input.gz> [--report <output.json>]\n"
            "   or: python scripts/build_bronze.py pageviews <input.gz>"
        )

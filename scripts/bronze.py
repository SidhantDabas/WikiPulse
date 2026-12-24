from collections import Counter
from datetime import datetime, timezone
import gzip
import json
import os
import sqlite3
import tempfile
import pyarrow as pa

SCHEMA = pa.schema([
    pa.field("event_id", pa.string(), nullable=False),
    pa.field("rc_id", pa.int64(), nullable=True),
    pa.field("event_time", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("published_time", pa.timestamp("ms", tz="UTC"), nullable=False),
    pa.field("ingest_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("domain", pa.string(), nullable=False),
    pa.field("wiki", pa.string(), nullable=False),
    pa.field("type", pa.string(), nullable=False),
    pa.field("namespace", pa.int32(), nullable=False),
    pa.field("title", pa.string(), nullable=False),
    pa.field("user", pa.string()),
    pa.field("is_bot", pa.bool_()),
    pa.field("is_minor", pa.bool_()),
    pa.field("comment", pa.string()),
    pa.field("len_old", pa.int32()),
    pa.field("len_new", pa.int32()),
    pa.field("rev_old", pa.int64()),
    pa.field("rev_new", pa.int64()),
    pa.field("kafka_partition", pa.int32()),
    pa.field("kafka_topic", pa.string()),
    pa.field("kafka_offset", pa.int64()),
    pa.field("log_id", pa.int64()),
    pa.field("log_type", pa.string()),
    pa.field("log_action", pa.string()),
    pa.field("log_params", pa.string()),   # JSON text, only on log events
])


def parse_iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def to_bronze_row(e, ingest_time):
    meta = e["meta"]
    length = e.get("length") or {}
    rev = e.get("revision") or {}
    log_params = e.get("log_params")

    return {
        "rc_id": e.get("id"),
        "log_id": e.get("log_id"),
        "log_type": e.get("log_type"),
        "log_action": e.get("log_action"),
        "log_params": json.dumps(log_params, ensure_ascii=False) if log_params is not None else None,
        "event_id": meta["id"],
        "event_time": datetime.fromtimestamp(e["timestamp"], tz=timezone.utc),
        "published_time": parse_iso(meta["dt"]),
        "ingest_time": ingest_time,
        "domain": meta["domain"],
        "wiki": e["wiki"],
        "type": e["type"],
        "namespace": e["namespace"],
        "title": e["title"],
        "user": e.get("user"),
        "is_bot": e.get("bot"),
        "is_minor": e.get("minor"),
        "comment": e.get("comment"),
        "len_old": length.get("old"),
        "len_new": length.get("new"),
        "rev_old": rev.get("old"),
        "rev_new": rev.get("new"),
        "kafka_partition": meta.get("partition"),
        "kafka_topic": meta.get("topic"),
        "kafka_offset": meta.get("offset"),
    }


PAGEVIEW_FIELDS = ("domain_code", "page_title", "view_count", "response_bytes")

PAGEVIEWS_SCHEMA = pa.schema([
    pa.field("domain_code", pa.string(), nullable=True),
    pa.field("page_title", pa.string(), nullable=False),
    pa.field("view_count", pa.int64(), nullable=False),
    pa.field("response_bytes", pa.int64(), nullable=False),
    pa.field("hour_end", pa.timestamp("s", tz="UTC"), nullable=False),
    pa.field("ingest_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("source_file", pa.string(), nullable=False),
    pa.field("source_row_number", pa.int64(), nullable=False),
])


def _frequency_bucket(value):
    if value == 0:
        return "0"
    if value == 1:
        return "1"
    if value < 10:
        return "2-9"
    lower = 10 ** (len(str(value)) - 1)
    upper = lower * 10 - 1
    return f"{lower:,}-{upper:,}"


def _numeric_profile(values, total, minimum, maximum, buckets):
    return {
        "rows": total,
        "sum": values,
        "min": minimum,
        "max": maximum,
        "mean": values / total if total else None,
        "frequency_buckets": dict(
            sorted(
                buckets.items(),
                key=lambda item: (
                    0 if item[0] == "0" else 1 if item[0] == "1"
                    else int(item[0].split("-", 1)[0].replace(",", ""))
                ),
            )
        ),
    }


def parse_pageview_line(line):
    raw = line.rstrip("\r\n")
    parts = raw.split()
    missing_fields = []

    if len(parts) == 3 and raw[:1].isspace():
        domain, title, views_text, bytes_text = None, parts[0], parts[1], parts[2]
        missing_fields.append("domain_code")
    elif len(parts) == 4:
        domain, title, views_text, bytes_text = parts
    elif len(parts) < 4:
        return None, PAGEVIEW_FIELDS[len(parts):], [], "missing fields"
    else:
        return None, [], [], "expected exactly four whitespace-separated fields"

    invalid_values = []
    try:
        views = int(views_text)
    except ValueError:
        views = None
        invalid_values.append("view_count")
    try:
        response_bytes = int(bytes_text)
    except ValueError:
        response_bytes = None
        invalid_values.append("response_bytes")

    max_int64 = (1 << 63) - 1
    if views is not None and (views < 0 or views > max_int64):
        invalid_values.append("view_count")
    if response_bytes is not None and (response_bytes < 0 or response_bytes > max_int64):
        invalid_values.append("response_bytes")
    if invalid_values:
        return None, missing_fields, invalid_values, "non-integer or out-of-range numeric value"

    return {
        "domain_code": domain,
        "page_title": title,
        "view_count": views,
        "response_bytes": response_bytes,
    }, missing_fields, [], None


def profile_pageviews(path):
    """Profile a full compressed Pageviews dump without retaining its rows in memory."""
    if not str(path).lower().endswith(".gz"):
        raise ValueError("Pageviews input must be a .gz dump")

    line_count = valid_rows = malformed_rows = 0
    missing_fields, invalid_values = Counter(), Counter()
    domain_rows = Counter()
    view_total = byte_total = 0
    min_views = max_views = min_bytes = max_bytes = None
    view_buckets, byte_buckets = Counter(), Counter()
    missing_examples, malformed_examples = [], []

    with tempfile.TemporaryDirectory(prefix="wikipulse_pageviews_profile_") as temp_dir:
        db_path = os.path.join(temp_dir, "pageview_keys.sqlite")
        connection = sqlite3.connect(db_path)
        try:
            connection.execute(
                "CREATE TABLE page_keys (domain TEXT NOT NULL, title TEXT NOT NULL, "
                "occurrences INTEGER NOT NULL DEFAULT 1, PRIMARY KEY (domain, title))"
            )
            insert_batch = []

            def flush_keys():
                if insert_batch:
                    connection.executemany(
                        "INSERT INTO page_keys (domain, title, occurrences) VALUES (?, ?, 1) "
                        "ON CONFLICT(domain, title) DO UPDATE SET occurrences = occurrences + 1",
                        insert_batch,
                    )
                    connection.commit()
                    insert_batch.clear()

            with gzip.open(path, "rt", encoding="utf-8") as source:
                for line_count, line in enumerate(source, start=1):
                    row, missing, invalid, error = parse_pageview_line(line)
                    missing_fields.update(missing)
                    invalid_values.update(invalid)
                    if missing and len(missing_examples) < 5:
                        missing_examples.append({
                            "line": line_count,
                            "fields": missing,
                            "raw": line.rstrip()[:300],
                        })
                    if error:
                        malformed_rows += 1
                        if len(malformed_examples) < 5:
                            malformed_examples.append({
                                "line": line_count,
                                "reason": error,
                                "raw": line.rstrip()[:300],
                            })
                        continue

                    valid_rows += 1
                    domain_rows[row["domain_code"] or "<missing>"] += 1
                    views = row["view_count"]
                    response_bytes = row["response_bytes"]
                    view_total += views
                    byte_total += response_bytes
                    min_views = views if min_views is None else min(min_views, views)
                    max_views = views if max_views is None else max(max_views, views)
                    min_bytes = response_bytes if min_bytes is None else min(min_bytes, response_bytes)
                    max_bytes = response_bytes if max_bytes is None else max(max_bytes, response_bytes)
                    view_buckets[_frequency_bucket(views)] += 1
                    byte_buckets[_frequency_bucket(response_bytes)] += 1
                    insert_batch.append((row["domain_code"] or "", row["page_title"]))
                    if len(insert_batch) >= 5000:
                        flush_keys()

            flush_keys()
            duplicate_keys, duplicate_rows = connection.execute(
                "SELECT COUNT(*), COALESCE(SUM(occurrences - 1), 0) "
                "FROM page_keys WHERE occurrences > 1"
            ).fetchone()
        finally:
            connection.close()

    return {
        "file_name": os.path.basename(path),
        "compressed_size_bytes": os.path.getsize(path),
        "rows": {"total_lines": line_count, "valid": valid_rows, "malformed": malformed_rows},
        "missing_field_counts": dict(sorted(missing_fields.items())),
        "missing_field_fractions": {
            field: count / line_count for field, count in sorted(missing_fields.items())
        } if line_count else {},
        "invalid_value_counts": dict(sorted(invalid_values.items())),
        "invalid_value_fractions": {
            field: count / line_count for field, count in sorted(invalid_values.items())
        } if line_count else {},
        "domain_row_counts": dict(sorted(domain_rows.items())),
        "duplicates_by_domain_and_title": {
            "duplicate_keys": duplicate_keys,
            "extra_rows": duplicate_rows,
            "extra_rows_fraction": duplicate_rows / valid_rows if valid_rows else None,
        },
        "view_count": _numeric_profile(view_total, valid_rows, min_views, max_views, view_buckets),
        "response_bytes": _numeric_profile(byte_total, valid_rows, min_bytes, max_bytes, byte_buckets),
        "missing_field_examples": missing_examples,
        "malformed_examples": malformed_examples,
        "notes": [
            "Duplicate keys are counted within this file by (domain_code, page_title); blank domain codes are treated as null and en/en.m remain distinct.",
            "A missing page row cannot be inferred as zero views from this dump alone.",
            "Frequency buckets are base-10 ranges; rows are not aggregated or normalized.",
        ],
    }

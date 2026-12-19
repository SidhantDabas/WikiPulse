from datetime import datetime, timezone

import pyarrow as pa

SCHEMA = pa.schema([
    pa.field("event_id", pa.string(), nullable=False),
    pa.field("rc_id", pa.int64(), nullable=False),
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
    pa.field("kafka_offset", pa.int64()),
])


def parse_iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def to_bronze_row(e, ingest_time):
    meta = e["meta"]
    length = e.get("length") or {}
    rev = e.get("revision") or {}
    return {
        "event_id": meta["id"],
        "rc_id": e["id"],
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
        "kafka_offset": meta.get("offset"),
    }
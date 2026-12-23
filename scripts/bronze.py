from datetime import datetime, timezone
import json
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
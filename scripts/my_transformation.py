from pyspark import pipelines as dp
from pyspark.sql import functions as F

BASE = "/Volumes/workspace/wikipulse/landing"
SCHEMA = ("meta STRUCT<id:STRING, dt:STRING, domain:STRING>, type STRING, "
          "title STRING, user STRING, bot BOOLEAN, namespace INT")

def raw(folder):
    return (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("pathGlobFilter", "*.gz")
        .load(f"{BASE}/{folder}")
        .select(F.col("value").alias("raw"),
                F.col("_metadata.file_path").alias("source_file")))

# reset.allowed=false: old landing files get deleted, so Bronze is the only copy
KEEP = {"pipelines.reset.allowed": "false"}

@dp.table(table_properties=KEEP)
def bronze_edits():
    return raw("recentchange")

@dp.table(table_properties=KEEP)
def bronze_pageviews():
    return raw("pageviews")

def parsed_edits():
    return (spark.readStream.table("bronze_edits")
        .withColumn("e", F.from_json("raw", SCHEMA)))

@dp.table
def quarantine_edits():
    return parsed_edits().filter("e.meta.id IS NULL").select("raw", "source_file")

@dp.temporary_view()
@dp.expect_or_drop("has_id", "event_id IS NOT NULL")
@dp.expect_or_drop("has_time", "event_ts IS NOT NULL")
@dp.expect_or_drop("not_canary", "coalesce(domain, '') <> 'canary'")
def edits_clean():
    return (parsed_edits()
        .select(F.col("e.meta.id").alias("event_id"),
                F.to_timestamp("e.meta.dt").alias("event_ts"),
                F.col("e.meta.domain").alias("domain"),
                "e.type", "e.title", "e.user", "e.bot", "e.namespace", "source_file"))

# One row per event, however many times an hour is replayed
dp.create_streaming_table("silver_edits")
dp.create_auto_cdc_flow(target="silver_edits", source="edits_clean",
    keys=["event_id"], sequence_by="source_file", stored_as_scd_type=1)

@dp.temporary_view()
@dp.expect_or_drop("has_domain", "domain_code IS NOT NULL")
@dp.expect_or_drop("has_title", "page_title IS NOT NULL")
@dp.expect_or_drop("has_hour", "hour_end IS NOT NULL")
@dp.expect_or_drop("valid_views", "view_count IS NOT NULL AND view_count >= 0")
def pageviews_clean():
    part = lambda i: F.expr(f"try_element_at(split(raw, ' '), {i})")
    return (spark.readStream.table("bronze_pageviews")
        .select(F.expr("nullif(try_element_at(split(raw, ' '), 1), '')").alias("domain_code"),
                part(2).alias("page_title"),
                F.expr("try_cast(try_element_at(split(raw, ' '), 3) AS BIGINT)").alias("view_count"),
                F.expr(r"try_to_timestamp(nullif(regexp_extract(source_file, 'pageviews-([0-9]{8}-[0-9]{2})0000', 1), ''), 'yyyyMMdd-HH')").alias("hour_end"),
                "source_file")
        # keep blank domains here so the expectation rejects and counts them
        .filter("domain_code IN ('en', 'en.m') OR domain_code IS NULL"))

# One row per page, domain and hour
dp.create_streaming_table("silver_pageviews")
dp.create_auto_cdc_flow(target="silver_pageviews", source="pageviews_clean",
    keys=["hour_end", "domain_code", "page_title"], sequence_by="source_file",
    stored_as_scd_type=1)

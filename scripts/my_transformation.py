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

@dp.table
def bronze_edits():
    return raw("recentchange")

@dp.table
def bronze_pageviews():
    return raw("pageviews")

def parsed_edits():
    return (spark.readStream.table("bronze_edits")
        .withColumn("e", F.from_json("raw", SCHEMA)))

@dp.table
def quarantine_edits():
    return parsed_edits().filter("e.meta.id IS NULL").select("raw", "source_file")

@dp.table
@dp.expect_or_drop("has_id", "event_id IS NOT NULL")
@dp.expect_or_drop("not_canary", "coalesce(domain, '') <> 'canary'")
def silver_edits():
    return (parsed_edits()
        .select(F.col("e.meta.id").alias("event_id"),
                F.to_timestamp("e.meta.dt").alias("event_ts"),
                F.col("e.meta.domain").alias("domain"),
                "e.type", "e.title", "e.user", "e.bot", "e.namespace", "source_file")
        .withWatermark("event_ts", "7 days")
        .dropDuplicatesWithinWatermark(["event_id"]))

@dp.table
@dp.expect_or_drop("valid_views", "view_count IS NOT NULL")
@dp.expect_or_drop("has_title", "page_title IS NOT NULL")
def silver_pageviews():
    part = lambda i: F.expr(f"try_element_at(split(raw, ' '), {i})")
    return (spark.readStream.table("bronze_pageviews")
        .select(part(1).alias("domain_code"),
                part(2).alias("page_title"),
                F.expr("try_cast(try_element_at(split(raw, ' '), 3) AS BIGINT)").alias("view_count"),
                F.to_timestamp(F.regexp_extract("source_file", r"pageviews-(\d{8}-\d{2})0000", 1),
                               "yyyyMMdd-HH").alias("hour_end"))
        .filter("domain_code IN ('en', 'en.m')"))
# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F
base = "/Volumes/workspace/wikipulse"

def load_raw(folder, table):
    (spark.readStream.format("cloudFiles")
      .option("cloudFiles.format", "text")
      .option("pathGlobFilter", "*.gz")
      .load(f"{base}/landing/{folder}")
      .select(F.col("value").alias("raw"),
              F.col("_metadata.file_path").alias("source_file"),
              F.current_timestamp().alias("ingested_at"))
      .writeStream
      .option("checkpointLocation", f"{base}/checkpoints/{table}")
      .trigger(availableNow=True)
      .toTable(f"workspace.wikipulse.{table}")
      .awaitTermination())
    print(table, spark.table(f"workspace.wikipulse.{table}").count())

# COMMAND ----------

load_raw("recentchange", "bronze_raw")
load_raw("pageviews", "bronze_pageviews_raw")

# COMMAND ----------

schema = "meta STRUCT<id:STRING, dt:STRING, domain:STRING>, id BIGINT, type STRING, title STRING, user STRING, bot BOOLEAN, namespace INT"
parsed = spark.table("workspace.wikipulse.bronze_raw").withColumn("e", F.from_json("raw", schema))

valid = parsed.filter("e.meta.id IS NOT NULL")
real = valid.filter("coalesce(e.meta.domain, '') <> 'canary'")
silver = (real.select("e.*", "source_file")
              .withColumn("event_id", F.col("meta.id"))
              .dropDuplicates(["event_id"]))
silver.write.mode("overwrite").saveAsTable("workspace.wikipulse.silver_events")

total, v, r, s = parsed.count(), valid.count(), real.count(), silver.count()
print("bronze", total, "bad", total - v, "canary", v - r, "duplicates", r - s, "silver", s)

# COMMAND ----------

p = F.split("raw", " ")
parsed = (spark.table("workspace.wikipulse.bronze_pageviews_raw")
  .withColumn("ok_shape", F.size(p) == 4)
  .withColumn("domain_code", F.expr("nullif(try_element_at(split(raw, ' '), 1), '')"))
  .withColumn("page_title", F.expr("try_element_at(split(raw, ' '), 2)"))
  .withColumn("view_count", F.expr("try_cast(try_element_at(split(raw, ' '), 3) AS BIGINT)"))
  .withColumn("response_bytes", F.expr("try_cast(try_element_at(split(raw, ' '), 4) AS BIGINT)"))
  .withColumn("hour_end", F.to_timestamp(
      F.regexp_extract("source_file", r"pageviews-(\d{8}-\d{2})0000", 1), "yyyyMMdd-HH")))

valid = F.coalesce(F.col("ok_shape") & F.col("view_count").isNotNull()
                   & F.col("response_bytes").isNotNull(), F.lit(False))
good = parsed.filter(valid).drop("raw", "ok_shape")
good.write.mode("overwrite").saveAsTable("workspace.wikipulse.bronze_pageviews")
print(parsed.count(), parsed.filter(~valid).count(),
      good.count(), good.filter("domain_code IS NULL").count())

# COMMAND ----------

(spark.table("workspace.wikipulse.bronze_pageviews")
  .groupBy("hour_end").count()
  .orderBy("hour_end")
  .show(20, truncate=False))

# COMMAND ----------

(spark.table("workspace.wikipulse.silver_events")
  .withColumn("ts", F.to_timestamp("meta.dt"))
  .withColumn("hour_end", F.date_trunc("hour", "ts") + F.expr("INTERVAL 1 HOUR"))
  .groupBy("hour_end")
  .agg(F.count("*").alias("events"),
       F.countDistinct(F.date_trunc("minute", "ts")).alias("minutes_covered"))
  .orderBy("hour_end")
  .show())

# COMMAND ----------

h = "2026-12-23 06:00:00"

edits = (spark.table("workspace.wikipulse.silver_events")
  .withColumn("ts", F.to_timestamp("meta.dt"))
  .filter(f"ts >= timestamp'{h}' - INTERVAL 1 HOUR AND ts < timestamp'{h}'")
  .filter("meta.domain = 'en.wikipedia.org' AND namespace = 0 AND type IN ('edit','new')")
  .withColumn("page_title", F.regexp_replace("title", " ", "_"))
  .groupBy("page_title")
  .agg(F.count("*").alias("edits"),
       F.countDistinct(F.when(~F.col("bot"), F.col("user"))).alias("human_editors")))

views = (spark.table("workspace.wikipulse.bronze_pageviews")
  .filter(f"hour_end = timestamp'{h}' AND domain_code IN ('en','en.m')")
  .groupBy("page_title")
  .agg(F.sum("view_count").alias("views")))

gold = (edits.join(views, "page_title", "left")
  .withColumn("hour_end", F.lit(h).cast("timestamp")))
gold.write.mode("overwrite").saveAsTable("workspace.wikipulse.gold_page_hour")

print(gold.count(), gold.filter("views IS NULL").count())
display(gold.orderBy(F.desc("human_editors"), F.desc("views")).limit(20))

# COMMAND ----------

past = [f"2026-12-{d} 06:00:00" for d in range(16, 23)]

hist = (spark.table("workspace.wikipulse.bronze_pageviews")
  .filter(F.col("hour_end").cast("string").isin(past) & F.col("domain_code").isin("en", "en.m")))
assert hist.select("hour_end").distinct().count() == 7, "missing baseline hours"

base_views = (hist.groupBy("page_title", "hour_end").agg(F.sum("view_count").alias("v"))
  .groupBy("page_title").agg(F.collect_list("v").alias("vs"))
  .withColumn("baseline", F.expr(
      "element_at(array_sort(concat(vs, array_repeat(0L, 7 - size(vs)))), 4)"))
  .select("page_title", "baseline"))

scored = (spark.table("workspace.wikipulse.gold_page_hour")
  .join(base_views, "page_title", "left")
  .fillna(0, ["baseline"])
  .filter("views >= 500")
  .withColumn("spike", F.round((F.col("views") + 100) / (F.col("baseline") + 100), 1)))

display(scored.orderBy(F.desc("spike")).limit(20))

# Run this:
New-Item -ItemType Directory -Force baseline | Out-Null
>> 16..22 | ForEach-Object {
>>     $file = "pageviews-202612$($_)-060000.gz"
>>     curl.exe -f -A "WikiPulse/0.1 (email)" `
>>       -o "baseline\$file" `
>>       "https://dumps.wikimedia.org/other/pageviews/2026/2026-12/$file"
>> }

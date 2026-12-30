from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def hourly_views():
    return (spark.read.table("silver_pageviews")
        .groupBy("hour_end", "page_title")
        .agg(F.sum("view_count").alias("views")))

@dp.materialized_view
def gold_page_hour():
    events = (spark.read.table("silver_edits")
        .withColumn("hour_end", F.date_trunc("hour", "event_ts") + F.expr("INTERVAL 1 HOUR")))

    complete = (events.groupBy("hour_end")
        .agg(F.countDistinct(F.date_trunc("minute", "event_ts")).alias("minutes"))
        .filter("minutes = 60").select("hour_end"))

    edits = (events.join(complete, "hour_end")
        .filter("domain = 'en.wikipedia.org' AND namespace = 0 AND type IN ('edit','new')")
        .withColumn("page_title", F.regexp_replace("title", " ", "_"))
        .groupBy("hour_end", "page_title")
        .agg(F.count("*").alias("edits"),
             F.countDistinct(F.when(~F.col("bot"), F.col("user"))).alias("human_editors")))

    return (edits.filter("human_editors > 0").join(hourly_views(), ["hour_end", "page_title"], "left"))

@dp.materialized_view
def gold_trending():
    views = hourly_views()
    current = spark.read.table("gold_page_hour").filter("views >= 500")

    days = (current.select("hour_end").distinct()
        .withColumn("d", F.explode(F.sequence(F.lit(1), F.lit(7))))
        .withColumn("past_hour", F.expr("hour_end - make_interval(0,0,0,d)")))

    loaded = views.select(F.col("hour_end").alias("past_hour")).distinct()
    ready = (days.join(loaded, "past_hour")
        .groupBy("hour_end").count().filter("count = 7").select("hour_end"))

    past = views.withColumnRenamed("hour_end", "past_hour").withColumnRenamed("views", "v")

    baseline = (current.select("hour_end", "page_title")
        .join(ready, "hour_end")
        .join(days, "hour_end")
        .join(past, ["past_hour", "page_title"], "left")
        .fillna(0, ["v"])
        .groupBy("hour_end", "page_title")
        .agg(F.element_at(F.sort_array(F.collect_list("v")), 4).alias("baseline")))

    rank = Window.partitionBy("hour_end").orderBy(F.desc("spike"), F.desc("views"))
    return (current.join(baseline, ["hour_end", "page_title"])
        .withColumn("spike", F.round((F.col("views") + 100) / (F.col("baseline") + 100), 1))
        .withColumn("rank", F.row_number().over(rank)))
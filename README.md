# Wikipulse
WikiPulse ingests live Wikimedia `recentchange` stream events and hourly Wikipedia `pageviews` dumps to detect trending/breaking articles and explain *why* they are trending.
Velocity: 
- Measured: 26.9 events/s over 120 seconds, 1.35 KB per event, 6% survival.
- Projected: 2.3M events/day and 3.1 GB/day. This was calculated based on 2min window. Will update with daily records.
Steps Followed:
- Testing the API response and getting to know what to filter and the velocity over 2 minute window for recent changes.
- Compared the size for response on disk to estimate the size and if it would be costly. Adjusted bronze layer to accomodate the huge expected size.JSONL->Parquet Expect reduction( raw: 4,352,420 bytes | gzip: 601,065 bytes | ratio: 7.2x )
The gold pipeline filters all the pages where there are no human editors which could be the most trending due to bots but without human I considered that as not trending.
## Baseline

|total_rows|unique_ids|earliest_edit|latest_edit|
|---|---|---|---|
|268068|268068|2026-12-23T04:26:15.035+00:00|2026-12-30T12:59:59.809+00:00|

|total_rows|unique_page_hour_keys|total_views|earliest_hour|latest_hour|
|---|---|---|---|---|
|46291988|46291988|170419280|2026-12-16T06:00:00.000+00:00|2026-12-30T13:00:00.000+00:00|

## 1. Project Overview & Goals

# Wikipulse
WikiPulse ingests live Wikimedia `recentchange` stream events and hourly Wikipedia `pageviews` dumps to detect trending/breaking articles and explain *why* they are trending.
Velocity: 
- Measured: 26.9 events/s over 120 seconds, 1.35 KB per event, 6% survival.
- Projected: 2.3M events/day and 3.1 GB/day. This was calculated based on 2min window. Will update with daily records.
## 1. Project Overview & Goals
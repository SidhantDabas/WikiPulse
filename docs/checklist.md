# Checklist

## Data Source Checklist

A checklist for examining any new data source, in order from outside in. Tick a box only when you have **measured** the thing, not guessed it. Each step feeds the next, so don't design storage until the earlier sections are done.

Status below is for the WikiPulse **edit stream** (Wikimedia `recentchange`). The **pageviews** source has not been started, so copy this list for it and start with all boxes empty.

Last updated: 2026-12-19

---

## 1. Source: who is sending, and what are the rules?

- [x] Owner and endpoint identified (Wikimedia EventStreams, `recentchange`)
- [x] Format known (SSE, one JSON object per event)
- [x] Access rules known (User-Agent with a contact is expected)
- [x] Connection behaviour known (server drops connections at about 15 minutes or at random)
- [x] Resume method known (`Last-Event-ID`, replay window believed to be about 7 days, unverified)
- [ ] Replay window verified by an actual replay test
- [ ] Rate limits or usage policy read

## 2. Contents: what is inside each record?

- [x] Full schema read (`$schema`, `meta`, event fields)
- [x] Record types identified (edit, new, categorize, log)
- [x] Presence matrix per type (which fields are always, sometimes or never present)
- [x] Optional fields explained (for example `id` is missing on some log types)
- [x] Redundant fields verified across every event (server_name, server_url, notify_url)
- [x] Keep/drop decision made for each field, with a reason
- [ ] Remaining unseen record shapes checked on a longer, multi-hour sample

## 3. Numbers: how big and how fast?

- [x] Event rate measured (24.8 to 30.2 per second across three windows)
- [x] Size per record measured (about 1.3 KB raw, about 107 bytes in Bronze)
- [x] Compression measured (gzip about 6.6x, Parquet with selected columns about 13.6x)
- [x] Share of useful records measured (6% to 10.6% survive the Silver filter)
- [ ] Rate measured at different hours (so far only 02:41 to 07:31 UTC)
- [ ] Volume per day confirmed from a full-day run (currently a projection)
- [ ] Weekday vs weekend difference checked

## 4. Quality: is the data right?

- [x] Duplicates checked (0 duplicate event ids in 20 minutes)
- [x] Bad records counted (0 unparseable lines)
- [x] Nulls explained (null means "not applicable", by record type)
- [x] Row count reconciled (rows in = rows out + rejected)
- [x] Gaps checked around reconnects (offset and timestamp continuity)
- [x] Records with no `type` investigated (2 found in the 20-minute file)
- [x] Lateness measured (event time vs published time vs ingest time)
- [ ] Timestamps checked for clock problems (future or very old events)

## 5. Failure: what happens when things go wrong?

- [x] Disconnect handled (reconnect with backoff and resume token)
- [x] Stall handled (read timeout of 30 seconds)
- [x] Duplicates after resume handled (dedup on `event_id`)
- [ ] Bad or unexpected record handled (quarantine file with the reason)
- [ ] Format change detected (alert when the quarantine rate jumps)
- [ ] Outage longer than the replay window handled (how big a gap, how to backfill)
- [ ] Collector crash and restart tested

## 6. Design: only now choose storage

- [x] Storage format chosen (Parquet / Delta, selected columns)
- [x] Schema defined with explicit types and a null policy
- [x] Dedup key chosen (`event_id`)
- [x] Filter placed in Silver, never at ingestion
- [ ] Raw retention window chosen (short window, length not yet set)
- [ ] Partitioning chosen (for example by event date and hour)
- [ ] Compaction and retention rules per tier
- [ ] Monitoring defined (rows in, rows out, quarantined, lag)

---

## Rules of thumb

1. **Measure before you design.** Short samples mislead. A 2-second window showed 57% categorize events, and a 20-minute window showed 34%.
2. **Never drop silently.** Anything rejected is counted and kept with a reason.
3. **Keep raw until the filter is trusted.** Then shorten or stop keeping it.
4. **Name your dataset.** Every number in your notes should say which file produced it.
5. **Quote ranges, not single numbers**, and label each as measured or projected.
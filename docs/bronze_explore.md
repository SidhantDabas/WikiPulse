# WikiPulse: Exploration Log and Bronze Design Notes

Status as of 2026-12-19. This covers the live edit stream only. The hourly pageviews source has not been tested yet.

Labels used in this document:

- **Measured**: observed directly in my own sample.
- **Verified**: checked against every event in the 3,230-event sample.
- **Projected**: extrapolated from one short window. Not safe to quote on a resume.
- **Unverified**: believed, but not checked against data.

---

## 1. Goal and sources

WikiPulse is a data engineering project on Wikipedia activity. It is built on Databricks Lakeflow and designed to show real data velocity and volume, with Bronze, Silver and Gold storage tiers, compaction and retention.

| Source | Type | Status |
|---|---|---|
| Wikimedia EventStreams `recentchange` | Streaming (SSE), live edits | Tested and sampled |
| Hourly pageview dump files | Batch, one file per hour | Not tested yet |

---

## 2. Concepts learned

| Concept | One-line meaning |
|---|---|
| API pull vs push | A normal API call is a question and an answer (pull). SSE keeps one connection open and the server sends events as they happen (push). |
| SSE (Server-Sent Events) | One long-lived HTTP connection that carries a stream of text events. |
| Streaming vs batch | Streaming data arrives continuously (velocity). Batch data arrives in chunks on a schedule (volume). WikiPulse uses both. |
| JSONL | One JSON object per line. The standard raw landing format for streams. It can be appended to, and Spark reads it directly. |
| Schema | The list of fields, their types and whether each may be null. Read it before designing tables. |
| Bronze / Silver | Bronze is raw or lightly shaped data that keeps everything. Silver is cleaned and filtered data that analysis can trust. |
| Filter early, keep raw | Apply analytic filters when moving to Silver, never at ingestion, so a filter bug can be fixed by rerunning from Bronze. |
| Event time vs processing time | Event time is when it happened in the world. Processing time is when the pipeline saw it. Trends should group by event time. |
| Sampling bias | A short window captures bursts, not the typical mix. Never design filters or estimate volume from a few seconds of data. |
| Columnar storage (Parquet) | Stores each column together, so repeated values compress well and queries read only the columns they need. Delta Lake is Parquet plus a transaction log. |
| Explicit schema and null policy | Declare types and nullability up front so bad data fails loudly. Null means "not applicable", not zero. |
| Defensive parsing | Count and keep bad records. Never let one stop the pipeline or disappear silently. |
| Quarantine (dead-letter file) | Records that fail validation are written aside with the reason, never discarded. |
| Reconciliation invariant | Rows in must equal rows out plus rows quarantined. A mismatch (3,230 in, 3,204 out) is how the 26 lost events were found. |
| Store atoms, derive composites | Keep `domain` and `title`, and build URLs where they are displayed. Storing both risks the two forms disagreeing. |
| Profiling before designing | Measure which fields cost the most bytes and which are redundant before deciding what to keep. |
| Exploration vs pipeline | Pandas notebooks are for exploring a sample. The pipeline itself uses an explicit schema and, later, Spark. |

---

## 3. The stream: anatomy of one event

### 3.1 SSE wrapper

Each event arrives as text with three parts:

- `event: message` is the SSE label. Ignore it.
- `id: [...]` holds Kafka stream positions. It is used to resume after a disconnect.
- `data: {...}` is the actual edit as JSON. Only this part enters the pipeline.

The stream may also send comment lines such as `:ok`, which are skipped.

### 3.2 Event types (3,230-event, 2-minute sample)

| Type | Meaning | Has length / revision / minor | Count | Share |
|---|---|---|---|---|
| edit | An existing page changed | Yes | 1,949 | 60.3% |
| categorize | A page was added to or removed from a category | No | 1,099 | 34.0% |
| log | An administrative action (delete, move, block, upload, user creation) | No | 107 | 3.3% |
| new | A page was created | `length.new` and `revision.new` only, no old values | 75 | 2.3% |

### 3.3 Three clocks on every event

| Field | Meaning | Precision |
|---|---|---|
| `timestamp` | When the editor saved the edit. This is the true **event time**. | Whole seconds |
| `meta.dt` | When the stream published the event. | Milliseconds |
| `ingest_time` | Stamped by our consumer on arrival. | Microseconds |

The gap between `timestamp` and `meta.dt` is normally 1 to 3 seconds. Having all three lets us measure lag at every hop.

### 3.4 Namespaces seen

0 = articles, 1 = talk, 2 = user pages, 4 = project pages, 6 = files, 14 = categories, 828 = modules.

### 3.5 Live vs past

The stream starts from "now" when you connect. Offsets in the sample were consecutive with no gaps. Resuming after a crash is possible with `Last-Event-ID` or a `since` timestamp. The replay window is believed to be about a week (**unverified**).

---

## 4. Measurements

### 4.1 Three windows, three different answers

| Window | Events | Rate | Survivors | Notes |
|---|---|---|---|---|
| About 1.3 s (counted by hand) | 45 | about 35/s | not comparable | First look, Wikidata and Commons heavy |
| 2.1 s | 99 | 46.3/s | 4.0% | 57% categorize, 84% bot, 37 events from one Wikisource bot |
| 120.1 s | 3,230 | **26.9/s** | **6.0% (195)** | 34% categorize, 60% edit |

The first two windows were burst-dominated. Only the 2-minute window is a usable measurement, and it is still one window at one time of day (about 02:41 UTC). The rate at other hours is **not yet measured**.

### 4.2 Two-minute sample (measured)

- Events: 3,230. Bad JSON lines: 0.
- Rate: 26.9 events per second.
- Raw JSONL size: 4,352,420 bytes, about 1,347 bytes per event.
- Survivors of the Silver candidate filter: 195 (6.0%), about 97.4 per minute.

### 4.3 Storage experiment (measured, same 3,230 events)

| Format | Size (bytes) | Per event | Ratio vs raw |
|---|---|---|---|
| Raw JSONL | 4,352,420 | 1,347 B | 1.0x |
| Raw JSONL gzip | 601,065 | 186 B | 7.2x |
| Bronze A (selected columns, Parquet snappy) | 333,902 | 103 B | 13.0x |
| Bronze B (selected columns plus full raw JSON column) | 1,472,741 | 456 B | 3.0x |
| Bronze with explicit schema (3,204 rows) | 366,716 (358 KiB) | 114 B | 11.9x |

Bronze B is larger than plain gzipped raw. Keeping parsed columns and the raw copy together pays for both. Parquet has fixed per-file overhead, so ratios on a 3,230-row file understate large-file results. Snappy and gzip are not directly comparable.

### 4.4 Where the bytes are (character share of raw JSON)

| Field | Share |
|---|---|
| `meta` (a bundle of nine subfields) | 28.4% |
| `parsedcomment` | 18.3% |
| `comment` | 7.4% |
| `title_url` | 6.5% |
| `notify_url` | 6.0% |
| `title` | 3.4% |
| `$schema` | 2.3% |
| `server_url` | 2.1% |
| `revision` | 1.7% |
| `server_name` | 1.5% |
| `length` | 1.2% |
| `wiki` | 0.9% |

### 4.5 Projections (projected, from one window)

| Quantity | Calculation | Result |
|---|---|---|
| Events per day | 26.9 x 86,400 | about 2.3 million |
| Raw JSONL per day | 2.3M x 1,347 B | about 3.1 GB |
| Raw gzip per day | 2.3M x 186 B | about 0.43 GB |
| Bronze (explicit schema) per day | 2.3M x 114 B | about 0.26 GB |
| Raw JSONL per month | | about 94 GB |
| Raw gzip per month | | about 13 GB |
| Survivors per day | 97.4/min x 1,440 | about 140,000 |

On a resume, only the measured numbers are safe. Replace projections with real daily totals once the pipeline has run for several days.

---

## 5. Filtering logic

Silver candidate filter (applied after Bronze, never at ingestion):

```
type in ("edit", "new")
AND namespace == 0
AND bot == false
AND meta.domain ends with ".wikipedia.org"
```

Why each condition:

- `type`: categorize and log events are housekeeping, not reading activity.
- `namespace == 0`: real articles only. Namespaces 6 and 14 are files and categories.
- `bot == false`: separates human activity. Bots made 84% of the 99-event sample.
- `domain` check: excludes Wikidata items (titles like `Q86329465`), Commons, Wiktionary and Wikisource. Filtering on `wiki` is weaker because it needs every project listed by hand, and some events labelled `enwiki` come from `auth.wikimedia.org`.

Survival rate: 6.0% in the 2-minute sample. Silver is therefore well under 10% of Bronze, which is the volume story.

---

## 6. Field decisions

All redundancy claims below were verified against every event in the 3,230-event sample.

| Field | Decision | Evidence | Status |
|---|---|---|---|
| `meta.id` | Keep as `event_id` (dedup key) | Unique per event | Decided |
| `id` (rcid) | Keep, nullable | Absent on 26 log events | Pending confirmation |
| `timestamp` | Keep as `event_time` | True event time | Decided |
| `meta.dt` | Keep as `published_time` | Second clock | Decided |
| `meta.domain` | Keep | Source of truth for project and URLs | Decided |
| `wiki` | Keep, alongside `domain` | 24 wiki/domain pairs break the simple naming rule, e.g. `commonswiki` and `commons.wikimedia.org` | Decided |
| `type`, `namespace`, `title`, `user`, `bot`, `minor` | Keep | Core analysis fields | Decided |
| `comment` | Keep | Raw material for zero-shot classification | Decided |
| `length`, `revision` | Keep, flattened to four columns | Edit size is a trend signal | Decided |
| `meta.offset`, `meta.partition` | Keep | Proves no events were skipped, supports resume | Decided |
| `parsedcomment` | Drop | HTML copy of `comment`, 18.3% of bytes | Decided |
| `meta.uri`, `title_url` | Drop | Rebuildable from `domain` and `title` | Decided |
| `notify_url` | Drop | For edits, `diff` equals `revision.new` and `oldid` equals `revision.old` in 1,949 of 1,949 edits. For categorize, the ids exist only in the URL, but those events are filtered out | Decided |
| `server_url` | Drop | Equals `https://` + `domain` in 3,230 of 3,230 events | Decided |
| `server_name` | Drop | Equals `domain` in 3,230 of 3,230 events | Decided |
| `server_script_path` | Drop | `/w` in 3,219 events, other values in 11 (e.g. `/enwiki/w`). Not constant, but unused by any planned metric | Decided |
| `$schema`, `meta.request_id`, `meta.stream`, `meta.topic` | Drop | Constant or plumbing | Decided |
| `patrolled` | Drop | Present only on some wikis, no planned metric uses it | Proposed |

---

## 7. Bronze schema (current)

| Column | Type | Nullable | Source |
|---|---|---|---|
| `event_id` | string | No | `meta.id` |
| `rc_id` | int64 | No (**to be made nullable**) | `id` |
| `event_time` | timestamp[s, UTC] | No | `timestamp` |
| `published_time` | timestamp[ms, UTC] | No | `meta.dt` |
| `ingest_time` | timestamp[us, UTC] | No | stamped by consumer |
| `domain` | string | No | `meta.domain` |
| `wiki` | string | No | `wiki` |
| `type` | string | No | `type` |
| `namespace` | int32 | No | `namespace` |
| `title` | string | No | `title` |
| `user` | string | Yes | `user` |
| `is_bot` | bool | Yes | `bot` |
| `is_minor` | bool | Yes | `minor` |
| `comment` | string | Yes | `comment` |
| `len_old`, `len_new` | int32 | Yes | `length.old`, `length.new` |
| `rev_old`, `rev_new` | int64 | Yes | `revision.old`, `revision.new` |
| `kafka_partition` | int32 | Yes | `meta.partition` |
| `kafka_offset` | int64 | Yes | `meta.offset` |

Null policy: required fields are read with `e["field"]` and raise on absence. Optional fields use `.get()` and become null. Null means "not applicable", for example a new page has no old length and that must not become zero.

### Null profile (first build, 3,204 rows)

| Columns | Nulls | Share | Explanation |
|---|---|---|---|
| `is_minor`, `len_new`, `rev_new` | 1,180 | 36.8% | 1,099 categorize plus 81 log events |
| `len_old`, `rev_old` | 1,255 | 39.2% | The same 1,180, plus 75 `new` events |

---

## 8. The 26 rejected events

The first Bronze build wrote 3,204 rows from 3,230 events. 26 events (0.8%) vanished.

**Where in the code.** In `bronze.py`, `"rc_id": e["id"]` raises `KeyError` when the key is absent. In `build_bronze.py`, `except (json.JSONDecodeError, KeyError): rejected += 1` caught the error, counted it and discarded the line and the message. That is a silent drop.

**Where in the data (verified).** All 26 are `log` events and `id` is the only missing field.

**Reconciliation:**

| Type | Events | In Bronze | Notes |
|---|---|---|---|
| categorize | 1,099 | 1,099 | |
| edit | 1,949 | 1,949 | |
| new | 75 | 75 | |
| log | 107 | 81 | 26 rejected for a missing `id` |
| Total | 3,230 | 3,204 | |

**Why (unverified).** Log events record administrative actions and come from the wiki's log, not the edit history. `id` is the row number in the recent-changes table. The leading explanation is that some log actions are published to the stream without a recent-changes row, so they have no `id`. If true, the 26 should share certain `log_type` values that the other 81 do not. The profiling notebook (Cell 3) tests this.

**Planned fix.** Make `rc_id` nullable, since these are valid records. Add a quarantine file for records that fail validation for reasons we did not anticipate. Unknown unknowns remain, so quarantine is needed regardless.

---

## 9. Decisions log

| # | Decision | Reason | Status |
|---|---|---|---|
| D1 | Build WikiPulse fully on Databricks Lakeflow | Chosen platform for the project | Decided |
| D2 | Bronze stores selected columns, not the full raw JSON in the table | Option B was 4.4x larger than A, and larger than gzipped raw | Decided |
| D3 | Keep raw gzipped JSONL for a short retention window, then stop once filtering is trusted | Protects against dropping a column that later proves useful. Cost is about 0.43 GB per day gzipped | Decided in principle. Window length not yet chosen (7 days suggested) |
| D4 | Keep `domain` and `title`, drop stored URLs, build links at display time | Store atoms and derive composites | Decided |
| D5 | Drop `server_url`, `server_name`, `server_script_path` | Duplicates or unused (see section 6) | Decided |
| D6 | Keep both `wiki` and `domain` | Mapping is not derivable by a simple rule | Decided |
| D7 | Keep both `timestamp` (event time) and `meta.dt` (published time), plus our `ingest_time` | Enables lag measurement and correct trend grouping | Decided |
| D8 | Filter in Silver, never at ingestion | A filter bug can then be fixed by rerunning from Bronze | Decided |
| D9 | Use pandas notebooks for exploration, keep the explicit schema for the pipeline | Pandas guesses types and hides the difference between missing and null | Decided |
| D10 | Make `rc_id` nullable | 26 valid log events have no `id` | Proposed, pending log type check |
| D11 | Write failed records to a quarantine file with the reason | Never lose data silently | Proposed, next step |
| D12 | Drop `patrolled` | No planned metric uses it, recoverable from raw during retention | Proposed |

---

## 10. Assumptions that were checked and corrected

| Assumption | What the data showed |
|---|---|
| A filter on edit, namespace 0 and not-bot is enough | It let Wikidata items through. Added a `.wikipedia.org` domain check. |
| `meta.dt` is the event time | The true event time is `timestamp`. `meta.dt` is publish time. |
| `notify_url` is rebuildable from `domain` and revision ids | False for categorize events, where the ids exist only in the URL. Harmless because they are filtered out. |
| The 13x Parquet ratio comes mostly from dropped fields | Dropped fields account for roughly 2x. The rest is columnar storage and compression. Gzip alone reached 7.2x without dropping anything. |
| `server_script_path` is always `/w` | 11 events had other values. Still dropped, because nothing uses it. |
| Every event has an `id` | 26 log events do not. |
| The 1,180 nulls are categorize only | First read as categorize plus log, then wrongly changed to categorize only, then corrected: 1,099 categorize plus 81 log. |
| A simple rule maps `domain` to `wiki` | The test only covered Wikipedias. Real irregulars include `commonswiki` and an event labelled `enwiki` that comes from `auth.wikimedia.org`. Only 8 of the 24 flagged pairs have been seen. |
| A 2-second window shows the typical mix | It showed 57% categorize. The 2-minute window showed 34%. |

---

## 11. Open items

- [ ] Apply the `rc_id` nullable fix and rebuild. Expected: 3,230 rows, 0 rejected, 26 null `rc_id`.
- [ ] Run the profiling notebook and check which `log_type` values the 26 no-`id` events have.
- [ ] Build the quarantine file.
- [ ] Measure events per second at a different time of day, then over several hours.
- [ ] Test one hourly pageviews file: size, row count, format.
- [ ] Choose the raw retention window and verify the stream replay limit.
- [ ] Inspect all 24 wiki/domain pairs and the `auth.wikimedia.org` events labelled `enwiki`.
- [ ] Decide on `patrolled`.
- [ ] Collect a larger, multi-hour sample before finalising Silver rules.
- [ ] Move shared code from `scripts/` into `src/wikipulse/`.

---

## 12. Interview talking points

- **Volume and velocity, with honest numbers.** "I measured 26.9 events per second over 120 seconds, about 1.3 KB per event, which projects to roughly 2.3 million events and 3 GB a day raw." Say "projected" for the daily figure.
- **Bronze to Silver ratio.** In my sample only 6.0% of events were human edits to Wikipedia articles. That is why tiering and retention matter.
- **Event time vs processing time.** The stream gives both. I group trends by the editor's timestamp and use publish and ingest times to measure lag.
- **Sampling bias.** A 2-second window showed 57% categorize events. The 2-minute window showed 34%. I stopped designing from short samples.
- **Why I keep raw temporarily.** Dropping columns early is irreversible, so I keep gzipped raw for a short window and delete it once Silver is trusted. The cost is about 0.43 GB a day.
- **Finding a silent data loss.** My first schema dropped 26 of 3,230 events (0.8%) with no error. I found it by reconciling rows in against rows out, then added the rule that input must equal output plus quarantine.
- **Why a strict schema is not enough.** Real streams contain several record shapes. A per-type presence matrix tells you which fields can be required.
- **Why not just compress the JSON.** Gzip alone gave 7.2x. Columnar storage with column selection gave 13x, and unlike gzip it lets queries read only the columns they need.

---

## 13. Repo state

Scripts written or provided so far:

| File | Purpose |
|---|---|
| `scripts/collect_stream.py` | Timed stream collector writing raw JSONL |
| `scripts/explore_sample.py` | First filter and survivor count on a saved sample |
| `scripts/compress_check.py` | Gzip ratio check |
| `scripts/to_parquet.py` | Bronze A vs B size experiment |
| `scripts/field_sizes.py` | Character share per top-level field |
| `scripts/bronze.py` | Explicit Bronze schema and row builder |
| `scripts/build_bronze.py` | Builds the Bronze Parquet file |
| `scripts/check_assumptions.py` | Verifies redundancy claims and finds rejects |
| `scripts/presence_matrix.py` | Per-type field presence (provided, superseded by the notebook) |
| `notebooks/exploration/01_profile.ipynb` | Pandas profiling of the sample (provided, not yet run) |

Supporting files: `requirements.txt`, `requirements.lock.txt`, `.gitignore` (excludes `data/` and `.venv/`), and `tests/fixtures/sample_stream.txt`.
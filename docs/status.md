# WikiPulse status (31 Dec 2026)

## 1. Source exploration: done
Measured volumes and fields before designing storage.
- [x] Profile the edit stream and one Pageviews dump
- [x] Record design decisions
- [ ] Verify replay gaps against a second capture

## 2. Local collectors: done
Python capture with checkpoint, hourly replay, local Parquet experiments.
- [x] Edit capture and replay
- [x] Pageviews download and local Bronze
- [ ] Remove tracked data, fixtures and __pycache__ from Git

## 3. Databricks Bronze and Silver: changes pending
Lakeflow pipeline reading Volume files.
- [x] Bronze and Silver tables, edit quarantine
- [ ] Reject null domain and hour in Pageviews Silver
- [ ] One row per event and per (hour, domain, page)
- [ ] Full refresh of the two Silver tables, counts reconciled

## 4. Gold: built, not evaluated
Hourly page facts and a 7-day same-hour median baseline.
- [x] gold_page_hour and gold_trending
- [x] Drop bot-only pages
- [ ] Label a top 20 and report precision
- [ ] Repeat on a quiet hour and tune thresholds
- [ ] Explain the remaining missing-view matches

## 5. Automation: code written, not run live
GitHub Actions ingests, triggers the pipeline and waits.
- [x] Manual ingest and pipeline trigger
- [ ] Fail the run when the pipeline fails
- [ ] Skip existing files, reject corrupt downloads
- [ ] One run at a time, catch up missing hours
- [ ] Delete landing files after 14 days
- [ ] First scheduled run on 1 Jan 2027
- [ ] One full day unattended within the free quota

## 6. Web page: not started
- [ ] Export top trends to JSON and show the data hour

## 7. AI reports: not started
- [ ] Evidence, model call, confidence, evaluation on 10 articles

## 8. Ask WikiPulse (RAG): not started
- [ ] Weeks of reports, index, test questions

## 9. Presentation: partly done
- [ ] README: architecture, setup, limits, measured results

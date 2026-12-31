"""Ingest every missing hour, run the pipeline, wait for it, then clean up.

Hours are named by their END time in UTC (YYYYMMDD-HH), like Pageviews files.
"""
import gzip
import os
import re
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone

import requests

from capture import PAGEVIEWS_URL, request_headers
from replay import replay

VOLUME = "/Volumes/workspace/wikipulse"
START = datetime(2027, 1, 1, 1, tzinfo=timezone.utc)  # first hour: 00:00 to 01:00
LAG = timedelta(hours=4)
MAX_HOURS = 8
BASELINE_DAYS = 7
KEEP_DAYS = 14
STAMP = "%Y%m%d-%H"


def api(method, path, ok=(200, 201, 204), **kwargs):
    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    headers = {"Authorization": f"Bearer {os.environ['DATABRICKS_TOKEN']}"}
    resp = requests.request(method, host + path, headers=headers, timeout=600, **kwargs)
    if resp.status_code not in ok:
        raise RuntimeError(f"{method} {path}: {resp.status_code} {resp.text[:300]}")
    return resp


def exists(path):
    return api("HEAD", f"/api/2.0/fs/files{path}", ok=(200, 404)).status_code == 200


def upload(local, remote):
    with open(local, "rb") as f:
        # 409 means the file is already there
        api("PUT", f"/api/2.0/fs/files{remote}", ok=(200, 201, 204, 409),
            params={"overwrite": "false"}, data=f)


def check_gzip(path):
    """Read the whole file so truncation and checksum errors surface here."""
    lines = bad = 0
    with gzip.open(path, "rb") as f:
        for line in f:
            lines += 1
            bad += len(line.split()) not in (3, 4)
    if lines == 0 or bad > lines * 0.001:
        raise RuntimeError(f"rejected {path}: {lines} lines, {bad} malformed")


def fetch_pageviews(hour):
    name = f"pageviews-{hour:{STAMP}}0000.gz"
    remote = f"{VOLUME}/landing/pageviews/{name}"
    if exists(remote):
        print(f"skip {name}: already in the Volume")
        return
    url = f"{PAGEVIEWS_URL}/{hour:%Y}/{hour:%Y-%m}/{name}"
    for attempt in range(1, 4):
        with tempfile.TemporaryDirectory() as folder:
            local = os.path.join(folder, name)
            try:
                with requests.get(url, headers=request_headers(), stream=True, timeout=(10, 120)) as resp:
                    resp.raise_for_status()
                    with open(local, "wb") as f:
                        for chunk in resp.iter_content(1 << 20):
                            f.write(chunk)
                check_gzip(local)
            except (requests.RequestException, OSError, EOFError, RuntimeError) as err:
                if attempt == 3:
                    raise
                print(f"retrying {name}: {err}")
                time.sleep(20 * attempt)
                continue
            upload(local, remote)
            print(f"uploaded {name}")
            return


def marker(hour):
    return f"{VOLUME}/checkpoints/job_done/{hour:{STAMP}}"


def pending_hours(now):
    latest = (now - LAG).replace(minute=0, second=0, microsecond=0)
    # edit replay only reaches back about a week
    hour = max(START, latest - timedelta(days=6))
    hours = []
    while hour <= latest and len(hours) < MAX_HOURS:
        if not exists(marker(hour)):
            hours.append(hour)
        hour += timedelta(hours=1)
    return hours


def ingest(hour, tag):
    for day in range(BASELINE_DAYS, -1, -1):
        fetch_pageviews(hour - timedelta(days=day))
    local = replay(hour, tag)
    start = hour - timedelta(hours=1)
    upload(local, f"{VOLUME}/landing/recentchange/date={start:%Y-%m-%d}/"
                  f"hour={start:%H}/{os.path.basename(local)}")


def run_pipeline(timeout=1800, poll=20):
    base = f"/api/2.0/pipelines/{os.environ['PIPELINE_ID']}/updates"
    update_id = api("POST", base, json={}).json()["update_id"]
    deadline, state = time.time() + timeout, None
    while time.time() < deadline:
        new = api("GET", f"{base}/{update_id}").json()["update"]["state"]
        if new != state:
            state = new
            print(f"pipeline: {state}")
        if state == "COMPLETED":
            return
        if state in ("FAILED", "CANCELED"):
            raise RuntimeError(f"pipeline update {update_id} ended {state}")
        time.sleep(poll)
    raise RuntimeError(f"pipeline update {update_id} still {state} after {timeout}s")


def list_dir(path):
    entries, token = [], None
    while True:
        params = {"page_token": token} if token else {}
        resp = api("GET", f"/api/2.0/fs/directories{path}", ok=(200, 404), params=params)
        if resp.status_code == 404:
            return entries
        body = resp.json()
        entries += body.get("contents", [])
        token = body.get("next_page_token")
        if not token:
            return entries


def cleanup(now, path=f"{VOLUME}/landing"):
    """Delete landing files whose date in the name is older than KEEP_DAYS."""
    cutoff = f"{now - timedelta(days=KEEP_DAYS):%Y%m%d}"
    for entry in list_dir(path):
        if entry.get("is_directory"):
            cleanup(now, entry["path"].rstrip("/"))
            continue
        match = re.match(r"(?:pageviews-|replay_|batch_)(\d{8})", entry["name"])
        if match and match.group(1) < cutoff:
            api("DELETE", f"/api/2.0/fs/files{entry['path']}")
            print(f"deleted {entry['name']}")


def main(forced=""):
    now = datetime.now(timezone.utc)
    if forced:
        hours = [datetime.strptime(forced, STAMP).replace(tzinfo=timezone.utc)]
    else:
        hours = pending_hours(now)
    if not hours:
        print("nothing to do")
        return
    # a new name per run, so a re-replayed hour is ingested and can fill gaps
    tag = f"_run{now:%Y%m%dT%H%M%S}"
    done, failure = [], None
    for hour in hours:
        try:
            ingest(hour, tag)
            done.append(hour)
        except (Exception, SystemExit) as err:
            failure = f"{hour:{STAMP}}: {err}"
            break
    if done:
        run_pipeline()
        for hour in done:
            api("PUT", f"/api/2.0/fs/files{marker(hour)}", params={"overwrite": "true"}, data=b"ok")
        cleanup(now)
    if failure:
        raise SystemExit(f"failed at {failure}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")

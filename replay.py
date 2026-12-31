"""Replay one finished hour of English Wikipedia edits."""
import gzip
import json
import os
import sys
from datetime import datetime, timedelta, timezone

import requests
import sseclient

from capture import LANDING_DIR, URL, request_headers

WIKI = "en.wikipedia.org"


def events(since):
    """Yield raw events from `since`, reconnecting when the server closes."""
    last_id, failures = None, 0
    while failures < 10:
        headers = request_headers()
        if last_id:
            headers["Last-Event-ID"] = last_id
        params = None if last_id else {"since": since.strftime("%Y-%m-%dT%H:%M:%SZ")}
        try:
            with requests.get(URL, params=params, headers=headers, stream=True, timeout=(10, 30)) as resp:
                resp.raise_for_status()
                for event in sseclient.SSEClient(resp).events():
                    if event.event == "message" and event.data:
                        last_id = event.id or last_id
                        failures = 0
                        yield event.data
        except requests.exceptions.RequestException as err:
            print(f"reconnecting after {type(err).__name__}")
        failures += 1
    raise RuntimeError("stream kept failing")


def replay(end, tag=""):
    start = end - timedelta(hours=1)
    folder = os.path.join(LANDING_DIR, f"date={start:%Y-%m-%d}", f"hour={start:%H}")
    os.makedirs(folder, exist_ok=True)
    final = os.path.join(folder, f"replay_{start:%Y%m%dT%H}{tag}.jsonl.gz")
    kept, past_end, minutes = 0, 0, set()

    with gzip.open(final + ".tmp", "wt", encoding="utf-8") as out:
        for raw in events(start - timedelta(minutes=5)):
            try:
                meta = json.loads(raw)["meta"]
                domain = meta["domain"]
                dt = datetime.fromisoformat(meta["dt"].replace("Z", "+00:00"))
            except (ValueError, KeyError, TypeError):
                continue
            if domain == "canary":  # canaries can run far ahead of real edits
                continue
            if dt >= end + timedelta(minutes=5):
                past_end += 1
                if past_end >= 1000:
                    break
            elif start <= dt < end and domain == WIKI:
                out.write(raw + "\n")
                kept += 1
                minutes.add(dt.minute)

    if len(minutes) < 60:
        raise SystemExit(f"incomplete hour: {len(minutes)} of 60 minutes, nothing saved")
    os.replace(final + ".tmp", final)
    print(f"saved {kept} events to {final}")
    return final


if __name__ == "__main__":
    hour = datetime.strptime(sys.argv[1], "%Y%m%d-%H")
    replay(hour.replace(tzinfo=timezone.utc))
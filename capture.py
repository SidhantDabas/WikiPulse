import json
import os
import time
from datetime import datetime, timezone

import requests
import sseclient
from dotenv import load_dotenv

load_dotenv()

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {"User-Agent": f"WikiPulse/0.1 ({os.environ['WIKIPULSE_CONTACT']})"}
DURATION_SECONDS = 1200
BACKOFF_START, BACKOFF_MAX, MAX_FAILURES = 1, 30, 5


def is_survivor(e):
    return (
        e.get("type") in ("edit", "new")
        and e.get("namespace") == 0
        and not e.get("bot")
        and e["meta"]["domain"].endswith(".wikipedia.org")
    )


def connect(last_id):
    headers = dict(HEADERS)
    if last_id:
        headers["Last-Event-ID"] = last_id  # resume where we stopped
    resp = requests.get(URL, headers=headers, stream=True, timeout=(10, 30))
    resp.raise_for_status()
    return resp, sseclient.SSEClient(resp)


def main():
    os.makedirs("data", exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_path = f"data/raw_{stamp}.jsonl"  # new file every run, never overwrite

    start = time.time()
    last_id = None
    total = bad = survivors = connections = failures = 0
    backoff = BACKOFF_START

    with open(out_path, "w", encoding="utf-8", buffering=1) as out:
        while time.time() - start < DURATION_SECONDS:
            resp = None
            try:
                resp, client = connect(last_id)
                connections += 1
                print(f"[{time.time() - start:6.0f}s] connected (#{connections})")
                for event in client.events():
                    if event.event != "message" or not event.data:
                        continue
                    last_id = event.id or last_id
                    try:
                        e = json.loads(event.data)
                    except json.JSONDecodeError:
                        bad += 1
                        continue

                    out.write(event.data + "\n")
                    total += 1
                    if is_survivor(e):
                        survivors += 1
                    failures, backoff = 0, BACKOFF_START

                    if time.time() - start >= DURATION_SECONDS:
                        break
                print(f"[{time.time() - start:6.0f}s] connection closed")
                time.sleep(1)
            except requests.exceptions.RequestException as err:
                failures += 1
                print(f"[{time.time() - start:6.0f}s] {type(err).__name__}, retry in {backoff}s")
                if failures >= MAX_FAILURES:
                    raise
                time.sleep(backoff)
                backoff = min(backoff * 2, BACKOFF_MAX)
            finally:
                if resp is not None:
                    resp.close()

    elapsed = time.time() - start
    print(f"file: {out_path}")
    print(f"events: {total} | bad: {bad} | connections: {connections} | seconds: {elapsed:.1f}")
    print(f"events per second: {total / elapsed:.1f}")
    print(f"survivors: {survivors} ({survivors / max(total, 1):.1%})")


if __name__ == "__main__":
    main()
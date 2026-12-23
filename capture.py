import gzip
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
LANDING_DIR = "data/landing/recentchange"
CHECKPOINT = "data/state/recentchange_checkpoint.json"
FLUSH_SECONDS, FLUSH_EVENTS = 60, 5000


def load_checkpoint():
    try:
        with open(CHECKPOINT, encoding="utf-8") as f:
            return json.load(f).get("last_id")
    except FileNotFoundError:
        return None


def flush(batch, last_id):
    """Atomically land a batch before advancing the at-least-once checkpoint."""
    if not batch:
        return
    now = datetime.now(timezone.utc)
    folder = os.path.join(LANDING_DIR, f"date={now:%Y-%m-%d}", f"hour={now:%H}")
    os.makedirs(folder, exist_ok=True)
    name = f"batch_{now:%Y%m%dT%H%M%S%f}Z.jsonl.gz"
    final = os.path.join(folder, name)
    tmp = os.path.join(folder, "." + name + ".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
        f.write("\n".join(batch) + "\n")
    os.replace(tmp, final)

    os.makedirs(os.path.dirname(CHECKPOINT), exist_ok=True)
    checkpoint_tmp = CHECKPOINT + ".tmp"
    with open(checkpoint_tmp, "w", encoding="utf-8") as f:
        json.dump({"last_id": last_id}, f)
    os.replace(checkpoint_tmp, CHECKPOINT)
    batch.clear()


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
    start = time.time()
    last_id = load_checkpoint()
    batch, last_flush = [], time.time()
    total = bad = survivors = connections = failures = 0
    backoff = BACKOFF_START

    try:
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
                    batch.append(event.data)
                    total += 1
                    try:
                        e = json.loads(event.data)
                    except json.JSONDecodeError:
                        bad += 1
                    else:
                        if is_survivor(e):
                            survivors += 1
                    failures, backoff = 0, BACKOFF_START

                    if len(batch) >= FLUSH_EVENTS or time.time() - last_flush >= FLUSH_SECONDS:
                        flush(batch, last_id)
                        last_flush = time.time()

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
    finally:
        flush(batch, last_id)

    elapsed = time.time() - start
    print(f"landing: {LANDING_DIR}")
    print(f"events: {total} | bad: {bad} | connections: {connections} | seconds: {elapsed:.1f}")
    print(f"events per second: {total / elapsed:.1f}")
    print(f"survivors: {survivors} ({survivors / max(total, 1):.1%})")


if __name__ == "__main__":
    main()

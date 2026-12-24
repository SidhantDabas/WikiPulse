import argparse
import gzip
import json
import os
import sys
import time
from datetime import datetime, timezone

import requests
import sseclient
from dotenv import load_dotenv

load_dotenv()

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
PAGEVIEWS_URL = "https://dumps.wikimedia.org/other/pageviews"
DURATION_SECONDS = 1200
BACKOFF_START, BACKOFF_MAX, MAX_FAILURES = 1, 30, 5
LANDING_DIR = "data/landing/recentchange"
PAGEVIEWS_LANDING_DIR = "data/landing/pageviews"
CHECKPOINT = "data/state/recentchange_checkpoint.json"
FLUSH_SECONDS, FLUSH_EVENTS = 60, 5000


def request_headers():
    contact = os.environ.get("WIKIPULSE_CONTACT")
    if not contact:
        raise RuntimeError("Set WIKIPULSE_CONTACT to a contact address or URL before downloading Wikimedia data")
    return {"User-Agent": f"WikiPulse/0.1 ({contact})"}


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
    headers = request_headers()
    if last_id:
        headers["Last-Event-ID"] = last_id  # resume where we stopped
    resp = requests.get(URL, headers=headers, stream=True, timeout=(10, 30))
    resp.raise_for_status()
    return resp, sseclient.SSEClient(resp)


def parse_pageviews_hour_end(hour_end):
    if isinstance(hour_end, str):
        hour_end = datetime.fromisoformat(hour_end.replace("Z", "+00:00"))
    if hour_end.tzinfo is None or hour_end.utcoffset() is None:
        raise ValueError("hour end must include a timezone, for example 2026-12-22T10:00:00Z")
    hour_end = hour_end.astimezone(timezone.utc)
    if hour_end.minute or hour_end.second or hour_end.microsecond:
        raise ValueError("hour end must be aligned to the top of an hour")
    return hour_end


def capture_pageviews(hour_end, landing_dir=PAGEVIEWS_LANDING_DIR, max_attempts=3, retry_delay=30):
    hour_end = parse_pageviews_hour_end(hour_end)
    if max_attempts < 1 or retry_delay < 0:
        raise ValueError("max_attempts must be positive and retry_delay cannot be negative")
    headers = request_headers()
    file_name = f"pageviews-{hour_end:%Y%m%d-%H}0000.gz"
    url = f"{PAGEVIEWS_URL}/{hour_end:%Y}/{hour_end:%Y-%m}/{file_name}"
    folder = os.path.join(landing_dir, f"date={hour_end:%Y-%m-%d}", f"hour={hour_end:%H}")
    os.makedirs(folder, exist_ok=True)
    final_path = os.path.join(folder, file_name)
    temp_path = final_path + ".tmp"

    for attempt in range(max_attempts):
        try:
            with requests.get(url, headers=headers, stream=True, timeout=(10, 60)) as response:
                response.raise_for_status()
                first_chunk = True
                with open(temp_path, "wb") as output:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if not chunk:
                            continue
                        if first_chunk and not chunk.startswith(b"\x1f\x8b"):
                            raise ValueError(f"Wikimedia response is not a gzip file: {url}")
                        first_chunk = False
                        output.write(chunk)
                if first_chunk:
                    raise ValueError(f"Wikimedia returned an empty gzip file: {url}")
            os.replace(temp_path, final_path)
            return final_path
        except requests.exceptions.RequestException as err:
            if os.path.exists(temp_path):
                os.remove(temp_path)
            status = getattr(getattr(err, "response", None), "status_code", None)
            retryable = status is None or status in (404, 408, 429) or status >= 500
            if not retryable or attempt + 1 >= max_attempts:
                raise
            time.sleep(retry_delay * (2 ** attempt))
        except (OSError, ValueError):
            if os.path.exists(temp_path):
                os.remove(temp_path)
            raise

    raise RuntimeError(f"Could not download Pageviews dump: {url}")


def capture_recentchanges():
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


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "pageviews":
        parser = argparse.ArgumentParser(description="Capture one hourly Wikimedia Pageviews dump")
        parser.add_argument("source", choices=["pageviews"])
        parser.add_argument("--hour-end", required=True, help="UTC hour end, e.g. 2026-12-22T10:00:00Z")
        parser.add_argument("--max-attempts", type=int, default=3)
        parser.add_argument("--retry-delay", type=int, default=30)
        args = parser.parse_args()
        if args.max_attempts < 1 or args.retry_delay < 0:
            parser.error("--max-attempts must be positive and --retry-delay cannot be negative")
        path = capture_pageviews(args.hour_end, max_attempts=args.max_attempts, retry_delay=args.retry_delay)
        print(f"saved: {path}")
    elif len(sys.argv) == 1 or sys.argv[1] == "recentchanges":
        capture_recentchanges()
    else:
        raise SystemExit("Usage: python capture.py [recentchanges | pageviews --hour-end <UTC-hour-end>]")


if __name__ == "__main__":
    main()

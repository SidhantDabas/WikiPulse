import json
import time

import requests
import sseclient

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {"User-Agent": "WikiPulse/0.1 (sidhant.dabas177@gmail.com)"}
DURATION_SECONDS = 120
OUT_PATH = "data/raw_stream_sample.jsonl"


def is_survivor(e):
    return (
        e.get("type") in ("edit", "new")
        and e.get("namespace") == 0
        and not e.get("bot")
        and e["meta"]["domain"].endswith(".wikipedia.org")
    )


def main():
    resp = requests.get(URL, headers=HEADERS, stream=True, timeout=30)
    resp.raise_for_status()
    client = sseclient.SSEClient(resp)

    start = time.time()
    total = bad = survivors = 0

    with open(OUT_PATH, "w", encoding="utf-8") as out:
        for event in client.events():
            if event.event != "message" or not event.data:
                continue
            try:
                e = json.loads(event.data)
            except json.JSONDecodeError:
                bad += 1
                continue

            out.write(event.data + "\n")
            total += 1
            if is_survivor(e):
                survivors += 1

            if time.time() - start >= DURATION_SECONDS:
                break

    elapsed = time.time() - start
    print(f"events: {total} | bad: {bad} | seconds: {elapsed:.1f}")
    print(f"events per second: {total / elapsed:.1f}")
    print(f"survivors: {survivors} ({survivors / total:.1%})")
    print(f"survivors per minute: {survivors / (elapsed / 60):.1f}")


if __name__ == "__main__":
    main()
    
import json
from collections import Counter, defaultdict

FIELDS = ["id", "timestamp", "wiki", "namespace", "title", "user", "bot",
          "minor", "comment", "length", "revision", "patrolled",
          "log_id", "log_type", "log_action"]

count = Counter()
present = defaultdict(Counter)
auth = Counter()
first_log = None

with open("data/raw_stream_sample.jsonl", encoding="utf-8") as f:
    for line in f:
        e = json.loads(line)
        t = e.get("type")
        count[t] += 1
        for k in FIELDS:
            if k in e:
                present[t][k] += 1
        if t == "log" and first_log is None:
            first_log = e
        if e["meta"]["domain"] == "auth.wikimedia.org":
            auth[(t, e.get("wiki"), e.get("server_script_path"))] += 1

types = sorted(count)
print(f"{'field':<12}" + "".join(f"{t + ' (' + str(count[t]) + ')':>18}" for t in types))
for k in FIELDS:
    print(f"{k:<12}" + "".join(f"{present[t][k] / count[t]:>18.0%}" for t in types))

print("\nfirst log event keys:", sorted(first_log) if first_log else None)
print("auth.wikimedia.org events:", dict(auth))
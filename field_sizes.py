import json
from collections import Counter

sizes = Counter()
total = 0

with open("data/raw_stream_sample.jsonl", encoding="utf-8") as f:
    for line in f:
        e = json.loads(line)
        for key, value in e.items():
            sizes[key] += len(json.dumps(value, ensure_ascii=False))
        total += len(line)

print(f"total chars: {total:,}")
for key, n in sizes.most_common(12):
    print(f"{key:<22}{n:>10,}  {n / total:6.1%}")
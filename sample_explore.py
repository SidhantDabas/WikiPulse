import json
from collections import Counter

total = skipped = survivors = 0
by_wiki = Counter()
first_dt = last_dt = None

with open("tests/fixtures/sample_stream.txt", encoding="utf-8") as f:
    for line in f:
        if not line.startswith("data: "):
            continue
        try:
            e = json.loads(line[6:])
        except json.JSONDecodeError:
            skipped += 1
            continue
        total += 1
        dt = e["meta"]["dt"]
        first_dt = first_dt or dt
        last_dt = dt
        if (
            e.get("type") in ("edit", "new")
            and e.get("namespace") == 0
            and not e.get("bot")
            and e["meta"]["domain"].endswith(".wikipedia.org")
        ):
            survivors += 1
            by_wiki[e.get("wiki")] += 1

print("parsed:", total, "skipped:", skipped)
print("first dt:", first_dt, "| last dt:", last_dt)
print(f"survivors: {survivors} ({survivors / total:.1%})")
print("survivors by wiki:", by_wiki.most_common())
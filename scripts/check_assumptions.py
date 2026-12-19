import json
from collections import Counter
from urllib.parse import parse_qs, urlparse

REQUIRED = ["id", "timestamp", "wiki", "type", "namespace", "title"]
REQUIRED_META = ["id", "dt", "domain"]

seen, passed = Counter(), Counter()
missing, reject_types, script_paths = Counter(), Counter(), Counter()
irregular = set()

with open("data/raw_stream_sample.jsonl", encoding="utf-8") as f:
    for line in f:
        e = json.loads(line)
        m = e["meta"]

        absent = [k for k in REQUIRED if k not in e]
        absent += ["meta." + k for k in REQUIRED_META if k not in m]
        if absent:
            reject_types[e.get("type")] += 1
            missing.update(absent)

        seen["all"] += 1
        domain = m.get("domain", "")
        passed["server_name == domain"] += e.get("server_name") == domain
        passed["server_url == https:// + domain"] += e.get("server_url") == "https://" + domain
        script_paths[e.get("server_script_path")] += 1

        wiki = e.get("wiki")
        if not (domain.endswith(".wikipedia.org") and wiki == domain.split(".")[0] + "wiki"):
            irregular.add((wiki, domain))

        if e.get("type") == "edit" and e.get("revision"):
            seen["edit"] += 1
            q = parse_qs(urlparse(e.get("notify_url", "")).query)
            passed["edit: diff == revision.new"] += q.get("diff") == [str(e["revision"]["new"])]
            passed["edit: oldid == revision.old"] += q.get("oldid") == [str(e["revision"]["old"])]

print("events:", seen["all"])
print("would be rejected:", sum(reject_types.values()), "| by type:", dict(reject_types))
print("missing fields:", dict(missing))
for name, n in passed.items():
    denom = seen["edit"] if name.startswith("edit") else seen["all"]
    print(f"{name:<36}{n:>6} / {denom}")
print("server_script_path values:", script_paths.most_common())
print("wiki/domain pairs that break the simple rule:", len(irregular))
print(sorted(irregular, key=str)[:8])
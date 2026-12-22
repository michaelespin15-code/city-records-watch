"""Facts about the saved copies and the city's own counts, into results/.

usage: python3 scripts/sources.py FIRST_COPY_DIR
"""
import collections
import gzip
import json
import sys
import time
import urllib.parse
import urllib.request

KEYS = {
    "dob-violations": ["isn_dob_bis_viol"],
    "hpd-violations": ["violationid"],
    "restaurant-inspections": ["camis", "inspection_date", "violation_code", "inspection_type"],
}


def key_facts(folder, name):
    keys, rows, updated = collections.Counter(), collections.Counter(), []
    with gzip.open(f"{folder}/{name}.ndjson.gz", "rt") as lines:
        for line in lines:
            row = json.loads(line)
            keys[tuple(row.get(column, "") for column in KEYS[name])] += 1
            updated.append(row.pop(":updated_at"))
            row.pop(":id", None)
            rows[json.dumps(row, sort_keys=True)] += 1
    with open(f"{folder}/{name}.meta.json") as meta:
        facts = json.load(meta)
    facts.update(
        records=len(keys),
        keys_shared_by_several_rows=sum(1 for n in keys.values() if n > 1),
        extra_identical_rows=sum(n - 1 for n in rows.values()),
        oldest_updated_at=min(updated),
        newest_updated_at=max(updated),
    )
    return facts


def city_count(dataset, where):
    query = urllib.parse.urlencode({"$select": "count(*)", "$where": where})
    address = f"https://data.cityofnewyork.us/resource/{dataset}.json?{query}"
    request = urllib.request.Request(address, headers={"User-Agent": "city-records client"})
    time.sleep(1)
    with urllib.request.urlopen(request, timeout=120) as reply:
        return int(json.load(reply)[0]["count"])


def main():
    facts = {"first_copies": [key_facts(sys.argv[1], name) for name in KEYS]}
    day = time.strftime("%Y-%m-%d", time.gmtime())
    updated = f":updated_at > '{day}T00:00:00'"
    facts["dob_citywide"] = {
        "day": day,
        "rows_marked_updated": city_count("3h2n-5cm9", updated),
        "of_those_created_that_day": city_count("3h2n-5cm9", f"{updated} AND :created_at > '{day}T00:00:00'"),
    }
    with open("results/sources.json", "w") as out:
        json.dump(facts, out, indent=1)


main()

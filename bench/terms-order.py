#!/usr/bin/env python3
"""Time terms aggregations ordered by a metric against the same terms ordered
by count, and check their buckets against a reference node (stock).

    python3 bench/terms-order.py http://localhost:9251 http://localhost:9252 [...]

The first node is the reference. On each node it creates a throwaway index
of 3,000 documents (an ip, a keyword, a long and a double, some documents
missing the numbers so some buckets are empty, a few IPv6 keys), then:

- sends 98 terms requests on the ip and on the keyword, each ordered by a
  sum, min, max, avg, value_count or cardinality sub-aggregation, both
  directions, at sizes 5 and 40, with and without a query, plus a compound
  order, and compares each node's buckets with the reference: keys, counts,
  order and sum_other_doc_count exactly, metric values to 1e-12 relative
  (an average's last digit depends on the order it was summed in);
- times the shapes a dashboard sends (terms ordered by count, terms ordered
  by a sum sub-aggregation), median "took" of 7 calls each, every call with
  request_cache=false and a range bound moved by 1 ms so no cache answers.

Standard library only. The index is deleted afterwards.
"""

import json
import math
import random
import statistics
import sys
import urllib.error
import urllib.request

INDEX = "bench-terms-order"
RUNS = 7


def call(url, method, path, body=None, ndjson=False):
    data = None if body is None else (body if ndjson else json.dumps(body)).encode()
    kind = "application/x-ndjson" if ndjson else "application/json"
    req = urllib.request.Request(url + path, data=data, method=method, headers={"Content-Type": kind})
    try:
        with urllib.request.urlopen(req, timeout=120) as res:
            return json.load(res)
    except urllib.error.HTTPError as err:
        return {"error": err.code, "body": err.read().decode()[:300]}


def load(url):
    call(url, "DELETE", "/" + INDEX)
    call(url, "PUT", "/" + INDEX, {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {"properties": {
            "ip": {"type": "ip"}, "tag": {"type": "keyword"}, "n": {"type": "long"},
            "d": {"type": "double"}, "t": {"type": "date"},
        }},
    })
    random.seed(7)
    lines = []
    for i in range(3000):
        doc = {
            "ip": f"10.{random.randint(0, 2)}.{random.randint(0, 3)}.{random.randint(0, 40)}",
            "tag": f"k{random.randint(0, 60)}",
            "t": 1797000000000 + random.randint(0, 10**7),
        }
        if random.random() < 0.8:
            doc["n"] = random.choice([random.randint(-50, 50), 7, 7, 7])
        if random.random() < 0.7:
            doc["d"] = random.choice([random.random() * 10, 2.5, 2.5])
        if i % 97 == 0:
            doc["ip"] = f"2001:db8::{i:x}"
        lines.append(json.dumps({"index": {"_index": INDEX, "_id": str(i)}}))
        lines.append(json.dumps(doc))
    res = call(url, "POST", "/_bulk?refresh=true", "\n".join(lines) + "\n", ndjson=True)
    if res.get("errors") or "error" in res:
        sys.exit(f"{url}: bulk failed")


def answers(url):
    out = {}
    for field in ("ip", "tag"):
        for agg, f in (("sum", "n"), ("min", "n"), ("max", "n"), ("avg", "d"), ("value_count", "d"), ("cardinality", "n")):
            for direction in ("desc", "asc"):
                for size in (5, 40):
                    for query in ({"match_all": {}}, {"range": {"n": {"gte": 0}}}):
                        terms = {"field": field, "size": size, "order": {"s": direction}}
                        body = {"size": 0, "query": query, "aggs": {"t": {"terms": terms, "aggs": {"s": {agg: {"field": f}}}}}}
                        res = call(url, "POST", f"/{INDEX}/_search?request_cache=false", body)
                        out[f"{field} {agg} {direction} size {size} {json.dumps(query)}"] = res.get("aggregations", res)
        terms = {"field": field, "size": 20, "order": [{"s": "desc"}, {"_count": "asc"}]}
        body = {"size": 0, "aggs": {"t": {"terms": terms, "aggs": {"s": {"sum": {"field": "n"}}}}}}
        res = call(url, "POST", f"/{INDEX}/_search?request_cache=false", body)
        out[f"{field} compound"] = res.get("aggregations", res)
    return out


def same(a, b):
    """Whether two answers agree: buckets, counts, order and the rest exactly, metric values to 1e-12 relative."""
    if "t" not in a or "t" not in b:
        return a == b
    x, y = a["t"], b["t"]
    if [(k["key"], k["doc_count"]) for k in x["buckets"]] != [(k["key"], k["doc_count"]) for k in y["buckets"]]:
        return False
    if x["sum_other_doc_count"] != y["sum_other_doc_count"]:
        return False
    for p, q in zip(x["buckets"], y["buckets"]):
        u, v = p["s"]["value"], q["s"]["value"]
        if (u is None) != (v is None) or (u is not None and not math.isclose(u, v, rel_tol=1e-12)):
            return False
    return True


def timings(url):
    lte = 1797000000000 + 10**7
    out = {}
    shapes = {
        "terms by count": lambda: {"field": "ip", "size": 40},
        "terms by count + sum": lambda: {"field": "ip", "size": 40},
        "terms ordered by sum": lambda: {"field": "ip", "size": 40, "order": {"s": "desc"}},
    }
    tick = 0
    for name, terms in shapes.items():
        took = []
        for _ in range(RUNS):
            tick += 1
            agg = {"terms": terms()}
            if name != "terms by count":
                agg["aggs"] = {"s": {"sum": {"field": "n"}}}
            body = {"size": 0, "query": {"range": {"t": {"gte": lte - 5 * 10**6, "lte": lte + tick}}}, "aggs": {"t": agg}}
            took.append(call(url, "POST", f"/{INDEX}/_search?request_cache=false", body)["took"])
        out[name] = (statistics.median(took), took)
    return out


def main():
    urls = [u.rstrip("/") for u in sys.argv[1:]]
    if not urls:
        sys.exit(__doc__)
    reference = None
    for url in urls:
        load(url)
        try:
            got = answers(url)
            print(f"{url}")
            for name, (median, took) in timings(url).items():
                print(f"  {name:24} median took {median:4.0f} ms  {took}")
            if reference is None:
                reference = got
                print(f"  reference: {len(got)} requests, {sum(1 for v in got.values() if 'error' in v)} errors")
            else:
                differ = [k for k in reference if not same(reference[k], got[k])]
                print(f"  {len(differ)} of {len(reference)} requests differ from the reference")
                for k in differ:
                    print(f"    {k}")
        finally:
            call(url, "DELETE", "/" + INDEX)


if __name__ == "__main__":
    main()

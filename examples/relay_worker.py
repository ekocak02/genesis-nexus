"""Local stdin/stdout participants. No application import, database or ticket."""

import hashlib
import json
import os
import signal
import sys
from fractions import Fraction
from math import ceil


def review(data, interrupt):
    if set(data) != {"criteria", "source", "document", "revision"} or os.listdir():
        raise ValueError("review requires a clean context")
    source = data["source"]
    document = data["document"]
    floor = sorted(source["competitors"])[0]
    minimum = ceil(Fraction(source["unit_cost"] * 100, 100 - source["margin"]))
    headline = source["product"] + " ready for sale"
    if interrupt:
        print("checking evidence", flush=True)
        signal.pause()

    expected = {
        "research": {"floor": floor},
        "analysis": {"minimum": minimum},
        "design": {"headline": headline},
    }
    digest = hashlib.sha256(json.dumps(source, sort_keys=True).encode()).hexdigest()
    checks = {
        "source": document.get("source_digest") == digest,
        "price": document.get("price") == max(minimum, floor),
        "document": set(document) == {"headline", "price", "source_digest", "evidence"}
                    and document["headline"] == headline,
        "evidence": document.get("evidence") == expected,
    }
    errors = [name for name, passed in checks.items() if not passed]
    return {"errors": errors, "score": sum(checks.values()), "price": document.get("price"),
            "revision": data["revision"]}


if __name__ == "__main__":
    request = json.load(sys.stdin)
    mode = sys.argv[1]
    if mode == "research":
        result = {"floor": min(request["competitors"])}
    elif mode in ("review", "interrupt"):
        result = review(request, mode == "interrupt")
    else:
        raise ValueError(mode)
    print(json.dumps(result))

"""Probe answering: turn canonical probes into counted answers.

Answers come from the counters, through the bounded store.  Each answer is
built from a copy of the cell it read, so answering one probe can never
disturb the state another probe sees.  Warm answers cost the store lookup;
only a miss reaches the counters.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one canonical probe."""
    facet = request["facet"]
    key = request["key"]
    want = int(request["want"])

    def read():
        return index.examine(facet, key, meter)

    hit = cache.lookup(facet, key, meter) if cache is not None else None
    if hit is None:
        bump(meter, "query_ops")
        stat = read()
        if cache is not None:
            cache.store(facet, key, stat, meter)
    else:
        stat = {"n": hit["n"], "top": list(hit["top"])}
    bump(meter, "replies")
    return {"rid": request["rid"], "total": int(stat["n"]),
            "head": [str(identifier) for identifier in stat["top"][:want]]}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]

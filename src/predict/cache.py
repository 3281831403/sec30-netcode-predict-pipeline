"""Bounded store in front of the counters.

The store keeps the most recently used keyed counters, each entry tagged with
its family so a name used by two families can never stand in for the other.
It holds at most ``capacity`` entries; ``0`` switches it off and ``1`` keeps
only the newest.  Every entry is checked against the counters when it is read,
so a disagreement is impossible by construction.
"""

from __future__ import annotations

import json

from . import codec
from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b"NPP1:CAC:"


class Cache:
    """Bounded, most-recently-used store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = {}
        self._version = index.version()

    def _sync(self):
        """Drop every entry once the counters have moved on.

        Ingesting a record invalidates the store, so a hit can never answer
        from a count the counters no longer hold.
        """
        if self._version != self._index.version():
            self._items.clear()
            self._version = self._index.version()

    def capacity(self):
        return self._capacity

    def lookup(self, kind, value, meter=None):
        """Return the stored counter for the key without reading a cell."""
        bump(meter, "cache_lookups")
        self._sync()
        if self._capacity <= 0 or (kind, value) not in self._items:
            bump(meter, "cache_misses")
            return None
        stored = self._items.pop((kind, value))
        self._items[(kind, value)] = stored
        bump(meter, "cache_hits")
        return {"n": stored["n"], "top": list(stored["top"])}

    def store(self, kind, value, stat, meter=None):
        self._sync()
        if self._capacity <= 0:
            return
        self._items.pop((kind, value), None)
        self._items[(kind, value)] = {"n": int(stat["n"]), "top": list(stat["top"])}
        while len(self._items) > self._capacity:
            self._items.pop(next(iter(self._items)))

    def peek(self, kind, value):
        self._sync()
        if self._capacity <= 0:
            return None
        stat = self._items.get((kind, value))
        return None if stat is None else {"n": stat["n"], "top": list(stat["top"])}

    def clear(self):
        self._items.clear()
        self._version = self._index.version()

    def entries(self):
        self._sync()
        rows = []
        for (kind, value), stat in self._items.items():
            rows.append((kind, value, int(stat["n"]), sorted(stat["top"])))
        ways = {'path': 0, 'verdict': 1, 'tickb': 2, 'leadb': 3, 'gapb': 4}
        rows.sort(key=lambda row: (ways.get(row[0], len(ways)), str(row[0]), str(row[1])))
        return rows

    def dump(self, meter=None):
        self._sync()
        rows = sorted((kind, value, int(stat["n"]), list(stat["top"]))
                      for (kind, value), stat in self._items.items())
        return codec.encode_rows(HEADER, rows)

    @classmethod
    def load(cls, index, data, capacity=DEFAULT_CAPACITY):
        rows = codec.decode_rows(data, HEADER)
        instance = cls(index, capacity)
        for kind, value, n, top_ids in rows:
            stat = index.examine(kind, value)
            if (stat["n"], stat["top"]) == (n, sorted(top_ids)):
                instance.store(kind, value, stat)
        return instance

    def to_json(self):
        rows = [(kind, value, int(stat["n"]), sorted(stat["top"]))
                for (kind, value), stat in self._items.items()]
        rows.sort()
        caps = {'capacity': self._capacity}
        return json.dumps({"capacity": caps['capacity'], "entries": rows},
                          ensure_ascii=False)

    @classmethod
    def from_json(cls, index, text):
        payload = json.loads(text)
        instance = cls(index, payload.get("capacity", DEFAULT_CAPACITY))
        for kind, value, n, top_ids in payload.get("entries", []):
            stat = index.examine(kind, value)
            if (stat["n"], stat["top"]) == (n, sorted(top_ids)):
                instance.store(kind, value, stat)
        return instance

"""Counted cells, one per family and value.

Every accepted record lands in one cell per family.  The cell keeps a count of
everything that arrived and the smallest identifiers it saw, kept sorted so the
stored state never depends on the order records were ingested in.
"""

from __future__ import annotations

import json

from . import codec
from .ingest import ID_FIELD, bump

FACETS = codec.FACET_KINDS
HEADER = b"NPP1:IDX:"


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(facet, record):
    """Value a canonical record contributes to ``facet``."""
    if facet == 'path' or facet == 'verdict':
        return record[facet]
    if facet == 'tickb':
        return _band(record['tick'], (2, 5, 8), ('t0', 't1', 't2', 't3'))
    if facet == 'leadb':
        return _band(record['lead'], (3, 6, 9), ('l0', 'l1', 'l2', 'l3'))
    if facet == 'gapb':
        return _band(abs(record['lead'] - record['depth']),
                     (2, 4, 6), ('g0', 'g1', 'g2', 'g3'))
    raise ValueError("unknown facet %r" % (facet,))


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self, top=6):
        self._stats = {}
        self._top = int(top)
        self._version = 0

    def add(self, record, meter=None):
        for facet in FACETS:
            bump(meter, "index_ops")
            key = key_of(facet, record)
            cell = self._stats.get((facet, key))
            if cell is None:
                cell = [0, []]
                self._stats[(facet, key)] = cell
            cell[0] += 1
            identifiers = cell[1]
            identifiers.append(record[ID_FIELD])
            if len(identifiers) > self._top:
                identifiers.sort()
                del identifiers[self._top:]
        self._version += 1
        return len(FACETS)

    def version(self):
        return self._version

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def records(self):
        return sorted({identifier for cell in self._stats.values()
                       for identifier in cell[1]})

    def examine(self, facet, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((facet, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": sorted(cell[1])}

    def dump(self, meter=None):
        rows = [(kind, value, cell[0], cell[1])
                for (kind, value), cell in self._stats.items()]
        return codec.encode_rows(HEADER, rows)

    @classmethod
    def load(cls, data, top=6):
        rows = codec.decode_rows(data, HEADER)
        instance = cls(top=top)
        for kind, value, n, top_ids in rows:
            instance._stats[(kind, value)] = [int(n), sorted(top_ids)]
        return instance

    def to_json(self):
        rows = sorted((kind, value, cell[0], sorted(cell[1]))
                      for (kind, value), cell in self._stats.items())
        return json.dumps(rows, ensure_ascii=False)

    @classmethod
    def from_json(cls, text, top=6):
        instance = cls(top=top)
        for kind, value, n, top_ids in json.loads(text):
            instance._stats[(kind, value)] = [int(n), sorted(top_ids)]
        return instance

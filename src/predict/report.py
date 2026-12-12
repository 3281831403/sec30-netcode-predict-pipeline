"""Reporting: fold answers and counters into one complete summary mapping.

All eighteen fields are always present.  The summary carries only counts and
one short digest; it never holds a copy of the stored state, so building it
costs almost nothing on top of the pipeline itself.
"""

from __future__ import annotations

FIELDS = ('packets', 'settled', 'refused', 'refused_by_kind', 'probes', 'replies',
          'dropped', 'exact', 'exact_share', 'parse_cost', 'fold_cost',
          'probe_cost', 'reads', 'warm', 'cold', 'cells', 'fingerprint', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def truth_map(truth):
    """Accept either ``rid -> (total, head)`` or ``rid -> answer`` mappings."""
    if not truth:
        return {}
    wanted = {}
    for rid, value in truth.items():
        if isinstance(value, dict):
            total = value.get("total")
            head = value.get("head")
        else:
            total, head = value[0], value[1]
        wanted[str(rid)] = (int(total), [str(item) for item in head])
    return wanted


def fingerprint(metrics):
    """A short digest of the counters, stable across runs of the same state."""
    import hashlib
    payload = "|".join("%s=%s" % (name, metrics.get(name, 0))
                       for name in sorted(metrics))
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()[:16]


def build(answers, truth=None, metrics=None, cells=0, byte_count=0):
    """Build the complete eighteen-field summary for ``answers``."""
    metrics = dict(metrics or {})
    answers = list(answers or [])
    refused = int(metrics.get("refused", 0))
    reasons = dict(metrics.get("refused_by_kind", {}) or {})

    exact = 0
    wanted = truth_map(truth)
    for hit in answers:
        target = wanted.get(str(hit.get("rid")))
        if target is None:
            continue
        if (int(hit.get("total", 0)), [str(item) for item in hit.get("head", [])]) == target:
            exact += 1

    answered = len(answers)
    summary = {
        SEEN: int(metrics.get("rows_seen", 0)),
        KEPT: int(metrics.get("accepted", 0)),
        DISCARDED: refused,
        REASONS: reasons,
        PROBES: int(metrics.get("probes_seen", 0)),
        ANSWERED: answered,
        REFUSED: int(metrics.get("probes_refused", 0)),
        MATCHED: exact,
        SHARE: (float(exact) / answered) if answered else 0.0,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(cells),
        DIGEST: fingerprint(metrics),
        BYTES: int(byte_count),
    }
    return summary

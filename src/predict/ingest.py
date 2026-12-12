"""Strict intake for the 客户端预测同步 pipeline.

Every record is validated field by field before it is allowed into the
counters.  A record that does not fit the schema is refused with a reason that
is accounted for in the summary.  A probe is refused the same way, so a bad
probe can never read a cell or disturb the answers given to good probes.
"""

from __future__ import annotations

WORDS = ('snap', 'blend', 'auth', 'hold', 'swap')
CODES = ('match', 'drift', 'snap', 'hold')
RANGES = {
    'tick': (0, 9),
    'lead': (0, 12),
    'depth': (1, 64),
}
MAX_ID = 18
MAX_WANT = 6
FACETS = ('path', 'verdict', 'tickb', 'leadb', 'gapb')
FACET_KEYS = {
    'path': WORDS,
    'verdict': CODES,
    'tickb': ('t0', 't1', 't2', 't3'),
    'leadb': ('l0', 'l1', 'l2', 'l3'),
    'gapb': ('g0', 'g1', 'g2', 'g3'),
}

ID_FIELD = 'packet'
FIELD_ORDER = ('packet', 'path', 'verdict', 'tick', 'lead', 'depth')

REASONS = {
    'shape': 'record is not a mapping',
    'missing': 'a required field is missing',
    'identifier': 'packet value is not a plain identifier',
    'duplicate': 'packet repeats an earlier one',
    'path': 'path is not one of the known words',
    'verdict': 'verdict is not one of the known codes',
    'tick': 'tick is out of range or not a number',
    'lead': 'lead is out of range or not a number',
    'depth': 'depth is out of range or not a number',
}
PROBE_REASONS = {
    'shape': 'probe is not a mapping',
    'missing': 'a required probe field is missing',
    'duplicate': 'probe rid repeats an earlier one',
    'facet': 'facet is not one of the known families',
    'key': 'key does not belong to this family',
    'want': 'want is out of range or not a number',
}


class Rejected(ValueError):
    """Kept for callers that expect a refusal type."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _refuse(reason):
    return {"record": None, "reason": reason}


def _identifier(value):
    """Return the canonical identifier, or ``None`` when it is unusable."""
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or len(text) > MAX_ID:
        return None
    if not text.isprintable() or any(char.isspace() for char in text):
        return None
    return text


def _word(value, allowed):
    if not isinstance(value, str):
        return None
    text = value.strip().lower()
    return text if text in allowed else None


def _number(value, field):
    """Return an integral in-range value, or ``None`` when it is unusable."""
    low, high = RANGES[field]
    if isinstance(value, bool):
        return None
    if isinstance(value, float):
        if not value.is_integer():
            return None
        value = int(value)
    if not isinstance(value, int):
        return None
    if not low <= value <= high:
        return None
    return value


def normalize_record(raw, meter=None):
    """Validate one record and return its canonical form or a refusal."""
    bump(meter, "ingest_ops")
    if not isinstance(raw, dict):
        return _refuse('shape')
    if any(name not in raw for name in FIELD_ORDER):
        return _refuse('missing')
    identifier = _identifier(raw[ID_FIELD])
    if identifier is None:
        return _refuse('identifier')
    word = _word(raw['path'], WORDS)
    if word is None:
        return _refuse('path')
    code = _word(raw['verdict'], CODES)
    if code is None:
        return _refuse('verdict')
    record = {ID_FIELD: identifier, 'path': word, 'verdict': code}
    for name in ('tick', 'lead', 'depth'):
        value = _number(raw[name], name)
        if value is None:
            return _refuse(name)
        record[name] = value
    return {"record": record, "reason": None}


def ingest_batch(rows, meter=None, seen=None, on_accept=None):
    """Validate a batch of records, refusing dirty ones and duplicates.

    ``seen`` is the set of identifiers already ingested; it is updated in place
    so later batches keep refusing repeats.  When ``on_accept`` is supplied,
    each accepted record is handed to it instead of being accumulated, which
    keeps memory flat for a single large batch.
    """
    seen = set() if seen is None else seen
    accepted = []
    accepted_count = [0]
    refused = []
    reasons = {}
    for raw in rows:
        bump(meter, "rows_seen")
        result = normalize_record(raw, meter)
        if result["record"] is None:
            reason = result["reason"]
        elif result["record"][ID_FIELD] in seen:
            reason = 'duplicate'
        else:
            reason = None
            seen.add(result["record"][ID_FIELD])
            if on_accept is None:
                accepted.append(result["record"])
            else:
                on_accept(result["record"])
            accepted_count[0] += 1
        if reason is not None:
            refused.append((raw, reason))
            reasons[reason] = reasons.get(reason, 0) + 1
        else:
            bump(meter, "accepted")
    return {"accepted": accepted, "accepted_count": accepted_count[0],
            "refused": refused, "reasons": reasons}


def _facet(value):
    if not isinstance(value, str):
        return None
    text = value.strip().lower()
    return text if text in FACETS else None


def _key(facet, value):
    if not isinstance(value, str):
        return None
    text = value.strip().lower()
    return text if text in FACET_KEYS.get(facet, ()) else None


def normalize_request(raw, meter=None):
    """Validate one probe and return its canonical form or a refusal."""
    bump(meter, "probes_seen")
    if not isinstance(raw, dict):
        return {"probe": None, "reason": 'shape'}
    identifier = _identifier(raw.get("rid"))
    if identifier is None:
        return {"probe": None, "reason": 'missing' if "rid" not in raw else 'identifier'}
    facet = _facet(raw.get("facet"))
    if facet is None:
        return {"probe": None, "reason": 'facet'}
    key = _key(facet, raw.get("key"))
    if key is None:
        return {"probe": None, "reason": 'key'}
    want = raw.get("want")
    if isinstance(want, bool) or not isinstance(want, int):
        return {"probe": None, "reason": 'want'}
    if not 1 <= want <= MAX_WANT:
        return {"probe": None, "reason": 'want'}
    return {"probe": {"rid": identifier, "facet": facet, "key": key, "want": want},
            "reason": None}


def request_batch(requests, meter=None, seen=None, on_accept=None):
    """Validate a batch of probes, refusing dirty ones and duplicate rids."""
    seen = set() if seen is None else seen
    accepted = []
    accepted_count = [0]
    refused = []
    reasons = {}
    for raw in requests:
        bump(meter, "requests_seen")
        result = normalize_request(raw, meter)
        if result["probe"] is None:
            reason = result["reason"]
        elif result["probe"]["rid"] in seen:
            reason = 'duplicate'
        else:
            reason = None
            seen.add(result["probe"]["rid"])
            if on_accept is None:
                accepted.append(result["probe"])
            else:
                on_accept(result["probe"])
            accepted_count[0] += 1
        if reason is not None:
            refused.append((raw, reason))
            reasons[reason] = reasons.get(reason, 0) + 1
        else:
            bump(meter, "answered")
    return {"accepted": accepted, "accepted_count": accepted_count[0],
            "refused": refused, "reasons": reasons}

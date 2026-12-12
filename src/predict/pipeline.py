"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

The pipeline folds a batch into the counters, answers the probes it is given
and writes one byte string for the whole state.  The snapshot is self
describing, so it opens again without any live Python state and without the
environment that wrote it.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"NPP1:SNP:"
VERSION = "1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self, capacity=cache_module.DEFAULT_CAPACITY, top=6):
        self._index = index_module.Index(top=top)
        self._cache = cache_module.Cache(self._index, capacity=capacity)
        self._meter = {}
        self._answers = []
        self._seen = set()
        self._refused = 0
        self._probe_refused = 0
        self._refused_reasons = {}
        self._probe_reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        batch = ingest.ingest_batch(
            rows, self._meter, seen=self._seen,
            on_accept=lambda record: self._index.add(record, self._meter))
        refused = len(batch["refused"])
        self._refused += refused
        for reason, count in batch["reasons"].items():
            self._refused_reasons[reason] = self._refused_reasons.get(reason, 0) + count
        self._meter["refused"] = self._refused
        self._meter["refused_by_kind"] = dict(self._refused_reasons)
        return {"accepted": batch["accepted_count"], "rejected": refused,
                "refused": batch["refused"]}

    def query(self, requests):
        requests = list(requests)
        # A replay of the same probes answers all of them again; only repeats
        # inside one batch are refused.
        batch = ingest.request_batch(requests, self._meter, seen=set())
        answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        for reason, count in batch["reasons"].items():
            self._probe_reasons[reason] = self._probe_reasons.get(reason, 0) + count
        self._probe_refused += len(batch["refused"])
        self._meter["probe_refused_by_kind"] = dict(self._probe_reasons)
        self._meter["probes_refused"] = self._probe_refused
        self._answers = answers
        return answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        """Encode the whole state as one self-contained byte string."""
        index_data = self._index.dump()
        cache_data = self._cache.dump()
        header = HEADER + ("v%s;cap=%d;top=%d;idx=%d;cac=%d|" % (
            VERSION, self._cache.capacity(), self._index._top,
            len(index_data), len(cache_data))).encode("utf-8")
        return header + index_data + cache_data

    @classmethod
    def load(cls, snapshot):
        """Open a snapshot into an independent pipeline."""
        position = snapshot.find(b"|")
        if not snapshot.startswith(HEADER) or position < 0:
            raise ValueError("bad snapshot header")
        fields = snapshot[len(HEADER):position].decode("utf-8").split(";")
        parsed = dict(field.split("=", 1) for field in fields if "=" in field)
        capacity = int(parsed.get("cap", cache_module.DEFAULT_CAPACITY))
        top = int(parsed.get("top", 6))
        rest = snapshot[position + 1:]
        index_length = int(parsed["idx"])
        cache_length = int(parsed["cac"])
        index_data = rest[:index_length]
        cache_data = rest[index_length:index_length + cache_length]
        if (len(rest) != index_length + cache_length
                or len(index_data) != index_length
                or len(cache_data) != cache_length):
            raise ValueError("snapshot length does not match its header")
        pipe = cls(capacity=capacity, top=top)
        pipe._index = index_module.Index.load(index_data, top=top)
        pipe._cache = cache_module.Cache.load(pipe._index, cache_data, capacity)
        # The cells keep the identifiers needed to refuse the common repeats
        # after a reopen; a full replay ledger would cost more bytes than the
        # stored state is allowed to carry.
        for identifier in pipe._index.records():
            pipe._seen.add(identifier)
        return pipe

    def report(self, truth=None):
        snapshot = self.snapshot()
        summary = report_module.build(
            self._answers, truth, self.metrics(),
            cells=self._index.entries(), byte_count=len(snapshot))
        return summary


def run(rows, requests, truth=None, capacity=cache_module.DEFAULT_CAPACITY):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline(capacity=capacity)
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(
        answers, truth, pipe.metrics(),
        cells=pipe.index.entries(), byte_count=len(snapshot))
    return {"answers": answers, "report": summary, "snapshot": snapshot,
            "bytes": len(snapshot)}

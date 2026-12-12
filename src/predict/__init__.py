"""客户端预测同步 service model.

``run(rows, requests, truth=None)`` is the one-shot entry point; ``Pipeline``
exposes the stages for callers that keep state between batches.
"""

from __future__ import annotations

from . import cache, codec, index, ingest, pipeline, query, report
from .pipeline import Pipeline, run

__all__ = ["Pipeline", "run", "cache", "codec", "index", "ingest", "pipeline",
           "query", "report"]
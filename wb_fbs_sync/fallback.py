"""Fallback eligibility and read-only scope discovery for the selected warehouse."""

import os
from itertools import batched
from uuid import uuid4

from .snapshot import SnapshotError, read_snapshot
from .wb import STOCK_BATCH_SIZE

FALLBACK_AMOUNT = 1
FALLBACK_TRIGGERS = {"source_missing", "source_stale"}


def source_key(source):
    try:
        return os.path.normcase(str(source.resolve()))
    except OSError as exc:
        raise SnapshotError("source_unreadable") from exc


def verify_missing_path(source):
    try:
        exchange_available = source.parent.is_dir() and not source.is_symlink()
    except OSError as exc:
        raise SnapshotError("source_unreadable") from exc
    if not exchange_available:
        raise SnapshotError("source_unreadable")


def require_outage(source):
    try:
        read_snapshot(source)
    except SnapshotError as exc:
        reason = str(exc)
        if reason not in FALLBACK_TRIGGERS:
            raise
        if reason == "source_missing":
            verify_missing_path(source)
        return reason
    raise SnapshotError("source_changed")


def build_proposal(api, warehouse, source, managed):
    catalog_targets = {target for targets in api.catalog().values() for target in targets}
    observed = {}
    for batch in batched(sorted(catalog_targets | managed), STOCK_BATCH_SIZE):
        observed.update(api.read_stocks(warehouse, batch))
    return {
        "id": uuid4().hex,
        "source": source,
        "targets": sorted(observed.keys() | managed),
        "known_zeroes": sum(amount == 0 for amount in observed.values()),
    }

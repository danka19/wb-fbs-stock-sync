"""Read a single CSV publication and plan unambiguous target quantities."""

import csv
import io
import os
import re
import stat
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

HEADER = ("баркод", "остаток")
WAREHOUSE_HEADER = ("баркод", "склад", "остаток")
MAX_AGE_SECONDS = 60 * 60
MAX_CSV_BYTES = 16 * 1024 * 1024
PROTECTIVE_QUANTITY = 0


class SnapshotError(Exception):
    """The source cannot authorize stock writes."""

    def __init__(self, reason, *, line=None):
        super().__init__(reason)
        self.line = line

@dataclass(frozen=True)
class Snapshot:
    rows: tuple[tuple[int, str, str], ...]
    stamp: tuple[int, int, int, int]
    pinned: bool = False


def file_stamp(info):
    # Windows can expose a different change time via a handle until the path is reopened.
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)


def check_stamp(path, stamp):
    try:
        current = path.stat()
    except OSError as exc:
        raise SnapshotError("source_changed") from exc
    if file_stamp(current) != stamp:
        raise SnapshotError("source_changed")
    return current


def check_publication(path, snapshot):
    current = check_stamp(path, snapshot.stamp)
    if not snapshot.pinned:
        check_age(current.st_mtime, time.time())


def check_age(mtime, now):
    age = now - mtime
    if age < 0:
        raise SnapshotError("source_future")
    if age > MAX_AGE_SECONDS:
        raise SnapshotError("source_stale")


def read_snapshot(path: Path, now=None, *, with_warehouse=False):
    try:
        published = path.stat()
    except FileNotFoundError as exc:
        raise SnapshotError("source_missing") from exc
    except OSError as exc:
        raise SnapshotError("source_unreadable") from exc
    if not stat.S_ISREG(published.st_mode):
        raise SnapshotError("source_unreadable")
    try:
        with path.open("rb") as stream:
            data = stream.read(MAX_CSV_BYTES + 1)
            opened = os.fstat(stream.fileno())
        if file_stamp(published) != file_stamp(opened) or file_stamp(opened) != file_stamp(path.stat()):
            raise SnapshotError("source_changed")
    except FileNotFoundError as exc:
        raise SnapshotError("source_changed") from exc
    except OSError as exc:
        raise SnapshotError("source_unreadable") from exc

    if len(data) > MAX_CSV_BYTES:
        raise SnapshotError("invalid_csv")
    try:
        source = io.StringIO(data.decode("utf-8-sig"), newline="")
        reader = csv.reader(source, delimiter=";", strict=True)
        header = WAREHOUSE_HEADER if with_warehouse else HEADER
        if tuple(next(reader, ())) != header:
            raise SnapshotError("invalid_csv", line=1)
        rows = []
        for row in reader:
            if len(row) != len(header):
                raise SnapshotError("invalid_csv", line=reader.line_num)
            rows.append((reader.line_num, *(value.strip() for value in row)))
    except csv.Error as exc:
        raise SnapshotError("invalid_csv", line=reader.line_num or 1) from exc
    except UnicodeError as exc:
        raise SnapshotError("invalid_csv") from exc
    if not rows:
        raise SnapshotError("invalid_csv")
    stamp = file_stamp(opened)
    current = check_stamp(path, stamp)
    observed_at = time.time() if now is None else now
    if with_warehouse:
        if current.st_mtime > observed_at:
            raise SnapshotError("source_future")
        return tuple(rows), stamp
    check_age(current.st_mtime, observed_at)
    return Snapshot(tuple(rows), stamp)


def plan_stock(rows, catalog, max_amount):
    candidates = defaultdict(dict)
    blocked = set()
    protective = set()
    issues = []
    max_digits = len(str(max_amount))
    for line, barcode, quantity in rows:
        targets = catalog.get(barcode, ())
        if len(targets) != 1:
            blocked.update(targets)
            reason = "ambiguous_barcode" if targets else "barcode_not_in_catalog"
            issues.append({"line": line, "reason": reason})
            continue
        target, = targets
        digits = quantity.lstrip("0") or "0"
        if re.fullmatch(r"-[0-9]+", quantity):
            amount = PROTECTIVE_QUANTITY
            if quantity[1:].strip("0"):
                protective.add(target)
                issues.append({"line": line, "target": target, "quantity": quantity,
                               "reason": "negative_quantity"})
        elif not re.fullmatch(r"[0-9]+", quantity) or len(digits) > max_digits:
            amount = -1
        else:
            amount = int(digits)
        if not 0 <= amount <= max_amount:
            blocked.add(target)
            issues.append({"line": line, "target": target, "reason": "invalid_quantity"})
            continue
        candidates[target].setdefault(amount, line)

    plan = {}
    for target, amounts in candidates.items():
        if len(amounts) > 1:
            protective.add(target)
            issues.append({"target": target, "lines": sorted(amounts.values()),
                           "quantities": sorted(amounts), "reason": "conflicting_quantities"})
        if target not in blocked:
            plan[target] = PROTECTIVE_QUANTITY if target in protective else next(iter(amounts))
    for issue in issues:
        target = issue.get("target")
        if target in protective and target in plan:
            issue["protective_quantity"] = PROTECTIVE_QUANTITY
    return plan, issues, protective & plan.keys()

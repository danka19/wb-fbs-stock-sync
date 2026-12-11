"""Single-writer orchestration for a fixed fulfillment publication."""

import json
import sqlite3
import time
from collections import defaultdict
from contextlib import contextmanager
from hashlib import sha256
from secrets import compare_digest, token_hex

from .marking import Marking, code_pool
from .snapshot import Snapshot, SnapshotError, check_stamp, read_snapshot
from .state import State
from .sync import StockSync
from .wb import ApiError, valid_id

ORDER_POLL_SECONDS = 5.0
STOCK_POLL_SECONDS = 60.0
MAX_CODE_BYTES = 1024 * 1024
SCHEMA = """
CREATE TABLE IF NOT EXISTS fulfillment_run (
    scope TEXT NOT NULL, run_id TEXT NOT NULL, fingerprint TEXT NOT NULL,
    first_trigger_intent TEXT, trigger_verified INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(scope, run_id)
);
"""


def json_digest(value):
    return sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


class FulfillmentSync:
    def __init__(self, source, codes_path, db_path, warehouses, trigger, articles, run_id, api,
                 *, allow_remote=False):
        if not isinstance(warehouses, dict) or not warehouses or any(
            not isinstance(name, str) or not name or not valid_id(warehouse)
            for name, warehouse in warehouses.items()
        ) or len(set(warehouses.values())) != len(warehouses):
            raise ValueError("warehouse mapping requires distinct FBS IDs")
        if trigger is not None and trigger not in warehouses:
            raise ValueError("trigger warehouse must appear in the warehouse mapping")
        if not articles or not run_id:
            raise ValueError("marked articles and run ID are required")
        if len({source.resolve(), codes_path.resolve(), db_path.resolve()}) != 3:
            raise ValueError("stock, marking and state paths must be distinct")
        self.source = source
        self.codes_path = codes_path
        self.warehouses = dict(warehouses)
        self.trigger = trigger
        self.api = api
        self.articles = frozenset(articles)
        self.run_id = run_id
        self.allow_remote = allow_remote
        self.state = State(db_path.resolve(), api.marketplace_url,
                           origins=(api.content_url, api.marketplace_url))
        self.connection = None
        self.released = False
        self.approval = None

    @contextmanager
    def session(self):
        with self.state.writer() as connection:
            self.nonce = token_hex(16)
            self.approval = None
            self.connection = connection
            connection.executescript(SCHEMA)
            self.api.restore_cooldowns(self.state.cooldowns(connection))
            try:
                yield self
            finally:
                self.released = False
                self.connection = None

    def budget(self):
        return self.api.pass_budget(lambda *pause: self.state.save_cooldown(self.connection, *pause))

    def read_codes(self):
        with self.codes_path.open("rb") as stream:
            data = stream.read(MAX_CODE_BYTES + 1)
        if len(data) > MAX_CODE_BYTES:
            raise ValueError("marking file exceeds size limit")
        return data

    def check_codes(self):
        try:
            intact = sha256(self.read_codes()).hexdigest() == self.code_digest
        except (OSError, ValueError) as exc:
            raise ApiError("code_source_unavailable") from exc
        if not intact:
            raise ApiError("code_source_changed")

    def run_state(self):
        return self.connection.execute("""
            SELECT fingerprint,first_trigger_intent,trigger_verified FROM fulfillment_run
            WHERE scope=? AND run_id=?
            """, (self.api.marketplace_url, self.run_id)).fetchone()

    def preview(self):
        if self.released:
            raise ValueError("an active fulfillment run uses its pinned publication")
        rows, self.stamp = read_snapshot(self.source, with_warehouse=True)
        by_warehouse = defaultdict(list)
        unknown = []
        for line, barcode, name, amount in rows:
            if name in self.warehouses:
                by_warehouse[name].append((line, barcode, amount))
            else:
                unknown.append({"line": line, "warehouse": name})
        self.snapshots = {name: Snapshot(tuple(items), self.stamp, pinned=True)
                          for name, items in by_warehouse.items()}
        self.unknown = unknown
        data = self.read_codes()
        try:
            codes, invalid_codes = code_pool(data)
        except UnicodeError as exc:
            raise ValueError("marking file must use UTF-8") from exc
        self.code_digest = sha256(data).hexdigest()
        with self.budget():
            self.available = self.api.fbs_warehouses()
        with self.budget():
            details = self.api.catalog(with_articles=True)
        self.catalog = {barcode: {target for target, _ in values} for barcode, values in details.items()}
        self.marking = Marking(self.connection, self.api, self.available & set(self.warehouses.values()),
                               self.articles, self.run_id, details, codes, self.check_codes)
        self.fingerprint = json_digest([self.run_id, self.api.marketplace_url, self.api.content_url,
                                        self.warehouses, self.trigger, sorted(self.articles),
                                        str(self.source.resolve()), self.stamp, self.code_digest])
        with self.budget():
            discovered = self.marking.discover()
        self.marking.save_discovery(discovered)
        reports = self.stock_pass(preview=True)
        check_stamp(self.source, self.stamp)
        self.check_codes()
        previous = self.run_state()
        same_run = previous is None or previous[0] == self.fingerprint
        trigger_delta = reports.get(self.trigger, {}).get("planned_targets", 0)
        resumed = bool(previous and same_run and previous[1])
        valid_trigger = self.trigger is None or resumed or trigger_delta > 0
        previewed = {"preview", "no_rows", "warehouse_unavailable"}
        ready = same_run and valid_trigger and all(
            record["status"] in previewed or (resumed and record.get("pending_targets"))
            for record in reports.values()
        )
        self.approval = json_digest([self.nonce, self.fingerprint]) if ready else None
        return {"ready": ready, "approval": self.approval, "trigger_delta": trigger_delta,
                "resumed": resumed, "run_source_matches": same_run,
                "warehouses": reports, "unknown_warehouses": unknown,
                "marking_codes": len(codes), "invalid_codes": invalid_codes,
                "eligible_orders_discovered": len(discovered)}

    def release(self, approval):
        if not self.approval or not compare_digest(approval, self.approval):
            raise ValueError("fulfillment approval must match this process and its successful preview")
        if self.api.remote and not self.allow_remote:
            raise ValueError("remote writes require explicit authorization")
        try:
            check_stamp(self.source, self.stamp)
            self.check_codes()
        except (ApiError, SnapshotError) as exc:
            raise ValueError("fulfillment inputs changed after preview") from exc
        with self.connection:
            self.connection.execute("""
                INSERT OR IGNORE INTO fulfillment_run(scope,run_id,fingerprint) VALUES (?,?,?)
                """, (self.api.marketplace_url, self.run_id, self.fingerprint))
        self.released = True
        self.next_orders = 0.0
        self.next_stock = 0.0
        self.order_error = None
        self.stock_reports = {}

    def note_trigger(self, intent_id):
        with self.connection:
            self.connection.execute("""
                UPDATE fulfillment_run SET first_trigger_intent=COALESCE(first_trigger_intent,?)
                WHERE scope=? AND run_id=?
                """, (intent_id, self.api.marketplace_url, self.run_id))

    def poll_orders(self, *, force=False):
        if time.monotonic() < self.next_orders and not force:
            return
        self.next_orders = time.monotonic() + ORDER_POLL_SECONDS
        try:
            self.check_codes()
            with self.budget():
                self.marking.poll()
        except ApiError as exc:
            self.order_error = exc.reason
        except sqlite3.Error:
            self.order_error = "order_state_unavailable"
        else:
            self.order_error = None

    def stock_pass(self, *, preview):
        reports = {}
        names = tuple(self.warehouses)
        if self.trigger is not None:
            names = (self.trigger, *(name for name in names if name != self.trigger))
        for name in names:
            warehouse = self.warehouses[name]
            snapshot = self.snapshots.get(name)
            if snapshot is None:
                reports[name] = {"warehouse": warehouse, "status": "no_rows"}
                continue
            scope = State(self.state.path, json.dumps([self.api.marketplace_url, warehouse]),
                          warehouse=warehouse, origins=self.state.origins)
            sync = StockSync(self.source, warehouse, self.api, scope, allow_writes=not preview)
            result = sync.run_scoped(
                self.connection, snapshot=snapshot, catalog=self.catalog, warehouses=self.available,
                after_batch=None if preview else self.poll_orders,
                before_write=self.note_trigger if name == self.trigger and not preview else None,
            )
            reports[name] = result
            if name == self.trigger and not preview and result["verified_updates"] > 0:
                with self.connection:
                    self.connection.execute("""
                        UPDATE fulfillment_run SET trigger_verified=1 WHERE scope=? AND run_id=?
                        """, (self.api.marketplace_url, self.run_id))
        return reports

    def cycle(self, *, due_only=False):
        if not self.released:
            raise ValueError("fulfillment is read-only until explicitly released")
        if not due_only or time.monotonic() >= self.next_stock:
            self.next_stock = time.monotonic() + STOCK_POLL_SECONDS
            self.stock_reports = self.stock_pass(preview=False)
        self.poll_orders(force=not due_only)
        _, attempted, verified = self.run_state()
        trigger_state = "not_configured" if self.trigger is None else (
            "verified" if verified else "attempted" if attempted else "not_triggered")
        return {"trigger": trigger_state,
                "warehouses": self.stock_reports, "orders": self.marking.report(),
                "order_poll_error": self.order_error, "unknown_warehouses": self.unknown}

"""SQLite state and the single-writer guard shared by service invocations."""

import json
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

RECOVERY_OUTCOMES = ("not-applied", "terminal-may-have-applied")
RECOVERED_UNVERIFIED = "operator_terminal_unverified"


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def utc_timestamp(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="milliseconds")

SCHEMA = """
CREATE TABLE IF NOT EXISTS confirmed (
    scope TEXT NOT NULL, target TEXT NOT NULL, amount INTEGER NOT NULL,
    PRIMARY KEY (scope, target)
);
CREATE TABLE IF NOT EXISTS pending (
    scope TEXT PRIMARY KEY, batch TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS recovery_audit (
    scope TEXT NOT NULL, intent_id TEXT NOT NULL, intent_mode TEXT NOT NULL,
    resolved_at TEXT NOT NULL, outcome TEXT NOT NULL, evidence_sha256 TEXT NOT NULL,
    PRIMARY KEY (scope, intent_id)
);
CREATE TABLE IF NOT EXISTS unverified (
    scope TEXT NOT NULL, target TEXT NOT NULL, amount INTEGER NOT NULL, reason TEXT NOT NULL,
    PRIMARY KEY (scope, target)
);
CREATE TABLE IF NOT EXISTS protected_target (
    scope TEXT NOT NULL, target TEXT NOT NULL, needs_restore INTEGER NOT NULL,
    PRIMARY KEY (scope, target)
);
CREATE TABLE IF NOT EXISTS rate_limit (
    origin TEXT PRIMARY KEY, not_before REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS status (
    scope TEXT PRIMARY KEY, report TEXT NOT NULL, last_complete TEXT
);
CREATE TABLE IF NOT EXISTS fallback_config (
    scope TEXT PRIMARY KEY, settings TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fallback_target (
    scope TEXT NOT NULL, target TEXT NOT NULL, handled INTEGER NOT NULL,
    dirty INTEGER NOT NULL, reason TEXT,
    PRIMARY KEY (scope, target)
);
"""


class WriterBusy(Exception):
    pass


class State:
    def __init__(self, path: Path, scope: str, *, warehouse=None, origins=()):
        self.path = path
        self.scope = scope
        self.warehouse = warehouse
        self.origins = frozenset(origins)

    @contextmanager
    def writer(self):
        guard_path = self.path.with_name(self.path.name + ".lock.sqlite")
        with closing(sqlite3.connect(guard_path, timeout=0)) as guard:
            try:
                guard.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                if exc.sqlite_errorcode == sqlite3.SQLITE_BUSY:
                    raise WriterBusy from exc
                raise
            with closing(sqlite3.connect(self.path)) as connection:
                connection.executescript(SCHEMA)
                yield connection

    def confirmed(self, connection):
        return {int(target): amount for target, amount in connection.execute(
            "SELECT target, amount FROM confirmed WHERE scope = ?", (self.scope,))}

    def pending(self, connection, *, promote=False):
        row = connection.execute("SELECT batch FROM pending WHERE scope = ?", (self.scope,)).fetchone()
        if not row:
            return {}
        batch = json.loads(row[0])
        if "amounts" not in batch:
            batch = {"mode": "ordinary", "amounts": batch}
        if promote and "id" not in batch:
            batch.update(id=uuid4().hex, recorded_at=utc_now(), legacy=True)
            with connection:
                connection.execute("UPDATE pending SET batch = ? WHERE scope = ?",
                                   (json.dumps(batch), self.scope))
        batch["amounts"] = {int(target): amount for target, amount in batch["amounts"].items()}
        return batch

    def describe_pending(self, connection, report, *, promote=False):
        pending = self.pending(connection, promote=promote)
        if pending:
            report.update(pending_targets=len(pending["amounts"]), pending_id=pending.get("id"),
                          pending_mode=pending["mode"], pending_recorded_at=pending.get("recorded_at"))
            if progress := pending.get("progress"):
                report["batch_progress"] = progress["batch_progress"]
                report["pending_verified_updates"] = progress["verified_updates"]
        return pending

    def unverified(self, connection):
        return {int(target): (amount, reason) for target, amount, reason in connection.execute(
            "SELECT target, amount, reason FROM unverified WHERE scope = ?", (self.scope,))}

    def protected(self, connection):
        return {int(target): bool(restore) for target, restore in connection.execute(
            "SELECT target, needs_restore FROM protected_target WHERE scope = ?", (self.scope,))}

    def note_protected_matches(self, connection, targets):
        with connection:
            connection.executemany("INSERT OR IGNORE INTO protected_target VALUES (?, ?, 0)",
                                   ((self.scope, str(target)) for target in targets))

    def release_observed_protection(self, connection, targets):
        with connection:
            self._clear_protection(connection, targets)

    def cooldowns(self, connection):
        return dict(connection.execute("SELECT origin, not_before FROM rate_limit"))

    def save_cooldown(self, connection, origin, not_before):
        with connection:
            self._record_cooldown(connection, origin, not_before)

    def _record_cooldown(self, connection, origin, not_before):
        connection.execute("""
            INSERT INTO rate_limit VALUES (?, ?)
            ON CONFLICT (origin) DO UPDATE SET
                not_before = MAX(rate_limit.not_before, excluded.not_before)
        """, (origin, not_before))

    def begin_batch(self, connection, batch, *, fallback=False, progress=None, protective=()):
        payload = {"mode": "fallback" if fallback else "ordinary", "amounts": batch,
                   "id": uuid4().hex, "recorded_at": utc_now(), "progress": progress}
        if protective:
            payload["protective"] = sorted(protective)
        with connection:
            connection.execute("INSERT INTO pending VALUES (?, ?)", (self.scope, json.dumps(payload)))
        return payload["id"]

    def discard_batch(self, connection, intent_id, cooldown=None):
        with connection:
            if cooldown:
                self._record_cooldown(connection, *cooldown)
            self._delete_intent(connection, intent_id)

    def _delete_intent(self, connection, intent_id):
        deleted = connection.execute("""
            DELETE FROM pending WHERE scope = ? AND json_extract(batch, '$.id') = ?
        """, (self.scope, intent_id))
        if deleted.rowcount != 1:
            raise sqlite3.IntegrityError("pending intent changed")

    def finish_batch(self, connection, intent_id, confirmed, unverified=(), *, fallback=False):
        with connection:
            self._finish_batch(connection, intent_id, confirmed, unverified, fallback=fallback)

    def _finish_batch(self, connection, intent_id, confirmed, unverified, *, fallback):
        protective = set(self.pending(connection).get("protective", ()))
        self._delete_intent(connection, intent_id)
        if fallback:
            self._record_fallback(connection, ((target, None) for target in confirmed), dirty=True)
            self._record_fallback(connection, ((target, reason) for target, _, reason in unverified), dirty=True)
        else:
            # A protective write can change WB without confirming a WMS quantity.
            connection.executemany("""
                INSERT INTO protected_target VALUES (?, ?, 1)
                ON CONFLICT (scope, target) DO UPDATE SET needs_restore = 1
            """, ((self.scope, str(target)) for target in protective))
            confirmed = {target: amount for target, amount in confirmed.items() if target not in protective}
            unverified = [(target, amount, reason) for target, amount, reason in unverified
                          if target not in protective]
            self._upsert_confirmed(connection, confirmed)
            connection.executemany("""
                INSERT INTO unverified VALUES (?, ?, ?, ?)
                ON CONFLICT (scope, target) DO UPDATE SET
                    amount = excluded.amount, reason = excluded.reason
            """, ((self.scope, str(target), amount, reason) for target, amount, reason in unverified))
            unresolved = [target for target, _, _ in unverified]
            self._clear_dirty(connection, unresolved)
            self._clear_protection(connection, unresolved)

    def resolve_batch(self, connection, pending, outcome, evidence_sha256, report):
        if outcome not in RECOVERY_OUTCOMES:
            raise ValueError("a supported terminal outcome is required")
        intent_id = pending["id"]
        with connection:
            if outcome == "not-applied":
                self._delete_intent(connection, intent_id)
            else:
                unverified = [(target, amount, RECOVERED_UNVERIFIED)
                              for target, amount in pending["amounts"].items()]
                self._finish_batch(connection, intent_id, {}, unverified, fallback=pending["mode"] == "fallback")
            connection.execute("INSERT INTO recovery_audit VALUES (?, ?, ?, ?, ?, ?)",
                               (self.scope, intent_id, pending["mode"], utc_now(), outcome, evidence_sha256))
            self._store_report(connection, report)

    def record_confirmed(self, connection, confirmed):
        with connection:
            self._upsert_confirmed(connection, confirmed)

    def _upsert_confirmed(self, connection, confirmed):
        connection.executemany("""
            INSERT INTO confirmed VALUES (?, ?, ?)
            ON CONFLICT (scope, target) DO UPDATE SET amount = excluded.amount
        """, ((self.scope, str(target), amount) for target, amount in confirmed.items()))
        connection.executemany("DELETE FROM unverified WHERE scope = ? AND target = ?",
                               ((self.scope, str(target)) for target in confirmed))
        self._clear_dirty(connection, confirmed)
        self._clear_protection(connection, confirmed)

    def _clear_protection(self, connection, targets):
        connection.executemany("DELETE FROM protected_target WHERE scope = ? AND target = ?",
                               ((self.scope, str(target)) for target in targets))

    def fallback_config(self, connection):
        row = connection.execute("SELECT settings FROM fallback_config WHERE scope = ?", (self.scope,)).fetchone()
        return json.loads(row[0]) if row else {}

    def save_fallback_config(self, connection, config, *, end_episode=False):
        with connection:
            connection.execute("""
                INSERT INTO fallback_config VALUES (?, ?)
                ON CONFLICT (scope) DO UPDATE SET settings = excluded.settings
            """, (self.scope, json.dumps(config)))
            if end_episode:
                connection.execute("DELETE FROM fallback_target WHERE scope = ? AND dirty = 0", (self.scope,))
                connection.execute("UPDATE fallback_target SET handled = 0, reason = NULL WHERE scope = ?",
                                   (self.scope,))

    def fallback_positions(self, connection):
        rows = connection.execute("SELECT target, handled, dirty, reason FROM fallback_target WHERE scope = ?",
                                  (self.scope,))
        return {int(target): (bool(handled), bool(dirty), reason) for target, handled, dirty, reason in rows}

    def record_fallback_matching(self, connection, matching):
        with connection:
            self._record_fallback(connection, ((target, None) for target in matching), dirty=False)

    def _record_fallback(self, connection, positions, *, dirty):
        connection.executemany("""
            INSERT INTO fallback_target VALUES (?, ?, 1, ?, ?)
            ON CONFLICT (scope, target) DO UPDATE SET handled = 1,
                dirty = MAX(fallback_target.dirty, excluded.dirty), reason = excluded.reason
        """, ((self.scope, str(target), dirty, reason) for target, reason in positions))

    def _clear_dirty(self, connection, targets):
        connection.executemany("DELETE FROM fallback_target WHERE scope = ? AND target = ?",
                               ((self.scope, str(target)) for target in targets))

    def save_report(self, connection, report):
        with connection:
            self._store_report(connection, report)

    def _store_report(self, connection, report):
        complete = report["finished_at"] if report["status"] == "complete" else None
        connection.execute("""
            INSERT INTO status VALUES (?, ?, ?)
            ON CONFLICT (scope) DO UPDATE SET report = excluded.report,
                last_complete = COALESCE(excluded.last_complete, status.last_complete)
        """, (self.scope, json.dumps(report), complete))
        report["last_complete"] = connection.execute(
            "SELECT last_complete FROM status WHERE scope = ?", (self.scope,)).fetchone()[0]

    def latest(self):
        if not self.path.is_file():
            return {}
        with closing(sqlite3.connect(f"{self.path.resolve().as_uri()}?mode=ro", uri=True)) as connection:
            connection.execute("BEGIN")
            table = connection.execute("SELECT 1 FROM sqlite_master WHERE name = 'status'").fetchone()
            if not table:
                return {}
            row = connection.execute(
                "SELECT report, last_complete FROM status WHERE scope = ?", (self.scope,)).fetchone()
            report = json.loads(row[0]) if row else {}
            if row:
                report["last_complete"] = row[1]
            for key in ("pending_targets", "pending_id", "pending_mode", "pending_recorded_at",
                        "pending_observed_matching", "pending_verified_updates"):
                report.pop(key, None)
            self.describe_pending(connection, report)
            report.setdefault("warehouse", self.warehouse)
            active = {origin: until for origin, until in self.cooldowns(connection).items()
                      if origin in self.origins and until > time.time()}
            if active:
                origin = max(active, key=active.get)
                report.update(active_pause_origin=origin, active_pause_until=utc_timestamp(active[origin]))
        return report

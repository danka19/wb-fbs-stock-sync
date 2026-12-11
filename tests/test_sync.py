import csv
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing, contextmanager
from email.utils import formatdate
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from unittest.mock import patch
from urllib.request import ProxyHandler, build_opener

from wb_fbs_sync.snapshot import MAX_AGE_SECONDS, SnapshotError, read_snapshot
from wb_fbs_sync.state import State, WriterBusy
from wb_fbs_sync.status import render_status, status_server
from wb_fbs_sync.sync import StockSync
from wb_fbs_sync.wb import PASS_ADMISSION_SECONDS, Wildberries

PROJECT = Path(__file__).resolve().parents[1]
CSV_HEADER = "баркод;остаток\n"


class FakeClock:
    def __init__(self, on_wait=None):
        self.now = time.time()
        self.start = time.monotonic()
        self.elapsed = 0.0
        self.on_wait = on_wait

    def time(self):
        return self.now + self.elapsed

    def monotonic(self):
        return self.start + self.elapsed

    def sleep(self, seconds):
        self.elapsed += seconds
        if seconds and self.on_wait:
            self.on_wait()


@contextmanager
def marketplace(warehouse, items, *, apply=True, write_status=204, omit_zero=False,
                duplicate_offset=None, on_stock_read=None, on_stock_write=None, retry_after=None,
                warehouse_response=None, retry_header="X-Ratelimit-Retry"):
    stock = dict.fromkeys(items.values(), 8)
    writes = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def respond(self, status, body=None):
            self.send_response(status)
            if status == 429 and retry_after is not None:
                self.send_header(retry_header, str(retry_after))
            self.end_headers()
            if body is not None:
                self.wfile.write(body if isinstance(body, bytes) else json.dumps(body).encode())

        def payload(self):
            return json.loads(self.rfile.read(int(self.headers["Content-Length"])))

        def do_GET(self):
            if self.path == "/api/v3/warehouses":
                default = [{"id": warehouse, "deliveryType": 1}]
                self.respond(200, default if warehouse_response is None else warehouse_response())
            else:
                self.respond(404)

        def do_POST(self):
            payload = self.payload()
            if self.path == "/content/v2/get/cards/list":
                cursor = payload["settings"]["cursor"]
                start = cursor.get("nmID", 0)
                page = list(items.items())[start:start + cursor["limit"]]
                self.respond(200, {"cards": [
                    {"sizes": [{"chrtID": size, "skus": [barcode]}]} for barcode, size in page
                ], "cursor": {"total": len(page), "nmID": start + len(page),
                              "updatedAt": "2026-12-10T12:00:00Z"}})
            elif self.path == f"/api/v3/stocks/{warehouse}":
                rows = [
                    {"chrtId": size, "amount": stock[size]}
                    for size in payload["chrtIds"] if size in stock and (stock[size] or not omit_zero)
                ]
                if rows and duplicate_offset is not None:
                    duplicate = {**rows[0], "amount": rows[0]["amount"] + duplicate_offset}
                    rows.append(duplicate)
                if on_stock_read is not None:
                    on_stock_read()
                self.respond(200, {"stocks": rows})
            else:
                self.respond(404)

        def do_PUT(self):
            if self.path != f"/api/v3/stocks/{warehouse}":
                self.respond(404)
                return
            batch = self.payload()["stocks"]
            writes.append(batch)
            status = write_status(len(writes)) if callable(write_status) else write_status
            if apply and status not in {403, 429}:
                stock.update((row["chrtId"], row["amount"]) for row in batch)
                if on_stock_write is not None and on_stock_write(stock, writes) is False:
                    return
            self.respond(status)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", stock, writes
        finally:
            server.shutdown()
            worker.join()


class SyncTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = root / "stocks.csv"
        self.state = root / "state.sqlite"

    def run_once(self, url, warehouse, rows, expected=0):
        self.source.write_text(CSV_HEADER + rows, encoding="utf-8")
        return self.fallback_command(url, warehouse, expected=expected)

    def fallback_command(self, url, warehouse, *options, mode="once", expected=0):
        self.args = ["--csv", str(self.source), "--state", str(self.state),
                     "--warehouse", str(warehouse), "--content-url", url,
                     "--marketplace-url", url, "--request-interval", "0"]
        result = self.cli(mode, *self.args, *options)
        self.assertEqual(expected, result.returncode, result.stderr + result.stdout)
        return json.loads(result.stdout)

    def test_fallback_approval_sale_restart_and_recovery(self):
        with marketplace(73, {"A": 11, "B": 12, "C": 13, "D": 14}) as (url, stock, writes):
            # D is catalogued but has neither a warehouse stock row nor accepted WMS history.
            del stock[14]
            self.run_once(url, 73, "A;0\nB;5\n")
            self.source.unlink()
            preview = self.fallback_command(url, 73, expected=1)
            self.assertEqual("fallback_approval_required", preview["status"])
            self.assertEqual(3, preview["fallback_scope_targets"])
            self.assertEqual(1, preview["fallback_known_zeroes"])
            self.assertEqual(1, len(writes))
            self.fallback_command(url, 73, "--proposal", preview["fallback_proposal"],
                                  mode="fallback-confirm")
            active = self.fallback_command(url, 73)
            self.assertEqual("fallback_active", active["status"])
            self.assertEqual({11: 1, 12: 1, 13: 1}, stock)
            self.assertEqual(3, active["fallback_handled"])
            stock[11] = 0  # The fallback unit has sold.
            again = self.fallback_command(url, 73)
            self.assertEqual(0, again["verified_updates"])
            self.assertEqual(2, len(writes))
            self.assertEqual(0, stock[11])
            recovered = self.run_once(url, 73, "A;0\nB;5\n", expected=1)
            self.assertEqual(2, recovered["fallback_restored"])
            self.assertEqual([{"target": 13, "reason": "fallback_without_wms"}], recovered["issues"])
            self.assertEqual({11: 0, 12: 5, 13: 1}, stock)
            self.run_once(url, 73, "A;0\nB;5\nC;0\n")
            self.assertEqual(0, stock[13])
            self.source.unlink()
            self.fallback_command(url, 73)
            self.assertEqual({11: 1, 12: 1, 13: 1}, stock)

    def test_stale_valid_snapshot_enters_fallback_and_old_invalid_snapshot_does_not(self):
        with marketplace(31, {"A": 41}) as (url, stock, writes):
            self.run_once(url, 31, "A;0\n")
            stamp = time.time() - MAX_AGE_SECONDS - 5
            os.utime(self.source, (stamp, stamp))
            preview = self.fallback_command(url, 31, expected=1)
            self.assertEqual("source_stale", preview["fallback_trigger"])
            self.fallback_command(url, 31, "--proposal", preview["fallback_proposal"],
                                  mode="fallback-confirm")
            self.source.write_text("invalid header\n", encoding="utf-8")
            os.utime(self.source, (stamp, stamp))
            invalid = self.fallback_command(url, 31, expected=1)
            self.assertEqual("invalid_csv", invalid["status"])
            self.assertEqual(1, len(writes))
            self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
            os.utime(self.source, (stamp, stamp))
            self.fallback_command(url, 31)
            self.assertEqual(1, stock[41])

    def test_refresh_requires_current_proposal_and_confirmation_binds_csv_path(self):
        with marketplace(61, {"A": 31}) as (url, stock, writes):
            first = self.fallback_command(url, 61, mode="fallback-preview")["fallback_proposal"]
            current = self.fallback_command(url, 61, mode="fallback-preview")["fallback_proposal"]
            self.assertNotEqual(first, current)
            old = self.fallback_command(url, 61, "--proposal", first, mode="fallback-confirm", expected=1)
            self.assertEqual("fallback_proposal_unavailable", old["status"])
            self.fallback_command(url, 61, "--proposal", current, mode="fallback-confirm")
            self.source = self.source.with_name("other.csv")
            different = self.fallback_command(url, 61, expected=1)
            self.assertEqual("fallback_source_mismatch", different["status"])
            self.assertFalse(writes)

    def test_fallback_partial_batch_resumes_without_replenishing_first_batch(self):
        items = {f"SKU{value}": value for value in range(1, 1002)}
        with marketplace(72, items, write_status=lambda call: 403 if call == 2 else 204) as (url, stock, writes):
            preview = self.fallback_command(url, 72, expected=1)
            self.fallback_command(url, 72, "--proposal", preview["fallback_proposal"], mode="fallback-confirm")
            first = self.fallback_command(url, 72, expected=1)
            self.assertEqual("write_rejected", first["status"])
            self.assertEqual(1000, first["fallback_handled"])
            self.assertEqual(8, stock[1001])
            stock[1] = 0
            second = self.fallback_command(url, 72)
            self.assertEqual(1001, second["fallback_handled"])
            self.assertEqual(0, stock[1])
            self.assertEqual([1000, 1, 1], [len(batch) for batch in writes])

    def test_fallback_unknown_put_blocks_resume_and_fresh_recovery(self):
        with marketplace(73, {"A": 11}, write_status=503) as (url, stock, writes):
            preview = self.fallback_command(url, 73, expected=1)
            self.fallback_command(url, 73, "--proposal", preview["fallback_proposal"], mode="fallback-confirm")
            failed = self.fallback_command(url, 73, expected=1)
            self.assertEqual("write_uncertain", failed["status"])
            self.assertEqual(1, stock[11])
            recovered = self.run_once(url, 73, "A;0\n", expected=1)
            self.assertEqual("write_uncertain", recovered["status"])
            self.assertEqual(1, len(writes))

    def test_sale_before_fallback_readback_remains_unverified_without_repeat(self):
        def sell_after_first_put(stock, writes):
            if len(writes) == 1:
                stock[11] = 0

        with marketplace(73, {"A": 11}, on_stock_write=sell_after_first_put) as (url, stock, writes):
            preview = self.fallback_command(url, 73, expected=1)
            self.fallback_command(url, 73, "--proposal", preview["fallback_proposal"], mode="fallback-confirm")
            first = self.fallback_command(url, 73, expected=1)
            repeated = self.fallback_command(url, 73, expected=1)
            self.assertEqual("fallback_partial", first["status"])
            self.assertEqual(first["issues"], repeated["issues"])
            self.assertEqual(0, stock[11])
            self.assertEqual(1, len(writes))
            self.run_once(url, 73, "A;4\n")
            self.assertEqual(4, stock[11])

    def test_fresh_csv_appearing_during_fallback_preflight_prevents_put(self):
        active = False

        def publish():
            if active:
                self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")

        with marketplace(25, {"A": 51}, on_stock_read=publish) as (url, stock, writes):
            preview = self.fallback_command(url, 25, expected=1)
            self.fallback_command(url, 25, "--proposal", preview["fallback_proposal"], mode="fallback-confirm")
            active = True
            report = self.fallback_command(url, 25, expected=1)
            self.assertEqual("source_changed", report["status"])
            self.assertEqual(8, stock[51])
            self.assertFalse(writes)

    def test_fresh_publication_during_last_stale_parse_prevents_fallback_put(self):
        real_reader = csv.reader
        reads = 0
        source = self.source

        class ReplacingReader:
            def __init__(self, reader, replace_at_end):
                self.reader = reader
                self.replace_at_end = replace_at_end

            @property
            def line_num(self):
                return self.reader.line_num

            def __iter__(self):
                return self

            def __next__(self):
                try:
                    return next(self.reader)
                except StopIteration:
                    if self.replace_at_end:
                        replacement = source.with_suffix(".tmp")
                        replacement.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
                        replacement.replace(source)
                    raise

        def publish_on_last_read(*args, **kwargs):
            nonlocal reads
            reads += 1
            return ReplacingReader(real_reader(*args, **kwargs), reads == 4)

        with marketplace(32, {"A": 41}) as (url, stock, writes):
            source.write_text(CSV_HEADER + "A;5\n", encoding="utf-8")
            stamp = time.time() - MAX_AGE_SECONDS - 5
            os.utime(source, (stamp, stamp))
            sync = StockSync(source, 32, Wildberries(url, url, "", interval=0),
                             State(self.state, "fallback-race"), allow_writes=True)
            preview = sync.run_once()
            sync.run_once(mode="fallback-confirm", proposal=preview["fallback_proposal"])
            with patch("wb_fbs_sync.snapshot.csv.reader", side_effect=publish_on_last_read):
                report = sync.run_once()
            self.assertEqual(4, reads)
            self.assertEqual("source_changed", report["status"])
            self.assertEqual(8, stock[41])
            self.assertFalse(writes)

    def cli(self, *args):
        return subprocess.run([sys.executable, "-m", "wb_fbs_sync", *args], cwd=PROJECT,
                              capture_output=True, encoding="utf-8", timeout=15)

    def local_sync(self, url, warehouse=53, state=None):
        return StockSync(self.source, warehouse, Wildberries(url, url, "", interval=0),
                         state or State(self.state, json.dumps([url, warehouse])), allow_writes=True)

    def test_positive_zero_and_status(self):
        with marketplace(23, {"001": 41, "002": 42}) as (url, stock, writes):
            report = self.run_once(url, 23, "001;5\n002;0\n")
            self.assertEqual({41: 5, 42: 0}, stock)
            self.assertEqual(1, len(writes))
            self.assertEqual(2, report["verified_updates"])
            self.assertEqual("complete", report["status"])
            page = self.cli("status", *self.args)
            self.assertEqual(0, page.returncode, page.stderr)
            self.assertIn("Verified updates</dt><dd>2", page.stdout)
            state = State(self.state, json.dumps([url, 23]))
            with status_server(state, 0) as server:
                worker = Thread(target=server.serve_forever, daemon=True)
                worker.start()
                try:
                    opener = build_opener(ProxyHandler({}))
                    with opener.open(f"http://127.0.0.1:{server.server_port}/", timeout=5) as response:
                        self.assertEqual("text/html", response.headers.get_content_type())
                        self.assertIn(b"Verified updates</dt><dd>2", response.read())
                finally:
                    server.shutdown()
                    worker.join()

    def test_different_warehouse_and_alias_conflict(self):
        with marketplace(73, {"0009": 2**63 + 19, "a": 127, "b": 127,
                              "c": 345}) as (url, stock, writes):
            report = self.run_once(url, 73, "0009;13\na;3\nb;0\nc;0\n", expected=1)
            self.assertEqual({2**63 + 19: 13, 127: 0, 345: 0}, stock)
            self.assertEqual(3, report["verified_updates"])
            self.assertEqual([0, 3], report["issues"][0]["quantities"])
            self.assertEqual("partial", report["status"])

    def test_same_wms_quantity_does_not_restore_sold_unit(self):
        with marketplace(29, {"A": 7, "B": 8}) as (url, stock, writes):
            self.run_once(url, 29, "A;5\nB;0\n")
            stock[7] = 4
            report = self.run_once(url, 29, "A;5\nB;3\n")
            self.assertEqual({7: 4, 8: 3}, stock)
            self.assertEqual([{"chrtId": 8, "amount": 3}], writes[-1])
            self.assertEqual(1, report["unchanged"])

    def test_204_requires_readback(self):
        with marketplace(53, {"A": 11}, apply=False) as (url, stock, writes):
            report = self.run_once(url, 53, "A;0\n", expected=1)
            self.assertEqual(8, stock[11])
            self.assertEqual(0, report["verified_updates"])
            self.assertEqual("mismatch", report["issues"][0]["reason"])

    def test_sale_before_readback_is_not_replenished_on_next_process(self):
        def sell_after_second_put(stock, writes):
            if len(writes) == 2:
                stock[11] -= 1

        with marketplace(53, {"A": 11, "B": 12},
                         on_stock_write=sell_after_second_put) as (url, stock, writes):
            complete = self.run_once(url, 53, "A;3\nB;4\n")
            self.run_once(url, 53, "A;5\nB;4\n", expected=1)
            self.assertEqual(4, stock[11])
            blocked = self.run_once(url, 53, "A;5\nB;0\n", expected=1)
            self.assertEqual(4, stock[11])
            self.assertEqual(0, stock[12])
            self.assertEqual([{"chrtId": 12, "amount": 0}], writes[-1])
            self.assertEqual("mismatch", blocked["issues"][0]["reason"])
            state = State(self.state, json.dumps([url, 53]))
            self.assertEqual(complete["finished_at"], state.latest()["last_complete"])
            # A new WMS value is actionable even if it equals an older verified value.
            self.run_once(url, 53, "A;3\nB;0\n")
            self.assertEqual([{"chrtId": 11, "amount": 3}], writes[-1])
            self.assertEqual(3, stock[11])

    def test_ambiguous_write_survives_restart_even_when_read_matches(self):
        with marketplace(53, {"A": 11}, write_status=503) as (url, stock, writes):
            report = self.run_once(url, 53, "A;0\n", expected=1)
            self.assertEqual("write_uncertain", report["status"])
            self.assertEqual(0, stock[11])
            next_report = self.run_once(url, 53, "A;2\n", expected=1)
            self.assertEqual("write_uncertain", next_report["status"])
            self.assertEqual(1, len(writes))

    def test_unknown_warehouse_is_never_written(self):
        with marketplace(53, {"A": 11}) as (url, stock, writes):
            report = self.run_once(url, 54, "A;0\n", expected=1)
            self.assertEqual("warehouse_unavailable", report["status"])
            self.assertFalse(writes)

    def test_malformed_warehouse_metadata_does_not_authorize_put(self):
        for fields in ({"deliveryType": True}, {"deliveryType": 1.0}, {"isDeleting": []}):
            with self.subTest(fields=fields), marketplace(53, {"A": 11},
                    warehouse_response=lambda: [{"id": 53, "deliveryType": 1, **fields}]) as (url, stock, writes):
                report = self.run_once(url, 53, "A;0\n", expected=1)
                self.assertEqual("warehouse_unavailable", report["status"])
                self.assertFalse(writes)

    def test_over_nested_json_is_diagnosed_and_next_pass_runs(self):
        responses = iter([b"[" * 5000 + b"]" * 5000, [{"id": 53, "deliveryType": 1}]])
        with marketplace(53, {"A": 11}, warehouse_response=lambda: next(responses)) as (url, stock, writes):
            rejected = self.run_once(url, 53, "A;0\n", expected=1)
            self.assertEqual("invalid_api_response", rejected["status"])
            self.assertFalse(writes)
            self.run_once(url, 53, "A;0\n")
            self.assertEqual(0, stock[11])

    def test_rate_limit_pause_survives_new_cli_process(self):
        warehouse_reads = []

        def list_warehouse():
            warehouse_reads.append(53)
            return [{"id": 53, "deliveryType": 1}]

        with marketplace(53, {"A": 11}, apply=False, write_status=429,
                         retry_after=30, warehouse_response=list_warehouse) as (url, stock, writes):
            rejected = self.run_once(url, 53, "A;0\n", expected=1)
            self.assertEqual("http_429", rejected["issues"][0]["reason"])
            paused = self.run_once(url, 53, "A;0\n", expected=1)
            self.assertEqual("rate_limit_cooldown", paused["status"])
            self.assertEqual(rejected["rate_limit_until"], paused["rate_limit_until"])
            self.assertEqual("deferred", paused["retry_disposition"])
            page = self.cli("status", *self.args).stdout
            self.assertIn("Active WB pause until (UTC)", page)
            self.assertNotIn("Last recorded WB pause until (UTC)", page)
            self.assertEqual(1, len(writes))
            self.assertEqual([53], warehouse_reads)

    def test_429_retries_only_the_rejected_put_and_exhausts_at_three_sends(self):
        for last_status in (204, 429):
            with self.subTest(last_status=last_status), marketplace(
                    53, {"A": 11, "B": 12, "C": 13}, retry_after=1,
                    write_status=lambda n: (204, 429, 429, last_status)[n - 1]) as (url, stock, writes):
                self.source.write_text(CSV_HEADER + "A;0\nB;2\nC;3\n", encoding="utf-8")
                sync = self.local_sync(url, state=State(self.state, f"retry-{last_status}"))
                clock = FakeClock()
                with patch("wb_fbs_sync.wb.time", clock), patch("wb_fbs_sync.sync.STOCK_BATCH_SIZE", 2):
                    report = sync.run_once()
                self.assertEqual([2, 1, 1, 1], [len(batch) for batch in writes])
                self.assertEqual(writes[1], writes[2])
                self.assertEqual(writes[2], writes[3])
                self.assertEqual(2.0, clock.elapsed)
                self.assertEqual("complete" if last_status == 204 else "write_rejected", report["status"])
                self.assertEqual("retried" if last_status == 204 else "exhausted", report["retry_disposition"])
                self.assertEqual(3 if last_status == 204 else 2, report["verified_updates"])
                self.assertEqual(3 if last_status == 204 else 8, stock[13])
                with sync.state.writer() as connection:
                    self.assertEqual({}, sync.state.pending(connection))

    def test_shared_deadline_stops_retry_before_socket(self):
        clock = FakeClock()

        def delay_first_response():
            clock.elapsed = PASS_ADMISSION_SECONDS - 2

        with marketplace(53, {"A": 11}, write_status=429, retry_after=3,
                         on_stock_read=delay_first_response) as (url, stock, writes):
            self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
            sync = self.local_sync(url)
            with patch("wb_fbs_sync.wb.time", clock):
                report = sync.run_once()
            self.assertEqual("request_budget_exhausted", report["status"])
            self.assertEqual("deferred", report["retry_disposition"])
            self.assertEqual(1, len(writes))
            self.assertEqual(8, stock[11])
            with sync.state.writer() as connection:
                self.assertEqual({}, sync.state.pending(connection))
                self.assertGreater(sync.state.cooldowns(connection)[url], clock.time())

    def test_http_date_retry_after_defers_and_persists_exact_pause(self):
        clock = FakeClock()
        resume_at = int(clock.time()) + 30
        with marketplace(53, {"A": 11}, write_status=429, retry_header="Retry-After",
                         retry_after=formatdate(resume_at, usegmt=True)) as (url, stock, writes):
            self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
            sync = self.local_sync(url)
            with patch("wb_fbs_sync.wb.time", clock):
                report = sync.run_once()
                restarted = self.local_sync(url).run_once()
            self.assertEqual("deferred", report["retry_disposition"])
            self.assertEqual("rate_limit_cooldown", restarted["status"])
            self.assertEqual(1, len(writes))
            self.assertEqual(8, stock[11])
            with sync.state.writer() as connection:
                self.assertAlmostEqual(resume_at, sync.state.cooldowns(connection)[url])

    def test_failed_recovery_report_rolls_back_release_and_audit(self):
        with marketplace(53, {"A": 11}, write_status=503) as (url, stock, writes):
            sync = self.local_sync(url)
            self.source.write_text(CSV_HEADER + "A;8\n", encoding="utf-8")
            first = sync.run_once()
            self.assertEqual("complete", first["status"])
            self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
            pending = sync.run_once()
            with sync.state.writer() as connection:
                connection.execute("""
                    CREATE TRIGGER fail_recovery_report BEFORE INSERT ON status
                    WHEN json_extract(NEW.report, '$.status') = 'recovery_recorded'
                    BEGIN SELECT RAISE(ABORT, 'synthetic status write failure'); END
                """)
            with self.assertRaises(sqlite3.IntegrityError):
                sync.recover(pending["pending_id"], "terminal-may-have-applied", "synthetic terminal evidence")
            status = sync.state.latest()
            self.assertEqual(pending["pending_id"], status["pending_id"])
            self.assertEqual(first["finished_at"], status["last_complete"])
            self.assertEqual(1, len(writes))
            with sync.state.writer() as connection:
                self.assertEqual({}, sync.state.unverified(connection))
                self.assertEqual(0, connection.execute("SELECT COUNT(*) FROM recovery_audit").fetchone()[0])

    def test_deadline_after_journal_clears_unsent_intent(self):
        clock = FakeClock()

        class SlowState(State):
            def begin_batch(self, connection, batch, **options):
                result = super().begin_batch(connection, batch, **options)
                clock.elapsed = PASS_ADMISSION_SECONDS
                return result

        with marketplace(53, {"A": 11}) as (url, _, writes):
            self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
            sync = self.local_sync(url, state=SlowState(self.state, json.dumps([url, 53])))
            with patch("wb_fbs_sync.wb.time", clock):
                report = sync.run_once()
            self.assertEqual("request_budget_exhausted", report["status"])
            self.assertFalse(writes)
            with sync.state.writer() as connection:
                self.assertEqual({}, sync.state.pending(connection))

    def test_deadline_after_204_keeps_fence_without_another_http_request(self):
        clock = FakeClock()
        stock_reads = []

        def delay_response(*_):
            clock.elapsed = PASS_ADMISSION_SECONDS

        with marketplace(53, {"A": 11}, on_stock_write=delay_response,
                         on_stock_read=lambda: stock_reads.append(True)) as (url, stock, writes):
            self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
            sync = self.local_sync(url)
            with patch("wb_fbs_sync.wb.time", clock):
                report = sync.run_once()
            self.assertEqual("verification_unavailable", report["status"])
            self.assertEqual("request_budget_exhausted", report["issues"][0]["reason"])
            self.assertEqual(1, len(stock_reads))
            self.assertEqual(1, len(writes))
            self.assertEqual(0, stock[11])
            restart = self.local_sync(url).run_once()
            self.assertEqual("write_uncertain", restart["status"])
            self.assertEqual(report["pending_id"], restart["pending_id"])
            self.assertEqual(1, restart["pending_observed_matching"])

    def test_atomic_429_rejection_and_source_recheck_for_fresh_and_fallback(self):
        for fallback in (False, True):
            with self.subTest(fallback=fallback), marketplace(
                    53, {"A": 11}, write_status=429, retry_after=1) as (url, stock, writes):
                sync = self.local_sync(url)
                self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
                if fallback:
                    preview = sync.run_once(mode="fallback-preview")
                    sync.run_once(mode="fallback-confirm", proposal=preview["fallback_proposal"])
                    self.source.unlink()

                def publish_during_wait():
                    with closing(sqlite3.connect(self.state)) as connection:
                        self.assertEqual({}, sync.state.pending(connection))
                        self.assertIn(url, sync.state.cooldowns(connection))
                    replacement = self.source.with_suffix(".tmp")
                    replacement.write_text(CSV_HEADER + "A;4\n", encoding="utf-8")
                    replacement.replace(self.source)

                with patch("wb_fbs_sync.wb.time", FakeClock(publish_during_wait)):
                    report = sync.run_once()
                self.assertEqual("source_changed", report["status"])
                self.assertEqual("deferred", report["retry_disposition"])
                self.assertEqual(1, len(writes))
                self.assertEqual(8, stock[11])

    def test_second_batch_403_preserves_first_batch_and_last_complete(self):
        with marketplace(53, {f"B{i}": i for i in range(1, 6)},
                         write_status=lambda n: 403 if n == 2 else 204) as (url, stock, writes):
            previous = self.run_once(url, 53, "B1;8\n")
            self.source.write_text(CSV_HEADER + "B1;2\nB2;2\nB3;8\nB4;2\nB5;2\n", encoding="utf-8")
            with patch("wb_fbs_sync.sync.STOCK_BATCH_SIZE", 2):
                report = self.local_sync(url).run_once()
            self.assertEqual("write_rejected", report["status"])
            self.assertEqual("http_403", report["issues"][0]["reason"])
            self.assertEqual(2, report["verified_updates"])
            self.assertEqual({"ordinal": 2, "total": 3, "affected_targets": 1,
                              "later_untouched_targets": 1}, report["batch_progress"])
            self.assertEqual(previous["finished_at"], report["last_complete"])
            self.assertEqual({1: 2, 2: 2, 3: 8, 4: 8, 5: 8}, stock)
            self.assertEqual(2, len(writes))
            page = self.cli("status", *self.args).stdout
            self.assertIn("Batch 2 of 3", page)
            self.assertIn("Positions untouched in later batches</dt><dd>1", page)

    def test_operator_recovery_checks_exact_id_audits_and_does_not_replay_a_sale(self):
        stock_reads = []
        warehouse_reads = []

        def warehouse_response():
            warehouse_reads.append(True)
            return [{"id": 53, "deliveryType": 1}]

        with marketplace(53, {"A": 11, "B": 12},
                         write_status=lambda n: 503 if n == 1 else 204,
                         warehouse_response=warehouse_response,
                         on_stock_read=lambda: stock_reads.append(True)) as (url, stock, writes):
            failed = self.run_once(url, 53, "A;4\nB;8\n", expected=1)
            intent = failed["pending_id"]
            page = self.cli("status", *self.args).stdout
            self.assertIn(intent, page)
            self.assertIn("A matching stock read alone is insufficient", page)
            stock[11] = 3
            evidence = "synthetic confirmation 52"
            options = ("--outcome", "terminal-may-have-applied", "--evidence-ref", evidence)
            database = self.state.read_bytes()
            wrong = self.fallback_command(url, 53, "--intent", "wrong", *options, mode="recover", expected=1)
            self.assertEqual("recovery_intent_mismatch", wrong["status"])
            self.assertEqual(intent, wrong["pending_id"])
            self.assertEqual(database, self.state.read_bytes())
            recovery = self.fallback_command(url, 53, "--intent", intent, *options, mode="recover")
            self.assertEqual("recovery_recorded", recovery["status"])
            self.assertEqual((1, 1, 2), (len(writes), len(warehouse_reads), len(stock_reads)))
            with closing(sqlite3.connect(self.state)) as connection:
                self.assertEqual((intent, "ordinary", "terminal-may-have-applied",
                                  sha256(evidence.encode()).hexdigest()), connection.execute(
                    "SELECT intent_id, intent_mode, outcome, evidence_sha256 FROM recovery_audit").fetchone())
            self.assertNotIn(evidence.encode(), self.state.read_bytes())
            self.fallback_command(url, 53, "--intent", intent, *options, mode="recover", expected=1)
            self.run_once(url, 53, "A;4\nB;0\n", expected=1)
            self.assertEqual({11: 3, 12: 0}, stock)
            self.assertEqual([{"chrtId": 12, "amount": 0}], writes[-1])
            self.run_once(url, 53, "A;0\nB;0\n")
            self.assertEqual(0, stock[11])

    def test_legacy_intents_are_promoted_by_writer_and_get_new_ids_for_same_payload(self):
        for mode in ("ordinary", "fallback"):
            with self.subTest(mode=mode), marketplace(53, {"A": 11}) as (url, stock, writes):
                state = State(self.state, json.dumps([url, 53]))
                payload = {"11": 0} if mode == "ordinary" else {"mode": "fallback", "amounts": {"11": 1}}

                def install_legacy():
                    with state.writer() as connection, connection:
                        connection.execute("INSERT INTO pending VALUES (?, ?)",
                                           (state.scope, json.dumps(payload)))

                install_legacy()
                database = self.state.read_bytes()
                self.assertIsNone(state.latest()["pending_id"])
                self.assertEqual(database, self.state.read_bytes())
                sync = self.local_sync(url, state=state)
                rejected = sync.recover("wrong", "not-applied", "synthetic evidence")
                self.assertEqual("recovery_intent_mismatch", rejected["status"])
                self.assertIsNone(rejected["pending_id"])
                self.assertEqual(database, self.state.read_bytes())
                promoted = sync.run_once()
                intent = promoted["pending_id"]
                self.assertIsNotNone(promoted["pending_recorded_at"])
                self.assertEqual(mode, promoted["pending_mode"])
                self.assertEqual(intent, state.latest()["pending_id"])
                self.assertEqual("recovery_recorded",
                                 sync.recover(intent, "not-applied", "synthetic evidence")["status"])
                self.assertFalse(writes)
                self.assertEqual(8, stock[11])
                install_legacy()
                replacement = sync.run_once()
                stale = sync.recover(intent, "not-applied", "older evidence")
                self.assertEqual("recovery_intent_mismatch", stale["status"])
                self.assertNotEqual(intent, stale["pending_id"])
                self.assertEqual(replacement["pending_id"], stale["pending_id"])

    def test_fallback_terminal_recovery_preserves_sale_then_restores_fresh_zero(self):
        with marketplace(53, {"A": 11},
                         write_status=lambda n: 503 if n == 1 else 204) as (url, stock, writes):
            self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
            preview = self.fallback_command(url, 53, mode="fallback-preview")
            self.fallback_command(url, 53, "--proposal", preview["fallback_proposal"], mode="fallback-confirm")
            self.source.unlink()
            failed = self.fallback_command(url, 53, expected=1)
            self.assertEqual("fallback", failed["pending_mode"])
            self.assertEqual(1, stock[11])
            stock[11] = 0
            self.fallback_command(url, 53, "--intent", failed["pending_id"],
                                  "--outcome", "terminal-may-have-applied", "--evidence-ref", "WB-test-57",
                                  mode="recover")
            blocked = self.fallback_command(url, 53, expected=1)
            self.assertEqual("fallback_partial", blocked["status"])
            self.assertEqual(1, blocked["fallback_handled"])
            self.assertEqual(1, len(writes))
            self.assertEqual(0, stock[11])
            stock[11] = 1
            restored = self.run_once(url, 53, "A;0\n")
            self.assertEqual(1, restored["fallback_restored"])
            self.assertEqual(0, stock[11])

    def test_actual_serve_writer_excludes_once_and_crash_leaves_same_intent(self):
        applied = Event()
        release = Event()

        def delay_put_response(*_):
            applied.set()
            release.wait(10)
            return False

        with marketplace(53, {"A": 11}, on_stock_write=delay_put_response) as (url, stock, writes):
            self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
            args = ["--csv", str(self.source), "--state", str(self.state), "--warehouse", "53",
                    "--content-url", url, "--marketplace-url", url, "--request-interval", "0"]
            state = State(self.state, json.dumps([url, 53]))
            with subprocess.Popen([sys.executable, "-m", "wb_fbs_sync", "serve", *args, "--status-port", "0"],
                                  cwd=PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
                try:
                    self.assertTrue(applied.wait(5))
                    intent = state.latest()["pending_id"]
                    conflict = self.cli("once", *args)
                    self.assertEqual(2, conflict.returncode)
                    self.assertIn("writer lock", conflict.stderr)
                finally:
                    process.kill()
                    process.communicate(timeout=5)
                    release.set()
            restart = self.fallback_command(url, 53, expected=1)
            self.assertEqual("write_uncertain", restart["status"])
            self.assertEqual(intent, restart["pending_id"])
            self.assertEqual(1, restart["pending_observed_matching"])
            self.assertEqual(1, len(writes))
            self.assertEqual(0, stock[11])

    def test_structural_error_prevents_all_writes(self):
        with marketplace(53, {"A": 11}) as (url, stock, writes):
            report = self.run_once(url, 53, "A;0\nB;1;extra\n", expected=1)
            self.assertEqual("invalid_csv", report["status"])
            self.assertEqual([{"reason": "invalid_csv", "line": 3}], report["issues"])
            self.assertFalse(writes)

    def test_absent_readback_is_not_an_explicit_zero(self):
        with marketplace(53, {"A": 11}, omit_zero=True) as (url, stock, writes):
            report = self.run_once(url, 53, "A;0\n", expected=1)
            self.assertEqual(1, len(writes))
            self.assertEqual("missing_readback", report["issues"][0]["reason"])

    def test_identical_stock_rows_coalesce_but_conflicting_rows_block_writes(self):
        for offset in (0, 1):
            with self.subTest(offset=offset), marketplace(80 + offset, {"D": 18},
                                                        duplicate_offset=offset) as (url, stock, writes):
                report = self.run_once(url, 80 + offset, "D;2\n", expected=offset)
                if offset:
                    self.assertEqual("conflicting_stock_response", report["status"])
                    self.assertFalse(writes)
                else:
                    self.assertEqual(2, stock[18])
                    self.assertEqual(1, report["verified_updates"])

    def test_invalid_quantity_blocks_valid_alias_for_same_target(self):
        with marketplace(53, {"A": 11, "B": 11, "C": 12}) as (url, stock, writes):
            self.run_once(url, 53, "A;6\nB;invalid\nC;0\nC;0\n", expected=1)
            self.assertEqual({11: 8, 12: 0}, stock)
            self.assertEqual([[{"chrtId": 12, "amount": 0}]], writes)

    def test_defensive_zero_restores_same_last_good_amount_after_restart(self):
        with marketplace(53, {"A": 11, "ALIAS": 11, "B": 12}) as (url, stock, writes):
            self.run_once(url, 53, "A;8\nB;8\n")
            report = self.run_once(url, 53, "A;8\nALIAS;12\nB;-3\n", expected=1)
            self.assertEqual({11: 0, 12: 0}, stock)
            self.assertEqual(2, report["verified_updates"])
            self.assertEqual(2, report["protective_verified_updates"])
            self.assertIn("-3", self.cli("status", *self.args).stdout)
            self.assertIn("8, 12", self.cli("status", *self.args).stdout)
            self.run_once(url, 53, "A;8\nALIAS;12\nB;-3\n", expected=1)
            self.assertEqual(1, len(writes))
            report = self.run_once(url, 53, "A;8\nB;8\n")
            self.assertEqual(2, report["verified_updates"])
            self.assertEqual(2, report["protective_restored"])
            self.assertEqual({11: 8, 12: 8}, stock)

    def test_protective_zero_already_matching_does_not_restore_a_sold_unit(self):
        with marketplace(53, {"A": 11}) as (url, stock, writes):
            self.run_once(url, 53, "A;8\n")
            stock[11] = 0
            self.run_once(url, 53, "A;-1\n", expected=1)
            self.run_once(url, 53, "A;8\n")
            self.assertEqual(0, stock[11])
            self.assertFalse(writes)

    def test_recovered_protective_intent_preserves_last_good_amount_and_restores(self):
        with marketplace(53, {"A": 11}, write_status=lambda n: 503 if n == 1 else 204) as (url, stock, writes):
            self.run_once(url, 53, "A;8\n")
            pending = self.run_once(url, 53, "A;8\nA;12\n", expected=1)
            intent = pending["pending_id"]
            self.assertEqual(0, stock[11])
            self.fallback_command(url, 53, "--intent", intent, "--outcome", "terminal-may-have-applied",
                                  "--evidence-ref", "synthetic terminal outcome", mode="recover")
            self.run_once(url, 53, "A;8\n")
            self.assertEqual(8, stock[11])

    def test_fallback_does_not_open_protected_positions(self):
        with marketplace(53, {"A": 11, "B": 12, "C": 13}) as (url, stock, writes):
            stock[12] = 0
            self.run_once(url, 53, "A;8\nB;0\nC;8\n")
            proposal = self.fallback_command(url, 53, mode="fallback-preview")
            self.fallback_command(url, 53, "--proposal", proposal["fallback_proposal"], mode="fallback-confirm")
            self.run_once(url, 53, "A;-1\nB;-2\nC;8\n", expected=1)
            self.source.unlink()
            report = self.fallback_command(url, 53, expected=1)
            self.assertEqual({11: 0, 12: 0, 13: 1}, stock)
            self.assertEqual([11, 12], [issue["target"] for issue in report["issues"]
                                       if issue["reason"] == "protective_zero_held"])

    def test_catalog_pagination_and_stock_batch_limit(self):
        items = {f"SKU{index}": index for index in range(1, 3036)}
        rows = "".join(f"{barcode};{index % 7}\n" for barcode, index in items.items())
        with marketplace(53, items) as (url, stock, writes):
            report = self.run_once(url, 53, rows)
            self.assertEqual(3035, report["verified_updates"])
            self.assertEqual([1000, 1000, 1000, 35], [len(batch) for batch in writes])
            self.assertEqual({index: index % 7 for index in items.values()}, stock)

    def test_snapshot_hour_boundary_and_future_timestamp(self):
        self.source.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
        stamp = 1_700_000_000
        os.utime(self.source, (stamp, stamp))
        self.assertEqual("0", read_snapshot(self.source, now=stamp + MAX_AGE_SECONDS).rows[0][2])
        with self.assertRaisesRegex(SnapshotError, "^source_stale$"):
            read_snapshot(self.source, now=stamp + MAX_AGE_SECONDS + 1)
        with self.assertRaisesRegex(SnapshotError, "^source_future$"):
            read_snapshot(self.source, now=stamp - 1)

    def test_old_structurally_invalid_file_keeps_its_file_error(self):
        self.source.write_text(CSV_HEADER + "A;1;extra\n", encoding="utf-8")
        stamp = 1_700_000_000
        os.utime(self.source, (stamp, stamp))
        with self.assertRaisesRegex(SnapshotError, "^invalid_csv$"):
            read_snapshot(self.source, now=stamp + MAX_AGE_SECONDS + 1)

    def test_replaced_file_during_preflight_never_reaches_put(self):
        def publish_new_file():
            replacement = self.source.with_suffix(".tmp")
            replacement.write_text(CSV_HEADER + "A;4\n", encoding="utf-8")
            replacement.replace(self.source)

        with marketplace(53, {"A": 11}, on_stock_read=publish_new_file) as (url, stock, writes):
            report = self.run_once(url, 53, "A;0\n", expected=1)
            self.assertEqual("source_changed", report["status"])
            self.assertFalse(writes)

    def test_replaced_file_while_journaling_leaves_no_sent_intent(self):
        source = self.source
        source.write_text(CSV_HEADER + "A;5\n", encoding="utf-8")

        class ReplacingState(State):
            def begin_batch(self, connection, batch, **options):
                intent = super().begin_batch(connection, batch, **options)
                replacement = source.with_suffix(".tmp")
                replacement.write_text(CSV_HEADER + "A;0\n", encoding="utf-8")
                replacement.replace(source)
                return intent

        with marketplace(53, {"A": 11}) as (url, stock, writes):
            state = ReplacingState(self.state, "test")
            report = StockSync(source, 53, Wildberries(url, url, "", interval=0),
                               state, allow_writes=True).run_once()
            self.assertEqual("source_changed", report["status"])
            self.assertFalse(writes)
            with state.writer() as connection:
                self.assertEqual({}, state.pending(connection))

    def test_writer_lock_is_shared_by_scopes_using_the_same_file(self):
        with State(self.state, "first").writer():
            with self.assertRaises(WriterBusy), State(self.state, "second").writer():
                self.fail("a second writer acquired the lock")

    def test_status_shows_unresolved_intent_before_any_pass_report(self):
        state = State(self.state, "test")
        self.assertIn("No pass report yet", render_status(state.latest()))
        with state.writer() as connection:
            state.begin_batch(connection, {11: 0})
        page = render_status(state.latest())
        self.assertIn("No pass report yet", page)
        self.assertIn("Positions awaiting confirmation: 1", page)
        self.assertNotIn("No issues recorded", page)

    def test_status_labels_previous_report_and_preserves_zero_counts(self):
        page = render_status({
            "status": "partial", "pending_targets": 1, "verified_updates": 0,
            "issues": [{"reason": "missing_readback", "target": 2**64 - 1, "line": 13}],
        })
        self.assertLess(page.index("Positions awaiting confirmation"), page.index("Last reported pass"))
        self.assertIn("Verified updates</dt><dd>0", page)
        self.assertIn(f"Size ID {2**64 - 1}", page)
        self.assertIn("CSV line 13", page)
        self.assertNotIn("Planned changes", page)

    def test_status_uses_current_intent_batch_even_when_previous_pass_failed(self):
        state = State(self.state, "test", warehouse=53)
        with state.writer() as connection:
            state.save_report(connection, {
                "status": "write_rejected", "finished_at": "2026-12-10T04:00:00+00:00",
                "batch_progress": {"ordinal": 3, "total": 4, "affected_targets": 2,
                                   "later_untouched_targets": 1},
            })
            intent = state.begin_batch(connection, {11: 0}, progress={
                "verified_updates": 7,
                "batch_progress": {"ordinal": 2, "total": 3, "affected_targets": 1,
                                   "later_untouched_targets": 5},
            })
        page = render_status(state.latest())
        self.assertIn(intent, page)
        self.assertIn("Last reported pass", page)
        self.assertIn("Batch 2 of 3", page)
        self.assertNotIn("Batch 3 of 4", page)
        self.assertIn("Verified before this intent</dt><dd>7", page)

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Queue
from threading import Thread
from unittest.mock import patch

from wb_fbs_sync.marking import code_pool
from wb_fbs_sync.fulfillment import FulfillmentSync
from wb_fbs_sync.state import State, WriterBusy
from wb_fbs_sync.wb import Wildberries


WAREHOUSES = {"Base": 71, "Trigger": 72, "Third": 73}
BARCODE = "0123456789012"
OTHER_BARCODE = "0123456789029"
CODE = "010" + BARCODE + "21one\x1d93check"


class Stand:
    def __init__(self):
        self.stock = {warehouse: {11: 8} for warehouse in WAREHOUSES.values()}
        self.trace = []
        self.orders = {}
        self.supplies = {}
        self.codes = {}
        self.fault = None
        self.generated = False
        self.missing_meta = set()
        self.cancel_before_attach = False
        self.lost_membership = False
        self.unverifiable_members = set()
        self.on_trigger = None
        self.modern_meta = False
        self.validation = "pending"
        self.supply_listing_status = 200
        self.rejected_stock_writes = set()
        self.limit_orders_after_trigger = False

    def events(self):
        for order_id, barcode, target in [(1, BARCODE, 11), (2, BARCODE, 11), (3, OTHER_BARCODE, 12)]:
            self.orders[order_id] = {
                "id": order_id, "article": "MARKED", "warehouseId": 71, "chrtId": target,
                "skus": [barcode], "requiredMeta": ["sgtin"], "cargoType": 1,
                "crossBorderType": 0, "options": {"isB2b": False},
            }

    def respond(self, method, path, body):
        self.trace.append((method, path))
        if path == "/api/v3/warehouses":
            return 200, [{"id": key, "deliveryType": 1} for key in self.stock]
        if path == "/content/v2/get/cards/list":
            return 200, {"cards": [{"vendorCode": "MARKED", "sizes": [
                {"chrtID": 11, "skus": [BARCODE]}, {"chrtID": 12, "skus": [OTHER_BARCODE]},
            ]}], "cursor": {"total": 1}}
        if path.startswith("/api/v3/stocks/"):
            warehouse = int(path.rsplit("/", 1)[1])
            if method == "POST":
                return 200, {"stocks": [{"chrtId": key, "amount": self.stock[warehouse][key]}
                                        for key in body["chrtIds"] if key in self.stock[warehouse]]}
            if warehouse in self.rejected_stock_writes:
                return 403, None
            self.stock[warehouse].update({row["chrtId"]: row["amount"] for row in body["stocks"]})
            if warehouse == 72 and not self.generated:
                self.generated = True
                self.events()
                if self.on_trigger is not None:
                    self.on_trigger()
            return self.mutation("trigger", 204, None) if warehouse == 72 else (204, None)
        if path == "/api/v3/orders/new":
            if self.limit_orders_after_trigger and self.generated:
                return 429, None
            return 200, {"orders": [order for key, order in self.orders.items()
                                     if not any(key in group["orders"] for group in self.supplies.values())]}
        if path == "/api/v3/orders/status":
            return 200, {"orders": [{"id": key, "wbStatus": "waiting",
                                     "supplierStatus": "confirm" if any(
                                         key in group["orders"] for group in self.supplies.values())
                                     else "cancel" if self.cancel_before_attach and self.supplies else "new"}
                                    for key in body["orders"]]}
        if path == "/api/marketplace/v3/orders/meta":
            if self.modern_meta:
                return 200, {"orders": [
                    {"id": key, "metaDetails": [{"key": "sgtin", "value": self.codes[key][0],
                                                 "decision": self.validation}] if key in self.codes
                     else [{"key": "sgtin", "value": None, "decision": "required"}]}
                    for key in body["orders"] if key not in self.missing_meta
                ]}
            return 200, {"orders": [{"id": key, "meta": {"sgtin": {"value": self.codes.get(key, [])}}}
                                    for key in body["orders"] if key not in self.missing_meta]}
        if path == "/api/v3/supplies" and method == "POST":
            key = f"WB-GI-{len(self.supplies) + 1}"
            self.supplies[key] = {"id": key, "name": body["name"], "done": False, "orders": []}
            return self.mutation("create", 201, {"id": key})
        if path.startswith("/api/v3/supplies?"):
            return self.supply_listing_status, {"supplies": list(self.supplies.values()), "next": 0}
        if path.startswith("/api/v3/supplies/"):
            key = path.rsplit("/", 1)[1]
            return 200, self.supplies[key]
        if path.startswith("/api/marketplace/v3/supplies/"):
            key = path.split("/")[-2]
            if method == "PATCH":
                self.supplies[key]["orders"].extend(body["orders"])
                return self.mutation("attach", 204, None)
            return 200, {"orderIds": [] if self.lost_membership else [
                order_id for order_id in self.supplies[key]["orders"]
                if order_id not in self.unverifiable_members
            ]}
        if path.endswith("/meta/sgtin"):
            key = int(path.split("/")[-3])
            self.codes[key] = body["sgtins"]
            return self.mutation("mark", 204, None)
        return 404, None

    def mutation(self, step, status, body):
        if self.fault == step:
            self.fault = None
            return 503, None
        return status, body


@contextmanager
def mock_wb(stand):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def handle_request(self):
            size = int(self.headers.get("Content-Length", 0))
            status, data = stand.respond(self.command, self.path,
                                         json.loads(self.rfile.read(size)) if size else None)
            self.send_response(status)
            if status == 429:
                self.send_header("Retry-After", "120")
            self.end_headers()
            if data is not None:
                self.wfile.write(json.dumps(data).encode())

        do_GET = do_POST = do_PUT = do_PATCH = handle_request

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


class FulfillmentTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = root / "stock.csv"
        self.codes = root / "codes.txt"
        self.database = root / "state.sqlite"
        rows = [f"{BARCODE};{name};{quantity}" for name, quantity in
                [("Base", 3), ("Trigger", 4), ("Third", 7), ("Unknown", 9)]]
        self.source.write_text("баркод;склад;остаток\n" + "\n".join(rows), encoding="utf-8")
        self.codes.write_bytes((CODE + "\r\n" + CODE + "\n").encode())
        stamp = time.time() - 7200
        os.utime(self.source, (stamp, stamp))

    def service(self, url):
        return FulfillmentSync(self.source, self.codes, self.database, WAREHOUSES, "Trigger",
                        {"MARKED"}, "local-check", Wildberries(url, url, "", 0))

    def test_third_warehouse_and_shortages_end_to_end(self):
        stand = Stand()
        with mock_wb(stand) as url, self.service(url).session() as service:
            preview = service.preview()
            self.assertEqual(1, len(preview["unknown_warehouses"]))
            self.assertEqual([], [step for step in stand.trace if step[0] in {"PUT", "PATCH"}])
            self.assertTrue(preview["ready"])
            service.release(preview["approval"])
            result = service.cycle()
            self.assertEqual({71: {11: 3}, 72: {11: 4}, 73: {11: 7}}, stand.stock)
            self.assertEqual({1: [CODE]}, stand.codes)
            self.assertEqual([1], next(iter(stand.supplies.values()))["orders"])
            self.assertEqual({1: "marked", 2: "codes_occupied", 3: "no_code_for_variant"},
                             {row["id"]: row["status"] for row in result["orders"]})
            trace = list(stand.trace)
            self.assertLess(trace.index(("GET", "/api/v3/orders/new")),
                            trace.index(("PUT", "/api/v3/stocks/72")))
            service.cycle()
            self.assertEqual(1, sum(path.endswith("/meta/sgtin") for _, path in stand.trace))
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(3, db.execute("SELECT COUNT(DISTINCT scope) FROM confirmed").fetchone()[0])

    def test_duplicate_conflict_and_rejected_write_are_scoped(self):
        self.source.write_text(self.source.read_text(encoding="utf-8") +
                               f"\n{BARCODE};Base;5\n{BARCODE};Third;7\n", encoding="utf-8")
        stand = Stand()
        stand.rejected_stock_writes = {73}
        with mock_wb(stand) as url, self.service(url).session() as service:
            service.release(service.preview()["approval"])
            result = service.cycle()
            self.assertEqual(0, stand.stock[71][11])
            self.assertEqual(1, result["warehouses"]["Base"]["protective_verified_updates"])
            self.assertEqual(4, stand.stock[72][11])
            self.assertEqual(8, stand.stock[73][11])
            self.assertEqual("write_rejected", result["warehouses"]["Third"]["status"])
            self.assertEqual({1: [CODE]}, stand.codes)

    def test_after_apply_failures_reconcile_without_duplicate_writes(self):
        for step in ("create", "attach", "mark"):
            with self.subTest(step=step):
                self.database = self.database.with_name(step + ".sqlite")
                stand = Stand()
                stand.fault = step
                with mock_wb(stand) as url:
                    with self.service(url).session() as service:
                        service.release(service.preview()["approval"])
                        service.cycle()
                    with self.service(url).session() as service:
                        service.release(service.preview()["approval"])
                        for _ in range(3):
                            service.cycle()
                    self.assertEqual(1, len(stand.supplies))
                    self.assertEqual([1], next(iter(stand.supplies.values()))["orders"])
                    self.assertEqual({1: [CODE]}, stand.codes)
                    self.assertEqual(1, sum(path.endswith("/meta/sgtin") for _, path in stand.trace))

    def test_changed_file_invalidates_approval_and_prevents_mutation(self):
        stand = Stand()
        with mock_wb(stand) as url, self.service(url).session() as service:
            approval = service.preview()["approval"]
            self.codes.write_text("invalid", encoding="utf-8")
            with self.assertRaises(ValueError):
                service.release(approval)
            self.assertFalse(any(method in {"PUT", "PATCH"} or path == "/api/v3/supplies"
                                 for method, path in stand.trace))

    def test_missing_metadata_keeps_other_codes_for_the_variant_unallocated(self):
        stand = Stand()
        stand.missing_meta = {2}
        with mock_wb(stand) as url, self.service(url).session() as service:
            service.release(service.preview()["approval"])
            report = service.cycle()
            self.assertEqual({1: "awaiting_metadata_reconciliation", 2: "metadata_unavailable",
                              3: "no_code_for_variant"},
                             {row["id"]: row["status"] for row in report["orders"]})
            self.assertFalse(stand.supplies)
            self.assertEqual(4, stand.stock[72][11])

    def test_zero_available_codes_preserves_all_warehouse_updates(self):
        self.codes.write_bytes(b"")
        stand = Stand()
        with mock_wb(stand) as url, self.service(url).session() as service:
            preview = service.preview()
            self.assertEqual(0, preview["marking_codes"])
            service.release(preview["approval"])
            report = service.cycle()
            self.assertEqual({"no_code_for_variant"}, {row["status"] for row in report["orders"]})
            self.assertEqual({71: {11: 3}, 72: {11: 4}, 73: {11: 7}}, stand.stock)
            self.assertFalse(stand.supplies)

    def test_order_rate_limit_is_shared_and_does_not_end_the_service(self):
        stand = Stand()
        stand.limit_orders_after_trigger = True
        with mock_wb(stand) as url, self.service(url).session() as service:
            service.release(service.preview()["approval"])
            report = service.cycle()
            self.assertEqual("verified", report["trigger"])
            self.assertEqual("rate_limit_cooldown", report["order_poll_error"])
            self.assertEqual("rate_limit_cooldown", report["warehouses"]["Base"]["status"])
            self.assertNotIn(("PUT", "/api/v3/stocks/71"), stand.trace)
            self.assertEqual(1, service.connection.execute("SELECT COUNT(*) FROM rate_limit").fetchone()[0])
            stand.limit_orders_after_trigger = False
            now = time.time()
            with patch("wb_fbs_sync.wb.time.time", return_value=now + 130):
                report = service.cycle()
            self.assertIsNone(report["order_poll_error"])
            self.assertEqual(3, stand.stock[71][11])
            self.assertEqual({1: [CODE]}, stand.codes)

    def test_atomic_reservation_rolls_back_before_any_order_write(self):
        stand = Stand()
        with mock_wb(stand) as url, self.service(url).session() as service:
            service.release(service.preview()["approval"])
            service.connection.executescript("""
                CREATE TRIGGER fail_reservation BEFORE UPDATE OF code_key ON fulfillment_order
                BEGIN SELECT RAISE(ABORT, 'fixture reservation fault'); END;
                """)
            report = service.cycle()
            self.assertEqual("order_state_unavailable", report["order_poll_error"])
            self.assertEqual(0, service.connection.execute("SELECT COUNT(*) FROM fulfillment_code").fetchone()[0])
            self.assertFalse(stand.supplies)
            self.assertFalse(stand.codes)
            self.assertEqual(7, stand.stock[73][11])
            service.connection.execute("DROP TRIGGER fail_reservation")
            self.assertIsNone(service.cycle()["order_poll_error"])
            self.assertEqual({1: [CODE]}, stand.codes)

    def test_modern_metadata_distinguishes_required_pending_and_validated(self):
        stand = Stand()
        stand.modern_meta = True
        with mock_wb(stand) as url, self.service(url).session() as service:
            service.release(service.preview()["approval"])
            first = service.cycle()
            self.assertEqual("mark_validation_pending", first["orders"][0]["status"])
            stand.validation = "sgtinIntroduced"
            result = service.cycle()
            self.assertEqual("mark_validated", result["orders"][0]["status"])
            self.assertEqual(1, sum(path.endswith("/meta/sgtin") for _, path in stand.trace))

    def test_unsupported_supply_listing_leaves_ambiguous_creation_paused(self):
        stand = Stand()
        stand.fault = "create"
        stand.supply_listing_status = 405
        with mock_wb(stand) as url, self.service(url).session() as service:
            service.release(service.preview()["approval"])
            service.cycle()
            report = service.cycle()
            self.assertEqual("http_405", report["orders"][0]["status"])
            self.assertEqual(1, stand.trace.count(("POST", "/api/v3/supplies")))
            self.assertFalse(stand.codes)
            self.assertEqual(7, stand.stock[73][11])

    def test_unresolved_orders_do_not_starve_another_warehouse_supply(self):
        stand = Stand()
        stand.events()
        stand.generated = True
        stand.orders[2]["cargoType"] = 2
        stand.orders[3]["warehouseId"] = 73
        stand.unverifiable_members = {1, 2}
        other = "010" + OTHER_BARCODE + "21third\x1d93check"
        self.codes.write_text("\n".join((CODE, CODE.replace("one", "two"), other)),
                              encoding="utf-8")
        with mock_wb(stand) as url, self.service(url).session() as service:
            service.release(service.preview()["approval"])
            service.cycle()
            result = service.cycle()
            self.assertEqual({3: [other]}, stand.codes)
            self.assertEqual({(1,), (2,), (3,)},
                             {tuple(supply["orders"]) for supply in stand.supplies.values()})
            self.assertEqual("marked", result["orders"][2]["status"])

    def test_replacement_midpass_cannot_write_new_or_old_values_to_other_scopes(self):
        stand = Stand()
        stand.on_trigger = lambda: self.source.write_text(
            f"баркод;склад;остаток\n{BARCODE};Base;69\n", encoding="utf-8")
        with mock_wb(stand) as url, self.service(url).session() as service:
            service.release(service.preview()["approval"])
            result = service.cycle()
            self.assertEqual("source_changed", result["warehouses"]["Base"]["status"])
            self.assertEqual("source_changed", result["warehouses"]["Third"]["status"])
            self.assertEqual({71: {11: 8}, 72: {11: 4}, 73: {11: 8}}, stand.stock)

    def test_code_file_keeps_gs_and_excludes_conflicting_representations(self):
        code = CODE.replace("one", "two")
        data = (CODE + "\r\n" + code + "\n" + CODE + "\r\n").encode()
        pool, issues = code_pool(data)
        self.assertEqual({CODE, code}, set(pool.values()))
        self.assertEqual(0, issues)
        conflicting = (CODE + "\n" + CODE.replace("check", "different")).encode()
        self.assertEqual(({}, 1), code_pool(conflicting))

    def test_preexisting_code_is_registered_before_earlier_order(self):
        stand = Stand()
        stand.codes[2] = [CODE]
        with mock_wb(stand) as url, self.service(url).session() as service:
            service.release(service.preview()["approval"])
            report = service.cycle()
            self.assertEqual("codes_occupied", report["orders"][0]["status"])
            self.assertEqual("marked", report["orders"][1]["status"])
            self.assertFalse(stand.supplies)
            self.assertEqual({2: [CODE]}, stand.codes)
            self.assertFalse(any(path.endswith("/meta/sgtin") for _, path in stand.trace))

    def test_no_mark_when_order_cancels_or_membership_cannot_be_verified(self):
        for scenario in ("cancel_before_attach", "lost_membership"):
            with self.subTest(scenario=scenario):
                self.database = self.database.with_name(scenario + ".sqlite")
                stand = Stand()
                setattr(stand, scenario, True)
                with mock_wb(stand) as url, self.service(url).session() as service:
                    service.release(service.preview()["approval"])
                    service.cycle()
                    self.assertFalse(stand.codes)
                    if scenario == "cancel_before_attach":
                        self.assertFalse(any(method == "PATCH" for method, _ in stand.trace))

    def test_noop_configured_trigger_does_not_release_service(self):
        stand = Stand()
        stand.stock[72][11] = 4
        with mock_wb(stand) as url, self.service(url).session() as service:
            preview = service.preview()
            self.assertEqual(0, preview["trigger_delta"])
            self.assertFalse(preview["ready"])
            with self.assertRaises(ValueError):
                service.release("")
            self.assertFalse(any(method == "PUT" for method, _ in stand.trace))

    def test_fulfillment_can_process_existing_orders_without_a_stock_trigger(self):
        stand = Stand()
        stand.events()
        stand.generated = True
        stand.stock = {71: {11: 3}, 72: {11: 4}, 73: {11: 7}}
        with mock_wb(stand) as url:
            runner = FulfillmentSync(self.source, self.codes, self.database, WAREHOUSES, None,
                                     {"MARKED"}, "local-check", Wildberries(url, url, "", 0))
            with runner.session() as service:
                preview = service.preview()
                self.assertEqual(0, preview["trigger_delta"])
                service.release(preview["approval"])
                result = service.cycle()
                self.assertEqual("not_configured", result["trigger"])
                self.assertEqual({1: [CODE]}, stand.codes)
                self.assertFalse(any(method == "PUT" and "/stocks/" in path for method, path in stand.trace))

    def test_trigger_timeout_and_restart_never_sends_second_trigger(self):
        stand = Stand()
        stand.fault = "trigger"
        with mock_wb(stand) as url:
            with self.service(url).session() as service:
                service.release(service.preview()["approval"])
                result = service.cycle()
                self.assertEqual("attempted", result["trigger"])
            with self.service(url).session() as service:
                preview = service.preview()
                self.assertTrue(preview["resumed"])
                service.release(preview["approval"])
                service.cycle()
            self.assertEqual(1, stand.trace.count(("PUT", "/api/v3/stocks/72")))
            self.assertEqual({1: [CODE]}, stand.codes)

    def test_fulfillment_uses_legacy_state_and_holds_single_writer_for_lifetime(self):
        stand = Stand()
        with mock_wb(stand) as url:
            existing = State(self.database, json.dumps([url, 71]))
            with existing.writer() as db:
                existing.record_confirmed(db, {11: 3})
            stand.stock[71][11] = 2  # The unit sold after the last WMS confirmation.
            with self.service(url).session() as service:
                with self.assertRaises(WriterBusy), existing.writer():
                    self.fail("legacy writer acquired the lock")
                service.release(service.preview()["approval"])
                service.cycle()
            self.assertEqual(2, stand.stock[71][11])
            self.assertNotIn(("PUT", "/api/v3/stocks/71"), stand.trace)

    def test_cli_waits_for_this_process_approval_then_keeps_running(self):
        stand = Stand()
        configuration = self.source.with_name("fulfillment.json")
        configuration.write_text(json.dumps({"warehouses": WAREHOUSES, "trigger_warehouse": "Trigger",
                                             "marked_articles": ["MARKED"], "run_id": "cli"}))
        approval = self.source.with_name("approval.txt")
        approval.write_text("stale")
        with mock_wb(stand) as url:
            command = [sys.executable, "-B", "-m", "wb_fbs_sync", "fulfillment-run",
                       "--csv", str(self.source), "--state", str(self.database),
                       "--fulfillment-config", str(configuration), "--marking-codes", str(self.codes),
                       "--approval-file", str(approval), "--content-url", url,
                       "--marketplace-url", url, "--request-interval", "0"]
            with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                  text=True) as process:
                reports = Queue()
                def collect():
                    for line in process.stdout:
                        reports.put(line)

                reader = Thread(target=collect, daemon=True)
                reader.start()
                try:
                    preview = json.loads(reports.get(timeout=10))
                    self.assertEqual("preview", preview["phase"])
                    self.assertFalse(any(method in {"PUT", "PATCH"} for method, _ in stand.trace))
                    approval.write_text(preview["approval"], encoding="ascii")
                    report = json.loads(reports.get(timeout=10))
                    self.assertEqual("active", report["phase"])
                    self.assertEqual("verified", report["trigger"])
                    self.assertEqual({1: [CODE]}, stand.codes)
                    self.assertIsNone(process.poll())
                finally:
                    process.terminate()
                    process.wait(timeout=10)
                    reader.join(timeout=10)

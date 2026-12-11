"""Round-two order discovery, supply membership and marking reconciliation."""

import json
import re
from collections import defaultdict
from hashlib import sha256
from itertools import batched

from .wb import AdmissionError, ApiError, array_field, valid_id

ORDER_BATCH = 100
SUPPLY_PAGE_LIMIT = 20
SUPPLY_LOOKUP_PAGES = 5
ORDERS_PER_POLL = 2
CODE_PREFIX = re.compile(r"01([0-9]{14})21([^\x1d\r\n]+)")
SUPPLY_ID = re.compile(r"[A-Za-z0-9_-]{1,80}")
PASSED_VALIDATIONS = {"sgtinIntroduced", "sgtinSoldB2B"}
PENDING_VALIDATIONS = {"pending", "sgtinValid"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS fulfillment_order (
    scope TEXT NOT NULL, id TEXT NOT NULL, details TEXT NOT NULL, status TEXT NOT NULL,
    code_key TEXT, supply_id TEXT, attaching INTEGER NOT NULL DEFAULT 0,
    marking INTEGER NOT NULL DEFAULT 0, validation TEXT, last_attempt INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(scope, id)
);
CREATE TABLE IF NOT EXISTS fulfillment_code (
    scope TEXT NOT NULL, code_key TEXT NOT NULL, order_id TEXT NOT NULL,
    PRIMARY KEY(scope, code_key)
);
CREATE TABLE IF NOT EXISTS fulfillment_supply (
    scope TEXT NOT NULL, group_key TEXT NOT NULL, supply_id TEXT,
    PRIMARY KEY(scope, group_key)
);
"""


def code_identity(value):
    match = CODE_PREFIX.match(value)
    if match is None or not value.isascii():
        return None
    gtin, serial = match.groups()
    return gtin, sha256((gtin + "\x1d" + serial).encode()).hexdigest()


def code_pool(data):
    records = {}
    conflicting = set()
    invalid = 0
    for line in data.decode("utf-8-sig").split("\n"):
        value = line.removesuffix("\r")
        if not value:
            continue
        identity = code_identity(value)
        if identity is None or any(ord(char) < 32 and char != "\x1d" for char in value):
            invalid += 1
            continue
        if identity in records and records[identity] != value:
            conflicting.add(identity)
        records[identity] = value
    return {key: value for key, value in records.items() if key not in conflicting}, invalid + len(conflicting)


def metadata(row):
    """Return known codes and their validation. A missing shape remains unknown."""
    if not isinstance(row, dict):
        return None
    details = row.get("metaDetails")
    if isinstance(details, list) and all(isinstance(item, dict) for item in details):
        values = {}
        for item in details:
            if item.get("key") != "sgtin":
                continue
            value, decision = item.get("value"), item.get("decision")
            if value in (None, "") and decision == "required":
                continue
            if not isinstance(value, str) or not value:
                return None
            values[value] = decision if isinstance(decision, str) else None
        if values or "meta" not in row:
            return values
    if not isinstance(row.get("meta"), dict):
        return None
    entry = row["meta"].get("sgtin", {"value": []})
    values = entry.get("value") if isinstance(entry, dict) else entry
    if not isinstance(values, list) or not all(isinstance(value, str) for value in values):
        return None
    return dict.fromkeys(values)


class Marking:
    def __init__(self, connection, api, warehouses, articles, run_id, catalog, codes, check_inputs):
        self.db = connection
        self.api = api
        self.scope = api.marketplace_url
        self.run_id = run_id
        self.warehouses = warehouses
        self.articles = articles
        self.catalog = defaultdict(set)
        for sku, candidates in catalog.items():
            if len(sku) in (13, 14) and sku.isascii() and sku.isdigit():
                self.catalog[sku.zfill(14)].update(candidates)
        self.codes = codes
        self.check_inputs = check_inputs
        self.db.executescript(SCHEMA)

    def send(self, method, path, payload=None, *, expected=200, write=False):
        return self.api.request(self.scope, method, path, payload, expected=expected,
                                before_send=self.check_inputs if write else None)

    def discover(self):
        rows = array_field(self.send("GET", "/api/v3/orders/new"), "orders")
        if any(not isinstance(row, dict) for row in rows):
            raise ApiError("invalid_order_response")
        return [row for row in rows if isinstance(row.get("article"), str)
                and row["article"] in self.articles and valid_id(row.get("warehouseId"))
                and row["warehouseId"] in self.warehouses]

    def save_discovery(self, rows):
        with self.db:
            for row in rows:
                if not valid_id(row.get("id")):
                    raise ApiError("invalid_order_id")
                fields = ("id", "article", "warehouseId", "chrtId", "skus", "cargoType",
                          "crossBorderType", "requiredMeta", "optionalMeta")
                details = {key: row.get(key) for key in fields}
                options = row.get("options")
                details["isB2b"] = (options.get("isB2B", options.get("isB2b", False))
                                    if isinstance(options, dict) else False)
                self.db.execute("""
                    INSERT INTO fulfillment_order(scope,id,details,status) VALUES (?,?,?,?)
                    ON CONFLICT(scope,id) DO NOTHING
                    """, (self.scope, str(row["id"]), json.dumps(details), "discovered"))

    def set_result(self, order_id, status, validation=None):
        with self.db:
            self.db.execute("UPDATE fulfillment_order SET status=?, validation=? WHERE scope=? AND id=?",
                            (status, validation if isinstance(validation, str) else None,
                             self.scope, str(order_id)))

    def rows(self, path, order_ids):
        result = {}
        for ids in batched(order_ids, ORDER_BATCH):
            for row in array_field(self.send("POST", path, {"orders": list(ids)}), "orders"):
                if not isinstance(row, dict) or not valid_id(row.get("id")) or row["id"] in result:
                    raise ApiError("invalid_order_response")
                result[row["id"]] = row
        return result

    def variants(self, order):
        applicable = set()
        skus = order["skus"]
        if (not valid_id(order["chrtId"]) or not isinstance(skus, list)
                or not all(isinstance(sku, str) for sku in skus)):
            return applicable
        for sku in skus:
            gtin = sku.zfill(14)
            if len(sku) in (13, 14) and gtin.isascii() and gtin.isdigit() and self.catalog.get(gtin) == {
                (order["chrtId"], order["article"])
            }:
                applicable.add(gtin)
        return applicable

    def registry(self, order_id, key):
        self.db.execute("INSERT OR IGNORE INTO fulfillment_code VALUES (?,?,?)",
                        (self.scope, key, str(order_id)))
        return self.db.execute("SELECT order_id FROM fulfillment_code WHERE scope=? AND code_key=?",
                               (self.scope, key)).fetchone()[0] == str(order_id)

    def reconcile(self, order, remote_codes):
        """Reconcile observed codes before any new allocation."""
        if not remote_codes:
            return False
        order_id = order["id"]
        found = []
        with self.db:
            for value, decision in remote_codes.items():
                identity = code_identity(value)
                if identity:
                    gtin, key = identity
                    found.append((gtin, decision, self.registry(order_id, key), key))
        reserved = self.saved(order_id)[0]
        if (len(remote_codes) != 1 or len(found) != 1 or found[0][0] not in self.variants(order)
                or (reserved is not None and found[0][3] != reserved)):
            self.set_result(order_id, "existing_code_conflict")
        elif not found[0][2]:
            self.set_result(order_id, "code_bound_to_another_order")
        else:
            decision = found[0][1]
            if decision in PASSED_VALIDATIONS:
                status = "mark_validated"
            elif decision in PENDING_VALIDATIONS:
                status = "mark_validation_pending"
            elif decision and decision.startswith("sgtin"):
                status = "mark_validation_rejected"
            else:
                status = "marked"
            self.set_result(order_id, status, decision)
        return True

    def saved(self, order_id):
        return self.db.execute("""
            SELECT code_key,supply_id,attaching,marking FROM fulfillment_order WHERE scope=? AND id=?
            """, (self.scope, str(order_id))).fetchone()

    def supply(self, group):
        key = json.dumps([self.run_id, *group], separators=(",", ":"))
        name = "WB FBS " + sha256(key.encode()).hexdigest()[:20]
        row = self.db.execute("SELECT supply_id FROM fulfillment_supply WHERE scope=? AND group_key=?",
                              (self.scope, key)).fetchone()
        if row and row[0]:
            details = self.send("GET", f"/api/v3/supplies/{row[0]}")
            if not isinstance(details, dict) or details.get("done") is not False:
                raise ApiError("fulfillment_supply_not_open")
            if details.get("name") != name or details.get("id") != row[0]:
                raise ApiError("fulfillment_supply_not_owned")
            return row[0]
        if row:
            supply_id = self.find_supply(name)
        else:
            with self.db:
                self.db.execute("INSERT INTO fulfillment_supply VALUES (?,?,NULL)", (self.scope, key))
            try:
                created = self.send("POST", "/api/v3/supplies", {"name": name}, expected=201, write=True)
            except ApiError as exc:
                if isinstance(exc, AdmissionError) or exc.definite_rejection:
                    with self.db:
                        self.db.execute("DELETE FROM fulfillment_supply WHERE scope=? AND group_key=?",
                                        (self.scope, key))
                raise
            supply_id = created.get("id") if isinstance(created, dict) else None
        if not isinstance(supply_id, str) or not SUPPLY_ID.fullmatch(supply_id):
            raise ApiError("supply_creation_uncertain")
        with self.db:
            self.db.execute("UPDATE fulfillment_supply SET supply_id=? WHERE scope=? AND group_key=?",
                            (supply_id, self.scope, key))
        return supply_id

    def find_supply(self, name):
        next_id = 0
        visited = {next_id}
        matches = []
        for _ in range(SUPPLY_LOOKUP_PAGES):
            response = self.send("GET", f"/api/v3/supplies?limit={SUPPLY_PAGE_LIMIT}&next={next_id}")
            matches.extend(row.get("id") for row in array_field(response, "supplies")
                           if isinstance(row, dict) and row.get("name") == name and row.get("done") is False)
            next_id = response.get("next")
            if next_id == 0:
                return matches[0] if len(matches) == 1 else None
            if not valid_id(next_id) or next_id in visited:
                break
            visited.add(next_id)
        return None

    def open_order(self, order_id):
        row = self.rows("/api/v3/orders/status", [order_id]).get(order_id, {})
        return row.get("supplierStatus"), row.get("wbStatus")

    def attach_and_mark(self, order, code, supply_id, attachment_started, marking_started):
        order_id = order["id"]
        status, wb_status = self.open_order(order_id)
        if wb_status != "waiting":
            raise ApiError("order_not_available")
        base = f"/api/marketplace/v3/supplies/{supply_id}"
        if status == "new" and not attachment_started and not marking_started:
            with self.db:
                self.db.execute("UPDATE fulfillment_order SET supply_id=?,attaching=1 WHERE scope=? AND id=?",
                                (supply_id, self.scope, str(order_id)))
            self.write_order_step(order_id, "attaching", "PATCH", base + "/orders", {"orders": [order_id]})
            status, wb_status = self.open_order(order_id)
        if status != "confirm" or wb_status != "waiting":
            raise ApiError("attachment_pending" if attachment_started or status == "new" else "order_not_confirmed")
        members = array_field(self.send("GET", base + "/order-ids"), "orderIds")
        if order_id not in members:
            raise ApiError("membership_unconfirmed")
        meta = metadata(self.rows("/api/marketplace/v3/orders/meta", [order_id]).get(order_id))
        if meta is None:
            raise ApiError("metadata_unavailable")
        if self.reconcile(order, meta):
            return
        if marking_started:
            raise ApiError("marking_pending")
        with self.db:
            self.db.execute("UPDATE fulfillment_order SET marking=1 WHERE scope=? AND id=?",
                            (self.scope, str(order_id)))
        self.write_order_step(order_id, "marking", "PUT", f"/api/v3/orders/{order_id}/meta/sgtin",
                              {"sgtins": [code]})
        observed = metadata(self.rows("/api/marketplace/v3/orders/meta", [order_id]).get(order_id))
        if not self.reconcile(order, observed):
            raise ApiError("marking_pending")

    def write_order_step(self, order_id, column, method, path, body):
        try:
            self.send(method, path, body, expected=204, write=True)
        except ApiError as exc:
            if isinstance(exc, AdmissionError) or exc.definite_rejection:
                with self.db:
                    # The column comes from the fixed attachment and marking call sites.
                    self.db.execute(f"UPDATE fulfillment_order SET {column}=0 WHERE scope=? AND id=?",
                                    (self.scope, str(order_id)))
            raise

    def poll(self):
        self.save_discovery(self.discover())
        orders = [json.loads(data) for (data,) in self.db.execute("""
            SELECT details FROM fulfillment_order WHERE scope=? AND status NOT IN
            ('marked','mark_validated','mark_validation_rejected','order_closed')
            ORDER BY last_attempt,length(id),id
            """, (self.scope,))]
        lookup = self.rows("/api/marketplace/v3/orders/meta", [row["id"] for row in orders])
        unresolved = defaultdict(set)
        ready = []
        for order in orders:
            order_id = order["id"]
            remote = metadata(lookup.get(order_id))
            if remote is None:
                for gtin in self.variants(order):
                    unresolved[gtin].add(order_id)
                self.set_result(order_id, "metadata_unavailable")
            elif not self.reconcile(order, remote):
                ready.append(order)
        # Reconcile the whole discovery window before reserving any codes.
        statuses = self.rows("/api/v3/orders/status", [row["id"] for row in ready])
        operations = 0
        for order in ready:
            try:
                result = self.process(order, statuses.get(order["id"], {}), unresolved,
                                      operations < ORDERS_PER_POLL)
            except ApiError as exc:
                operations += 1
                self.set_result(order["id"], exc.reason)
            else:
                if result is not None:
                    self.set_result(order["id"], result)
                else:
                    operations += 1
        return self.report()

    def process(self, order, status, unresolved, may_mutate):
        order_id = order["id"]
        supplier_status = status.get("supplierStatus")
        if supplier_status is None:
            return "order_status_unavailable"
        if supplier_status not in {"new", "confirm"} or status.get("wbStatus") in {
            "canceled", "canceled_by_client", "declined_by_client", "defect",
        }:
            return "order_closed"
        if status.get("wbStatus") != "waiting":
            return "order_not_available"
        allowed = [value for field in ("requiredMeta", "optionalMeta")
                   if isinstance(order[field], list) for value in order[field]]
        if "sgtin" not in allowed:
            return "sgtin_not_allowed"
        reserved, supply_id, attaching, marking = self.saved(order_id)
        if order["warehouseId"] not in self.warehouses or order["article"] not in self.articles:
            return "order_out_of_scope"
        if supplier_status == "confirm" and not supply_id:
            return "order_in_unowned_supply"
        variants = self.variants(order)
        choices = [(key, value) for (gtin, key), value in self.codes.items() if gtin in variants]
        if not choices:
            return "no_code_for_variant" if not reserved else "reserved_code_unavailable"
        if not reserved and any(unresolved[gtin] - {order_id} for gtin in variants):
            return "awaiting_metadata_reconciliation"
        group = order["warehouseId"], order["cargoType"], order["crossBorderType"], order["isB2b"]
        if (type(group[1]) is not int or type(group[2]) is not int or type(group[3]) is not bool):
            return "order_group_unavailable"
        code = None
        with self.db:
            for key, value in choices:
                if reserved is None or key == reserved:
                    occupied = self.db.execute("SELECT order_id FROM fulfillment_code WHERE scope=? AND code_key=?",
                                               (self.scope, key)).fetchone()
                    if occupied and occupied[0] != str(order_id):
                        continue
                    if not may_mutate:
                        return "queued"
                    if self.registry(order_id, key):
                        self.db.execute("""
                            UPDATE fulfillment_order SET code_key=?, last_attempt=(
                                SELECT COALESCE(MAX(last_attempt),0)+1 FROM fulfillment_order WHERE scope=?
                            ) WHERE scope=? AND id=?
                            """, (key, self.scope, self.scope, str(order_id)))
                        code = value
                        break
        if code is None:
            return "reserved_code_unavailable" if reserved else "codes_occupied"
        supply_id = supply_id or self.supply(group)
        self.attach_and_mark(order, code, supply_id, attaching, marking)
        return None

    def report(self):
        result = []
        for data, status, validation, supply_id in self.db.execute("""
            SELECT details,status,validation,supply_id FROM fulfillment_order WHERE scope=? ORDER BY length(id),id
            """, (self.scope,)):
            order = json.loads(data)
            result.append({**{field: order[field] for field in ("id", "warehouseId", "article", "chrtId")},
                           "status": status, "validation": validation, "supply_id": supply_id})
        return result

"""Wildberries HTTP contract, pacing and error normalization."""

import json
import logging
import time
from collections import defaultdict
from contextlib import contextmanager
from datetime import timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

CATALOG_PAGE_SIZE = 100
CATALOG_PAGE_BUDGET = 80
STOCK_BATCH_SIZE = 1000
MAX_STOCK_AMOUNT = 2**63 - 1
MAX_SIZE_ID = 2**64 - 1
FBS_DELIVERY_TYPE = 1
WB_HOST_PAIRS = (
    ("content-api.wildberries.ru", "marketplace-api.wildberries.ru"),
    ("content-api-sandbox.wildberries.ru", "marketplace-api-sandbox.wildberries.ru"),
)
DEFAULT_CONTENT_ORIGIN = f"https://{WB_HOST_PAIRS[0][0]}"
DEFAULT_MARKETPLACE_ORIGIN = f"https://{WB_HOST_PAIRS[0][1]}"
LOOPBACK_HOSTS = {"127.0.0.1", "::1"}
REQUEST_TIMEOUT = 10.0
REQUEST_INTERVAL = 1.1
MAX_REQUEST_SENDS = 3
PASS_ADMISSION_SECONDS = 45.0
MAX_INLINE_PAUSE = REQUEST_TIMEOUT
DEFAULT_RATE_LIMIT_PAUSE = 1.0
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
logger = logging.getLogger(__name__)


class ApiError(Exception):
    def __init__(self, reason, *, definite_rejection=False, cooldown=None):
        super().__init__(reason)
        self.reason = reason
        self.definite_rejection = definite_rejection
        self.cooldown = cooldown


class AdmissionError(ApiError):
    """A request that did not reach the transport."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def validate_url(value, allowed_hosts):
    parsed = urlsplit(value)
    if (parsed.username or parsed.password or parsed.query or parsed.fragment
            or parsed.path not in ("", "/")):
        raise ValueError("API URL must be an origin")
    if parsed.hostname in LOOPBACK_HOSTS and parsed.scheme == "http":
        return value.rstrip("/")
    if parsed.scheme == "https" and parsed.hostname in allowed_hosts and parsed.port in (None, 443):
        return f"https://{parsed.hostname}"
    raise ValueError("API URL must point to an official WB host or a loopback mock")


def valid_id(value):
    return type(value) is int and 0 < value <= MAX_SIZE_ID


def array_field(value, field):
    if not isinstance(value, dict) or not isinstance(value.get(field), list):
        raise ApiError("invalid_api_response")
    return value[field]


def rate_limit_until(headers, now, minimum_pause):
    deadlines = []
    for name in ("X-Ratelimit-Retry", "Retry-After"):
        value = headers.get(name, "").strip()
        if value.isascii() and value.isdecimal() and len(value) <= 9:
            deadlines.append(now + int(value))
        elif value and name == "Retry-After":
            try:
                date = parsedate_to_datetime(value)
                if date.tzinfo is None:
                    date = date.replace(tzinfo=timezone.utc)
                deadlines.append(date.timestamp())
            except (ValueError, OverflowError, OSError):
                continue
    return max(now + minimum_pause, max(deadlines, default=now + DEFAULT_RATE_LIMIT_PAUSE))


class Wildberries:
    def __init__(self, content_url, marketplace_url, token, interval=REQUEST_INTERVAL,
                 *, require_token=True):
        content_hosts, marketplace_hosts = zip(*WB_HOST_PAIRS)
        self.content_url = validate_url(content_url, content_hosts)
        self.marketplace_url = validate_url(marketplace_url, marketplace_hosts)
        hosts = (urlsplit(self.content_url).hostname, urlsplit(self.marketplace_url).hostname)
        if (self.content_url.startswith("https://") != self.remote
                or self.remote and hosts not in WB_HOST_PAIRS):
            raise ValueError("catalog and marketplace must use the same environment")
        if not token and self.remote and require_token:
            raise ValueError("WB API requires a token")
        self.token = token
        self.interval = interval
        self.opener = build_opener(ProxyHandler({}), NoRedirect())
        self.next_request = defaultdict(float)
        self.cooldowns = {}
        self.deadline = float("inf")
        self.persist_pause = None
        self.last_limit = None

    @property
    def remote(self):
        return self.marketplace_url.startswith("https://")

    def restore_cooldowns(self, saved):
        for origin, until in saved.items():
            self.cooldowns[origin] = max(self.cooldowns.get(origin, 0), until)

    @contextmanager
    def pass_budget(self, persist_pause):
        previous = self.deadline, self.persist_pause, self.last_limit
        self.deadline = time.monotonic() + PASS_ADMISSION_SECONDS
        self.persist_pause = persist_pause
        self.last_limit = None
        try:
            yield
        finally:
            self.deadline, self.persist_pause, self.last_limit = previous

    def admit(self, origin, *, wait_for_pause):
        not_before = self.cooldowns.get(origin, 0)
        cooldown = not_before - time.time()
        if cooldown > 0 and (not wait_for_pause or cooldown > MAX_INLINE_PAUSE):
            if self.last_limit is None:
                self.last_limit = ((origin, not_before), "deferred")
            raise AdmissionError("rate_limit_cooldown")
        wait = max(0.0, self.next_request[origin] - time.monotonic(), cooldown)
        if time.monotonic() + wait >= self.deadline or wait > MAX_INLINE_PAUSE:
            raise AdmissionError("request_budget_exhausted")
        time.sleep(wait)
        self.check_deadline()
        if time.time() < not_before:
            raise AdmissionError("rate_limit_cooldown")

    def check_deadline(self):
        if time.monotonic() >= self.deadline:
            raise AdmissionError("request_budget_exhausted")

    def request(self, origin, method, path, payload=None, expected=200, before_send=None,
                on_limit=None):
        headers = {"Content-Type": "application/json"}
        if self.token and origin.startswith("https://"):
            headers["Authorization"] = self.token
        body = json.dumps(payload).encode() if payload is not None else None
        request = Request(origin + path, data=body, headers=headers, method=method)
        for attempt in range(1, MAX_REQUEST_SENDS + 1):
            self.admit(origin, wait_for_pause=attempt > 1)
            if before_send is not None:
                before_send()
            self.check_deadline()
            if attempt > 1:
                self.last_limit = (self.last_limit[0], "retried")
            try:
                return self.send(request, origin, method, path, expected)
            except ApiError as exc:
                if exc.cooldown is None:
                    raise
                persist = on_limit or self.persist_pause
                if persist is not None:
                    persist(*exc.cooldown)
                if attempt == MAX_REQUEST_SENDS:
                    self.last_limit = (exc.cooldown, "exhausted")
                    raise
                self.last_limit = (exc.cooldown, "deferred")
                if exc.cooldown[1] - time.time() > MAX_INLINE_PAUSE:
                    raise

    def send(self, request, origin, method, path, expected):
        started = time.monotonic()
        self.next_request[origin] = started + self.interval
        try:
            with self.opener.open(request, timeout=REQUEST_TIMEOUT) as response:
                logger.info("%s %s status=%s latency=%.3fs", method, path, response.status,
                            time.monotonic() - started)
                if response.status != expected:
                    raise ApiError("unexpected_http_status")
                data = response.read(MAX_RESPONSE_BYTES + 1) if expected != 204 else b""
        except HTTPError as exc:
            with exc:
                logger.warning("%s %s status=%d latency=%.3fs", method, path, exc.code,
                               time.monotonic() - started)
                cooldown = None
                if exc.code == 429:
                    until = rate_limit_until(exc.headers, time.time(), self.interval)
                    self.cooldowns[origin] = until
                    cooldown = (origin, until)
                raise ApiError(f"http_{exc.code}", definite_rejection=exc.code in
                               {400, 401, 402, 403, 404, 422, 429}, cooldown=cooldown) from exc
        except (OSError, HTTPException) as exc:
            logger.warning("%s %s transport_failure latency=%.3fs", method, path,
                           time.monotonic() - started)
            raise ApiError("transport_failure") from exc
        if expected == 204:
            return None
        if len(data) > MAX_RESPONSE_BYTES:
            raise ApiError("invalid_api_response")
        try:
            return json.loads(data)
        except (ValueError, RecursionError) as exc:
            raise ApiError("invalid_api_response") from exc

    def warehouse_available(self, warehouse):
        return warehouse in self.fbs_warehouses()

    def fbs_warehouses(self):
        response = self.request(self.marketplace_url, "GET", "/api/v3/warehouses")
        if not isinstance(response, list) or any(not isinstance(row, dict) for row in response):
            raise ApiError("invalid_api_response")
        return {row["id"] for row in response if valid_id(row.get("id"))
                and type(row.get("deliveryType")) is int and row["deliveryType"] == FBS_DELIVERY_TYPE
                and row.get("isDeleting", False) is False}

    def catalog(self, *, with_articles=False):
        cursor = {"limit": CATALOG_PAGE_SIZE}
        seen = set()
        barcodes = defaultdict(set)
        for _ in range(CATALOG_PAGE_BUDGET):
            response = self.request(self.content_url, "POST", "/content/v2/get/cards/list", {
                "settings": {"sort": {"ascending": True}, "cursor": cursor,
                             "filter": {"withPhoto": -1}},
            })
            cards = array_field(response, "cards")
            for card in cards:
                for size in array_field(card, "sizes"):
                    skus = array_field(size, "skus")
                    target = size.get("chrtID")
                    if not valid_id(target) or any(not isinstance(sku, str) for sku in skus):
                        raise ApiError("invalid_api_response")
                    for sku in skus:
                        barcodes[sku].add((target, card.get("vendorCode")) if with_articles else target)
            position = response.get("cursor")
            if not isinstance(position, dict) or type(position.get("total")) is not int:
                raise ApiError("invalid_catalog_cursor")
            if position["total"] != len(cards) or len(cards) > CATALOG_PAGE_SIZE:
                raise ApiError("invalid_catalog_cursor")
            if len(cards) < CATALOG_PAGE_SIZE:
                return barcodes
            updated, nm_id = position.get("updatedAt"), position.get("nmID")
            if not isinstance(updated, str) or not updated or not valid_id(nm_id):
                raise ApiError("invalid_catalog_cursor")
            if (updated, nm_id) in seen:
                raise ApiError("repeated_catalog_cursor")
            seen.add((updated, nm_id))
            cursor = {"limit": CATALOG_PAGE_SIZE, "updatedAt": updated, "nmID": nm_id}
        raise ApiError("catalog_page_budget")

    def read_stocks(self, warehouse, targets):
        response = self.request(self.marketplace_url, "POST", f"/api/v3/stocks/{warehouse}",
                                {"chrtIds": list(targets)})
        observed = {}
        for row in array_field(response, "stocks"):
            if not isinstance(row, dict):
                raise ApiError("invalid_api_response")
            target, amount = row.get("chrtId"), row.get("amount")
            if (not valid_id(target) or target not in targets
                    or type(amount) is not int or not 0 <= amount <= MAX_STOCK_AMOUNT):
                raise ApiError("invalid_api_response")
            if target in observed and observed[target] != amount:
                raise ApiError("conflicting_stock_response")
            observed[target] = amount
        return observed

    def write_stocks(self, warehouse, batch, before_send, on_limit):
        self.request(self.marketplace_url, "PUT", f"/api/v3/stocks/{warehouse}",
                     {"stocks": [{"chrtId": target, "amount": amount}
                                 for target, amount in batch.items()]}, expected=204,
                     before_send=before_send, on_limit=on_limit)

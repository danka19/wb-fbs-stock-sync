"""CLI entry points for one pass, periodic operation, and local status."""

import argparse
import json
import logging
import math
import os
import sqlite3
import sys
import time
from pathlib import Path
from threading import Event, Thread

from .fulfillment import FulfillmentSync
from .snapshot import SnapshotError
from .state import RECOVERY_OUTCOMES, State, WriterBusy
from .status import render_status, status_server
from .sync import StockSync
from .wb import DEFAULT_CONTENT_ORIGIN, DEFAULT_MARKETPLACE_ORIGIN, REQUEST_INTERVAL, ApiError, Wildberries

POLL_INTERVAL = 60.0
DEFAULT_STATUS_PORT = 8080
MAX_WAREHOUSE_ID = 2**63 - 1
FULFILLMENT_MODES = {"fulfillment-preview", "fulfillment-run"}


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("once", "serve", "status", "fallback-preview",
                                         "fallback-confirm", "recover", *sorted(FULFILLMENT_MODES)))
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--state", type=Path, default=Path("wb_fbs_sync.sqlite"))
    parser.add_argument("--warehouse", type=int)
    parser.add_argument("--fulfillment-config", type=Path)
    parser.add_argument("--marking-codes", type=Path)
    parser.add_argument("--approval-file", type=Path)
    parser.add_argument("--content-url", default=DEFAULT_CONTENT_ORIGIN)
    parser.add_argument("--marketplace-url", default=DEFAULT_MARKETPLACE_ORIGIN)
    parser.add_argument("--request-interval", type=float, default=REQUEST_INTERVAL)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--allow-writes", action="store_true")
    parser.add_argument("--status-port", type=int, default=DEFAULT_STATUS_PORT)
    parser.add_argument("--proposal", help="proposal ID for fallback-confirm")
    parser.add_argument("--intent", help="exact pending intent ID for recover")
    parser.add_argument("--outcome", choices=RECOVERY_OUTCOMES, help="confirmed terminal outcome for recover")
    parser.add_argument("--evidence-ref", help="reference to terminal evidence for recover")
    args = parser.parse_args()
    if args.mode in FULFILLMENT_MODES:
        if args.warehouse is not None or args.fulfillment_config is None or args.marking_codes is None:
            parser.error("fulfillment mode requires --fulfillment-config and --marking-codes instead of --warehouse")
        if (args.mode == "fulfillment-run") != (args.approval_file is not None):
            parser.error("--approval-file is required for fulfillment-run and applies only to that mode")
    elif args.warehouse is None or not 1 <= args.warehouse <= MAX_WAREHOUSE_ID:
        parser.error("expected a positive signed 64-bit warehouse ID")
    elif any((args.fulfillment_config, args.marking_codes, args.approval_file)):
        parser.error("fulfillment options require a fulfillment mode")
    if not math.isfinite(args.request_interval) or args.request_interval < 0:
        parser.error("request interval must be finite and non-negative")
    if not 0 <= args.status_port <= 65535:
        parser.error("invalid status port")
    if (args.mode == "fallback-confirm") != bool(args.proposal):
        parser.error("--proposal is required for fallback-confirm and applies only to that mode")
    recovery_options = (args.intent, args.outcome, args.evidence_ref)
    if args.mode == "recover" and not all(value and value.strip() for value in recovery_options):
        parser.error("recover requires --intent, --outcome and --evidence-ref")
    if args.mode != "recover" and any(value is not None for value in recovery_options):
        parser.error("--intent, --outcome and --evidence-ref apply only to recover")
    return args


def serve(sync, state, port):
    stop = Event()

    def poll():
        while not stop.is_set():
            started = time.monotonic()
            try:
                sync.run_once()
            except WriterBusy:
                logging.warning("Sync already running")
            except sqlite3.Error:
                logging.error("State storage failure")
            stop.wait(max(0.0, POLL_INTERVAL - (time.monotonic() - started)))

    with status_server(state, port) as server:
        worker = Thread(target=poll, name="stock-sync")
        worker.start()
        logging.info("Status page listening at http://127.0.0.1:%d/", server.server_port)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            stop.set()
            worker.join()


def run_fulfillment(args, api):
    try:
        config = json.loads(args.fulfillment_config.read_text(encoding="utf-8-sig"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError("fulfillment configuration must be JSON") from exc
    fields = {"run_id", "warehouses", "marked_articles"}
    if not isinstance(config, dict) or not fields <= config.keys() <= fields | {"trigger_warehouse"}:
        raise ValueError("fulfillment configuration requires run_id, warehouses and marked_articles")
    trigger = config.get("trigger_warehouse")
    if (not isinstance(config["run_id"], str) or (trigger is not None and not isinstance(trigger, str))
            or not isinstance(config["marked_articles"], list)
            or any(not isinstance(article, str) or not article for article in config["marked_articles"])):
        raise ValueError("invalid fulfillment configuration")
    if args.mode == "fulfillment-run" and api.remote and not args.allow_writes:
        raise ValueError("remote fulfillment-run requires explicit write authorization")
    if args.approval_file is not None and args.approval_file.resolve() in {
        args.csv.resolve(), args.state.resolve(), args.fulfillment_config.resolve(), args.marking_codes.resolve()
    }:
        raise ValueError("approval must use a separate file")
    service = FulfillmentSync(args.csv, args.marking_codes, args.state, config["warehouses"],
                       trigger, config["marked_articles"], config["run_id"], api,
                       allow_remote=args.allow_writes)
    try:
        with service.session():
            preview = service.preview()
            print(json.dumps({"phase": "preview", **preview}), flush=True)
            if args.mode == "fulfillment-preview" or not preview["ready"]:
                return 0 if preview["ready"] else 1
            while True:
                try:
                    approval = args.approval_file.read_text(encoding="ascii").strip()
                except (FileNotFoundError, UnicodeError):
                    approval = ""
                if approval == preview["approval"]:
                    service.release(approval)
                    break
                time.sleep(0.5)
            previous = None
            while True:
                try:
                    current = json.dumps({"phase": "active", **service.cycle(due_only=True)})
                except sqlite3.Error:
                    current = json.dumps({"phase": "active", "reason": "state_storage_unavailable"})
                if current != previous:
                    print(current, flush=True)
                    previous = current
                time.sleep(0.5)
    except (ApiError, SnapshotError) as exc:
        print(json.dumps({"phase": "blocked", "reason": str(exc)}), flush=True)
        return 1
    except KeyboardInterrupt:
        return 0


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = arguments()
    try:
        local_only = args.mode in {"status", "recover"}
        token = "" if local_only else os.environ.get("WB_API_TOKEN", "")
        if args.token_file is not None and not local_only:
            token = args.token_file.read_text(encoding="utf-8-sig").strip()
        if any(not 32 <= ord(char) <= 126 for char in token):
            raise ValueError("invalid token format")
        api = Wildberries(args.content_url, args.marketplace_url, token, args.request_interval,
                          require_token=not local_only)
        if api.remote and not local_only and args.request_interval < REQUEST_INTERVAL:
            raise ValueError("remote API requires conservative request pacing")
        if args.mode in FULFILLMENT_MODES:
            return run_fulfillment(args, api)
        scope = json.dumps([api.marketplace_url, args.warehouse])
        state_path = args.state.resolve()
        if state_path == args.csv.resolve():
            raise ValueError("state and source must be different files")
        state = State(state_path, scope, warehouse=args.warehouse,
                      origins=(api.content_url, api.marketplace_url))
        if args.mode == "status":
            sys.stdout.buffer.write(render_status(state.latest()).encode("utf-8"))
            return 0
        sync = StockSync(args.csv, args.warehouse, api, state,
                         allow_writes=args.allow_writes or not api.remote)
        if args.mode == "recover":
            report = sync.recover(args.intent, args.outcome, args.evidence_ref)
            print(json.dumps(report))
            return 0 if report["status"] == "recovery_recorded" else 1
        if args.mode == "serve":
            serve(sync, state, args.status_port)
            return 0
        report = sync.run_once(mode=args.mode, proposal=args.proposal)
        print(json.dumps(report))
        success = {"complete", "preview", "fallback_active", "fallback_approved", "fallback_preview"}
        if args.mode == "fallback-preview":
            success.add("fallback_approval_required")
        return 0 if report["status"] in success else 1
    except WriterBusy:
        print("Another sync holds the state writer lock.", file=sys.stderr)
    except ValueError as exc:
        if isinstance(exc, UnicodeError):
            print("Cannot decode local token file.", file=sys.stderr)
        else:
            print(f"Configuration error: {exc}", file=sys.stderr)
    except (OSError, sqlite3.Error):
        print("Cannot open local configuration, state, or status port.", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

"""Orchestrate a fresh-file pass. Only verified quantities become WMS history."""

import logging
from hashlib import sha256
from itertools import batched

from .fallback import (FALLBACK_AMOUNT, FALLBACK_TRIGGERS, build_proposal, require_outage,
                       source_key, verify_missing_path)
from .snapshot import SnapshotError, check_publication, plan_stock, read_snapshot
from .state import utc_now, utc_timestamp
from .wb import AdmissionError, ApiError, MAX_STOCK_AMOUNT, STOCK_BATCH_SIZE

logger = logging.getLogger(__name__)


class StockSync:
    def __init__(self, source, warehouse, api, state, allow_writes):
        self.source = source
        self.warehouse = warehouse
        self.api = api
        self.state = state
        self.allow_writes = allow_writes

    def run_once(self, *, mode="once", proposal=None):
        with self.state.writer() as connection:
            return self.run_scoped(connection, mode=mode, proposal=proposal)

    def run_scoped(self, connection, *, mode="once", proposal=None, snapshot=None,
                   catalog=None, warehouses=None, after_batch=None, before_write=None):
        self.api.restore_cooldowns(self.state.cooldowns(connection))
        report = {"started_at": utc_now(), "warehouse": self.warehouse,
                  "verified_updates": 0, "already_matching": 0, "unchanged": 0, "issues": []}
        with self.api.pass_budget(lambda *pause: self.state.save_cooldown(connection, *pause)):
            try:
                if snapshot is None:
                    report["status"] = self.sync(connection, report, mode, proposal)
                else:
                    pending = self.state.describe_pending(connection, report, promote=self.allow_writes)
                    report["status"] = (
                        self.reconcile_uncertain(pending["amounts"], report) if pending else
                        self.run_fresh(connection, report, self.state.fallback_config(connection),
                                       source_key(self.source), snapshot, catalog=catalog,
                                       warehouses=warehouses, after_batch=after_batch, before_write=before_write)
                    )
            except SnapshotError as exc:
                report["status"] = str(exc)
                if exc.line is not None:
                    report["issues"].append({"reason": "invalid_csv", "line": exc.line})
            except ApiError as exc:
                report["status"] = exc.reason
            if self.api.last_limit:
                (origin, until), disposition = self.api.last_limit
                report.update(rate_limit_origin=origin, retry_disposition=disposition,
                              rate_limit_until=utc_timestamp(until))
        report["finished_at"] = utc_now()
        self.state.save_report(connection, report)
        logger.info("warehouse=%s result=%s verified_updates=%d issues=%d", self.warehouse,
                    report["status"], report["verified_updates"], len(report["issues"]))
        return report

    def recover(self, intent_id, outcome, evidence_ref):
        if not evidence_ref.strip():
            raise ValueError("a reference to terminal evidence is required")
        with self.state.writer() as connection:
            report = {"warehouse": self.warehouse}
            pending = self.state.describe_pending(connection, report)
            if not pending or not pending.get("id") or pending["id"] != intent_id:
                report["status"] = "recovery_intent_mismatch"
                return report
            report = {"status": "recovery_recorded", "warehouse": self.warehouse,
                      "started_at": utc_now(), "finished_at": utc_now(),
                      "resolved_id": intent_id, "recovery_outcome": outcome,
                      "resolved_targets": len(pending["amounts"])}
            evidence_hash = sha256(evidence_ref.encode()).hexdigest()
            self.state.resolve_batch(connection, pending, outcome, evidence_hash, report)
            return report

    def sync(self, connection, report, mode, proposal):
        pending = self.state.describe_pending(connection, report, promote=True)
        if pending:
            return self.reconcile_uncertain(pending["amounts"], report)

        config = self.state.fallback_config(connection)
        source = source_key(self.source)
        approved = config.get("approved")
        if approved and approved["source"] != source:
            return "fallback_source_mismatch"
        if mode == "fallback-confirm":
            return self.confirm_scope(connection, report, config, source, proposal)
        if mode == "fallback-preview":
            if config.get("active"):
                return "fallback_scope_locked"
            return self.preview_scope(connection, report, config, source, refresh=True)

        try:
            snapshot = read_snapshot(self.source)
        except SnapshotError as exc:
            trigger = str(exc)
            if trigger not in FALLBACK_TRIGGERS:
                raise
            if trigger == "source_missing":
                verify_missing_path(self.source)
            report["fallback_trigger"] = trigger
            if not approved:
                return self.preview_scope(connection, report, config, source, refresh=False)
            return self.run_fallback(connection, report, config)
        return self.run_fresh(connection, report, config, source, snapshot)

    def preview_scope(self, connection, report, config, source, *, refresh):
        proposal = config.get("proposal")
        if refresh or not proposal or proposal["source"] != source:
            if not self.api.warehouse_available(self.warehouse):
                return "warehouse_unavailable"
            last = config.get("managed", {})
            managed = set(last["targets"]) if last.get("source") == source else set()
            proposal = build_proposal(self.api, self.warehouse, source, managed)
            config["proposal"] = proposal
            self.state.save_fallback_config(connection, config)
        report["fallback_scope_targets"] = len(proposal["targets"])
        report["fallback_known_zeroes"] = proposal["known_zeroes"]
        if not proposal["targets"]:
            return "fallback_scope_empty"
        report["fallback_proposal"] = proposal["id"]
        return "fallback_approval_required"

    def confirm_scope(self, connection, report, config, source, proposal_id):
        if config.get("active"):
            return "fallback_scope_locked"
        proposal = config.get("proposal")
        if (not proposal or proposal["source"] != source or proposal["id"] != proposal_id
                or not proposal["targets"]):
            return "fallback_proposal_unavailable"
        config["approved"] = proposal
        del config["proposal"]
        self.state.save_fallback_config(connection, config)
        report["fallback_scope_targets"] = len(proposal["targets"])
        return "fallback_approved"

    def run_fallback(self, connection, report, config):
        approved = config["approved"]
        report["fallback_scope_targets"] = len(approved["targets"])
        report["fallback_amount"] = FALLBACK_AMOUNT
        if not self.api.warehouse_available(self.warehouse):
            return "warehouse_unavailable"
        handled = self.report_fallback_progress(connection, report)
        held = self.state.protected(connection).keys() & set(approved["targets"])
        report["issues"].extend({"target": target, "reason": "protective_zero_held"} for target in sorted(held))
        ineligible = handled | held
        changes = {target: FALLBACK_AMOUNT for target in approved["targets"] if target not in ineligible}
        if not self.allow_writes:
            report["planned_targets"] = len(changes)
            return "fallback_preview"
        if not config.get("active"):
            config["active"] = True
            self.state.save_fallback_config(connection, config)

        def check_outage():
            if source_key(self.source) != approved["source"]:
                raise SnapshotError("fallback_source_mismatch")
            require_outage(self.source)

        try:
            failure = self.apply_plan(connection, changes, report, check_outage, fallback=True)
        finally:
            self.report_fallback_progress(connection, report, include_issues=True)
        if failure:
            return failure
        return "fallback_partial" if report["issues"] else "fallback_active"

    def report_fallback_progress(self, connection, report, *, include_issues=False):
        positions = self.state.fallback_positions(connection)
        handled = {target for target, (done, _, _) in positions.items() if done}
        report["fallback_handled"] = len(handled)
        if include_issues:
            reported = {issue.get("target") for issue in report["issues"]}
            report["issues"].extend({"target": target, "reason": reason}
                                    for target, (done, _, reason) in sorted(positions.items())
                                    if done and reason and target not in reported)
        return handled

    def run_fresh(self, connection, report, config, source, snapshot, *, catalog=None,
                  warehouses=None, after_batch=None, before_write=None):
        report["rows"] = len(snapshot.rows)
        if warehouses is None:
            warehouses = self.api.fbs_warehouses()
        if self.warehouse not in warehouses:
            return "warehouse_unavailable"
        if catalog is None:
            catalog = self.api.catalog()
        plan, issues, protective = plan_stock(snapshot.rows, catalog, MAX_STOCK_AMOUNT)
        report["issues"].extend(issues)
        report["targets"] = len(plan)
        confirmed = self.state.confirmed(connection)
        unverified = self.state.unverified(connection)
        protected = self.state.protected(connection)
        recovering = {target for target in plan.keys() - protective if protected.get(target)}
        dirty = {target for target, (_, needs_restore, _) in self.state.fallback_positions(connection).items()
                 if needs_restore}
        if dirty:
            report["fallback_without_wms"] = len(dirty - plan.keys())
        report["issues"].extend({"target": target, "reason": "fallback_without_wms"}
                                for target in sorted(dirty - plan.keys()))
        if self.allow_writes and plan:
            check_publication(self.source, snapshot)
            observed_holds = {target for target in plan.keys() - protective if protected.get(target) is False}
            self.state.release_observed_protection(connection, observed_holds)
            # End the episode only once a usable publication is accepted. Preserve dirty positions.
            ended = config.pop("active", False)
            managed = {"source": source, "targets": sorted(plan)}
            if ended or config.get("managed") != managed:
                config["managed"] = managed
                self.state.save_fallback_config(connection, config, end_episode=ended)
        changes = {}
        for target, amount in plan.items():
            if target in dirty or target in protective or protected.get(target):
                changes[target] = amount
                continue
            if target in unverified:
                previous, reason = unverified[target]
                if previous == amount:
                    # A successful PUT followed by a lower read can be a sale.
                    report["issues"].append({"target": target, "reason": reason})
                    continue
            elif confirmed.get(target) == amount:
                report["unchanged"] += 1
                continue
            changes[target] = amount

        try:
            failure = self.apply_plan(connection, changes, report,
                                      lambda: check_publication(self.source, snapshot), protective=protective,
                                      after_batch=after_batch, before_write=before_write)
        finally:
            if recovering:
                report["protective_restored"] = len(recovering - self.state.protected(connection).keys()
                                                     - self.state.unverified(connection).keys())
            if dirty:
                remaining = self.state.fallback_positions(connection)
                # Terminal mismatches move to ordinary unverified history.
                unverified = self.state.unverified(connection)
                report["fallback_restored"] = len(dirty - remaining.keys() - unverified.keys())
        if failure:
            return failure
        if not self.allow_writes:
            return "preview"
        return "partial" if report["issues"] else "complete"

    def apply_plan(self, connection, changes, report, check_source, *, fallback=False,
                   protective=frozenset(), after_batch=None, before_write=None):
        total = (len(changes) + STOCK_BATCH_SIZE - 1) // STOCK_BATCH_SIZE
        remaining = len(changes)
        for index, targets in enumerate(batched(sorted(changes), STOCK_BATCH_SIZE), 1):
            batch = {target: changes[target] for target in targets}
            remaining -= len(batch)
            report["batch_progress"] = {"ordinal": index, "total": total,
                                        "affected_targets": len(batch), "later_untouched_targets": remaining}
            status = self.apply_batch(connection, batch, report, check_source, fallback=fallback,
                                      protective=protective & batch.keys(), before_write=before_write)
            if status:
                return status
            report.pop("batch_progress")
            if after_batch is not None:
                after_batch()
        return None

    def apply_batch(self, connection, proposed, report, check_source, *, fallback, protective,
                    before_write=None):
        observed = self.api.read_stocks(self.warehouse, proposed)
        matching = {target: amount for target, amount in proposed.items() if observed.get(target) == amount}
        changes = {target: amount for target, amount in proposed.items() if target not in matching}
        report["batch_progress"]["affected_targets"] = len(changes)
        check_source()
        report["already_matching"] += len(matching)
        if not self.allow_writes:
            report["planned_targets"] = report.get("planned_targets", 0) + len(changes)
            report["targets_without_stock_record"] = (
                report.get("targets_without_stock_record", 0) + len(proposed.keys() - observed.keys())
            )
            return None
        if fallback:
            self.state.record_fallback_matching(connection, matching)
        else:
            self.state.note_protected_matches(connection, protective & matching.keys())
            self.state.record_confirmed(connection, {target: amount for target, amount in matching.items()
                                                     if target not in protective})
        if not changes:
            return None

        intent_id = None

        def discard_intent(cooldown=None):
            nonlocal intent_id
            if intent_id:
                self.state.discard_batch(connection, intent_id, cooldown)
                intent_id = None

        def journal_intent():
            nonlocal intent_id
            check_source()
            progress = {key: report[key] for key in ("verified_updates", "batch_progress")}
            intent_id = self.state.begin_batch(connection, changes, fallback=fallback, progress=progress,
                                               protective=protective & changes.keys())
            check_source()
            if before_write is not None:
                before_write(intent_id)

        try:
            self.api.write_stocks(self.warehouse, changes, journal_intent,
                                  lambda origin, until: discard_intent((origin, until)))
        except (SnapshotError, AdmissionError):
            discard_intent()
            raise
        except ApiError as exc:
            report["issues"].append({"reason": exc.reason})
            if exc.definite_rejection:
                discard_intent()
                return "write_rejected"
            self.state.describe_pending(connection, report)
            return self.reconcile_uncertain(changes, report)

        try:
            observed = self.api.read_stocks(self.warehouse, changes)
        except ApiError as exc:
            self.state.describe_pending(connection, report)
            report["issues"].append({"reason": exc.reason})
            return "verification_unavailable"
        verified = {target: amount for target, amount in changes.items() if observed.get(target) == amount}
        unverified = []
        for target in sorted(changes.keys() - verified.keys()):
            reason = "mismatch" if target in observed else "missing_readback"
            unverified.append((target, changes[target], reason))
            report["issues"].append({"target": target, "reason": reason})
        self.state.finish_batch(connection, intent_id, verified, unverified, fallback=fallback)
        report["verified_updates"] += len(verified)
        if verified_protection := len(protective & verified.keys()):
            report["protective_verified_updates"] = report.get("protective_verified_updates", 0) + verified_protection
        return None

    def reconcile_uncertain(self, pending, report):
        try:
            observed = self.api.read_stocks(self.warehouse, pending)
        except ApiError as exc:
            report["issues"].append({"reason": exc.reason})
        else:
            report["pending_observed_matching"] = sum(observed.get(target) == amount
                                                      for target, amount in pending.items())
        return "write_uncertain"

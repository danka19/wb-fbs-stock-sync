"""Render the operator's latest pass with a read-only local HTTP endpoint."""

import html
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from string import Template

from .fallback import FALLBACK_AMOUNT
from .state import RECOVERED_UNVERIFIED


def load_templates():
    # Headings separate the reusable fragments from the page in the same HTML file.
    source = Path(__file__).with_name("status.html").read_text(encoding="utf-8")
    page, *fragments = re.split(r"^<!-- fragment: ([a-z_]+) -->\n", source, flags=re.MULTILINE)
    return {"page": Template(page.removesuffix("\n")),
            **{name: Template(markup.removesuffix("\n"))
               for name, markup in zip(fragments[::2], fragments[1::2], strict=True)}}


TEMPLATES = load_templates()


def render(name, *, blocks=None, **values):
    """Escape text values. Supply markup only from other rendered templates."""
    escaped = {key: html.escape(str(value)) for key, value in values.items()}
    return TEMPLATES[name].substitute(escaped, **(blocks or {}))

STATUS_FIELDS = {
    "started_at": "Attempt started (UTC)",
    "verified_updates": "Verified updates",
    "protective_verified_updates": "Protective zeroes verified",
    "protective_restored": "Protected positions automatically restored",
    "warehouse": "Warehouse",
}
DETAIL_FIELDS = {
    "last_complete": "Last complete pass (UTC)",
    "already_matching": "Already matching",
    "unchanged": "Unchanged WMS quantities",
    "planned_targets": "Planned changes",
    "targets_without_stock_record": "Planned sizes without a stock row",
    "recovery_outcome": "Recorded recovery outcome",
    "resolved_targets": "Positions covered by recovery",
}
ISSUE_FIELD_LABELS = {"line": "CSV line", "lines": "CSV lines", "target": "Size ID",
                      "quantity": "CSV quantity", "quantities": "CSV quantities",
                      "protective_quantity": "Protective target"}
STATUS_LABELS = {
    "complete": "Pass complete",
    "partial": "Some positions need attention",
    "preview": "Preview complete",
    "write_uncertain": "Writes paused",
    "verification_unavailable": "Writes paused",
    "write_rejected": "WB rejected the update",
    "rate_limit_cooldown": "WB rate-limit pause",
    "request_budget_exhausted": "HTTP admission limit reached for this pass",
    "recovery_recorded": "Operator recovery recorded",
    "invalid_csv": "Invalid stock file",
    "source_changed": "A new stock file was published during the pass",
    "source_future": "Stock file timestamp is in the future",
    "source_missing": "Stock file missing",
    "source_stale": "Stock file is older than one hour",
    "source_unreadable": "Stock file cannot be read",
    "warehouse_unavailable": "Selected FBS warehouse is unavailable",
    "fallback_approval_required": "Fallback scope awaiting approval",
    "fallback_approved": "Fallback scope approved",
    "fallback_scope_empty": "No eligible fallback positions",
    "fallback_scope_locked": "Fallback scope changes paused during this episode",
    "fallback_source_mismatch": "CSV path differs from the approved fallback source",
    "fallback_proposal_unavailable": "Fallback proposal unavailable",
    "fallback_active": "Fallback active",
    "fallback_partial": "Fallback active with unresolved positions",
    "fallback_preview": "Fallback preview",
}
ISSUE_LABELS = {
    "ambiguous_barcode": "Barcode matches multiple sizes",
    "barcode_not_in_catalog": "Barcode is absent from the WB catalogue",
    "conflicting_quantities": "Conflicting CSV quantities",
    "negative_quantity": "Negative CSV quantity",
    "protective_zero_held": "Protective target remains 0 until a fresh CSV resolves the issue",
    "invalid_csv": "Invalid CSV structure",
    "invalid_quantity": "Invalid CSV quantity",
    "mismatch": "WB returned a different quantity",
    "missing_readback": "WB returned no stock row for this size",
    "fallback_without_wms": "No usable quantity in the fresh CSV for this fallback position",
    RECOVERED_UNVERIFIED: "Operator confirmed the request ended. The attempted quantity is unverified",
}
ACTIONS = {
    "write_uncertain": "Confirm the final outcome with WB before resuming writes.",
    "verification_unavailable": "WB accepted the update. Follow-up verification was unavailable.",
    "source_stale": "Publish a fresh CSV.",
    "source_missing": "Check the exchange directory and publish a CSV.",
    "preview": "Verify the selected warehouse and review the write authorization.",
    "fallback_active": "Publish a fresh CSV to restore explicit WMS quantities.",
    "fallback_partial": "Review the unresolved positions and publish a fresh CSV.",
    "fallback_preview": "Writes are disabled for this run.",
    "fallback_scope_empty": "Check the selected warehouse and run fallback-preview again.",
    "fallback_scope_locked": "Publish a fresh CSV before changing the approved scope.",
    "fallback_source_mismatch": "Use the CSV path that was used for the approved preview.",
    "fallback_proposal_unavailable": "Run fallback-preview and confirm the current proposal.",
    "fallback_approved": "The next authorized pass can apply fallback if the CSV is still missing or stale.",
}
RETRY_LABELS = {
    "retried": "Another HTTP attempt was sent.",
    "deferred": "No further retry was sent for this pause in the pass.",
    "exhausted": "All three HTTP attempts received a rate-limit response.",
}
FALLBACK_FIELDS = {
    "fallback_scope_targets": "Positions in scope",
    "fallback_known_zeroes": "Known zeroes at preview",
    "fallback_handled": "Positions handled this episode",
    "fallback_restored": "Fallback positions restored",
    "fallback_without_wms": "Fallback positions without a usable CSV quantity",
}


def readable(code, labels):
    if code.startswith("http_"):
        return f"WB returned HTTP {code.removeprefix('http_')}"
    return labels.get(code, code.replace("_", " ").capitalize())


def render_fields(report, fields):
    rows = []
    for key, label in fields.items():
        if (value := report.get(key)) is not None:
            rows.append(render("field", label=label, value=value))
    return render("fields", blocks={"rows": "".join(rows)}) if rows else ""


def render_status(report):
    outcome = report.get("status")
    pending_count = report.get("pending_targets")
    title = readable(outcome, STATUS_LABELS) if outcome else "No pass report yet"
    if pending_count and outcome and outcome not in {"write_uncertain", "verification_unavailable"}:
        title = f"Last reported pass: {title}"
    issues = []
    for issue in report.get("issues", []):
        details = []
        for field, label in ISSUE_FIELD_LABELS.items():
            if field in issue:
                value = issue[field]
                shown = ", ".join(map(str, value)) if field in {"lines", "quantities"} else str(value)
                details.append(f"{label} {shown}")
        description = " · ".join([readable(issue["reason"], ISSUE_LABELS), *details])
        issues.append(render("issue", description=description))
    issue_content = ""
    if issues:
        issue_content = render("issues", count=len(issues), blocks={"items": "".join(issues)})
    elif outcome in {"complete", "preview"}:
        issue_content = render("no_issues")
    action = ACTIONS.get(outcome)
    action_html = render("paragraph", message=action) if action else ""
    fallback = render_fields(report, FALLBACK_FIELDS)
    if fallback:
        warehouse = render_fields(report, {"warehouse": STATUS_FIELDS["warehouse"]})
        fallback = render("fallback", blocks={"warehouse": warehouse, "fields": fallback})
    if trigger := report.get("fallback_trigger"):
        action_html = render("paragraph", message=f"{readable(trigger, STATUS_LABELS)}.") + action_html
    if (proposal := report.get("fallback_proposal")) and not pending_count:
        fallback += render("fallback_proposal", amount=FALLBACK_AMOUNT,
                           command=f"python -m wb_fbs_sync fallback-confirm --proposal {proposal}")
    if report.get("fallback_without_wms"):
        fallback += render("fallback_incomplete")
    pending = ""
    if pending_count:
        identity = render_fields(report, {"warehouse": "Warehouse", "pending_id": "Intent ID",
                                          "pending_mode": "Intent mode",
                                          "pending_recorded_at": "Intent recorded (UTC)"})
        command = render("legacy_intent")
        if intent_id := report.get("pending_id"):
            invocation = (f"python -m wb_fbs_sync recover --intent {intent_id} "
                          "--outcome <terminal-outcome> --evidence-ref <reference>")
            command = render("recovery_command", invocation=invocation)
        pending = render("pending", count=pending_count, blocks={"identity": identity, "command": command})
    progress = ""
    if batch := report.get("batch_progress"):
        fields = render_fields(batch, {"affected_targets": "Positions affected in this batch",
                                       "later_untouched_targets": "Positions untouched in later batches"})
        history = render_fields(report, {"pending_verified_updates": "Verified before this intent"})
        progress = render("batch", ordinal=batch["ordinal"], total=batch["total"],
                          blocks={"fields": fields, "history": history})
    limit = render_fields(report, {"active_pause_until": "Active WB pause until (UTC)",
                                   "active_pause_origin": "Paused API origin"})
    if ((report.get("active_pause_origin"), report.get("active_pause_until"))
            != (report.get("rate_limit_origin"), report.get("rate_limit_until"))):
        limit += render_fields(report, {"rate_limit_until": "Last recorded WB pause until (UTC)",
                                        "rate_limit_origin": "API origin"})
    if retry := RETRY_LABELS.get(report.get("retry_disposition")):
        limit += render("paragraph", message=retry)
    summary = ""
    if outcome:
        primary = {key: label for key, label in STATUS_FIELDS.items() if key != "warehouse" or not fallback}
        summary = (f"{render_fields(report, primary)}"
                   f"{progress}{issue_content}{render_fields(report, DETAIL_FIELDS)}")
    else:
        summary = progress
    return render("page", title=title, blocks={"pending": pending, "action": action_html, "limit": limit,
                                             "summary": summary, "fallback": fallback})


def status_server(state, port):
    class StatusHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/":
                self.send_error(404)
                return
            body = render_status(state.latest()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

    return ThreadingHTTPServer(("127.0.0.1", port), StatusHandler)

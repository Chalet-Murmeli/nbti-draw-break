"""Standard-library ThreadingHTTPServer API for NbTi wire drawing micro-batch submission and audit."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from nbti_draw_break.break_audit import BreakAuditService
from nbti_draw_break.draw_accum import DrawAccumError, DrawAccumService
from nbti_draw_break.filament_gate import FilamentGateService
from nbti_draw_break.handover_gate import HandoverGateError, HandoverGateService
from nbti_draw_break.pass_ingest import PassIngestError, PassIngestService, PassWindowPolicy
from nbti_draw_break.spool_store import (
    IdempotencyMismatchError,
    ScheduleConflictError,
    SpoolStoreError,
    SpoolStoreService,
)
from nbti_draw_break.strand_fold import StrandFoldError, StrandFoldService
from nbti_draw_break.wire_scale import WireScaleError, WireScaleService

REGISTERED_ROUTES: tuple[str, ...] = (
    "GET /healthz",
    "GET /routes",
    "POST /api/wire/spools",
    "GET /api/wire/schedules",
    "POST /api/wire/rollback",
    "GET /api/wire/audit",
    "POST /api/wire/handover/expectation",
    "POST /api/wire/handover/release",
    "POST /api/wire/handover/review",
    "GET /api/wire/handover",
    "GET /api/wire/handover/release",
)


class WireHttpApp:
    """In-process request dispatcher backing both unit tests and ThreadingHTTPServer."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.store = SpoolStoreService(db_path)
        self.ingest = PassIngestService()
        self.scaler = WireScaleService(self.store)
        self.gate = FilamentGateService()
        self.fold = StrandFoldService()
        self.accum = DrawAccumService(self.store, self.fold)
        self.audit = BreakAuditService(self.store)
        self.handover = HandoverGateService(self.store)

    def close(self) -> None:
        self.store.close()

    def dispatch(self, method: str, raw_path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        parsed = urlparse(raw_path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        verb = method.upper()
        payload = body if isinstance(body, dict) else {}
        try:
            if verb == "GET" and path == "/healthz":
                return self._handle_healthz()
            if verb == "GET" and path == "/routes":
                return HTTPStatus.OK, {"routes": list(REGISTERED_ROUTES)}
            if verb == "POST" and path == "/api/wire/spools":
                return self._handle_post_spools(payload)
            if verb == "GET" and path == "/api/wire/schedules":
                return self._handle_get_schedules()
            if verb == "POST" and path == "/api/wire/rollback":
                return self._handle_post_rollback(payload)
            if verb == "GET" and path == "/api/wire/audit":
                limit = max(1, min(200, int(query.get("limit", ["25"])[0])))
                return HTTPStatus.OK, self.audit.build_store_audit_snapshot(limit=limit).to_dict()
            if verb == "POST" and path == "/api/wire/handover/expectation":
                return self._handle_post_handover_expectation(payload)
            if verb == "POST" and path == "/api/wire/handover/release":
                return self._handle_post_handover_release(payload)
            if verb == "POST" and path == "/api/wire/handover/review":
                return self._handle_post_handover_review(payload)
            if verb == "GET" and path == "/api/wire/handover":
                limit = max(1, min(500, int(query.get("limit", ["100"])[0])))
                return HTTPStatus.OK, {"handovers": self.store.list_handover_audit(limit=limit)}
            if verb == "GET" and path == "/api/wire/handover/release":
                spool_id = query.get("spool_id", [""])[0].strip()
                if not spool_id:
                    raise HandoverGateError("'spool_id' query parameter is required")
                return self._handle_get_handover_release(spool_id)
            return HTTPStatus.NOT_FOUND, {"error": f"route not found: {verb} {path}"}
        except (ScheduleConflictError, IdempotencyMismatchError) as exc:
            return HTTPStatus.CONFLICT, {"error": str(exc), "error_type": type(exc).__name__}
        except (PassIngestError, WireScaleError, StrandFoldError, DrawAccumError, HandoverGateError, SpoolStoreError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST, {"error": str(exc), "error_type": type(exc).__name__}

    def _handle_healthz(self) -> tuple[int, dict[str, Any]]:
        sched, ckpt = self.store.get_active_schedule(), self.store.get_active_checkpoint()
        return HTTPStatus.OK, {
            "status": "ok", "service": "nbti_draw_break",
            "active_schedule_version": sched.version, "active_step": ckpt.step_index,
            "active_tension_comp_n": ckpt.tension_comp_n,
        }

    def _handle_get_schedules(self) -> tuple[int, dict[str, Any]]:
        return HTTPStatus.OK, {
            "schedules": [s.to_dict() for s in self.store.list_schedules()],
            "active_schedule": self.store.get_active_schedule().to_dict(),
            "active_checkpoint": self.store.get_active_checkpoint().to_dict(),
        }

    def _handle_post_spools(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        passes_raw = payload.get("passes")
        if not isinstance(passes_raw, list) or not passes_raw:
            raise PassIngestError("'passes' must be a non-empty list of drawing pass objects")
        commit_id = str(payload.get("commit_id") or "").strip()
        if not commit_id:
            raise PassIngestError("'commit_id' must be a non-empty string")
        policy = PassWindowPolicy(
            min_ts=int(payload["window_min_ts"]) if payload.get("window_min_ts") is not None else None,
            max_ts=int(payload["window_max_ts"]) if payload.get("window_max_ts") is not None else None,
        )
        manifest = self.ingest.ingest_batch(passes_raw, micro_batch_size=int(payload.get("micro_batch_size", 16)), policy=policy)
        all_tagged = [tp for sl in manifest.slices for tp in sl.passes]
        if payload.get("fit_schedule"):
            self.scaler.fit_and_register_schedule(all_tagged, activate=True)

        exp_v = int(payload["expected_version"]) if payload.get("expected_version") is not None else None
        exp_s = int(payload["expected_step"]) if payload.get("expected_step") is not None else None
        schedule = self.store.get_active_schedule() if exp_v is None else self.store.get_schedule_by_version(exp_v)

        gated_slices, all_gated = [], []
        for sl in manifest.slices:
            scaled = self.scaler.scale_passes(sl.passes, schedule_version=schedule.version)
            gated, _ = self.gate.gate_passes(scaled.items, schedule.max_break_threshold)
            gated_slices.append(gated)
            all_gated.extend(gated)

        arb = self.gate.arbitrate_thresholds(all_gated, schedule.max_break_threshold)
        res = self.accum.apply_and_commit(commit_id, manifest.batch_digest, gated_slices, expected_version=exp_v, expected_step=exp_s)
        audit_report = self.audit.reconcile_batch(res, all_gated)
        # Durable observation record: coverage/release auditing must be able to
        # name the exact die pass that was missing at any point in time.
        self.handover.ingest_and_record([tp.record for tp in all_tagged], commit_id=commit_id)
        return HTTPStatus.OK, {
            "commit_id": res.commit_id, "replayed": res.commit_outcome.replayed,
            "batch_digest": manifest.batch_digest, "dropped_window_count": manifest.dropped_window_count,
            "checkpoint": res.commit_outcome.checkpoint.to_dict(),
            "arbitration": {
                "status": arb.arbitration_status, "accepted_count": arb.accepted_count,
                "downweighted_count": arb.downweighted_count, "quarantined_count": arb.quarantined_count,
                "dummy_count": arb.dummy_count, "max_risk_score": arb.max_risk_score,
            },
            "audit": audit_report.to_dict(),
        }

    def _handle_post_rollback(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if payload.get("target_version") is not None:
            out = self.store.rollback_to_version(int(payload["target_version"]))
            return HTTPStatus.OK, {
                "action": "rollback_schedule", "target_version": out.target_version,
                "rolled_back_commits": out.rolled_back_commits,
                "restored_checkpoint": out.restored_checkpoint.to_dict(),
            }
        retract_id = str(payload.get("retract_spool_id") or "").strip()
        if retract_id:
            out = self.store.retract_spool(retract_id)
            return HTTPStatus.OK, {
                "action": "retract_spool", "spool_id": out.spool_id,
                "retracted_commit_ids": list(out.retracted_commit_ids),
                "replayed_commit_count": out.replayed_commit_count,
                "restored_checkpoint": out.restored_checkpoint.to_dict(),
            }
        raise SpoolStoreError("rollback request requires 'target_version' or 'retract_spool_id'")

    def _handle_post_handover_expectation(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        spool_id = str(payload.get("spool_id") or "").strip()
        if not spool_id:
            raise HandoverGateError("'spool_id' must be a non-empty string")
        exp = self.store.declare_spool_expectation(
            spool_id,
            expected_pass_count=int(payload["expected_pass_count"]) if payload.get("expected_pass_count") is not None else None,
            expected_pass_numbers=payload.get("expected_pass_numbers"),
            declared_by=str(payload.get("declared_by") or "operator"),
            deadline_ts=int(payload["deadline_ts"]) if payload.get("deadline_ts") is not None else None,
        )
        return HTTPStatus.OK, {"action": "declare_expectation", "expectation": exp.to_dict()}

    def _handle_post_handover_release(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        raw_passes = payload.get("passes")
        commit_id = str(payload.get("commit_id") or "").strip()
        spool_ids = payload.get("spool_ids")
        if raw_passes is not None:
            if not isinstance(raw_passes, list) or not raw_passes:
                raise HandoverGateError("'passes' must be a non-empty list when provided")
            manifest = self.ingest.ingest_batch(raw_passes, micro_batch_size=len(raw_passes) or 1)
            records = [tp.record for sl in manifest.slices for tp in sl.passes]
            self.handover.ingest_and_record(records, commit_id=commit_id)
            target_ids = sorted({r.spool_id for r in records})
        elif spool_ids:
            target_ids = sorted({str(s) for s in spool_ids})
        else:
            target_ids = self.store.list_observed_spool_ids()
        if not target_ids:
            raise HandoverGateError("no spools to release; supply 'passes' or 'spool_ids'")
        force = bool(payload.get("force_decision", False))
        out = self.handover.compile_spools(
            target_ids,
            now_ts=int(payload["now_ts"]) if payload.get("now_ts") is not None else None,
            force_decision=force,
            publish=bool(payload.get("publish", True)),
            require_clean_review=bool(payload.get("require_clean_review", True)),
        )
        return HTTPStatus.OK, {"action": "compile_release", **out.to_dict()}

    def _handle_post_handover_review(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        spool_id = str(payload.get("spool_id") or "").strip()
        if not spool_id:
            raise HandoverGateError("'spool_id' must be a non-empty string")
        action = str(payload.get("action") or "defer").strip()
        if action == "defer":
            event = self.handover.defer_spool_review(
                spool_id, str(payload.get("reason") or "manual_review"),
                detail=dict(payload.get("detail") or {}),
                review_required_by=str(payload.get("review_required_by") or ""),
                review_deadline_ts=int(payload["review_deadline_ts"]) if payload.get("review_deadline_ts") is not None else None,
            )
            return HTTPStatus.OK, {"action": "defer_review", "event": event}
        if action == "resolve":
            resolved_by = str(payload.get("resolved_by") or "").strip()
            if not resolved_by:
                raise HandoverGateError("'resolved_by' is required to resolve pending review")
            event = self.handover.resolve_spool_review(
                spool_id, resolved_by, resolution=dict(payload.get("resolution") or {}),
            )
            return HTTPStatus.OK, {"action": "resolve_review", "event": event}
        raise HandoverGateError("'action' must be 'defer' or 'resolve'")

    def _handle_get_handover_release(self, spool_id: str) -> tuple[int, dict[str, Any]]:
        releases = self.store.list_releases(spool_id)
        state = self.store.get_handover_state(spool_id)
        coverage = self.handover.compute_coverage(spool_id)
        return HTTPStatus.OK, {
            "spool_id": spool_id,
            "coverage": coverage.to_dict(),
            "state": state.to_dict(),
            "releases": [r.to_dict() for r in releases],
        }


def create_http_server(
    host: str = "127.0.0.1", port: int = 18487, db_path: str | Path = ":memory:",
) -> tuple[ThreadingHTTPServer, WireHttpApp]:
    app = WireHttpApp(db_path=db_path)

    class _WireRequestHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            return

        def _send_json(self, status_code: int, data: dict[str, Any]) -> None:
            raw = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(int(status_code))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            code, resp = app.dispatch("GET", self.path)
            self._send_json(code, resp)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            try:
                parsed = json.loads(raw_body.decode("utf-8"))
            except json.JSONDecodeError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"invalid JSON: {exc}"})
                return
            code, resp = app.dispatch("POST", self.path, parsed)
            self._send_json(code, resp)

    return ThreadingHTTPServer((host, int(port)), _WireRequestHandler), app

"""Unit tests for CLI entrypoints and standard-library HTTP API."""

from __future__ import annotations

import json
import threading
import unittest
from urllib.request import urlopen

from nbti_draw_break.cli import run_cli
from nbti_draw_break.http_api import WireHttpApp, create_http_server
from nbti_draw_break.wire_probe import WireProbeService


class TestCliAndApi(unittest.TestCase):
    def setUp(self) -> None:
        self.probe = WireProbeService()

    def _sample_payload_passes(self, count: int = 8, prefix: str = "SP-API") -> list[dict]:
        recs = self.probe.generate_synthetic_passes(
            count=count,
            seed=555,
            spool_prefix=prefix,
            include_sentinels=False,
            include_necking=False,
        )
        return [r.to_dict() for r in recs]

    def test_cli_demo_bench_and_fault_replay(self) -> None:
        code_demo, out_demo = run_cli(["demo", "--items", "24"])
        self.assertEqual(code_demo, 0)
        self.assertTrue(out_demo["parity"]["all_exact_match"])

        code_bench, out_bench = run_cli(["bench", "--items", "120", "--batches", "6"])
        self.assertEqual(code_bench, 0)
        self.assertTrue(out_bench["bounded_memory_ok"])

        code_fault, out_fault = run_cli(["fault-replay"])
        self.assertEqual(code_fault, 0)
        self.assertTrue(out_fault["zero_dirty_state_verified"])
        self.assertTrue(out_fault["retraction_exact_verified"])

    def test_http_dispatch_healthz_and_routes(self) -> None:
        app = WireHttpApp(":memory:")
        try:
            code_h, health = app.dispatch("GET", "/healthz")
            self.assertEqual(code_h, 200)
            self.assertEqual(health["status"], "ok")
            code_r, routes = app.dispatch("GET", "/routes")
            self.assertEqual(code_r, 200)
            self.assertIn("POST /api/wire/spools", routes["routes"])
            self.assertIn("POST /api/wire/rollback", routes["routes"])
        finally:
            app.close()

    def test_http_dispatch_spool_submit_and_idempotent_replay(self) -> None:
        app = WireHttpApp(":memory:")
        try:
            body = {
                "commit_id": "api-cmt-001",
                "micro_batch_size": 4,
                "passes": self._sample_payload_passes(8),
            }
            code1, resp1 = app.dispatch("POST", "/api/wire/spools", body)
            self.assertEqual(code1, 200)
            self.assertFalse(resp1["replayed"])
            self.assertEqual(resp1["checkpoint"]["step_index"], 1)

            code2, resp2 = app.dispatch("POST", "/api/wire/spools", body)
            self.assertEqual(code2, 200)
            self.assertTrue(resp2["replayed"])
            self.assertEqual(resp1["checkpoint"]["state_digest"], resp2["checkpoint"]["state_digest"])

            code_a, audit = app.dispatch("GET", "/api/wire/audit?limit=10")
            self.assertEqual(code_a, 200)
            self.assertEqual(audit["committed_count"], 1)
        finally:
            app.close()

    def test_http_dispatch_schedule_rollback_and_retraction(self) -> None:
        app = WireHttpApp(":memory:")
        try:
            p1 = self._sample_payload_passes(6, prefix="SP-ONE")
            c1, _ = app.dispatch("POST", "/api/wire/spools", {"commit_id": "c-1", "passes": p1})
            self.assertEqual(c1, 200)

            p2 = self._sample_payload_passes(6, prefix="SP-TWO")
            c2, _ = app.dispatch(
                "POST",
                "/api/wire/spools",
                {"commit_id": "c-2", "fit_schedule": True, "passes": p2},
            )
            self.assertEqual(c2, 200)

            cs, scheds = app.dispatch("GET", "/api/wire/schedules")
            self.assertEqual(cs, 200)
            self.assertEqual(scheds["active_schedule"]["version"], 2)

            crb, rb = app.dispatch("POST", "/api/wire/rollback", {"target_version": 1})
            self.assertEqual(crb, 200)
            self.assertEqual(rb["target_version"], 1)

            cret, ret = app.dispatch("POST", "/api/wire/rollback", {"retract_spool_id": p1[0]["spool_id"]})
            self.assertEqual(cret, 200)
            self.assertEqual(ret["action"], "retract_spool")
        finally:
            app.close()

    def test_http_dispatch_conflict_and_validation_errors(self) -> None:
        app = WireHttpApp(":memory:")
        try:
            code_bad, _ = app.dispatch("POST", "/api/wire/spools", {"commit_id": "x", "passes": []})
            self.assertEqual(code_bad, 400)

            passes = self._sample_payload_passes(4)
            app.dispatch("POST", "/api/wire/spools", {"commit_id": "c-ok", "passes": passes})
            code_conflict, resp_c = app.dispatch(
                "POST",
                "/api/wire/spools",
                {"commit_id": "c-stale", "expected_version": 1, "expected_step": 0, "passes": passes},
            )
            self.assertEqual(code_conflict, 409)
            self.assertEqual(resp_c["error_type"], "ScheduleConflictError")
        finally:
            app.close()

    def test_ephemeral_port_http_server_smoke(self) -> None:
        server, app = create_http_server(host="127.0.0.1", port=0, db_path=":memory:")
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(data["status"], "ok")
            with urlopen(f"http://127.0.0.1:{port}/routes", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertIn("GET /api/wire/audit", data["routes"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)
            app.close()


if __name__ == "__main__":
    unittest.main()


class TestHandoverHttpRoutes(unittest.TestCase):
    def _passes(self, count: int, spool_prefix: str = "SP-HO") -> list[dict]:
        recs = WireProbeService().generate_synthetic_passes(
            count=count, seed=909, spool_prefix=spool_prefix,
            include_sentinels=False, include_necking=False,
        )
        return [r.to_dict() for r in recs]

    def test_handover_expectation_release_and_audit(self) -> None:
        app = WireHttpApp(":memory:")
        try:
            passes = self._passes(8)
            spool_id = passes[0]["spool_id"]
            expected_by_spool: dict[str, int] = {}
            for p in passes:
                expected_by_spool[p["spool_id"]] = expected_by_spool.get(p["spool_id"], 0) + 1
            for sid, count in expected_by_spool.items():
                code, _ = app.dispatch(
                    "POST", "/api/wire/handover/expectation",
                    {"spool_id": sid, "expected_pass_count": count},
                )
                self.assertEqual(code, 200)

            code, resp = app.dispatch(
                "POST", "/api/wire/handover/release", {"passes": passes, "commit_id": "ho-1"},
            )
            self.assertEqual(code, 200)
            decisions = {o["spool_id"]: o["decision"] for o in resp["outcomes"]}
            self.assertEqual(decisions.get(spool_id), "RELEASE")

            code, detail = app.dispatch("GET", f"/api/wire/handover/release?spool_id={spool_id}")
            self.assertEqual(code, 200)
            self.assertEqual(detail["state"]["status"], "RELEASED")
            self.assertEqual(len(detail["releases"]), 1)

            code, audit = app.dispatch("GET", "/api/wire/audit?limit=10")
            self.assertEqual(code, 200)
            self.assertIn("handovers", audit)
        finally:
            app.close()

    def test_handover_missing_pass_surfaces_in_audit(self) -> None:
        app = WireHttpApp(":memory:")
        try:
            passes = self._passes(6, spool_prefix="SP-GAP")
            spool_id = passes[0]["spool_id"]
            app.dispatch(
                "POST", "/api/wire/handover/expectation",
                {"spool_id": spool_id, "expected_pass_count": 8},
            )
            code, resp = app.dispatch(
                "POST", "/api/wire/handover/release",
                {"passes": passes, "force_decision": True, "commit_id": "ho-gap"},
            )
            self.assertEqual(code, 200)
            outcome = next(o for o in resp["outcomes"] if o["spool_id"] == spool_id)
            self.assertEqual(outcome["decision"], "RELEASE")
            self.assertTrue(resp["missing_pass_index"][spool_id])

            code, audit = app.dispatch("GET", "/api/wire/audit?limit=10")
            entry = next(h for h in audit["handovers"] if h["spool_id"] == spool_id)
            self.assertTrue(entry["current_release"]["missing_passes"])
        finally:
            app.close()

    def test_handover_review_blocks_release(self) -> None:
        app = WireHttpApp(":memory:")
        try:
            passes = self._passes(5, spool_prefix="SP-RV")
            spool_id = passes[0]["spool_id"]
            counts: dict[str, int] = {}
            for p in passes:
                counts[p["spool_id"]] = counts.get(p["spool_id"], 0) + 1
            for sid, count in counts.items():
                app.dispatch(
                    "POST", "/api/wire/handover/expectation",
                    {"spool_id": sid, "expected_pass_count": count},
                )
            app.dispatch("POST", "/api/wire/handover/review", {"spool_id": spool_id, "reason": "hold"})
            code, resp = app.dispatch(
                "POST", "/api/wire/handover/release", {"passes": passes, "publish": False},
            )
            outcome = next(o for o in resp["outcomes"] if o["spool_id"] == spool_id)
            self.assertEqual(outcome["decision"], "WAIT")
            self.assertTrue(outcome["pending_review"])

            code, resolved = app.dispatch(
                "POST", "/api/wire/handover/review",
                {"spool_id": spool_id, "action": "resolve", "resolved_by": "qa"},
            )
            self.assertEqual(code, 200)
            self.assertTrue(resolved["event"]["resolved"])
        finally:
            app.close()


class TestHandoverIntegrationWithCommit(unittest.TestCase):
    def test_spool_submission_records_observations_for_audit(self) -> None:
        app = WireHttpApp(":memory:")
        try:
            passes = WireProbeService().generate_synthetic_passes(
                count=6, seed=321, spool_prefix="SP-SUB",
                include_sentinels=False, include_necking=False,
            )
            payload = [r.to_dict() for r in passes]
            spool_id = payload[0]["spool_id"]
            expected = sum(1 for p in payload if p["spool_id"] == spool_id)
            app.dispatch(
                "POST", "/api/wire/handover/expectation",
                {"spool_id": spool_id, "expected_pass_count": expected + 2},
            )
            code, _ = app.dispatch(
                "POST", "/api/wire/spools", {"commit_id": "sub-1", "passes": payload},
            )
            self.assertEqual(code, 200)
            code, detail = app.dispatch("GET", f"/api/wire/handover/release?spool_id={spool_id}")
            self.assertEqual(code, 200)
            self.assertGreater(detail["coverage"]["observed_count"], 0)
            self.assertTrue(detail["coverage"]["missing_die_passes"])
        finally:
            app.close()

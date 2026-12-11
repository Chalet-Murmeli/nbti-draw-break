"""Unit tests for the spool handover release gate."""

from __future__ import annotations

import tempfile
from pathlib import Path
import threading
import unittest

from nbti_draw_break.handover_gate import (
    HandoverGateConfig,
    HandoverGateService,
    HandoverProbeService,
)
from nbti_draw_break.pass_ingest import DrawingPassRecord
from nbti_draw_break.spool_store import SpoolStoreService


def _rec(
    spool_id: str,
    die_pass_no: int,
    tension_n: float = 400.0,
    *,
    break_rate_per_km: float = 0.2,
    pass_ts: int = 1770000000,
    filament_count: float = 5400.0,
) -> DrawingPassRecord:
    return DrawingPassRecord(
        spool_id=spool_id,
        die_pass_no=die_pass_no,
        filament_count=filament_count,
        area_reduction_pct=18.0,
        draw_tension_n=tension_n,
        die_angle_deg=12.0,
        lubricant_temp_c=42.0,
        copper_ratio=1.8,
        break_rate_per_km=break_rate_per_km,
        wire_length_m=1000.0,
        is_dummy_pass=False,
        pass_ts=pass_ts + die_pass_no * 10,
    )


class HandoverGateTestCase(unittest.TestCase):
    def make_gate(self, **config_kwargs) -> tuple[SpoolStoreService, HandoverGateService]:
        store = SpoolStoreService(":memory:")
        self.addCleanup(store.close)
        return store, HandoverGateService(store, config=HandoverGateConfig(**config_kwargs))


class TestCoverageCanonicalization(HandoverGateTestCase):
    def test_duplicate_delivery_is_idempotent(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-A", expected_pass_count=3)
        recs = [_rec("SP-A", n) for n in (1, 2, 3)]
        self.assertEqual(gate.ingest_and_record(recs), 3)
        self.assertEqual(gate.ingest_and_record(recs), 0)
        coverage = gate.compute_coverage("SP-A")
        self.assertEqual(coverage.observed_die_passes, (1, 2, 3))
        self.assertTrue(coverage.complete)

    def test_missing_pass_is_reported_by_number(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-A", expected_pass_count=5)
        gate.ingest_and_record([_rec("SP-A", n) for n in (1, 2, 4, 5)])
        coverage = gate.compute_coverage("SP-A")
        self.assertEqual(coverage.missing_die_passes, (3,))
        self.assertFalse(coverage.complete)
        self.assertAlmostEqual(coverage.coverage_ratio, 0.8, places=9)

    def test_interior_gap_without_expectation_detected(self) -> None:
        store, gate = self.make_gate()
        gate.ingest_and_record([_rec("SP-A", n) for n in (1, 2, 4)])
        coverage = gate.compute_coverage("SP-A")
        self.assertEqual(coverage.missing_die_passes, (3,))
        self.assertFalse(coverage.has_expectation)

    def test_tail_without_expectation_is_not_guessed(self) -> None:
        store, gate = self.make_gate()
        gate.ingest_and_record([_rec("SP-A", n) for n in (1, 2, 3)])
        coverage = gate.compute_coverage("SP-A")
        self.assertEqual(coverage.missing_die_passes, ())
        self.assertTrue(coverage.complete)


class TestSplitInvariance(HandoverGateTestCase):
    def _snapshot(self, splits) -> tuple:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-X", expected_pass_count=6)
        for chunk in splits:
            gate.ingest_and_record(chunk)
        verdict = gate.compile_verdict("SP-X", 1770009999)
        return (
            verdict.decision, verdict.data_digest, verdict.signature,
            tuple(w.to_dict() for w in verdict.warnings), verdict.coverage.to_dict(),
        )

    def test_split_and_order_invariance(self) -> None:
        base = [_rec("SP-X", n, 400.0 + (n % 3) * 7.0) for n in range(1, 7)]
        whole = self._snapshot([base])
        micro = self._snapshot([base[:2], base[2:3], base[3:]])
        singles = self._snapshot([[r] for r in reversed(base)])
        self.assertEqual(whole, micro)
        self.assertEqual(whole, singles)

    def test_large_offset_split_invariance(self) -> None:
        base = [
            _rec("SP-X", n, 400.0 + (n % 3) * 7.0, pass_ts=9_000_000_000, filament_count=1e9)
            for n in range(1, 7)
        ]
        whole = self._snapshot([base])
        shuffled = list(reversed(base))
        split = self._snapshot([[shuffled[0]], shuffled[1:4], shuffled[4:]])
        self.assertEqual(whole, split)


class TestRisingTensionDetection(HandoverGateTestCase):
    def test_consecutive_rise_without_break_warning_is_flagged(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-R", expected_pass_count=6)
        gate.ingest_and_record([_rec("SP-R", n, 400.0 + (n - 1) * 5.0) for n in range(1, 7)])
        verdict = gate.compile_verdict("SP-R", 1770009999)
        rules = [w.rule_id for w in verdict.warnings]
        self.assertIn("rising_tension_consecutive", rules)
        trend = next(w for w in verdict.warnings if w.rule_id == "rising_tension_consecutive")
        self.assertEqual(trend.die_pass_numbers, (1, 2, 3, 4, 5, 6))
        self.assertEqual(trend.severity, "hold")
        self.assertEqual(verdict.decision, "REJECT")

    def test_rise_covered_by_break_warning_is_not_duplicated(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-R", expected_pass_count=6)
        recs = [_rec("SP-R", n, 400.0 + (n - 1) * 5.0) for n in range(1, 6)]
        recs.append(_rec("SP-R", 6, 425.0, break_rate_per_km=15.0))
        gate.ingest_and_record(recs)
        verdict = gate.compile_verdict("SP-R", 1770009999)
        self.assertNotIn("rising_tension_consecutive", [w.rule_id for w in verdict.warnings])

    def test_short_rise_is_only_a_warning(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-R", expected_pass_count=3)
        gate.ingest_and_record([_rec("SP-R", n, 400.0 + (n - 1) * 5.0) for n in range(1, 4)])
        verdict = gate.compile_verdict("SP-R", 1770009999)
        trend = next(w for w in verdict.warnings if w.rule_id == "rising_tension_consecutive")
        self.assertEqual(trend.severity, "warn")
        self.assertEqual(verdict.decision, "RELEASE")


class TestMissingDataAdjudication(HandoverGateTestCase):
    def test_trailing_missing_defers(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-M", expected_pass_count=6)
        gate.ingest_and_record([_rec("SP-M", n) for n in range(1, 6)])
        self.assertEqual(gate.compile_verdict("SP-M", 1770009999).decision, "WAIT")

    def test_trailing_missing_released_after_arrival(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-M", expected_pass_count=6)
        gate.ingest_and_record([_rec("SP-M", n) for n in range(1, 6)])
        self.assertEqual(gate.release_spool("SP-M", now_ts=1).decision, "WAIT")
        gate.ingest_and_record([_rec("SP-M", 6)])
        self.assertEqual(gate.release_spool("SP-M", now_ts=2).decision, "RELEASE")

    def test_forced_adjudication_releases_with_visible_missing_pass(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-M", expected_pass_count=6)
        gate.ingest_and_record([_rec("SP-M", n) for n in range(1, 6)])
        outcome = gate.release_spool("SP-M", now_ts=1, force_decision=True)
        self.assertEqual(outcome.decision, "RELEASE")
        release = store.get_current_release("SP-M")
        self.assertEqual(release.missing_passes, (6,))
        audit = store.list_handover_audit()
        self.assertTrue(any(h["spool_id"] == "SP-M" for h in audit))

    def test_deadline_passed_adjudicates(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-M", expected_pass_count=4, deadline_ts=500)
        gate.ingest_and_record([_rec("SP-M", n) for n in range(1, 4)])
        self.assertEqual(gate.compile_verdict("SP-M", 100).decision, "WAIT")
        self.assertEqual(gate.compile_verdict("SP-M", 500).decision, "RELEASE")

    def test_interior_gap_rejects_even_when_forced(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-M", expected_pass_count=6)
        gate.ingest_and_record([_rec("SP-M", n) for n in (1, 2, 4, 5, 6)])
        verdict = gate.compile_verdict("SP-M", 1770009999, force_decision=True)
        self.assertEqual(verdict.decision, "REJECT")
        self.assertIn("coverage_gap_in_declared_sequence", verdict.blocking_reasons)

    def test_conflicting_duplicate_payload_rejects(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-M", expected_pass_count=3)
        gate.ingest_and_record([_rec("SP-M", n) for n in (1, 2, 3)])
        gate.ingest_and_record([_rec("SP-M", 2, 900.0, pass_ts=1770000000)])
        verdict = gate.compile_verdict("SP-M", 1770009999)
        self.assertEqual(verdict.decision, "REJECT")
        self.assertEqual(verdict.coverage.conflicting_die_passes, (2,))


class TestImmutableSignedRelease(HandoverGateTestCase):
    def test_late_data_cannot_rewrite_signed_release(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-L", expected_pass_count=6)
        first = gate.ingest_and_compile(
            [_rec("SP-L", n) for n in range(1, 7)], now_ts=100,
        ).outcomes[0]
        self.assertEqual(first.decision, "RELEASE")
        before = store.get_current_release("SP-L")

        late = gate.ingest_and_compile(
            [_rec("SP-L", 3, 980.0)], now_ts=200,
        ).outcomes[0]
        after = store.get_current_release("SP-L")
        self.assertTrue(late.late_data_detected)
        self.assertFalse(late.published)
        self.assertEqual(after.release_id, before.release_id)
        self.assertEqual(after.signature, before.signature)
        self.assertEqual(after.data_digest, before.data_digest)
        self.assertEqual(after.signed, True)
        state = store.get_handover_state("SP-L")
        self.assertTrue(state.pending_review)
        self.assertEqual(state.pending_reason, "late_data_after_signed_release")

    def test_signed_release_survives_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "handover.db"
            store = SpoolStoreService(db)
            store.declare_spool_expectation("SP-P", expected_pass_count=3)
            gate = HandoverGateService(store)
            gate.ingest_and_compile([_rec("SP-P", n) for n in (1, 2, 3)], now_ts=100)
            before = store.get_current_release("SP-P")
            store.close()

            reopened = SpoolStoreService(db)
            try:
                gate2 = HandoverGateService(reopened)
                again = gate2.ingest_and_compile([_rec("SP-P", n) for n in (1, 2, 3)], now_ts=200)
                after = reopened.get_current_release("SP-P")
                self.assertFalse(again.outcomes[0].late_data_detected)
                self.assertEqual(after.signature, before.signature)
                self.assertEqual(len(reopened.list_releases("SP-P")), 1)
                self.assertTrue(gate2.verify_verdict(gate2.compile_verdict("SP-P", 200)))
            finally:
                reopened.close()

    def test_reverify_signature_detects_tampering(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-S", expected_pass_count=3)
        gate.ingest_and_record([_rec("SP-S", n) for n in (1, 2, 3)])
        verdict = gate.compile_verdict("SP-S", 100)
        self.assertTrue(gate.verify_verdict(verdict))
        tampered = verdict.__class__(**{**verdict.__dict__, "payload_digest": "0" * 64})
        self.assertFalse(gate.verify_verdict(tampered))


class TestPendingReviewProtection(HandoverGateTestCase):
    def test_pending_review_blocks_automatic_release(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-Q", expected_pass_count=3)
        gate.ingest_and_record([_rec("SP-Q", n) for n in (1, 2, 3)])
        gate.defer_spool_review("SP-Q", "operator_hold")
        outcome = gate.release_spool("SP-Q", now_ts=100)
        self.assertEqual(outcome.decision, "WAIT")
        self.assertTrue(outcome.pending_review)
        self.assertIsNone(store.get_current_release("SP-Q"))
        self.assertIn("pending_review", outcome.blocking_reasons)

    def test_resolution_requires_reviewer_and_releases(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-Q", expected_pass_count=3)
        gate.ingest_and_record([_rec("SP-Q", n) for n in (1, 2, 3)])
        gate.defer_spool_review("SP-Q", "operator_hold")
        with self.assertRaises(Exception):
            store.resolve_pending_review("SP-Q", "")
        gate.resolve_spool_review("SP-Q", "qa-1", {"note": "cleared"})
        outcome = gate.release_spool("SP-Q", now_ts=200)
        self.assertEqual(outcome.decision, "RELEASE")
        self.assertFalse(store.get_handover_state("SP-Q").pending_review)

    def test_pending_review_survives_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "review.db"
            store = SpoolStoreService(db)
            store.declare_spool_expectation("SP-Q", expected_pass_count=2)
            gate = HandoverGateService(store)
            gate.ingest_and_record([_rec("SP-Q", n) for n in (1, 2)])
            gate.defer_spool_review("SP-Q", "equipment_fault")
            store.close()

            reopened = SpoolStoreService(db)
            try:
                gate2 = HandoverGateService(reopened)
                outcome = gate2.release_spool("SP-Q", now_ts=100)
                self.assertEqual(outcome.decision, "WAIT")
                self.assertTrue(outcome.pending_review)
                self.assertIsNone(reopened.get_current_release("SP-Q"))
            finally:
                reopened.close()

    def test_concurrent_review_and_release_never_leaks(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-Q", expected_pass_count=3)
        gate.ingest_and_record([_rec("SP-Q", n) for n in (1, 2, 3)])
        leaked: list[str] = []
        start = threading.Barrier(2)

        def reviewer() -> None:
            start.wait()
            gate.defer_spool_review("SP-Q", "concurrent_hold")

        def releaser() -> None:
            start.wait()
            for _ in range(25):
                outcome = gate.release_spool("SP-Q", now_ts=100)
                if outcome.decision == "RELEASE" and outcome.published:
                    leaked.append(outcome.release_id or "?")

        threads = [threading.Thread(target=reviewer), threading.Thread(target=releaser)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        # Any release that slipped in *before* the review existed is still a
        # valid signed release; the invariant is that once pending review is
        # set the spool's effective decision can never become RELEASE.
        final = gate.release_spool("SP-Q", now_ts=101)
        self.assertEqual(final.decision, "WAIT")
        self.assertTrue(store.get_handover_state("SP-Q").pending_review)


class TestRehearsalProbe(unittest.TestCase):
    def test_rehearsal_all_verified(self) -> None:
        report = HandoverProbeService().run_rehearsal()
        self.assertTrue(report.all_verified, report.to_dict())


if __name__ == "__main__":
    unittest.main()


class TestNoDataGuard(HandoverGateTestCase):
    def test_empty_spool_waits_then_cannot_be_forced_to_release(self) -> None:
        store, gate = self.make_gate()
        verdict = gate.compile_verdict("SP-E", 100)
        self.assertEqual(verdict.decision, "WAIT")
        self.assertIn("no_observations", verdict.blocking_reasons)
        forced = gate.compile_verdict("SP-E", 100, force_decision=True)
        self.assertEqual(forced.decision, "REJECT")
        outcome = gate.release_spool("SP-E", now_ts=100, force_decision=True)
        self.assertEqual(outcome.decision, "REJECT")
        self.assertIsNone(store.get_current_release("SP-E"))

    def test_explicit_sparse_expectation_completes(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-S", expected_pass_numbers=[1, 3, 5])
        gate.ingest_and_record([_rec("SP-S", n) for n in (1, 3, 5)])
        verdict = gate.compile_verdict("SP-S", 100)
        self.assertEqual(verdict.decision, "RELEASE")
        self.assertTrue(verdict.coverage.complete)


class TestLateDataReviewLifecycle(HandoverGateTestCase):
    def test_review_resolution_clears_recurring_late_data(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-L", expected_pass_count=3)
        gate.ingest_and_compile([_rec("SP-L", n) for n in (1, 2, 3)], now_ts=100)
        signed = store.get_current_release("SP-L")

        gate.ingest_and_compile([_rec("SP-L", 2, 900.0)], now_ts=200)
        self.assertTrue(store.get_handover_state("SP-L").pending_review)
        gate.resolve_spool_review("SP-L", "qa-1", {"note": "reviewed sensor drift"})
        self.assertFalse(store.get_handover_state("SP-L").pending_review)

        # Recompiling the *same* acknowledged data must not re-open review and
        # must not change the already-signed release.
        outcome = gate.ingest_and_compile([_rec("SP-L", 2, 900.0)], now_ts=300).outcomes[0]
        self.assertFalse(outcome.pending_review)
        self.assertFalse(outcome.late_data_detected)
        self.assertEqual(outcome.decision, "RELEASE")
        after = store.get_current_release("SP-L")
        self.assertEqual(after.release_id, signed.release_id)
        self.assertEqual(after.signature, signed.signature)

    def test_new_drift_after_ack_reopens_review(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-L", expected_pass_count=3)
        gate.ingest_and_compile([_rec("SP-L", n) for n in (1, 2, 3)], now_ts=100)
        gate.ingest_and_compile([_rec("SP-L", 2, 900.0)], now_ts=200)
        gate.resolve_spool_review("SP-L", "qa-1")
        outcome = gate.ingest_and_compile([_rec("SP-L", 2, 1500.0)], now_ts=300).outcomes[0]
        self.assertTrue(outcome.late_data_detected)
        self.assertTrue(store.get_handover_state("SP-L").pending_review)
        self.assertIsNotNone(store.get_current_release("SP-L"))


class TestReviewAfterSignedRelease(HandoverGateTestCase):
    def test_review_after_signed_release_reports_wait_but_keeps_release(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-Q", expected_pass_count=3)
        gate.ingest_and_record([_rec("SP-Q", n) for n in (1, 2, 3)])
        first = gate.release_spool("SP-Q", now_ts=100)
        self.assertEqual(first.decision, "RELEASE")
        signed = store.get_current_release("SP-Q")

        gate.defer_spool_review("SP-Q", "post_release_audit")
        outcome = gate.release_spool("SP-Q", now_ts=200)
        self.assertEqual(outcome.decision, "WAIT")
        self.assertTrue(outcome.pending_review)
        self.assertEqual(outcome.release_id, signed.release_id)
        self.assertEqual(outcome.signature, signed.signature)


class TestReleaseAuditTrail(HandoverGateTestCase):
    def test_release_payload_records_missing_pass_index(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-A", expected_pass_count=6)
        gate.ingest_and_record([_rec("SP-A", n) for n in range(1, 6)])
        gate.release_spool("SP-A", now_ts=1, force_decision=True)
        release = store.get_current_release("SP-A")
        self.assertEqual(release.missing_passes, (6,))
        self.assertEqual(release.payload["coverage"]["missing_die_passes"], [6])
        self.assertTrue(release.signed)

    def test_repeated_late_data_does_not_touch_signed_release(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-A", expected_pass_count=3)
        gate.ingest_and_compile([_rec("SP-A", n) for n in (1, 2, 3)], now_ts=1)
        baseline = store.get_current_release("SP-A")
        for i, tension in enumerate((900.0, 1500.0, 2600.0), start=1):
            gate.ingest_and_compile([_rec("SP-A", 2, tension)], now_ts=10 + i)
        releases = store.list_releases("SP-A")
        signed = [r for r in releases if r.signed]
        self.assertEqual(len(signed), 1)
        self.assertEqual(signed[0].release_id, baseline.release_id)
        self.assertEqual(signed[0].signature, baseline.signature)
        self.assertTrue(store.get_handover_state("SP-A").pending_review)
        self.assertIsNotNone(store.latest_open_review_event("SP-A"))

    def test_release_spool_is_idempotent_across_repeats(self) -> None:
        store, gate = self.make_gate()
        store.declare_spool_expectation("SP-A", expected_pass_count=2)
        gate.ingest_and_record([_rec("SP-A", n) for n in (1, 2)])
        first = gate.release_spool("SP-A", now_ts=1)
        for i in range(3):
            again = gate.release_spool("SP-A", now_ts=2 + i)
            self.assertEqual(again.release_id, first.release_id)
            self.assertEqual(again.decision, "RELEASE")
        self.assertEqual(len([r for r in store.list_releases("SP-A") if r.signed]), 1)

"""Handover rehearsal probe: split-invariance, rising-tension, late-data and review replay."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import time
import tracemalloc
from typing import Any, Sequence

from nbti_draw_break.handover_gate.contracts import HandoverBenchmarkReport, HandoverGateConfig
from nbti_draw_break.handover_gate.service import HandoverGateService
from nbti_draw_break.pass_ingest.contracts import DrawingPassRecord
from nbti_draw_break.spool_store.service import SpoolStoreService


def _rec(
    spool_id: str, die_pass_no: int, tension_n: float, *, area_reduction_pct: float = 18.0,
    break_rate_per_km: float = 0.2, wire_length_m: float = 1000.0, pass_ts: int = 1770000000,
    filament_count: float = 5400.0,
) -> DrawingPassRecord:
    return DrawingPassRecord(
        spool_id=spool_id, die_pass_no=die_pass_no, filament_count=filament_count,
        area_reduction_pct=area_reduction_pct, draw_tension_n=tension_n, die_angle_deg=12.0,
        lubricant_temp_c=42.0, copper_ratio=1.8, break_rate_per_km=break_rate_per_km,
        wire_length_m=wire_length_m, is_dummy_pass=False, pass_ts=pass_ts + die_pass_no * 10,
    )


@dataclass(frozen=True)
class HandoverRehearsalReport:
    """Outcome of the handover adversarial rehearsal."""

    split_invariance_verified: bool
    rising_tension_warning_raised: bool
    covered_rising_tension_not_warned: bool
    missing_pass_visible_in_audit: bool
    missing_pass_deferred_then_released: bool
    forced_adjudication_released: bool
    late_data_did_not_rewrite_release: bool
    late_data_flagged_for_review: bool
    pending_review_blocked_release: bool
    review_resolution_released: bool
    review_resolution_clears_late_data: bool
    final_release_count: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @property
    def all_verified(self) -> bool:
        return all(
            (
                self.split_invariance_verified,
                self.rising_tension_warning_raised,
                self.covered_rising_tension_not_warned,
                self.missing_pass_visible_in_audit,
                self.missing_pass_deferred_then_released,
                self.forced_adjudication_released,
                self.late_data_did_not_rewrite_release,
                self.late_data_flagged_for_review,
                self.pending_review_blocked_release,
                self.review_resolution_released,
                self.review_resolution_clears_late_data,
            )
        )


class HandoverProbeService:
    """Replays the operational failure modes the handover gate must survive."""

    def run_rehearsal(self, now_ts: int = 1770009999) -> HandoverRehearsalReport:
        split_invariance = self._check_split_invariance(now_ts)
        rising = self._check_rising_tension(now_ts)
        covered = self._check_covered_rising_tension(now_ts)
        missing = self._check_missing_pass(now_ts)
        late = self._check_late_data(now_ts)
        review = self._check_pending_review(now_ts)
        return HandoverRehearsalReport(
            split_invariance_verified=split_invariance,
            rising_tension_warning_raised=rising,
            covered_rising_tension_not_warned=covered,
            missing_pass_visible_in_audit=missing[0],
            missing_pass_deferred_then_released=missing[1],
            forced_adjudication_released=missing[2],
            late_data_did_not_rewrite_release=late[0],
            late_data_flagged_for_review=late[1],
            pending_review_blocked_release=review[0],
            review_resolution_released=review[1],
            review_resolution_clears_late_data=self._check_late_review_resolution(now_ts),
            final_release_count=review[2],
        )

    def _new_gate(self, config: HandoverGateConfig | None = None) -> tuple[SpoolStoreService, HandoverGateService]:
        store = SpoolStoreService(":memory:")
        return store, HandoverGateService(store, config=config)

    def _compile_snapshot(
        self, splits: Sequence[Sequence[DrawingPassRecord]], exp: int | None, now_ts: int,
    ) -> tuple[str, str, str, tuple[int, ...], dict[str, Any]]:
        store, gate = self._new_gate()
        try:
            if exp is not None:
                store.declare_spool_expectation("SP-X", expected_pass_count=exp)
            for chunk in splits:
                gate.ingest_and_record(chunk)
            verdict = gate.compile_verdict("SP-X", now_ts)
            return (
                verdict.decision, verdict.data_digest, verdict.signature,
                verdict.coverage.missing_die_passes, verdict.coverage.to_dict(),
            )
        finally:
            store.close()

    def _check_split_invariance(self, now_ts: int) -> bool:
        base = [_rec("SP-X", n, 400.0 + (n % 3) * 7.0) for n in range(1, 7)]
        whole = self._compile_snapshot([base], 6, now_ts)
        pairs = self._compile_snapshot([base[:2], base[2:3], base[3:]], 6, now_ts)
        singles = self._compile_snapshot([[r] for r in reversed(base)], 6, now_ts)
        return whole[:4] == pairs[:4] == singles[:4] and whole[4] == pairs[4] == singles[4]

    def _check_rising_tension(self, now_ts: int) -> bool:
        recs = [_rec("SP-X", n, 400.0 + (n - 1) * 5.0) for n in range(1, 7)]
        store, gate = self._new_gate()
        try:
            store.declare_spool_expectation("SP-X", expected_pass_count=6)
            gate.ingest_and_record(recs)
            verdict = gate.compile_verdict("SP-X", now_ts)
            return any(w.rule_id == "rising_tension_consecutive" for w in verdict.warnings)
        finally:
            store.close()

    def _check_covered_rising_tension(self, now_ts: int) -> bool:
        recs = [_rec("SP-X", n, 400.0 + (n - 1) * 5.0) for n in range(1, 6)]
        recs.append(_rec("SP-X", 6, 425.0, break_rate_per_km=15.0))
        store, gate = self._new_gate()
        try:
            store.declare_spool_expectation("SP-X", expected_pass_count=6)
            gate.ingest_and_record(recs)
            verdict = gate.compile_verdict("SP-X", now_ts)
            return not any(w.rule_id == "rising_tension_consecutive" for w in verdict.warnings)
        finally:
            store.close()

    def _check_missing_pass(self, now_ts: int) -> tuple[bool, bool, bool]:
        # SP-M: trailing pass pending -> WAIT, then released once it arrives.
        full = [_rec("SP-M", n, 400.0) for n in range(1, 7)]
        deferred_ok = False
        store, gate = self._new_gate()
        try:
            store.declare_spool_expectation("SP-M", expected_pass_count=6)
            gate.ingest_and_record(full[:5])
            deferred = gate.release_spool("SP-M", now_ts=now_ts)
            gate.ingest_and_record(full[5:])
            released = gate.release_spool("SP-M", now_ts=now_ts + 60)
            deferred_ok = deferred.decision == "WAIT" and released.decision == "RELEASE"
        finally:
            store.close()

        # SP-N: forced adjudication releases with a hole; the audit must show
        # exactly which die pass was missing at release time.
        full_n = [_rec("SP-N", n, 400.0) for n in range(1, 7)]
        store, gate = self._new_gate()
        try:
            store.declare_spool_expectation("SP-N", expected_pass_count=6)
            gate.ingest_and_record(full_n[:5])
            forced = gate.release_spool("SP-N", now_ts=now_ts, force_decision=True)
            audit = store.list_handover_audit(limit=10)
            visible = any(
                entry["spool_id"] == "SP-N"
                and entry["current_release"] is not None
                and entry["current_release"]["missing_passes"] == [6]
                for entry in audit
            )
            return (visible, deferred_ok, forced.decision == "RELEASE")
        finally:
            store.close()

    def _check_late_data(self, now_ts: int) -> tuple[bool, bool]:
        recs = [_rec("SP-L", n, 400.0) for n in range(1, 7)]
        store, gate = self._new_gate()
        try:
            store.declare_spool_expectation("SP-L", expected_pass_count=6)
            first = gate.ingest_and_compile(recs, now_ts=now_ts).outcomes[0]
            before = store.get_current_release("SP-L")
            late = _rec("SP-L", 3, 980.0, pass_ts=1770000000)
            second = gate.ingest_and_compile([late], now_ts=now_ts + 100).outcomes[0]
            after = store.get_current_release("SP-L")
            unchanged = (
                before is not None and after is not None
                and before.release_id == after.release_id
                and before.signature == after.signature
                and before.data_digest == after.data_digest
            )
            return (first.decision == "RELEASE" and unchanged), bool(
                second.late_data_detected and store.get_handover_state("SP-L").pending_review
            )
        finally:
            store.close()

    def run_benchmark(
        self, spools: int = 20, passes_per_spool: int = 20, now_ts: int = 1770009999,
    ) -> HandoverBenchmarkReport:
        """Stream ``spools * passes_per_spool`` observations and compile releases in bounded memory."""
        if spools < 1 or passes_per_spool < 1:
            raise ValueError("spools and passes_per_spool must be >= 1")
        store = SpoolStoreService(":memory:")
        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        else:
            tracemalloc.reset_peak()
        try:
            gate = HandoverGateService(store)
            spool_ids = [f"SP-BM{i:04d}" for i in range(spools)]
            for sid in spool_ids:
                store.declare_spool_expectation(sid, expected_pass_count=passes_per_spool)
            t0 = time.perf_counter()
            for sid in spool_ids:
                gate.ingest_and_record([
                    _rec(sid, n, 400.0 + (n % 4) * 3.0) for n in range(1, passes_per_spool + 1)
                ])
            manifest = gate.compile_spools(spool_ids, now_ts=now_ts)
            elapsed = max(1e-6, time.perf_counter() - t0)
            curr_b, peak_b = tracemalloc.get_traced_memory()
            # Splitting the same observations must yield identical decisions.
            store2 = SpoolStoreService(":memory:")
            try:
                gate2 = HandoverGateService(store2)
                for sid in spool_ids:
                    store2.declare_spool_expectation(sid, expected_pass_count=passes_per_spool)
                    for n in range(1, passes_per_spool + 1):
                        gate2.ingest_and_record([_rec(sid, n, 400.0 + (n % 4) * 3.0)])
                split_manifest = gate2.compile_spools(spool_ids, now_ts=now_ts, publish=False)
            finally:
                store2.close()
            identical = {o.spool_id: o.decision for o in manifest.outcomes} == {
                o.spool_id: o.decision for o in split_manifest.outcomes
            }
            total = spools * passes_per_spool
            return HandoverBenchmarkReport(
                spools=spools,
                passes_per_spool=passes_per_spool,
                total_passes=total,
                elapsed_ms=round(elapsed * 1000.0, 3),
                passes_per_sec=round(total / elapsed, 2),
                peak_memory_kb=round(peak_b / 1024.0, 3),
                bytes_per_pass=round(peak_b / max(1, total), 3),
                bounded_memory_ok=peak_b < max(16 * 1024 * 1024, total * 8192),
                all_decisions_identical=identical,
            )
        finally:
            if not was_tracing:
                tracemalloc.stop()
            store.close()

    def _check_late_review_resolution(self, now_ts: int) -> bool:
        store, gate = self._new_gate()
        try:
            store.declare_spool_expectation("SP-K", expected_pass_count=3)
            gate.ingest_and_record([_rec("SP-K", n, 400.0) for n in range(1, 4)])
            gate.release_spool("SP-K", now_ts=now_ts)
            signed = store.get_current_release("SP-K")
            gate.ingest_and_record([_rec("SP-K", 2, 900.0)])
            gate.release_spool("SP-K", now_ts=now_ts + 10)
            if not store.get_handover_state("SP-K").pending_review:
                return False
            gate.resolve_spool_review("SP-K", "qa-reviewer-1")
            after = gate.release_spool("SP-K", now_ts=now_ts + 20)
            return (
                not after.pending_review
                and not after.late_data_detected
                and signed is not None
                and store.get_current_release("SP-K").signature == signed.signature
            )
        finally:
            store.close()

    def _check_pending_review(self, now_ts: int) -> tuple[bool, bool, int]:
        recs = [_rec("SP-R", n, 400.0) for n in range(1, 4)]
        store, gate = self._new_gate()
        try:
            store.declare_spool_expectation("SP-R", expected_pass_count=3)
            gate.ingest_and_record(recs)
            gate.defer_spool_review("SP-R", "operator_hold")
            blocked = gate.release_spool("SP-R", now_ts=now_ts)
            gate.resolve_spool_review("SP-R", "qa-reviewer-1")
            released = gate.release_spool("SP-R", now_ts=now_ts + 60)
            return blocked.decision == "WAIT", released.decision == "RELEASE", len(store.list_releases("SP-R"))
        finally:
            store.close()

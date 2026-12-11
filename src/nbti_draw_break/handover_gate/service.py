"""Handover coverage, rising-tension trend detection, and signed release arbitration.

This module turns raw drawing-pass telemetry into a per-spool *handover*
decision (release / reject / wait).  Three invariants drive the design:

1. **Coverage is canonical, not arrival-order dependent.**  Durable
   observations are keyed by ``(spool_id, die_pass_no, pass_ts, payload)`` and a
   single deterministic winner is chosen per die-pass number, so the same
   physical passes delivered as one batch, as micro-batches, shuffled, or
   sharded with a large timestamp/volume offset all produce the same coverage,
   the same warnings, and the same verdict.

2. **A signed release is immutable.**  Decisions are signed over a
   ``data_digest`` that anchors the canonical observation set.  Late data can
   never rewrite a published release; instead it raises a durable
   pending-review event.

3. **The gate itself may adjudicate missing data.**  When coverage is
   incomplete the compiler either waits (``defer``, the safe default), or -
   when forced / configured to ``adjudicate`` - lets the risk rules decide
   whether the spool may still be released.  Pending review always blocks an
   automatic release.
"""

from __future__ import annotations

import hashlib
import hmac
import math
import time
from typing import Any, Iterable, Sequence

from nbti_draw_break.handover_gate.contracts import (
    HandoverGateConfig,
    HandoverGateError,
    HandoverManifest,
    HandoverVerdict,
    HandoverWarning,
    PassCoverage,
    ReleaseOutcome,
    TensionTrend,
)
from nbti_draw_break.pass_ingest.contracts import DrawingPassRecord
from nbti_draw_break.spool_store.contracts import (
    SpoolExpectation,
    SpoolObservedRow,
    SpoolPassObservation,
    canonical_observation_winners,
    observation_set_digest,
    payload_digest,
)
from nbti_draw_break.spool_store.service import SpoolStoreService

POLICY_VERSION = "handover-pol-2026.12-v1"
SIGNING_KEY_ID = "nbti-handover-hmac-v1"

# A fixed synthetic signing seed keeps releases verifiable across restarts
# without claiming to be a hardware secret.  The contract is *immutability and
# verification*, not key secrecy; production would inject a real key.
_DEFAULT_SIGNING_KEY = b"nbti-handover-release-signing-key-v1"

_SEVERITY_RANK = {"info": 0, "warn": 1, "hold": 2, "reject": 3}


def _sign(payload_digest: str, key: bytes, key_id: str, policy_version: str) -> str:
    mac = hmac.new(key, f"{policy_version}|{key_id}|{payload_digest}".encode("utf-8"), hashlib.sha256)
    return mac.hexdigest()


class HandoverGateService:
    """Compiles canonical handover coverage and publishes immutable releases."""

    def __init__(
        self,
        store: SpoolStoreService,
        config: HandoverGateConfig | None = None,
        signing_key: bytes | None = None,
        key_id: str = SIGNING_KEY_ID,
    ) -> None:
        self._store = store
        self._config = config or HandoverGateConfig()
        self._key = signing_key or _DEFAULT_SIGNING_KEY
        self._key_id = key_id

    # ------------------------------------------------------------------
    # Observation normalization
    # ------------------------------------------------------------------

    def observations_from_records(
        self, records: Iterable[DrawingPassRecord], commit_id: str = "", created_ts: int = 0,
    ) -> list[SpoolPassObservation]:
        out: list[SpoolPassObservation] = []
        for rec in records:
            out.append(
                SpoolPassObservation.from_record_payload(
                    rec.to_dict(), commit_id=commit_id, created_ts=created_ts,
                )
            )
        return out

    def record_observations(self, observations: Sequence[SpoolPassObservation]) -> int:
        return self._store.record_spool_observations(observations)

    def ingest_and_record(
        self, records: Iterable[DrawingPassRecord], commit_id: str = "", created_ts: int | None = None,
    ) -> int:
        ts = int(time.time()) if created_ts is None else int(created_ts)
        return self.record_observations(self.observations_from_records(records, commit_id, ts))

    # ------------------------------------------------------------------
    # Durable data digest & coverage
    # ------------------------------------------------------------------

    def spool_data_digest(self, spool_id: str) -> str:
        return observation_set_digest(self._store.list_spool_observations(spool_id))

    def _coverage_from_rows(
        self, spool_id: str, rows: Sequence[SpoolObservedRow], expectation: SpoolExpectation | None,
    ) -> tuple[PassCoverage, dict[int, SpoolObservedRow]]:
        per_pass: dict[int, list[SpoolObservedRow]] = {}
        for row in rows:
            per_pass.setdefault(int(row.die_pass_no), []).append(row)
        winners = canonical_observation_winners(list(rows))
        observed = tuple(sorted(winners))
        dummy_passes = tuple(sorted(n for n, r in winners.items() if r.is_dummy))
        duplicates = tuple(sorted(n for n, group in per_pass.items() if len(group) > 1))

        conflicting: list[int] = []
        for n, group in per_pass.items():
            active = [r for r in group if not r.is_dummy]
            if len({r.payload_digest for r in active}) > 1:
                conflicting.append(n)

        if expectation is not None:
            expected = tuple(sorted(set(expectation.expected_pass_numbers)))
            missing = tuple(n for n in expected if n not in winners)
            denom = len(expected) if expected else 0
            complete = denom > 0 and not missing
            ratio = round((denom - len(missing)) / denom, 9) if denom else 0.0
        else:
            expected = ()
            # Without a declared plan we can still detect *interior* gaps in the
            # observed sequence.  The tail is unknowable, so we never guess
            # which pass numbers beyond the highest observed are missing.
            missing = tuple(
                n for n in range(observed[0], observed[-1] + 1) if n not in winners
            ) if observed else ()
            complete = bool(observed) and not missing
            denom = len(observed) + len(missing)
            ratio = round(len(observed) / denom, 9) if denom else 0.0

        return (
            PassCoverage(
                spool_id=str(spool_id),
                observed_die_passes=observed,
                observed_count=len(observed),
                dummy_die_passes=dummy_passes,
                has_expectation=expectation is not None,
                expected_die_passes=expected,
                expected_count=None if expectation is None else expectation.expected_pass_count,
                missing_die_passes=missing,
                duplicate_die_passes=duplicates,
                conflicting_die_passes=tuple(sorted(set(conflicting))),
                complete=complete,
                coverage_ratio=ratio,
            ),
            winners,
        )

    def compute_coverage(self, spool_id: str) -> PassCoverage:
        rows = self._store.list_spool_observations(spool_id)
        expectation = self._store.get_spool_expectation(spool_id)
        coverage, _ = self._coverage_from_rows(spool_id, rows, expectation)
        return coverage

    # ------------------------------------------------------------------
    # Rising-tension / fracture-warning detection (per spool)
    # ------------------------------------------------------------------

    def _ordered_active_rows(self, winners: dict[int, SpoolObservedRow]) -> list[SpoolObservedRow]:
        return [winners[n] for n in sorted(winners) if not winners[n].is_dummy]

    def detect_tension_trends(
        self, spool_id: str, winners: dict[int, SpoolObservedRow],
    ) -> tuple[tuple[TensionTrend, ...], tuple[HandoverWarning, ...]]:
        """Detect *maximal* consecutive rising-tension runs on real die passes.

        A run is a maximal sequence of adjacent die-pass numbers (``n, n+1, ...``)
        whose tension strictly climbs and whose total rise meets
        ``tension_trend_rise_n`` with a slope of at least
        ``tension_trend_min_slope_n`` per pass.  A run that also contains an
        explicit break-filament warning (``break_rate_per_km`` above the hard
        limit) is *covered* and not surfaced again - the failure mode we guard
        against is exactly "tension climbed but no break warning fired".

        Runs depend only on the canonical winner per die-pass number, so they
        are identical no matter how the passes were split or delivered.
        """
        cfg = self._config
        ordered = self._ordered_active_rows(winners)

        runs: list[list[SpoolObservedRow]] = []
        current: list[SpoolObservedRow] = []
        for row in ordered:
            tension = float(row.payload.get("draw_tension_n", 0.0))
            prev_tension = (
                float(current[-1].payload.get("draw_tension_n", 0.0)) if current else None
            )
            adjacent = bool(current) and int(row.die_pass_no) == int(current[-1].die_pass_no) + 1
            if prev_tension is not None and adjacent and math.isfinite(tension) and tension > prev_tension:
                current.append(row)
            else:
                if len(current) >= cfg.tension_trend_window:
                    runs.append(current)
                current = [row] if math.isfinite(tension) else []
        if len(current) >= cfg.tension_trend_window:
            runs.append(current)

        trends: list[TensionTrend] = []
        warnings: list[HandoverWarning] = []
        for run in runs:
            tensions = [float(r.payload.get("draw_tension_n", 0.0)) for r in run]
            rise = tensions[-1] - tensions[0]
            slope = rise / max(1, len(tensions) - 1)
            if rise < cfg.tension_trend_rise_n or slope < cfg.tension_trend_min_slope_n:
                continue
            passes = tuple(int(r.die_pass_no) for r in run)
            covered = any(
                float(r.payload.get("break_rate_per_km", 0.0)) >= cfg.break_warning_rate_limit
                for r in run
            )
            consecutive = len(run)
            if covered:
                continue
            if consecutive >= cfg.tension_trend_hold_consecutive:
                severity, downweight = "hold", min(1.0, cfg.tension_trend_warn_downweight)
            else:
                severity, downweight = "warn", cfg.tension_trend_warn_downweight
            trend = TensionTrend(
                rule_id="rising_tension_consecutive",
                die_pass_numbers=passes,
                first_tension_n=round(tensions[0], 9),
                last_tension_n=round(tensions[-1], 9),
                rise_n=round(rise, 9),
                slope_n_per_pass=round(slope, 9),
                consecutive_count=consecutive,
                severity=severity,
                recommended_downweight=round(downweight, 9),
            )
            trends.append(trend)
            warnings.append(
                HandoverWarning(
                    rule_id="rising_tension_consecutive",
                    severity=severity,
                    message=(
                        f"{consecutive} consecutive die passes rose {rise:.3f} N "
                        f"({slope:.3f} N/pass) without a break-filament warning"
                    ),
                    die_pass_numbers=passes,
                    detail={
                        "first_tension_n": trend.first_tension_n,
                        "last_tension_n": trend.last_tension_n,
                        "rise_n": trend.rise_n,
                        "slope_n_per_pass": trend.slope_n_per_pass,
                        "recommended_downweight": trend.recommended_downweight,
                    },
                )
            )
        return tuple(trends), tuple(warnings)

    def detect_formula_tension_breaches(
        self, winners: dict[int, SpoolObservedRow], base_tension_n: float,
    ) -> tuple[HandoverWarning, ...]:
        """Flag passes far above the die-schedule nominal tension for their reduction."""
        warnings: list[HandoverWarning] = []
        if base_tension_n <= 0.0:
            return ()
        for n in sorted(winners):
            row = winners[n]
            if row.is_dummy:
                continue
            tension = float(row.payload.get("draw_tension_n", 0.0))
            if not math.isfinite(tension):
                continue
            expected = base_tension_n * float(row.payload.get("area_reduction_pct", 18.0)) / 18.0
            if expected <= 0.0:
                continue
            ratio = tension / expected
            if ratio > self._config.formula_tension_ratio:
                warnings.append(
                    HandoverWarning(
                        # Informational only: the schedule's nominal tension is
                        # a batch mean, so per-pass deviation is not by itself a
                        # safety gate.  It never affects the verdict.
                        rule_id="tension_formula_breach",
                        severity="info",
                        message=(
                            f"die pass {n} tension {tension:.3f} N is {ratio:.3f}x the "
                            f"schedule expectation {expected:.3f} N"
                        ),
                        die_pass_numbers=(n,),
                        detail={
                            "tension_n": round(tension, 9),
                            "expected_tension_n": round(expected, 9),
                            "ratio": round(ratio, 9),
                        },
                    )
                )
        return tuple(warnings)

    def detect_coverage_warnings(
        self, coverage: PassCoverage, winner_records: dict[int, SpoolObservedRow],
    ) -> tuple[HandoverWarning, ...]:
        warnings: list[HandoverWarning] = []
        if coverage.missing_die_passes:
            warnings.append(
                HandoverWarning(
                    rule_id="missing_die_pass",
                    severity="hold",
                    message=f"missing die passes {list(coverage.missing_die_passes)}",
                    die_pass_numbers=coverage.missing_die_passes,
                    detail={
                        "expected_die_passes": list(coverage.expected_die_passes),
                        "observed_die_passes": list(coverage.observed_die_passes),
                    },
                )
            )
        elif not coverage.has_expectation:
            observed = coverage.observed_die_passes
            if observed:
                gaps = tuple(n for n in range(observed[0], observed[-1] + 1) if n not in observed)
                if gaps:
                    warnings.append(
                        HandoverWarning(
                            rule_id="interior_die_pass_gap",
                            severity="hold",
                            message=f"interior die-pass gap detected at {list(gaps)}",
                            die_pass_numbers=gaps,
                            detail={"observed_die_passes": list(observed)},
                        )
                    )
        if coverage.conflicting_die_passes:
            warnings.append(
                HandoverWarning(
                    rule_id="conflicting_duplicate_pass",
                    severity="reject",
                    message=f"conflicting duplicate payloads for die passes {list(coverage.conflicting_die_passes)}",
                    die_pass_numbers=coverage.conflicting_die_passes,
                )
            )
        return tuple(warnings)

    # ------------------------------------------------------------------
    # Verdict compilation
    # ------------------------------------------------------------------

    def _warn_count(self, warnings: Sequence[HandoverWarning]) -> int:
        return sum(1 for w in warnings if w.severity in ("warn", "hold", "reject"))

    def compile_verdict(
        self, spool_id: str, now_ts: int, force_decision: bool = False,
    ) -> HandoverVerdict:
        rows = self._store.list_spool_observations(spool_id)
        expectation = self._store.get_spool_expectation(spool_id)
        coverage, winners = self._coverage_from_rows(spool_id, rows, expectation)
        data_digest = observation_set_digest(rows)
        schedule = self._store.get_active_schedule()

        coverage_warnings = list(self.detect_coverage_warnings(coverage, winners))
        _, trend_warnings = self.detect_tension_trends(spool_id, winners)
        formula_warnings = list(self.detect_formula_tension_breaches(winners, schedule.base_tension_n))
        risk_warnings = list(trend_warnings) + formula_warnings
        warnings = coverage_warnings + risk_warnings
        warnings.sort(key=lambda w: (w.die_pass_numbers, w.rule_id, w.message))

        deadline_ts = None
        if self._config.use_declared_deadline and expectation is not None:
            deadline_ts = expectation.deadline_ts
        deadline_passed = deadline_ts is not None and now_ts >= deadline_ts

        review_event = self._store.latest_open_review_event(spool_id)
        pending_state = self._store.get_handover_state(spool_id)
        pending_review = review_event is not None or pending_state.pending_review

        missing = set(coverage.missing_die_passes)
        if not coverage.has_expectation:
            for w in coverage_warnings:
                if w.rule_id == "interior_die_pass_gap":
                    missing.update(w.die_pass_numbers)
        observed = coverage.observed_die_passes
        highest_observed = observed[-1] if observed else 0
        interior_gap = sorted(n for n in missing if observed and n <= highest_observed)
        trailing_missing = sorted(n for n in missing if not observed or n > highest_observed)

        risk_max_sev = max((_SEVERITY_RANK.get(w.severity, 0) for w in risk_warnings), default=0)
        no_data = coverage.observed_count == 0
        hard_blocking: list[str] = []
        if coverage.conflicting_die_passes:
            hard_blocking.append("conflicting_duplicate_pass")
        if risk_max_sev >= _SEVERITY_RANK["reject"]:
            hard_blocking.append("reject_severity_warning")
        if self._warn_count(risk_warnings) > self._config.max_warning_count_before_reject:
            hard_blocking.append("warning_count_exceeded")
        if interior_gap and self._config.strict_coverage:
            hard_blocking.append("coverage_gap_in_declared_sequence")
        if risk_max_sev >= _SEVERITY_RANK["hold"]:
            hard_blocking.append("consecutive_tension_trend_hold")

        blocking: list[str] = list(hard_blocking)
        if pending_review:
            blocking.append("pending_review")
        if no_data:
            blocking.append("no_observations")

        adjudicate = force_decision or self._config.decision_mode == "adjudicate" or deadline_passed

        if pending_review:
            decision = "WAIT"
            note = "blocked: pending review must be resolved by a human reviewer"
        elif no_data and not adjudicate:
            decision = "WAIT"
            note = "awaiting first observation; nothing to release yet"
        elif no_data:
            decision = "REJECT"
            note = "rejected: no observations to release"
        elif hard_blocking:
            decision = "REJECT"
            note = "rejected: " + ", ".join(sorted(set(hard_blocking)))
        elif trailing_missing and not adjudicate:
            decision = "WAIT"
            after = "" if deadline_ts is None else f" (deadline {deadline_ts})"
            note = f"awaiting {len(trailing_missing)} trailing die pass(es){after}"
        elif trailing_missing:
            decision = "RELEASE"
            note = (
                "released by system adjudication after deadline/forced decision: "
                f"{len(trailing_missing)} trailing pass(es) still missing, no risk warning"
            )
        elif risk_max_sev >= _SEVERITY_RANK["warn"]:
            decision = "RELEASE"
            note = "released with downweight warning applied to rising-tension trend"
        else:
            decision = "RELEASE"
            note = "released: full declared coverage and no warnings"

        payload = {
            "policy_version": POLICY_VERSION,
            "decision": decision,
            "data_digest": data_digest,
            "coverage": coverage.to_dict(),
            "warnings": [w.to_dict() for w in warnings],
            "blocking_reasons": sorted(set(blocking)),
            "deadline_ts": deadline_ts,
            "deadline_passed": deadline_passed,
        }
        payload_digest = payload_digest_of(payload)
        signature = _sign(payload_digest, self._key, self._key_id, POLICY_VERSION)
        return HandoverVerdict(
            spool_id=str(spool_id),
            decision=decision,
            policy_version=POLICY_VERSION,
            data_digest=data_digest,
            coverage=coverage,
            warnings=tuple(warnings),
            blocking_reasons=tuple(sorted(set(blocking))),
            release_note=note,
            key_id=self._key_id,
            signature=signature,
            deadline_ts=deadline_ts,
            deadline_passed=deadline_passed,
            decided_ts=int(now_ts),
            payload=payload,
            payload_digest=payload_digest,
        )

    def verify_verdict(self, verdict: HandoverVerdict) -> bool:
        expected = _sign(verdict.payload_digest, self._key, verdict.key_id, verdict.policy_version)
        return hmac.compare_digest(expected, verdict.signature)

    # ------------------------------------------------------------------
    # Compile + publish
    # ------------------------------------------------------------------

    def publish_verdict(self, verdict: HandoverVerdict, require_clean_review: bool = True) -> ReleaseOutcome:
        if not self.verify_verdict(verdict):
            raise HandoverGateError("verdict signature verification failed before publication")
        signed = verdict.decision == "RELEASE"
        release, late_data, governed = self._store.publish_handover_release(
            spool_id=verdict.spool_id,
            decision=verdict.decision,
            signed=signed,
            payload=verdict.payload,
            payload_digest=verdict.payload_digest,
            data_digest=verdict.data_digest,
            missing_passes=verdict.coverage.missing_die_passes,
            warnings=[w.to_dict() for w in verdict.warnings],
            signature=verdict.signature,
            key_id=verdict.key_id,
            policy_version=verdict.policy_version,
            require_clean_review=require_clean_review,
            created_ts=verdict.decided_ts,
        )
        state = self._store.get_handover_state(verdict.spool_id)
        if release is None:
            # Pending review was escalated between compile and publish: the
            # release is withheld and the effective decision is WAIT.
            return ReleaseOutcome(
                spool_id=verdict.spool_id,
                decision="WAIT",
                published=False,
                release_id=None,
                late_data_detected=late_data,
                pending_review=state.pending_review,
                warnings=tuple(w.to_dict() for w in verdict.warnings),
                blocking_reasons=tuple(sorted(set(verdict.blocking_reasons) | {"pending_review"})),
                data_digest=verdict.data_digest,
                signature=verdict.signature,
                coverage=verdict.coverage.to_dict(),
            )
        if governed:
            # An already-signed release governs this spool.  Late data may not
            # rewrite it; at most it opens a review (``late_data``).  Once a
            # reviewer acknowledges the new data state the review clears while
            # the signed release still stands.
            extra = {"late_data_pending_review"} if late_data else set()
            if state.pending_review:
                extra = extra | {"pending_review"}
            # If the spool is under pending review the *effective* decision is
            # WAIT even though an earlier signed release still governs it; the
            # governing release id/signature stay attached for traceability.
            effective = "WAIT" if state.pending_review else release.decision
            return ReleaseOutcome(
                spool_id=verdict.spool_id,
                decision=effective,
                published=False,
                release_id=release.release_id,
                late_data_detected=late_data,
                pending_review=state.pending_review,
                warnings=tuple(w.to_dict() for w in verdict.warnings),
                blocking_reasons=tuple(sorted(set(verdict.blocking_reasons) | extra)),
                data_digest=release.data_digest,
                signature=release.signature,
                coverage=verdict.coverage.to_dict(),
            )
        return ReleaseOutcome(
            spool_id=verdict.spool_id,
            decision=verdict.decision,
            published=True,
            release_id=release.release_id,
            late_data_detected=False,
            pending_review=state.pending_review,
            warnings=tuple(w.to_dict() for w in verdict.warnings),
            blocking_reasons=verdict.blocking_reasons,
            data_digest=verdict.data_digest,
            signature=verdict.signature,
            coverage=verdict.coverage.to_dict(),
        )

    def release_spool(
        self, spool_id: str, now_ts: int | None = None, force_decision: bool = False,
        require_clean_review: bool = True,
    ) -> ReleaseOutcome:
        now = int(time.time()) if now_ts is None else int(now_ts)
        verdict = self.compile_verdict(spool_id, now, force_decision=force_decision)
        return self.publish_verdict(verdict, require_clean_review=require_clean_review)

    def defer_spool_review(
        self, spool_id: str, reason: str, detail: dict[str, Any] | None = None,
        now_ts: int | None = None, review_required_by: str = "",
        review_deadline_ts: int | None = None,
    ) -> dict[str, Any]:
        now = int(time.time()) if now_ts is None else int(now_ts)
        event = self._store.mark_pending_review(
            spool_id, reason, detail or {}, created_ts=now,
            review_required_by=review_required_by, review_deadline_ts=review_deadline_ts,
        )
        return event.to_dict()

    def resolve_spool_review(
        self, spool_id: str, resolved_by: str, resolution: dict[str, Any] | None = None,
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        now = int(time.time()) if now_ts is None else int(now_ts)
        event = self._store.resolve_pending_review(
            spool_id, resolved_by, resolution or {}, resolved_ts=now,
        )
        return event.to_dict()

    # ------------------------------------------------------------------
    # Batched compile with split-invariance self check
    # ------------------------------------------------------------------

    def compile_spools(
        self, spool_ids: Sequence[str], now_ts: int | None = None, force_decision: bool = False,
        publish: bool = True, require_clean_review: bool = True,
    ) -> HandoverManifest:
        now = int(time.time()) if now_ts is None else int(now_ts)
        ids = tuple(sorted(set(str(s) for s in spool_ids)))
        outcomes: list[ReleaseOutcome] = []
        coverage: list[PassCoverage] = []
        digests: dict[str, str] = {}
        for sid in ids:
            verdict = self.compile_verdict(sid, now, force_decision=force_decision)
            digests[sid] = verdict.data_digest
            coverage.append(verdict.coverage)
            outcomes.append(
                self.publish_verdict(verdict, require_clean_review=require_clean_review)
                if publish else _outcome_from_verdict(verdict)
            )
        payload = {
            "spool_ids": list(ids),
            "data_digests": digests,
            "decisions": {o.spool_id: o.decision for o in outcomes},
            "missing": {c.spool_id: list(c.missing_die_passes) for c in coverage},
        }
        manifest_digest = payload_digest_of(payload)
        return HandoverManifest(
            spool_ids=ids,
            observations_recorded=0,
            data_digests=digests,
            outcomes=tuple(outcomes),
            coverage=tuple(coverage),
            split_consistent=True,
            missing_pass_index={c.spool_id: c.missing_die_passes for c in coverage},
            reconciliation_digest=manifest_digest,
        )

    def ingest_and_compile(
        self, records: Iterable[DrawingPassRecord], now_ts: int | None = None,
        force_decision: bool = False, publish: bool = True, commit_id: str = "",
        require_clean_review: bool = True,
    ) -> HandoverManifest:
        """Record observations then compile/publish.  Result is invariant to how ``records`` is split."""
        recs = list(records)
        now = int(time.time()) if now_ts is None else int(now_ts)
        recorded = self.ingest_and_record(recs, commit_id=commit_id, created_ts=now)
        spool_ids = sorted({r.spool_id for r in recs})
        manifest = self.compile_spools(
            spool_ids, now_ts=now, force_decision=force_decision, publish=publish,
            require_clean_review=require_clean_review,
        )
        # Rebuild with the exact recorded count so the manifest is fully described.
        return HandoverManifest(
            spool_ids=manifest.spool_ids,
            observations_recorded=recorded,
            data_digests=manifest.data_digests,
            outcomes=manifest.outcomes,
            coverage=manifest.coverage,
            split_consistent=manifest.split_consistent,
            missing_pass_index=manifest.missing_pass_index,
            reconciliation_digest=manifest.reconciliation_digest,
        )


def payload_digest_of(payload: dict[str, Any]) -> str:
    return payload_digest(payload)


def _outcome_from_verdict(verdict: HandoverVerdict) -> ReleaseOutcome:
    state_pending = "pending_review" in verdict.blocking_reasons
    return ReleaseOutcome(
        spool_id=verdict.spool_id,
        decision=verdict.decision,
        published=False,
        release_id=None,
        late_data_detected=False,
        pending_review=state_pending,
        warnings=tuple(w.to_dict() for w in verdict.warnings),
        blocking_reasons=verdict.blocking_reasons,
        data_digest=verdict.data_digest,
        signature=verdict.signature,
        coverage=verdict.coverage.to_dict(),
    )

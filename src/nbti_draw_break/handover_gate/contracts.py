"""Contracts for spool handover coverage, tension trend, and release arbitration."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from nbti_draw_break.spool_store.contracts import SpoolPassObservation


class HandoverGateError(ValueError):
    """Raised when handover compilation inputs or release requests are invalid."""


@dataclass(frozen=True)
class HandoverGateConfig:
    """Policy knobs for missing-data deadlines, tension trends, and release authority.

    ``decision_mode`` controls what happens when coverage is incomplete and the
    data-completion deadline has not yet passed:

    * ``"defer"`` (default) - hold the decision as ``WAIT``; the system never
      guesses.  A handover compiler that must produce a verdict at once calls
      ``evaluate(..., force_decision=True)`` and the risk rules decide.
    * ``"adjudicate"`` - always return a definitive ``RELEASE``/``REJECT``.

    ``strict_coverage`` makes a missing pass whose number is below the highest
    observed pass *and* within the declared expectation count a ``REJECT``
    rather than an ordinary missing-data ``WAIT`` - a gap in an otherwise
    completed sequence is a silent data loss signal, not latency.
    """

    tension_trend_window: int = 3
    tension_trend_rise_n: float = 8.0
    tension_trend_min_slope_n: float = 2.0
    tension_trend_warn_downweight: float = 0.85
    tension_trend_hold_consecutive: int = 4
    formula_tension_ratio: float = 1.18
    break_warning_rate_limit: float = 12.0
    max_warning_count_before_reject: int = 6
    decision_mode: str = "defer"
    strict_coverage: bool = True
    use_declared_deadline: bool = True

    def __post_init__(self) -> None:
        if self.decision_mode not in ("defer", "adjudicate"):
            raise HandoverGateError("decision_mode must be 'defer' or 'adjudicate'")
        if self.tension_trend_window < 2:
            raise HandoverGateError("tension_trend_window must be >= 2")
        if not 0.0 < self.tension_trend_warn_downweight <= 1.0:
            raise HandoverGateError("tension_trend_warn_downweight must be in (0, 1]")


@dataclass(frozen=True)
class TensionTrend:
    """Rising-tension trend detected over consecutive active die passes."""

    rule_id: str
    die_pass_numbers: tuple[int, ...]
    first_tension_n: float
    last_tension_n: float
    rise_n: float
    slope_n_per_pass: float
    consecutive_count: int
    severity: str
    recommended_downweight: float

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["die_pass_numbers"] = list(data["die_pass_numbers"])
        return data


@dataclass(frozen=True)
class HandoverWarning:
    """A structured, order-independent handover warning surfaced to operators."""

    rule_id: str
    severity: str
    message: str
    die_pass_numbers: tuple[int, ...] = ()
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["die_pass_numbers"] = list(data["die_pass_numbers"])
        data["detail"] = dict(data["detail"])
        return data


@dataclass(frozen=True)
class PassCoverage:
    """Canonical per-die-pass coverage of a spool at a single point in time."""

    spool_id: str
    observed_die_passes: tuple[int, ...]
    observed_count: int
    dummy_die_passes: tuple[int, ...]
    has_expectation: bool
    expected_die_passes: tuple[int, ...]
    expected_count: int | None
    missing_die_passes: tuple[int, ...]
    duplicate_die_passes: tuple[int, ...]
    conflicting_die_passes: tuple[int, ...]
    complete: bool
    coverage_ratio: float

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for key in (
            "observed_die_passes", "dummy_die_passes", "expected_die_passes",
            "missing_die_passes", "duplicate_die_passes", "conflicting_die_passes",
        ):
            data[key] = list(data[key])
        return data


@dataclass(frozen=True)
class HandoverVerdict:
    """Immutable release decision with an audit trail and a stable signature."""

    spool_id: str
    decision: str
    policy_version: str
    data_digest: str
    coverage: PassCoverage
    warnings: tuple[HandoverWarning, ...]
    blocking_reasons: tuple[str, ...]
    release_note: str
    key_id: str
    signature: str
    deadline_ts: int | None
    deadline_passed: bool
    decided_ts: int
    payload: dict[str, Any]
    payload_digest: str

    @property
    def released(self) -> bool:
        return self.decision == "RELEASE"

    def to_dict(self) -> dict[str, Any]:
        return {
            "spool_id": self.spool_id,
            "decision": self.decision,
            "policy_version": self.policy_version,
            "data_digest": self.data_digest,
            "coverage": self.coverage.to_dict(),
            "warnings": [w.to_dict() for w in self.warnings],
            "blocking_reasons": list(self.blocking_reasons),
            "release_note": self.release_note,
            "key_id": self.key_id,
            "signature": self.signature,
            "deadline_ts": self.deadline_ts,
            "deadline_passed": self.deadline_passed,
            "decided_ts": self.decided_ts,
            "payload": dict(self.payload),
            "payload_digest": self.payload_digest,
        }


@dataclass(frozen=True)
class ReleaseOutcome:
    """Result of compiling and publishing a handover release for one spool."""

    spool_id: str
    decision: str
    published: bool
    release_id: str | None
    late_data_detected: bool
    pending_review: bool
    warnings: tuple[dict[str, Any], ...]
    blocking_reasons: tuple[str, ...]
    data_digest: str
    signature: str
    coverage: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["warnings"] = [dict(w) for w in data["warnings"]]
        data["blocking_reasons"] = list(data["blocking_reasons"])
        data["coverage"] = dict(data["coverage"])
        return data


@dataclass(frozen=True)
class HandoverBenchmarkReport:
    """Bounded-resource measurement of the handover compile path."""

    spools: int
    passes_per_spool: int
    total_passes: int
    elapsed_ms: float
    passes_per_sec: float
    peak_memory_kb: float
    bytes_per_pass: float
    bounded_memory_ok: bool
    all_decisions_identical: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class HandoverManifest:
    """Output of one atomic ingest+gate cycle, invariant to arbitrary splitting."""

    spool_ids: tuple[str, ...]
    observations_recorded: int
    data_digests: dict[str, str]
    outcomes: tuple[ReleaseOutcome, ...]
    coverage: tuple[PassCoverage, ...]
    split_consistent: bool
    missing_pass_index: dict[str, tuple[int, ...]]
    reconciliation_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "spool_ids": list(self.spool_ids),
            "observations_recorded": self.observations_recorded,
            "data_digests": dict(self.data_digests),
            "outcomes": [o.to_dict() for o in self.outcomes],
            "coverage": [c.to_dict() for c in self.coverage],
            "split_consistent": self.split_consistent,
            "missing_pass_index": {k: list(v) for k, v in self.missing_pass_index.items()},
            "reconciliation_digest": self.reconciliation_digest,
        }


ObservationLike = SpoolPassObservation

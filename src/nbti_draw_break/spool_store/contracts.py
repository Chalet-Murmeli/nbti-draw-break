"""Persistence contracts and exceptions for NbTi drawing schedule and checkpoint storage."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import hashlib
import json
from typing import Any


def canonical_payload_json(payload: dict[str, Any]) -> str:
    """Serialize a drawing-pass payload with a stable field order for hashing."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def payload_digest(payload: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_payload_json(payload).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class SpoolPassObservation:
    """Durable observation of one physical drawing pass, used for handover coverage.

    The canonical key is ``(spool_id, die_pass_no, pass_ts)``.  Conflicting
    payloads for the same key are resolved deterministically by keeping the
    lexicographically smallest ``payload_digest`` so that arbitrary arrival
    order and batch splitting converge to the same durable state.
    """

    spool_id: str
    die_pass_no: int
    pass_ts: int
    is_dummy: bool
    payload: dict[str, Any]
    payload_digest: str
    commit_id: str = ""
    created_ts: int = 0

    @classmethod
    def from_record_payload(
        cls, record_payload: dict[str, Any], commit_id: str = "", created_ts: int = 0,
    ) -> SpoolPassObservation:
        required = ("spool_id", "die_pass_no", "pass_ts", "is_dummy_pass")
        missing = [key for key in required if key not in record_payload]
        if missing:
            raise SpoolStoreError(f"observation payload missing fields: {', '.join(missing)}")
        return cls(
            str(record_payload["spool_id"]),
            int(record_payload["die_pass_no"]),
            int(record_payload["pass_ts"]),
            bool(record_payload["is_dummy_pass"]),
            dict(record_payload),
            payload_digest(dict(record_payload)),
            str(commit_id),
            int(created_ts),
        )


@dataclass(frozen=True)
class SpoolExpectation:
    """Declared expected die-pass coverage for a spool handover compile."""

    spool_id: str
    expected_pass_count: int | None
    expected_pass_numbers: tuple[int, ...]
    declared_by: str
    updated_ts: int
    deadline_ts: int | None = None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["expected_pass_numbers"] = list(data["expected_pass_numbers"])
        return data


@dataclass(frozen=True)
class SpoolObservedRow:
    """Raw observation row as stored, prior to canonical per-die-pass selection."""

    spool_id: str
    die_pass_no: int
    pass_ts: int
    is_dummy: bool
    payload: dict[str, Any]
    payload_digest: str
    commit_id: str
    created_ts: int


def observation_sort_key(row: SpoolObservedRow) -> tuple[int, int, str]:
    """Prefer a real pass over a dummy placeholder, then earliest sample, then stable digest."""
    return (1 if row.is_dummy else 0, int(row.pass_ts), row.payload_digest)


def canonical_observation_winners(rows: "list[SpoolObservedRow]") -> dict[int, SpoolObservedRow]:
    """Pick one deterministic winner per die-pass number, independent of arrival order."""
    winners: dict[int, SpoolObservedRow] = {}
    for row in rows:
        current = winners.get(int(row.die_pass_no))
        if current is None or observation_sort_key(row) < observation_sort_key(current):
            winners[int(row.die_pass_no)] = row
    return winners


def observation_set_digest(rows: "list[SpoolObservedRow]") -> str:
    """Digest of the full deduplicated observation set.

    Using every stored (deduplicated) row - not only the per-pass winner -
    means a genuinely new or *conflicting* payload always changes the digest,
    while re-delivering the same records (in any order, any number of times)
    collapses to the same digest via the storage primary key + sorting.  This
    is the anchor that makes signed releases stable and late data detectable.
    """
    payload = [
        [int(row.die_pass_no), int(row.pass_ts), bool(row.is_dummy), row.payload_digest]
        for row in sorted(rows, key=lambda r: (int(r.die_pass_no), int(r.pass_ts), r.payload_digest))
    ]
    return hashlib.sha256(canonical_payload_json({"observations": payload}).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class SpoolRelease:
    """Immutable handover decision record.  Only ``RELEASE`` rows are signed."""

    release_id: str
    spool_id: str
    revision: int
    decision: str
    signed: bool
    payload: dict[str, Any]
    payload_digest: str
    data_digest: str
    missing_passes: tuple[int, ...]
    warnings: tuple[dict[str, Any], ...]
    signature: str
    key_id: str
    policy_version: str
    created_ts: int

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["missing_passes"] = list(data["missing_passes"])
        data["warnings"] = [dict(item) for item in data["warnings"]]
        return data


@dataclass(frozen=True)
class HandoverState:
    """Durable current handover state for one spool, surviving process restarts."""

    spool_id: str
    current_release_id: str | None
    status: str
    pending_review: bool
    pending_reason: str
    pending_since_ts: int | None
    updated_ts: int
    acknowledged_digest: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ReviewEvent:
    """Audit event that put a spool into (or cleared it from) pending review."""

    event_id: int
    spool_id: str
    reason: str
    detail: dict[str, Any]
    created_ts: int
    resolved: bool
    resolved_by: str
    resolved_ts: int | None
    resolution: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class SpoolStoreError(RuntimeError):
    """Base error for SQLite WAL store operations."""


class ScheduleConflictError(SpoolStoreError):
    """Raised when an optimistic lock check detects schedule version or step drift."""


class IdempotencyMismatchError(SpoolStoreError):
    """Raised when a duplicate commit_id arrives with a conflicting batch digest."""


@dataclass(frozen=True)
class DieSchedule:
    schedule_id: str
    version: int
    is_active: bool
    feature_means: tuple[float, ...]
    feature_scales: tuple[float, ...]
    feature_anchors: tuple[float, ...]
    base_tension_n: float
    max_break_threshold: float
    created_ts: int

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for key in ("feature_means", "feature_scales", "feature_anchors"):
            data[key] = list(data[key])
        return data


@dataclass(frozen=True)
class WireCheckpoint:
    checkpoint_id: str
    schedule_version: int
    step_index: int
    weights: tuple[float, ...]
    bias: float
    tension_comp_n: float
    total_effective_weight_q: int
    state_digest: str
    is_active: bool
    created_ts: int

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["weights"] = list(data["weights"])
        return data


@dataclass(frozen=True)
class QuarantinedPassEntry:
    commit_id: str
    spool_id: str
    die_pass_no: int
    pass_ts: int
    reason: str
    risk_score: float
    created_ts: int


@dataclass(frozen=True)
class CommitRecord:
    commit_id: str
    spool_ids: tuple[str, ...]
    batch_digest: str
    schedule_version: int
    prev_checkpoint_id: str
    next_checkpoint_id: str
    delta_payload: dict[str, Any]
    status: str
    created_ts: int


@dataclass(frozen=True)
class CommitOutcome:
    commit_id: str
    replayed: bool
    checkpoint: WireCheckpoint
    quarantined_count: int


@dataclass(frozen=True)
class RollbackOutcome:
    target_version: int
    rolled_back_commits: int
    restored_checkpoint: WireCheckpoint


@dataclass(frozen=True)
class RetractionOutcome:
    spool_id: str
    retracted_commit_ids: tuple[str, ...]
    replayed_commit_count: int
    restored_checkpoint: WireCheckpoint

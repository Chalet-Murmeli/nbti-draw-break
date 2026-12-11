"""SQLite WAL persistence engine with version pinning, optimistic locks, and rollback isolation."""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Callable, Iterator, Sequence

from nbti_draw_break.spool_store.contracts import (
    CommitOutcome,
    CommitRecord,
    DieSchedule,
    HandoverState,
    IdempotencyMismatchError,
    QuarantinedPassEntry,
    RetractionOutcome,
    ReviewEvent,
    RollbackOutcome,
    ScheduleConflictError,
    SpoolExpectation,
    SpoolObservedRow,
    SpoolPassObservation,
    SpoolRelease,
    SpoolStoreError,
    WireCheckpoint,
    canonical_payload_json,
)

DEFAULT_FEATURE_MEANS = (18.5, 420.0, 12.0, 42.0, 1.85, 400.0)
DEFAULT_FEATURE_SCALES = (4.5, 110.0, 2.5, 10.0, 0.45, 500.0)
DEFAULT_FEATURE_ANCHORS = (0.0, 0.0, 0.0, 0.0, 0.0, 5000.0)

_SCHEMA_SQL = (
    "CREATE TABLE IF NOT EXISTS die_schedules ("
    "schedule_id TEXT PRIMARY KEY, version INTEGER NOT NULL UNIQUE, is_active INTEGER NOT NULL, "
    "feature_means_json TEXT NOT NULL, feature_scales_json TEXT NOT NULL, feature_anchors_json TEXT NOT NULL, "
    "base_tension_n REAL NOT NULL, max_break_threshold REAL NOT NULL, created_ts INTEGER NOT NULL);"
    "CREATE TABLE IF NOT EXISTS wire_checkpoints ("
    "checkpoint_id TEXT PRIMARY KEY, schedule_version INTEGER NOT NULL, step_index INTEGER NOT NULL, "
    "weights_json TEXT NOT NULL, bias REAL NOT NULL, tension_comp_n REAL NOT NULL, "
    "total_effective_weight_q INTEGER NOT NULL, state_digest TEXT NOT NULL, is_active INTEGER NOT NULL, "
    "created_ts INTEGER NOT NULL);"
    "CREATE TABLE IF NOT EXISTS spool_commit_log ("
    "commit_id TEXT PRIMARY KEY, spool_ids_json TEXT NOT NULL, batch_digest TEXT NOT NULL, "
    "schedule_version INTEGER NOT NULL, prev_checkpoint_id TEXT NOT NULL, next_checkpoint_id TEXT NOT NULL, "
    "delta_payload_json TEXT NOT NULL, status TEXT NOT NULL, created_ts INTEGER NOT NULL);"
    "CREATE TABLE IF NOT EXISTS quarantined_passes ("
    "id INTEGER PRIMARY KEY AUTOINCREMENT, commit_id TEXT NOT NULL, spool_id TEXT NOT NULL, "
    "die_pass_no INTEGER NOT NULL, pass_ts INTEGER NOT NULL, reason TEXT NOT NULL, "
    "risk_score REAL NOT NULL, created_ts INTEGER NOT NULL);"
    "CREATE TABLE IF NOT EXISTS spool_pass_observations ("
    "spool_id TEXT NOT NULL, die_pass_no INTEGER NOT NULL, pass_ts INTEGER NOT NULL, "
    "is_dummy INTEGER NOT NULL, payload_json TEXT NOT NULL, payload_digest TEXT NOT NULL, "
    "commit_id TEXT NOT NULL, created_ts INTEGER NOT NULL, "
    "PRIMARY KEY (spool_id, die_pass_no, pass_ts, payload_digest));"
    "CREATE INDEX IF NOT EXISTS idx_spool_observations_spool "
    "ON spool_pass_observations (spool_id, die_pass_no, pass_ts);"
    "CREATE TABLE IF NOT EXISTS spool_expectations ("
    "spool_id TEXT PRIMARY KEY, expected_pass_count INTEGER, expected_pass_numbers_json TEXT NOT NULL, "
    "declared_by TEXT NOT NULL, updated_ts INTEGER NOT NULL, deadline_ts INTEGER);"
    "CREATE TABLE IF NOT EXISTS spool_releases ("
    "release_id TEXT PRIMARY KEY, spool_id TEXT NOT NULL, revision INTEGER NOT NULL, "
    "decision TEXT NOT NULL, signed INTEGER NOT NULL, payload_json TEXT NOT NULL, "
    "payload_digest TEXT NOT NULL, data_digest TEXT NOT NULL, missing_passes_json TEXT NOT NULL, "
    "warnings_json TEXT NOT NULL, signature TEXT NOT NULL, key_id TEXT NOT NULL, "
    "policy_version TEXT NOT NULL, created_ts INTEGER NOT NULL, "
    "UNIQUE (spool_id, revision));"
    "CREATE TABLE IF NOT EXISTS spool_handover_state ("
    "spool_id TEXT PRIMARY KEY, current_release_id TEXT, status TEXT NOT NULL, "
    "pending_review INTEGER NOT NULL, pending_reason TEXT NOT NULL, pending_since_ts INTEGER, "
    "updated_ts INTEGER NOT NULL, acknowledged_digest TEXT NOT NULL DEFAULT '');"
    "CREATE TABLE IF NOT EXISTS spool_review_events ("
    "id INTEGER PRIMARY KEY AUTOINCREMENT, spool_id TEXT NOT NULL, reason TEXT NOT NULL, "
    "detail_json TEXT NOT NULL, created_ts INTEGER NOT NULL, resolved INTEGER NOT NULL, "
    "resolved_by TEXT NOT NULL, resolved_ts INTEGER, resolution_json TEXT NOT NULL);"
    "CREATE INDEX IF NOT EXISTS idx_spool_review_events_spool ON spool_review_events (spool_id, id);"
)


def compute_checkpoint_digest(
    schedule_version: int, step_index: int, weights: Sequence[float],
    bias: float, tension_comp_n: float, total_effective_weight_q: int,
) -> str:
    payload = {
        "v": schedule_version, "s": step_index, "q": int(total_effective_weight_q),
        "w": [round(float(val), 12) for val in weights],
        "b": round(float(bias), 12), "t": round(float(tension_comp_n), 12),
    }
    return hashlib.sha256(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")).hexdigest()


class SpoolStoreService:
    """Thread-safe SQLite WAL repository for NbTi drawing schedules and checkpoints."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_path = str(db_path)
        self._lock = threading.RLock()
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_path, timeout=10.0, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA foreign_keys = ON")
            if self._db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode = WAL")
            self._conn.execute("PRAGMA synchronous = NORMAL")
            self._conn.execute("PRAGMA busy_timeout = 5000")
            self._conn.executescript(_SCHEMA_SQL)
            if int(self._conn.execute("SELECT COUNT(*) FROM die_schedules").fetchone()[0]) == 0:
                self.register_schedule(DEFAULT_FEATURE_MEANS, DEFAULT_FEATURE_SCALES, DEFAULT_FEATURE_ANCHORS)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Cursor]:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                yield cur
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def _insert_ckpt(
        self, cur: sqlite3.Cursor, ckpt_id: str, ver: int, step: int,
        weights: Sequence[float], bias: float, tension: float, wq: int, active: bool, ts: int,
    ) -> WireCheckpoint:
        wt = tuple(float(w) for w in weights)
        dig = compute_checkpoint_digest(ver, step, wt, float(bias), float(tension), int(wq))
        if active:
            cur.execute("UPDATE wire_checkpoints SET is_active = 0 WHERE is_active = 1")
        cur.execute(
            "INSERT INTO wire_checkpoints VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (ckpt_id, ver, step, json.dumps(list(wt)), float(bias), float(tension), int(wq), dig, int(active), ts),
        )
        return WireCheckpoint(ckpt_id, ver, step, wt, float(bias), float(tension), int(wq), dig, active, ts)

    def register_schedule(
        self, feature_means: Sequence[float], feature_scales: Sequence[float], feature_anchors: Sequence[float],
        base_tension_n: float = 420.0, max_break_threshold: float = 1.25,
        activate: bool = True, created_ts: int | None = None,
    ) -> DieSchedule:
        ts, dim = (int(time.time()) if created_ts is None else int(created_ts)), len(feature_means)
        if dim == 0 or len(feature_scales) != dim or len(feature_anchors) != dim:
            raise SpoolStoreError("feature_means, feature_scales, and feature_anchors must share non-zero length")
        with self._write_tx() as cur:
            ver = int(cur.execute("SELECT COALESCE(MAX(version), 0) FROM die_schedules").fetchone()[0]) + 1
            if activate:
                cur.execute("UPDATE die_schedules SET is_active = 0 WHERE is_active = 1")
            cur.execute(
                "INSERT INTO die_schedules VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (f"sched-v{ver:04d}", ver, int(activate), json.dumps([float(x) for x in feature_means]),
                 json.dumps([float(x) for x in feature_scales]), json.dumps([float(x) for x in feature_anchors]),
                 float(base_tension_n), float(max_break_threshold), ts),
            )
            self._insert_ckpt(cur, f"ckpt-v{ver:04d}-s0000", ver, 0, [0.0] * dim, 0.0, 0.0, 0, activate, ts)
        return self.get_schedule_by_version(ver)

    def _to_sched(self, r: sqlite3.Row) -> DieSchedule:
        return DieSchedule(
            str(r["schedule_id"]), int(r["version"]), bool(r["is_active"]),
            tuple(float(v) for v in json.loads(r["feature_means_json"])),
            tuple(float(v) for v in json.loads(r["feature_scales_json"])),
            tuple(float(v) for v in json.loads(r["feature_anchors_json"])),
            float(r["base_tension_n"]), float(r["max_break_threshold"]), int(r["created_ts"]),
        )

    def _to_ckpt(self, r: sqlite3.Row) -> WireCheckpoint:
        return WireCheckpoint(
            str(r["checkpoint_id"]), int(r["schedule_version"]), int(r["step_index"]),
            tuple(float(v) for v in json.loads(r["weights_json"])), float(r["bias"]),
            float(r["tension_comp_n"]), int(r["total_effective_weight_q"]),
            str(r["state_digest"]), bool(r["is_active"]), int(r["created_ts"]),
        )

    def _to_commit(self, r: sqlite3.Row) -> CommitRecord:
        return CommitRecord(
            str(r["commit_id"]), tuple(str(s) for s in json.loads(r["spool_ids_json"])),
            str(r["batch_digest"]), int(r["schedule_version"]), str(r["prev_checkpoint_id"]),
            str(r["next_checkpoint_id"]), dict(json.loads(r["delta_payload_json"])),
            str(r["status"]), int(r["created_ts"]),
        )

    def _require_row(self, sql: str, params: tuple[Any, ...], err: str) -> sqlite3.Row:
        with self._lock:
            row = self._conn.execute(sql, params).fetchone()
            if row is None:
                raise SpoolStoreError(err)
            return row

    def get_active_schedule(self) -> DieSchedule:
        return self._to_sched(self._require_row("SELECT * FROM die_schedules WHERE is_active = 1 ORDER BY version DESC LIMIT 1", (), "no active die schedule"))

    def get_schedule_by_version(self, version: int) -> DieSchedule:
        return self._to_sched(self._require_row("SELECT * FROM die_schedules WHERE version = ?", (int(version),), f"schedule v{version} not found"))

    def list_schedules(self) -> list[DieSchedule]:
        with self._lock:
            return [self._to_sched(r) for r in self._conn.execute("SELECT * FROM die_schedules ORDER BY version ASC").fetchall()]

    def get_active_checkpoint(self) -> WireCheckpoint:
        return self._to_ckpt(self._require_row("SELECT * FROM wire_checkpoints WHERE is_active = 1 LIMIT 1", (), "no active checkpoint"))

    def get_checkpoint_by_id(self, checkpoint_id: str) -> WireCheckpoint:
        return self._to_ckpt(self._require_row("SELECT * FROM wire_checkpoints WHERE checkpoint_id = ?", (checkpoint_id,), f"checkpoint {checkpoint_id} not found"))

    def commit_batch_update(
        self, commit_id: str, spool_ids: Sequence[str], batch_digest: str,
        expected_version: int, expected_step: int, new_weights: Sequence[float],
        new_bias: float, new_tension_comp_n: float, total_effective_weight_q: int,
        delta_payload: dict[str, Any], quarantined_entries: Sequence[QuarantinedPassEntry] = (),
        created_ts: int | None = None, observations: Sequence[SpoolPassObservation] = (),
    ) -> CommitOutcome:
        if not commit_id or not commit_id.strip():
            raise SpoolStoreError("commit_id must be non-empty")
        ts = int(time.time()) if created_ts is None else int(created_ts)
        with self._write_tx() as cur:
            existing = cur.execute("SELECT * FROM spool_commit_log WHERE commit_id = ?", (commit_id,)).fetchone()
            if existing is not None:
                if str(existing["batch_digest"]) != batch_digest:
                    raise IdempotencyMismatchError(f"commit_id '{commit_id}' digest mismatch")
                if str(existing["status"]) == "COMMITTED":
                    row = cur.execute("SELECT * FROM wire_checkpoints WHERE checkpoint_id = ?", (str(existing["next_checkpoint_id"]),)).fetchone()
                    return CommitOutcome(commit_id, True, self._to_ckpt(row), 0)
                raise ScheduleConflictError(f"commit_id '{commit_id}' was {existing['status']}")
            active_v = int(cur.execute("SELECT version FROM die_schedules WHERE is_active = 1 LIMIT 1").fetchone()["version"])
            ckpt_row = cur.execute("SELECT * FROM wire_checkpoints WHERE is_active = 1 LIMIT 1").fetchone()
            active_s = int(ckpt_row["step_index"])
            if active_v != int(expected_version) or active_s != int(expected_step):
                raise ScheduleConflictError(f"lock conflict: expected (v={expected_version}, s={expected_step}), active (v={active_v}, s={active_s})")
            if observations:
                self._insert_observations(cur, observations)
            next_ckpt = self._insert_ckpt(
                cur, f"ckpt-v{active_v:04d}-s{active_s + 1:04d}-{commit_id[:8]}",
                active_v, active_s + 1, new_weights, new_bias, new_tension_comp_n, total_effective_weight_q, True, ts,
            )
            cur.execute(
                "INSERT INTO spool_commit_log VALUES (?, ?, ?, ?, ?, ?, ?, 'COMMITTED', ?)",
                (commit_id, json.dumps(sorted(set(str(s) for s in spool_ids))), batch_digest,
                 active_v, str(ckpt_row["checkpoint_id"]), next_ckpt.checkpoint_id, json.dumps(delta_payload, sort_keys=True), ts),
            )
            for q in quarantined_entries:
                cur.execute(
                    "INSERT INTO quarantined_passes (commit_id, spool_id, die_pass_no, pass_ts, reason, risk_score, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (commit_id, q.spool_id, int(q.die_pass_no), int(q.pass_ts), q.reason, float(q.risk_score), int(q.created_ts)),
                )
            return CommitOutcome(commit_id, False, next_ckpt, len(quarantined_entries))

    def rollback_to_version(self, target_version: int) -> RollbackOutcome:
        with self._write_tx() as cur:
            if cur.execute("SELECT 1 FROM die_schedules WHERE version = ?", (int(target_version),)).fetchone() is None:
                raise SpoolStoreError(f"missing schedule version {target_version}")
            rolled = cur.execute(
                "UPDATE spool_commit_log SET status = 'ROLLED_BACK' WHERE schedule_version > ? AND status = 'COMMITTED'",
                (int(target_version),),
            ).rowcount
            cur.execute("UPDATE die_schedules SET is_active = 0 WHERE is_active = 1")
            cur.execute("UPDATE die_schedules SET is_active = 1 WHERE version = ?", (int(target_version),))
            row = cur.execute(
                "SELECT * FROM wire_checkpoints WHERE schedule_version = ? ORDER BY step_index DESC, created_ts DESC LIMIT 1",
                (int(target_version),),
            ).fetchone()
            cur.execute("UPDATE wire_checkpoints SET is_active = 0 WHERE is_active = 1")
            cur.execute("UPDATE wire_checkpoints SET is_active = 1 WHERE checkpoint_id = ?", (str(row["checkpoint_id"]),))
            ckpt_id = str(row["checkpoint_id"])
        return RollbackOutcome(int(target_version), int(rolled), self.get_checkpoint_by_id(ckpt_id))

    def retract_spool(
        self, spool_id: str,
        replay_delta_fn: Callable[[WireCheckpoint, dict[str, Any]], tuple[tuple[float, ...], float, float, int]] | None = None,
    ) -> RetractionOutcome:
        with self._write_tx() as cur:
            ver = int(cur.execute("SELECT version FROM die_schedules WHERE is_active = 1 LIMIT 1").fetchone()["version"])
            commits = [self._to_commit(r) for r in cur.execute("SELECT * FROM spool_commit_log WHERE schedule_version = ? AND status = 'COMMITTED' ORDER BY rowid ASC", (ver,)).fetchall()]
            hit = next((i for i, c in enumerate(commits) if spool_id in c.spool_ids), None)
            if hit is None:
                return RetractionOutcome(spool_id, (), 0, self._to_ckpt(cur.execute("SELECT * FROM wire_checkpoints WHERE is_active = 1 LIMIT 1").fetchone()))
            current = self._to_ckpt(cur.execute("SELECT * FROM wire_checkpoints WHERE checkpoint_id = ?", (commits[hit].prev_checkpoint_id,)).fetchone())
            retracted_ids, replayed, now_ts = [], 0, int(time.time())
            for c in commits[hit:]:
                if spool_id in c.spool_ids:
                    cur.execute("UPDATE spool_commit_log SET status = 'RETRACTED' WHERE commit_id = ?", (c.commit_id,))
                    cur.execute("DELETE FROM quarantined_passes WHERE commit_id = ? AND spool_id = ?", (c.commit_id, spool_id))
                    retracted_ids.append(c.commit_id)
                    continue
                if replay_delta_fn is not None:
                    w_new, b_new, t_new, q_new = replay_delta_fn(current, c.delta_payload)
                else:
                    dw = c.delta_payload.get("weight_delta", [0.0] * len(current.weights))
                    w_new = tuple(w + float(d) for w, d in zip(current.weights, dw))
                    b_new = current.bias + float(c.delta_payload.get("bias_delta", 0.0))
                    t_new = current.tension_comp_n + float(c.delta_payload.get("tension_delta_n", 0.0))
                    q_new = current.total_effective_weight_q + int(c.delta_payload.get("effective_weight_q_delta", 0))
                prev_id = current.checkpoint_id
                current = self._insert_ckpt(cur, f"ckpt-v{ver:04d}-s{current.step_index + 1:04d}-r{replayed:03d}-{c.commit_id[:6]}", ver, current.step_index + 1, w_new, b_new, t_new, q_new, False, now_ts)
                cur.execute("UPDATE spool_commit_log SET prev_checkpoint_id = ?, next_checkpoint_id = ? WHERE commit_id = ?", (prev_id, current.checkpoint_id, c.commit_id))
                replayed += 1
            cur.execute("UPDATE wire_checkpoints SET is_active = 0 WHERE is_active = 1")
            cur.execute("UPDATE wire_checkpoints SET is_active = 1 WHERE checkpoint_id = ?", (current.checkpoint_id,))
            final_id = current.checkpoint_id
        return RetractionOutcome(spool_id, tuple(retracted_ids), replayed, self.get_checkpoint_by_id(final_id))

    def list_commits(self, limit: int = 50) -> list[CommitRecord]:
        with self._lock:
            return [self._to_commit(r) for r in self._conn.execute("SELECT * FROM spool_commit_log ORDER BY rowid DESC LIMIT ?", (int(limit),)).fetchall()]

    def list_quarantined(self, limit: int = 100) -> list[QuarantinedPassEntry]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM quarantined_passes ORDER BY id DESC LIMIT ?", (int(limit),)).fetchall()
            return [QuarantinedPassEntry(str(r["commit_id"]), str(r["spool_id"]), int(r["die_pass_no"]), int(r["pass_ts"]), str(r["reason"]), float(r["risk_score"]), int(r["created_ts"])) for r in rows]

    # ------------------------------------------------------------------
    # Durable spool observations for handover coverage and release auditing
    # ------------------------------------------------------------------

    def _insert_observations(self, cur: sqlite3.Cursor, entries: Sequence[SpoolPassObservation]) -> int:
        inserted = 0
        for obs in entries:
            cur.execute(
                "INSERT OR IGNORE INTO spool_pass_observations "
                "(spool_id, die_pass_no, pass_ts, is_dummy, payload_json, payload_digest, commit_id, created_ts) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    obs.spool_id, int(obs.die_pass_no), int(obs.pass_ts), int(bool(obs.is_dummy)),
                    canonical_payload_json(obs.payload), obs.payload_digest, obs.commit_id, int(obs.created_ts),
                ),
            )
            inserted += int(cur.rowcount)
        return inserted

    def record_spool_observations(
        self, observations: Sequence[SpoolPassObservation],
    ) -> int:
        """Persist physical pass observations durably and idempotently."""
        if not observations:
            return 0
        with self._write_tx() as cur:
            return self._insert_observations(cur, observations)

    def _to_observation(self, r: sqlite3.Row) -> SpoolObservedRow:
        return SpoolObservedRow(
            str(r["spool_id"]), int(r["die_pass_no"]), int(r["pass_ts"]), bool(r["is_dummy"]),
            dict(json.loads(r["payload_json"])), str(r["payload_digest"]),
            str(r["commit_id"]), int(r["created_ts"]),
        )

    def list_spool_observations(self, spool_id: str) -> list[SpoolObservedRow]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM spool_pass_observations WHERE spool_id = ? "
                "ORDER BY die_pass_no ASC, pass_ts ASC, payload_digest ASC",
                (str(spool_id),),
            ).fetchall()
            return [self._to_observation(r) for r in rows]

    def list_observed_spool_ids(self) -> list[str]:
        with self._lock:
            return [str(r["spool_id"]) for r in self._conn.execute(
                "SELECT DISTINCT spool_id FROM spool_pass_observations ORDER BY spool_id ASC"
            ).fetchall()]

    def declare_spool_expectation(
        self, spool_id: str, expected_pass_count: int | None = None,
        expected_pass_numbers: Sequence[int] | None = None, declared_by: str = "system",
        updated_ts: int | None = None, deadline_ts: int | None = None,
    ) -> SpoolExpectation:
        """Declare (or overwrite) the planned die-pass coverage for a spool handover."""
        if not spool_id or not spool_id.strip():
            raise SpoolStoreError("spool_id must be non-empty")
        numbers = tuple(sorted({int(n) for n in (expected_pass_numbers or ())}))
        if not numbers and expected_pass_count is not None:
            if int(expected_pass_count) < 1:
                raise SpoolStoreError("expected_pass_count must be >= 1 when provided")
            numbers = tuple(range(1, int(expected_pass_count) + 1))
        if not numbers:
            raise SpoolStoreError("expectation requires expected_pass_count or expected_pass_numbers")
        count = int(expected_pass_count) if expected_pass_count is not None else len(numbers)
        if count < len(numbers):
            raise SpoolStoreError("expected_pass_count cannot be smaller than explicit pass numbers")
        ts = int(time.time()) if updated_ts is None else int(updated_ts)
        with self._write_tx() as cur:
            cur.execute(
                "INSERT INTO spool_expectations "
                "(spool_id, expected_pass_count, expected_pass_numbers_json, declared_by, updated_ts, deadline_ts) "
                "VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(spool_id) DO UPDATE SET expected_pass_count = excluded.expected_pass_count, "
                "expected_pass_numbers_json = excluded.expected_pass_numbers_json, "
                "declared_by = excluded.declared_by, updated_ts = excluded.updated_ts, "
                "deadline_ts = excluded.deadline_ts",
                (str(spool_id), count, json.dumps(list(numbers)), str(declared_by), ts,
                 None if deadline_ts is None else int(deadline_ts)),
            )
        return SpoolExpectation(
            str(spool_id), count, numbers, str(declared_by), ts,
            None if deadline_ts is None else int(deadline_ts),
        )

    def get_spool_expectation(self, spool_id: str) -> SpoolExpectation | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM spool_expectations WHERE spool_id = ?", (str(spool_id),),
            ).fetchone()
            if row is None:
                return None
            return SpoolExpectation(
                str(row["spool_id"]),
                int(row["expected_pass_count"]) if row["expected_pass_count"] is not None else None,
                tuple(int(n) for n in json.loads(row["expected_pass_numbers_json"])),
                str(row["declared_by"]), int(row["updated_ts"]),
                None if row["deadline_ts"] is None else int(row["deadline_ts"]),
            )

    def _to_release(self, r: sqlite3.Row) -> SpoolRelease:
        return SpoolRelease(
            str(r["release_id"]), str(r["spool_id"]), int(r["revision"]), str(r["decision"]),
            bool(r["signed"]), dict(json.loads(r["payload_json"])), str(r["payload_digest"]),
            str(r["data_digest"]), tuple(int(n) for n in json.loads(r["missing_passes_json"])),
            tuple(dict(item) for item in json.loads(r["warnings_json"])), str(r["signature"]),
            str(r["key_id"]), str(r["policy_version"]), int(r["created_ts"]),
        )

    def get_release_by_id(self, release_id: str) -> SpoolRelease:
        return self._to_release(self._require_row(
            "SELECT * FROM spool_releases WHERE release_id = ?", (str(release_id),),
            f"release {release_id} not found",
        ))

    def get_current_release(self, spool_id: str) -> SpoolRelease | None:
        """Return the effective (signed) release, ignoring provisional WAIT/REJECT rows."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM spool_releases WHERE spool_id = ? AND signed = 1 "
                "ORDER BY revision DESC LIMIT 1",
                (str(spool_id),),
            ).fetchone()
            return None if row is None else self._to_release(row)

    def get_latest_release_row(self, spool_id: str) -> SpoolRelease | None:
        """Return the most recent release row of any kind, including provisional decisions."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM spool_releases WHERE spool_id = ? ORDER BY revision DESC LIMIT 1",
                (str(spool_id),),
            ).fetchone()
            return None if row is None else self._to_release(row)

    def list_releases(self, spool_id: str) -> list[SpoolRelease]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM spool_releases WHERE spool_id = ? ORDER BY revision ASC",
                (str(spool_id),),
            ).fetchall()
            return [self._to_release(r) for r in rows]

    def get_handover_state(self, spool_id: str) -> HandoverState:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM spool_handover_state WHERE spool_id = ?", (str(spool_id),),
            ).fetchone()
            if row is None:
                return HandoverState(str(spool_id), None, "UNRELEASED", False, "", None, 0, "")
            return HandoverState(
                str(row["spool_id"]),
                None if row["current_release_id"] is None else str(row["current_release_id"]),
                str(row["status"]), bool(row["pending_review"]), str(row["pending_reason"]),
                None if row["pending_since_ts"] is None else int(row["pending_since_ts"]),
                int(row["updated_ts"]), str(row["acknowledged_digest"]),
            )

    def list_handover_states(self, limit: int = 500) -> list[HandoverState]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM spool_handover_state ORDER BY updated_ts DESC, spool_id ASC LIMIT ?",
                (int(limit),),
            ).fetchall()
            return [
                HandoverState(
                    str(r["spool_id"]),
                    None if r["current_release_id"] is None else str(r["current_release_id"]),
                    str(r["status"]), bool(r["pending_review"]), str(r["pending_reason"]),
                    None if r["pending_since_ts"] is None else int(r["pending_since_ts"]),
                    int(r["updated_ts"]), str(r["acknowledged_digest"]),
                )
                for r in rows
            ]

    def _upsert_handover_state(
        self, cur: sqlite3.Cursor, spool_id: str, release_id: str | None, status: str,
        pending_review: bool, pending_reason: str, pending_since_ts: int | None, updated_ts: int,
        acknowledged_digest: str | None = None,
    ) -> None:
        # ``acknowledged_digest`` defaults to "preserve"; pass an explicit string
        # (including "") to overwrite it.
        cur.execute(
            "INSERT INTO spool_handover_state "
            "(spool_id, current_release_id, status, pending_review, pending_reason, pending_since_ts, "
            "updated_ts, acknowledged_digest) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(spool_id) DO UPDATE SET current_release_id = excluded.current_release_id, "
            "status = excluded.status, pending_review = excluded.pending_review, "
            "pending_reason = excluded.pending_reason, pending_since_ts = excluded.pending_since_ts, "
            "updated_ts = excluded.updated_ts, "
            "acknowledged_digest = CASE WHEN ? IS NULL THEN spool_handover_state.acknowledged_digest "
            "ELSE excluded.acknowledged_digest END",
            (str(spool_id), release_id, status, int(bool(pending_review)), pending_reason,
             pending_since_ts, int(updated_ts), acknowledged_digest or "",
             None if acknowledged_digest is None else acknowledged_digest),
        )

    def _insert_review_event(
        self, cur: sqlite3.Cursor, spool_id: str, reason: str, detail: dict[str, Any],
        created_ts: int,
    ) -> int:
        cur.execute(
            "INSERT INTO spool_review_events "
            "(spool_id, reason, detail_json, created_ts, resolved, resolved_by, resolved_ts, resolution_json) "
            "VALUES (?, ?, ?, ?, 0, '', NULL, '{}')",
            (str(spool_id), str(reason), canonical_payload_json(detail), int(created_ts)),
        )
        return int(cur.lastrowid)

    def get_review_event(self, event_id: int) -> ReviewEvent:
        with self._lock:
            return self._to_review_event(self._require_row(
                "SELECT * FROM spool_review_events WHERE id = ?", (int(event_id),),
                f"review event {event_id} not found",
            ))

    def _to_review_event(self, r: sqlite3.Row) -> ReviewEvent:
        return ReviewEvent(
            int(r["id"]), str(r["spool_id"]), str(r["reason"]), dict(json.loads(r["detail_json"])),
            int(r["created_ts"]), bool(r["resolved"]), str(r["resolved_by"]),
            None if r["resolved_ts"] is None else int(r["resolved_ts"]),
            dict(json.loads(r["resolution_json"])),
        )

    def list_review_events(self, spool_id: str | None = None, limit: int = 200) -> list[ReviewEvent]:
        with self._lock:
            if spool_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM spool_review_events ORDER BY id DESC LIMIT ?", (int(limit),),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM spool_review_events WHERE spool_id = ? ORDER BY id DESC LIMIT ?",
                    (str(spool_id), int(limit)),
                ).fetchall()
            return [self._to_review_event(r) for r in rows]

    def latest_open_review_event(self, spool_id: str) -> ReviewEvent | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM spool_review_events WHERE spool_id = ? AND resolved = 0 "
                "ORDER BY id DESC LIMIT 1",
                (str(spool_id),),
            ).fetchone()
            return None if row is None else self._to_review_event(row)

    def latest_review_resolution(self, spool_id: str) -> ReviewEvent | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM spool_review_events WHERE spool_id = ? AND resolved = 1 "
                "ORDER BY resolved_ts DESC, id DESC LIMIT 1",
                (str(spool_id),),
            ).fetchone()
            return None if row is None else self._to_review_event(row)

    def mark_pending_review(
        self, spool_id: str, reason: str, detail: dict[str, Any], created_ts: int | None = None,
        review_required_by: str = "", review_deadline_ts: int | None = None,
    ) -> ReviewEvent:
        """Durably flag a spool as needing human review; it may never be auto-released afterwards."""
        ts = int(time.time()) if created_ts is None else int(created_ts)
        with self._write_tx() as cur:
            state_row = cur.execute(
                "SELECT * FROM spool_handover_state WHERE spool_id = ?", (str(spool_id),),
            ).fetchone()
            release_id = None if state_row is None or state_row["current_release_id"] is None else str(state_row["current_release_id"])
            since = ts
            if state_row is not None and bool(state_row["pending_review"]) and state_row["pending_since_ts"] is not None:
                since = int(state_row["pending_since_ts"])
            detail_payload = dict(detail)
            if review_required_by:
                detail_payload["review_required_by"] = str(review_required_by)
            if review_deadline_ts is not None:
                detail_payload["review_deadline_ts"] = int(review_deadline_ts)
            self._insert_review_event(cur, spool_id, reason, detail_payload, ts)
            self._upsert_handover_state(
                cur, spool_id, release_id, "HOLD_PENDING_REVIEW", True, str(reason), since, ts,
            )
        return self.latest_open_review_event(spool_id) or self.get_review_event(0)

    def resolve_pending_review(
        self, spool_id: str, resolved_by: str, resolution: dict[str, Any],
        resolved_ts: int | None = None,
    ) -> ReviewEvent:
        """Explicitly clear pending review.  Only a reviewer action can unblock release."""
        if not resolved_by or not resolved_by.strip():
            raise SpoolStoreError("resolved_by must be a non-empty reviewer identity")
        ts = int(time.time()) if resolved_ts is None else int(resolved_ts)
        with self._write_tx() as cur:
            row = cur.execute(
                "SELECT * FROM spool_review_events WHERE spool_id = ? AND resolved = 0 "
                "ORDER BY id DESC LIMIT 1",
                (str(spool_id),),
            ).fetchone()
            if row is None:
                raise SpoolStoreError(f"spool '{spool_id}' has no open pending-review event")
            detail = json.loads(row["detail_json"])
            ack_digest = str(detail.get("data_digest_current", ""))
            cur.execute(
                "UPDATE spool_review_events SET resolved = 1, resolved_by = ?, resolved_ts = ?, "
                "resolution_json = ? WHERE id = ?",
                (str(resolved_by), ts, canonical_payload_json(dict(resolution)), int(row["id"])),
            )
            state_row = cur.execute(
                "SELECT * FROM spool_handover_state WHERE spool_id = ?", (str(spool_id),),
            ).fetchone()
            release_id = None if state_row is None or state_row["current_release_id"] is None else str(state_row["current_release_id"])
            status = "RELEASED" if release_id is not None else "REVIEWED"
            self._upsert_handover_state(
                cur, spool_id, release_id, status, False, "", None, ts,
                acknowledged_digest=ack_digest,
            )
            event_id = int(row["id"])
        return self.get_review_event(event_id)

    def publish_handover_release(
        self, spool_id: str, decision: str, signed: bool, payload: dict[str, Any],
        payload_digest: str, data_digest: str, missing_passes: Sequence[int],
        warnings: Sequence[dict[str, Any]], signature: str, key_id: str,
        policy_version: str, require_clean_review: bool = True, created_ts: int | None = None,
    ) -> tuple[SpoolRelease | None, bool, bool]:
        """Atomically append an immutable release row.

        Returns ``(release, late_data, governed)``.

        * ``release`` is the effective signed release (or the new row).
        * ``late_data`` is True when the newly observed data drifted from an
          already-signed release and was diverted to pending review.
        * ``governed`` is True when the returned release is an *existing signed*
          release that still governs the spool, regardless of the newly compiled
          provisional decision.  Callers must not report the provisional
          decision as effective in that case.

        * A **signed** release is never mutated.  If durable data drifts after
          signing, the existing release is returned untouched and the spool is
          flagged for review (``late_data=True``).
        * An **unsigned** provisional decision (REJECT / WAIT) may be superseded
          by a later revision once more data arrives, which is what lets a held
          spool be released after its missing passes show up.
        * The pending-review guard is re-checked **inside** the write
          transaction, so a concurrently escalated spool cannot slip through.
        """
        ts = int(time.time()) if created_ts is None else int(created_ts)
        with self._write_tx() as cur:
            state_row = cur.execute(
                "SELECT * FROM spool_handover_state WHERE spool_id = ?", (str(spool_id),),
            ).fetchone()
            pending = state_row is not None and bool(state_row["pending_review"])
            existing_row = cur.execute(
                "SELECT * FROM spool_releases WHERE spool_id = ? ORDER BY revision DESC LIMIT 1",
                (str(spool_id),),
            ).fetchone()
            if existing_row is not None:
                existing = self._to_release(existing_row)
                if existing.signed:
                    if existing.data_digest == data_digest:
                        return existing, False, True
                    ack = "" if state_row is None else str(state_row["acknowledged_digest"])
                    if ack and ack == data_digest:
                        # A reviewer already acknowledged exactly this data
                        # state; do not re-escalate an identical drift.  The
                        # original signed release still governs.
                        return existing, False, True
                    detail = {
                        "data_digest_at_release": existing.data_digest,
                        "data_digest_current": data_digest,
                        "release_id": existing.release_id,
                    }
                    already = cur.execute(
                        "SELECT 1 FROM spool_review_events WHERE spool_id = ? AND reason = ? "
                        "AND detail_json = ? AND resolved = 0",
                        (str(spool_id), "late_data_after_signed_release", canonical_payload_json(detail)),
                    ).fetchone()
                    if already is None:
                        self._insert_review_event(cur, spool_id, "late_data_after_signed_release", detail, ts)
                    self._upsert_handover_state(
                        cur, spool_id, existing.release_id, "RELEASED_LATE_DATA_PENDING", True,
                        "late_data_after_signed_release", ts, ts,
                    )
                    return existing, True, True
                if existing.payload_digest == payload_digest and existing.decision == decision:
                    return existing, False, False
            if signed and require_clean_review and pending:
                # Reject-by-return instead of raising: a concurrent escalation
                # between compile and publish must not be able to turn a
                # pending-review spool into a released one.  Previously signed
                # releases are still returned unchanged so the caller sees the
                # same immutable record.
                if existing_row is not None and bool(existing_row["signed"]):
                    return self._to_release(existing_row), False, True
                return None, False, False
            revision = 1 if existing_row is None else int(existing_row["revision"]) + 1
            release_id = f"rel-{spool_id}-r{revision:04d}"
            cur.execute(
                "INSERT INTO spool_releases "
                "(release_id, spool_id, revision, decision, signed, payload_json, payload_digest, data_digest, "
                "missing_passes_json, warnings_json, signature, key_id, policy_version, created_ts) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    release_id, str(spool_id), revision, str(decision), int(bool(signed)),
                    canonical_payload_json(payload), payload_digest, data_digest,
                    json.dumps([int(n) for n in sorted(set(int(n) for n in missing_passes))]),
                    json.dumps([dict(w) for w in warnings], sort_keys=True, separators=(",", ":")),
                    signature, key_id, policy_version, ts,
                ),
            )
            status = "RELEASED" if signed else ("REJECTED" if decision == "REJECT" else "WAITING")
            self._upsert_handover_state(
                cur, spool_id, release_id if signed else None, status,
                pending, str(state_row["pending_reason"]) if pending else "",
                None if state_row is None else state_row["pending_since_ts"], ts,
            )
            row = cur.execute(
                "SELECT * FROM spool_releases WHERE release_id = ?", (release_id,),
            ).fetchone()
            return self._to_release(row), False, False

    def list_handover_audit(self, limit: int = 200) -> list[dict[str, Any]]:
        """Per-spool handover audit view including signed releases and missing coverage."""
        with self._lock:
            states = self.list_handover_states(limit=limit)
            result: list[dict[str, Any]] = []
            for state in states:
                release = self.get_current_release(state.spool_id)
                latest = self.get_latest_release_row(state.spool_id)
                events = self.list_review_events(state.spool_id, limit=5)
                # Surfacing the provisional decision's coverage means an
                # already-released spool can still show the *current* missing
                # set, and a WAIT/REJECT spool shows exactly what is absent.
                observed = sorted({int(r["die_pass_no"]) for r in self._conn.execute(
                    "SELECT die_pass_no FROM spool_pass_observations WHERE spool_id = ?",
                    (state.spool_id,),
                ).fetchall()})
                result.append({
                    "spool_id": state.spool_id,
                    "status": state.status,
                    "pending_review": state.pending_review,
                    "pending_reason": state.pending_reason,
                    "current_release": None if release is None else release.to_dict(),
                    "latest_decision": None if latest is None else latest.decision,
                    "latest_missing_passes": [] if latest is None else list(latest.missing_passes),
                    "observed_die_passes": observed,
                    "open_review_events": [
                        e.to_dict() for e in events
                        if not e.resolved and e.reason == state.pending_reason
                    ],
                })
            return result

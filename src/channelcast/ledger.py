"""SQLite WAL 5-테이블 멱등 발행 원장 (Publishing Ledger).

보강 사항:
- 모든 DB 비교 타임스탬프(scheduled_at, lease_expires_at, due_at, published_at)를 UTC ISO-8601(+00:00)로 단일 정규화
- 모든 읽기/쓰기 커넥션을 contextlib.closing()으로 확실히 close (FD 누수 0)
- transaction() 롤백 시 conn.in_transaction 확인 (예외 마스킹 0)
- Lease 펜싱(expected_lease_owner) + 연장(extend_lease) + 실행 시점에만 attempt_count 증가
- topic_dir 영속화 (social-release-v2 dispatch 재로드 지원)
"""
from __future__ import annotations

import json
import os
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import closing, contextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from .contracts import Platform, Target, resolve_db_path
from .state_machine import JobStatus, StepStatus, validate_transition

CURRENT_SCHEMA_VERSION = 2

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS publish_jobs (
    job_id              TEXT PRIMARY KEY,
    episode_id          TEXT NOT NULL,
    channel_key         TEXT NOT NULL,
    platform            TEXT NOT NULL,
    target              TEXT NOT NULL,
    content_sha256      TEXT NOT NULL,
    manifest_path       TEXT NOT NULL,
    topic_dir           TEXT NOT NULL DEFAULT '',
    status              TEXT NOT NULL DEFAULT 'SCHEDULED'
                        CHECK (status IN ('PLANNED','STAGED','SCHEDULED','PUBLISHED','FAILED','CANCELLED')),
    scheduled_at        TEXT NOT NULL,
    remote_publish_at   TEXT,
    lease_owner         TEXT,
    lease_expires_at    TEXT,
    attempt_count       INTEGER NOT NULL DEFAULT 0,
    primary_external_id TEXT,
    primary_url         TEXT,
    last_error_code     TEXT,
    last_error_message  TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    published_at        TEXT,
    UNIQUE (episode_id, channel_key, platform, target, content_sha256)
);
CREATE INDEX IF NOT EXISTS idx_jobs_due ON publish_jobs (status, scheduled_at)
    WHERE status IN ('PLANNED','STAGED','SCHEDULED');
CREATE INDEX IF NOT EXISTS idx_jobs_endpoint_pub ON publish_jobs (channel_key, platform, published_at);

CREATE TABLE IF NOT EXISTS publish_steps (
    step_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id        TEXT NOT NULL REFERENCES publish_jobs(job_id) ON DELETE CASCADE,
    step_order    INTEGER NOT NULL,
    step_key      TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'PENDING'
                  CHECK (status IN ('PENDING','DONE','FAILED','SKIPPED')),
    external_id   TEXT,
    payload_json  TEXT,
    quota_cost    INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    executed_at   TEXT,
    UNIQUE (job_id, step_key)
);
CREATE INDEX IF NOT EXISTS idx_steps_job_order ON publish_steps (job_id, step_order);

CREATE TABLE IF NOT EXISTS auth_tokens (
    token_key            TEXT PRIMARY KEY,
    platform             TEXT NOT NULL,
    channel_key          TEXT NOT NULL,
    token_type           TEXT NOT NULL,
    token_file_path      TEXT NOT NULL,
    status               TEXT NOT NULL DEFAULT 'ACTIVE'
                         CHECK (status IN ('ACTIVE','EXPIRING_SOON','EXPIRED','REVOKED')),
    expires_at           TEXT,
    circuit_state        TEXT NOT NULL DEFAULT 'CLOSED'
                         CHECK (circuit_state IN ('CLOSED','OPEN','HALF_OPEN')),
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    circuit_opened_until TEXT,
    last_verified_at     TEXT,
    last_alert_level     TEXT,
    updated_at           TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS quota_ledger (
    entry_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    quota_scope TEXT NOT NULL,
    quota_day   TEXT NOT NULL,
    job_id      TEXT REFERENCES publish_jobs(job_id),
    step_key    TEXT,
    operation   TEXT NOT NULL,
    units       INTEGER NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ('RESERVED','COMMITTED','REFUNDED')),
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_quota_day ON quota_ledger (quota_scope, quota_day, state);

CREATE TABLE IF NOT EXISTS analytics_snapshots (
    snapshot_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id               TEXT NOT NULL REFERENCES publish_jobs(job_id) ON DELETE CASCADE,
    episode_id           TEXT NOT NULL,
    channel_key          TEXT NOT NULL,
    platform             TEXT NOT NULL,
    target               TEXT NOT NULL,
    window_label         TEXT NOT NULL CHECK (window_label IN ('24h','72h','7d')),
    due_at               TEXT NOT NULL,
    status               TEXT NOT NULL DEFAULT 'PENDING'
                         CHECK (status IN ('PENDING','COLLECTED','FAILED')),
    views                INTEGER,
    reach                INTEGER,
    avg_view_pct         REAL,
    viewed_vs_swiped_pct REAL,
    likes                INTEGER,
    comments             INTEGER,
    shares               INTEGER,
    saves                INTEGER,
    subs_gained          INTEGER,
    raw_metrics_json     TEXT,
    collected_at         TEXT,
    UNIQUE (job_id, window_label)
);
CREATE INDEX IF NOT EXISTS idx_analytics_due ON analytics_snapshots (status, due_at)
    WHERE status = 'PENDING';
"""


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def to_utc_iso(raw: str | datetime) -> str:
    """임의 타임존 ISO 문자열/datetime을 비교 안전한 UTC ISO-8601(+00:00)로 정규화한다."""
    dt = datetime.fromisoformat(raw) if isinstance(raw, str) else raw
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat(timespec="seconds")


class LeaseLostError(RuntimeError):
    """Lease 펜싱 토큰 불일치(다른 워커가 선점)."""


class PublishingLedger:
    """SQLite WAL 기반 원자적 발행 원장 저장소."""

    def __init__(self, db_path: Path | None = None) -> None:
        self.db_path = resolve_db_path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        return conn

    def schema_version(self) -> int:
        with closing(self._connect()) as conn:
            return int(conn.execute("PRAGMA user_version;").fetchone()[0])

    def _init_db(self) -> None:
        existed = self.db_path.exists()
        with closing(self._connect()) as conn:
            existing_tables = {
                r["name"]
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "publish_jobs" not in existing_tables:
                conn.executescript(SCHEMA_SQL)
                conn.execute(f"PRAGMA user_version = {CURRENT_SCHEMA_VERSION};")
            else:
                version = int(conn.execute("PRAGMA user_version;").fetchone()[0])
                if version < CURRENT_SCHEMA_VERSION:
                    self._migrate_to_v2(conn)
                # Ensure auxiliary tables (analytics_snapshots, auth_tokens, quota_ledger) exist after migration
                conn.executescript(SCHEMA_SQL)
        if not existed:
            with suppress(OSError):
                os.chmod(self.db_path, 0o600)

    def _migrate_to_v2(self, conn: sqlite3.Connection) -> None:
        """v0/v1 레거시 DB를 v2(topic_dir + CANCELLED 상태)로 무손실 마이그레이션."""
        # SQLite 공식 12단계 테이블 재구성 절차 (외래키 보존)
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(publish_jobs)").fetchall()}
        has_topic_dir = "topic_dir" in cols
        topic_expr = "topic_dir" if has_topic_dir else "''"

        conn.execute("PRAGMA foreign_keys = OFF;")
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                CREATE TABLE publish_jobs_v2 (
                    job_id              TEXT PRIMARY KEY,
                    episode_id          TEXT NOT NULL,
                    channel_key         TEXT NOT NULL,
                    platform            TEXT NOT NULL,
                    target              TEXT NOT NULL,
                    content_sha256      TEXT NOT NULL,
                    manifest_path       TEXT NOT NULL,
                    topic_dir           TEXT NOT NULL DEFAULT '',
                    status              TEXT NOT NULL DEFAULT 'SCHEDULED'
                                        CHECK (status IN ('PLANNED','STAGED','SCHEDULED','PUBLISHED','FAILED','CANCELLED')),
                    scheduled_at        TEXT NOT NULL,
                    remote_publish_at   TEXT,
                    lease_owner         TEXT,
                    lease_expires_at    TEXT,
                    attempt_count       INTEGER NOT NULL DEFAULT 0,
                    primary_external_id TEXT,
                    primary_url         TEXT,
                    last_error_code     TEXT,
                    last_error_message  TEXT,
                    created_at          TEXT NOT NULL,
                    updated_at          TEXT NOT NULL,
                    published_at        TEXT,
                    UNIQUE (episode_id, channel_key, platform, target, content_sha256)
                );
                """
            )
            conn.execute(
                f"""
                INSERT INTO publish_jobs_v2 (
                    job_id, episode_id, channel_key, platform, target, content_sha256,
                    manifest_path, topic_dir, status, scheduled_at, remote_publish_at,
                    lease_owner, lease_expires_at, attempt_count, primary_external_id,
                    primary_url, last_error_code, last_error_message, created_at,
                    updated_at, published_at
                )
                SELECT
                    job_id, episode_id, channel_key, platform, target, content_sha256,
                    manifest_path, {topic_expr}, status, scheduled_at, remote_publish_at,
                    lease_owner, lease_expires_at, attempt_count, primary_external_id,
                    primary_url, last_error_code, last_error_message, created_at,
                    updated_at, published_at
                FROM publish_jobs;
                """
            )
            conn.execute("DROP TABLE publish_jobs;")
            conn.execute("ALTER TABLE publish_jobs_v2 RENAME TO publish_jobs;")
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_jobs_due ON publish_jobs (status, scheduled_at)
                    WHERE status IN ('PLANNED','STAGED','SCHEDULED');
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_jobs_endpoint_pub ON publish_jobs (channel_key, platform, published_at);"
            )
            conn.execute(f"PRAGMA user_version = {CURRENT_SCHEMA_VERSION};")
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.execute("PRAGMA foreign_keys = ON;")

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connect()) as conn:
            try:
                conn.execute("BEGIN IMMEDIATE;")
                yield conn
                conn.execute("COMMIT;")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise

    # ------------------------------------------------------------------
    # Jobs (멱등 등록 · Lease 획득/연장/펜싱 · 상태 전이)
    # ------------------------------------------------------------------

    def upsert_planned_job(
        self,
        *,
        episode_id: str,
        channel_key: str,
        platform: Platform,
        target: Target,
        content_sha256: str,
        manifest_path: str,
        scheduled_at: str,
        remote_publish_at: str | None = None,
        topic_dir: str = "",
    ) -> tuple[dict[str, Any], bool]:
        """복합 멱등키로 Job을 등록한다. scheduled_at은 항상 UTC로 정규화 저장."""
        now = utc_now_iso()
        sched_utc = to_utc_iso(scheduled_at)
        new_id = str(uuid.uuid4())
        with self.transaction() as conn:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO publish_jobs (
                    job_id, episode_id, channel_key, platform, target, content_sha256,
                    manifest_path, topic_dir, status, scheduled_at, remote_publish_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'SCHEDULED', ?, ?, ?, ?)
                """,
                (
                    new_id,
                    episode_id,
                    channel_key,
                    platform.value,
                    target.value,
                    content_sha256,
                    manifest_path,
                    topic_dir,
                    sched_utc,
                    remote_publish_at,
                    now,
                    now,
                ),
            )
            created = cur.rowcount == 1
            row = conn.execute(
                """
                SELECT * FROM publish_jobs
                WHERE episode_id=? AND channel_key=? AND platform=? AND target=? AND content_sha256=?
                """,
                (episode_id, channel_key, platform.value, target.value, content_sha256),
            ).fetchone()
            return dict(row), created

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT * FROM publish_jobs WHERE job_id=?", (job_id,)).fetchone()
            return dict(row) if row else None

    def find_job(self, job_id_or_prefix: str) -> dict[str, Any]:
        """전체 job_id 또는 고유 접두사(git short hash 방식)로 잡을 조회한다."""
        exact = self.get_job(job_id_or_prefix)
        if exact is not None:
            return exact
        with closing(self._connect()) as conn:
            rows = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM publish_jobs WHERE substr(job_id, 1, ?) = ? ORDER BY created_at DESC LIMIT 5",
                    (len(job_id_or_prefix), job_id_or_prefix),
                ).fetchall()
            ]
        if not rows:
            raise KeyError(f"Job not found: {job_id_or_prefix}")
        if len(rows) > 1:
            ids = ", ".join(r["job_id"][:12] for r in rows)
            raise ValueError(f"Prefix '{job_id_or_prefix}' matches multiple jobs: {ids}")
        return rows[0]

    def retry_job(self, job_id_or_prefix: str, *, scheduled_at: str | None = None) -> dict[str, Any]:
        """FAILED 잡을 SCHEDULED로 재예약하고 FAILED 스텝만 PENDING으로 되돌린다(DONE 스텝 보존)."""
        job = self.find_job(job_id_or_prefix)
        current = JobStatus(job["status"])
        validate_transition(current, JobStatus.SCHEDULED)
        now = utc_now_iso()
        sched_utc = to_utc_iso(scheduled_at) if scheduled_at else now
        with self.transaction() as conn:
            conn.execute(
                """
                UPDATE publish_jobs
                SET status='SCHEDULED', scheduled_at=?, lease_owner=NULL, lease_expires_at=NULL,
                    last_error_code=NULL, last_error_message=NULL, updated_at=?
                WHERE job_id=?
                """,
                (sched_utc, now, job["job_id"]),
            )
            conn.execute(
                """
                UPDATE publish_steps
                SET status='PENDING', error_message=NULL
                WHERE job_id=? AND status='FAILED'
                """,
                (job["job_id"],),
            )
            row = conn.execute("SELECT * FROM publish_jobs WHERE job_id=?", (job["job_id"],)).fetchone()
            return dict(row)

    def cancel_job(self, job_id_or_prefix: str, *, reason: str = "Cancelled by operator") -> dict[str, Any]:
        """미발행 잡을 CANCELLED 터미널 상태로 전환한다(PUBLISHED 잡은 차단)."""
        job = self.find_job(job_id_or_prefix)
        current = JobStatus(job["status"])
        validate_transition(current, JobStatus.CANCELLED)
        now = utc_now_iso()
        with self.transaction() as conn:
            conn.execute(
                """
                UPDATE publish_jobs
                SET status='CANCELLED', lease_owner=NULL, lease_expires_at=NULL,
                    last_error_code='CANCELLED', last_error_message=?, updated_at=?
                WHERE job_id=?
                """,
                (reason, now, job["job_id"]),
            )
            row = conn.execute("SELECT * FROM publish_jobs WHERE job_id=?", (job["job_id"],)).fetchone()
            return dict(row)

    def list_jobs(
        self,
        *,
        channel_key: str | None = None,
        status: JobStatus | None = None,
        episode_id: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if channel_key:
            clauses.append("channel_key=?")
            params.append(channel_key)
        if status:
            clauses.append("status=?")
            params.append(status.value)
        if episode_id:
            clauses.append("episode_id=?")
            params.append(episode_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with closing(self._connect()) as conn:
            rows = conn.execute(f"SELECT * FROM publish_jobs {where} ORDER BY scheduled_at ASC", params).fetchall()
            return [dict(r) for r in rows]

    def list_scheduled_slots_utc(self, channel_key: str, platform: Platform) -> set[str]:
        """기예약 슬롯 충돌 방지를 위해 UTC 정규화 예약 시각 집합을 반환."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                """
                SELECT COALESCE(remote_publish_at, scheduled_at) AS slot
                FROM publish_jobs
                WHERE channel_key=? AND platform=? AND status IN ('PLANNED','STAGED','SCHEDULED','PUBLISHED')
                """,
                (channel_key, platform.value),
            ).fetchall()
            out: set[str] = set()
            for r in rows:
                if r["slot"]:
                    out.add(to_utc_iso(r["slot"]))
            return out

    def list_due_jobs(
        self,
        *,
        now_iso: str | None = None,
        limit: int = 10,
        include_future: bool = False,
    ) -> list[dict[str, Any]]:
        """Read-only query for dry-run simulations (never writes leases or mutates DB)."""
        now = to_utc_iso(now_iso) if now_iso else utc_now_iso()
        with closing(self._connect()) as conn:
            if include_future:
                rows = conn.execute(
                    """
                    SELECT * FROM publish_jobs
                    WHERE status IN ('PLANNED','STAGED','SCHEDULED')
                      AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
                    ORDER BY scheduled_at ASC
                    LIMIT ?
                    """,
                    (now, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM publish_jobs
                    WHERE status IN ('PLANNED','STAGED','SCHEDULED')
                      AND scheduled_at <= ?
                      AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
                    ORDER BY scheduled_at ASC
                    LIMIT ?
                    """,
                    (now, now, limit),
                ).fetchall()
            return [dict(r) for r in rows]

    def claim_next_due_job(
        self,
        worker_id: str,
        *,
        now_iso: str | None = None,
        lease_sec: int = 600,
    ) -> dict[str, Any] | None:
        """도래한 잡 1건씩 원자적 획득 (배치 선점으로 인한 Lease 타임아웃 방지)."""
        now = to_utc_iso(now_iso) if now_iso else utc_now_iso()
        lease_exp = (datetime.fromisoformat(now) + timedelta(seconds=lease_sec)).isoformat(timespec="seconds")
        with self.transaction() as conn:
            row = conn.execute(
                """
                SELECT job_id FROM publish_jobs
                WHERE status IN ('PLANNED','STAGED','SCHEDULED')
                  AND scheduled_at <= ?
                  AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
                ORDER BY scheduled_at ASC
                LIMIT 1
                """,
                (now, now),
            ).fetchone()
            if not row:
                return None
            conn.execute(
                "UPDATE publish_jobs SET lease_owner=?, lease_expires_at=?, updated_at=? WHERE job_id=?",
                (worker_id, lease_exp, now, row["job_id"]),
            )
            job = conn.execute("SELECT * FROM publish_jobs WHERE job_id=?", (row["job_id"],)).fetchone()
            return dict(job)

    def extend_lease(self, job_id: str, worker_id: str, lease_sec: int = 600) -> None:
        now = utc_now_iso()
        lease_exp = (datetime.fromisoformat(now) + timedelta(seconds=lease_sec)).isoformat(timespec="seconds")
        with self.transaction() as conn:
            cur = conn.execute(
                "UPDATE publish_jobs SET lease_expires_at=?, updated_at=? WHERE job_id=? AND lease_owner=?",
                (lease_exp, now, job_id, worker_id),
            )
            if cur.rowcount == 0:
                raise LeaseLostError(f"Lease 분실 ({job_id}, worker={worker_id})")

    def increment_attempt(self, job_id: str) -> int:
        now = utc_now_iso()
        with self.transaction() as conn:
            conn.execute("UPDATE publish_jobs SET attempt_count=attempt_count+1, updated_at=? WHERE job_id=?", (now, job_id))
            row = conn.execute("SELECT attempt_count FROM publish_jobs WHERE job_id=?", (job_id,)).fetchone()
            return int(row["attempt_count"])

    def transition_job(
        self,
        job_id: str,
        target_status: JobStatus,
        *,
        primary_external_id: str | None = None,
        primary_url: str | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        next_scheduled_at: str | None = None,
        release_lease: bool = True,
        expected_lease_owner: str | None = None,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        next_sched_utc = to_utc_iso(next_scheduled_at) if next_scheduled_at else None
        with self.transaction() as conn:
            row = conn.execute("SELECT * FROM publish_jobs WHERE job_id=?", (job_id,)).fetchone()
            if not row:
                raise KeyError(f"존재하지 않는 job_id: {job_id}")
            if expected_lease_owner and row["lease_owner"] != expected_lease_owner:
                raise LeaseLostError(f"Lease owner mismatch: expected={expected_lease_owner}, actual={row['lease_owner']}")
            current = JobStatus(row["status"])
            validate_transition(current, target_status)

            published_at = now if target_status == JobStatus.PUBLISHED else row["published_at"]
            conn.execute(
                """
                UPDATE publish_jobs
                SET status=?,
                    primary_external_id=COALESCE(?, primary_external_id),
                    primary_url=COALESCE(?, primary_url),
                    last_error_code=?,
                    last_error_message=?,
                    scheduled_at=COALESCE(?, scheduled_at),
                    lease_owner=CASE WHEN ? THEN NULL ELSE lease_owner END,
                    lease_expires_at=CASE WHEN ? THEN NULL ELSE lease_expires_at END,
                    published_at=?,
                    updated_at=?
                WHERE job_id=?
                """,
                (
                    target_status.value,
                    primary_external_id,
                    primary_url,
                    error_code,
                    error_message,
                    next_sched_utc,
                    1 if release_lease else 0,
                    1 if release_lease else 0,
                    published_at,
                    now,
                    job_id,
                ),
            )
            if target_status == JobStatus.PUBLISHED:
                pub_dt = datetime.fromisoformat(published_at)
                for label, hours in (("24h", 24), ("72h", 72), ("7d", 168)):
                    due = (pub_dt + timedelta(hours=hours)).astimezone(UTC).isoformat(timespec="seconds")
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO analytics_snapshots (
                            job_id, episode_id, channel_key, platform, target, window_label, due_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (job_id, row["episode_id"], row["channel_key"], row["platform"], row["target"], label, due),
                    )
            updated = conn.execute("SELECT * FROM publish_jobs WHERE job_id=?", (job_id,)).fetchone()
            return dict(updated)

    # ------------------------------------------------------------------
    # Steps (부분 실패 체크포인트 & 만료 스텝 무효화)
    # ------------------------------------------------------------------

    def ensure_steps(self, job_id: str, step_keys: list[str]) -> list[dict[str, Any]]:
        with self.transaction() as conn:
            for idx, key in enumerate(step_keys):
                conn.execute(
                    """
                    INSERT OR IGNORE INTO publish_steps (job_id, step_order, step_key, status)
                    VALUES (?, ?, ?, 'PENDING')
                    """,
                    (job_id, idx, key),
                )
            rows = conn.execute(
                "SELECT * FROM publish_steps WHERE job_id=? ORDER BY step_order ASC", (job_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def get_steps(self, job_id: str) -> list[dict[str, Any]]:
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT * FROM publish_steps WHERE job_id=? ORDER BY step_order ASC", (job_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def reset_expired_steps(self, job_id: str, step_prefix: str, max_age_hours: int = 20) -> int:
        """IG Carousel 등 24시간 만료 컨테이너 스텝을 재실행 전 PENDING으로 리셋."""
        cutoff = (datetime.now(UTC) - timedelta(hours=max_age_hours)).isoformat(timespec="seconds")
        with self.transaction() as conn:
            cur = conn.execute(
                """
                UPDATE publish_steps
                SET status='PENDING', external_id=NULL, payload_json=NULL, executed_at=NULL
                WHERE job_id=? AND step_key LIKE ? AND status='DONE' AND executed_at < ?
                """,
                (job_id, f"{step_prefix}%", cutoff),
            )
            return cur.rowcount

    def record_step(
        self,
        job_id: str,
        step_key: str,
        status: StepStatus,
        *,
        external_id: str | None = None,
        payload: dict[str, Any] | None = None,
        quota_cost: int = 0,
        error_message: str | None = None,
        expected_lease_owner: str | None = None,
    ) -> None:
        now = utc_now_iso()
        with self.transaction() as conn:
            if expected_lease_owner:
                row = conn.execute("SELECT lease_owner FROM publish_jobs WHERE job_id=?", (job_id,)).fetchone()
                if not row or row["lease_owner"] != expected_lease_owner:
                    raise LeaseLostError(f"Lease lost while committing step ({job_id}/{step_key})")
            conn.execute(
                """
                UPDATE publish_steps
                SET status=?,
                    external_id=COALESCE(?, external_id),
                    payload_json=COALESCE(?, payload_json),
                    quota_cost=CASE WHEN ?>0 THEN ? ELSE quota_cost END,
                    error_message=?,
                    executed_at=?
                WHERE job_id=? AND step_key=?
                """,
                (
                    status.value,
                    external_id,
                    json.dumps(payload, ensure_ascii=False) if payload is not None else None,
                    quota_cost,
                    quota_cost,
                    error_message,
                    now,
                    job_id,
                    step_key,
                ),
            )

    # ------------------------------------------------------------------
    # Quota Ledger (Reserve-Commit-Refund)
    # ------------------------------------------------------------------

    def get_quota_used(self, quota_scope: str, quota_day: str) -> int:
        with closing(self._connect()) as conn:
            row = conn.execute(
                """
                SELECT COALESCE(SUM(units), 0) AS used
                FROM quota_ledger
                WHERE quota_scope=? AND quota_day=? AND state IN ('RESERVED','COMMITTED')
                """,
                (quota_scope, quota_day),
            ).fetchone()
            return int(row["used"])

    def reserve_quota(
        self,
        *,
        quota_scope: str,
        quota_day: str,
        cap: int,
        units: int,
        job_id: str | None,
        step_key: str | None,
        operation: str,
    ) -> int | None:
        now = utc_now_iso()
        with self.transaction() as conn:
            row = conn.execute(
                """
                SELECT COALESCE(SUM(units), 0) AS used
                FROM quota_ledger
                WHERE quota_scope=? AND quota_day=? AND state IN ('RESERVED','COMMITTED')
                """,
                (quota_scope, quota_day),
            ).fetchone()
            used = int(row["used"])
            if used + units > cap:
                return None
            cur = conn.execute(
                """
                INSERT INTO quota_ledger (quota_scope, quota_day, job_id, step_key, operation, units, state, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 'RESERVED', ?)
                """,
                (quota_scope, quota_day, job_id, step_key, operation, units, now),
            )
            assert cur.lastrowid is not None
            return int(cur.lastrowid)

    def finalize_quota(self, entry_id: int, committed: bool) -> None:
        state = "COMMITTED" if committed else "REFUNDED"
        with self.transaction() as conn:
            conn.execute("UPDATE quota_ledger SET state=? WHERE entry_id=?", (state, entry_id))

    # ------------------------------------------------------------------
    # Auth Tokens & Circuit Breaker
    # ------------------------------------------------------------------

    def upsert_token_state(
        self,
        *,
        token_key: str,
        platform: str,
        channel_key: str,
        token_type: str,
        token_file_path: str,
        status: str,
        expires_at: str | None = None,
        last_verified_at: str | None = None,
        last_alert_level: str | None = None,
    ) -> None:
        now = utc_now_iso()
        exp_utc = to_utc_iso(expires_at) if expires_at else None
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO auth_tokens (
                    token_key, platform, channel_key, token_type, token_file_path,
                    status, expires_at, last_verified_at, last_alert_level, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(token_key) DO UPDATE SET
                    status=excluded.status,
                    token_type=excluded.token_type,
                    token_file_path=excluded.token_file_path,
                    expires_at=excluded.expires_at,
                    last_verified_at=COALESCE(excluded.last_verified_at, auth_tokens.last_verified_at),
                    last_alert_level=excluded.last_alert_level,
                    updated_at=excluded.updated_at
                """,
                (
                    token_key,
                    platform,
                    channel_key,
                    token_type,
                    token_file_path,
                    status,
                    exp_utc,
                    last_verified_at,
                    last_alert_level,
                    now,
                ),
            )

    def get_token_state(self, token_key: str) -> dict[str, Any] | None:
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT * FROM auth_tokens WHERE token_key=?", (token_key,)).fetchone()
            return dict(row) if row else None

    def list_token_states(self) -> list[dict[str, Any]]:
        with closing(self._connect()) as conn:
            rows = conn.execute("SELECT * FROM auth_tokens ORDER BY token_key ASC").fetchall()
            return [dict(r) for r in rows]

    def set_circuit_state(
        self,
        token_key: str,
        *,
        circuit_state: str,
        consecutive_failures: int,
        opened_until: str | None,
    ) -> None:
        now = utc_now_iso()
        until_utc = to_utc_iso(opened_until) if opened_until else None
        with self.transaction() as conn:
            conn.execute(
                """
                UPDATE auth_tokens
                SET circuit_state=?, consecutive_failures=?, circuit_opened_until=?, updated_at=?
                WHERE token_key=?
                """,
                (circuit_state, consecutive_failures, until_utc, now, token_key),
            )

    def count_published_since(self, channel_key: str, platform: Platform, since_utc_iso: str) -> int:
        with closing(self._connect()) as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM publish_jobs
                WHERE channel_key=? AND platform=? AND status='PUBLISHED' AND published_at >= ?
                """,
                (channel_key, platform.value, to_utc_iso(since_utc_iso)),
            ).fetchone()
            return int(row["cnt"])

    def last_published_at(self, channel_key: str, platform: Platform) -> str | None:
        with closing(self._connect()) as conn:
            row = conn.execute(
                """
                SELECT MAX(published_at) AS last_pub FROM publish_jobs
                WHERE channel_key=? AND platform=? AND status='PUBLISHED'
                """,
                (channel_key, platform.value),
            ).fetchone()
            return row["last_pub"] if row else None

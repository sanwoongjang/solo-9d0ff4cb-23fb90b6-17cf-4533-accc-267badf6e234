"""ORM models: DEBUG sessions (quota) and shard log entries."""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    text,
)

# SQLite only autoincrements INTEGER PKs; on PostgreSQL use BIGINT.
BigIntPK = BigInteger().with_variant(Integer, "sqlite")
from sqlalchemy.orm import Mapped, mapped_column

from .database import Base


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class DebugSession(Base):
    """A temporary DEBUG window opened by the on-call engineer for one job.

    Only one ACTIVE session per job is allowed. ``quota_limit`` is the shared
    cap for every sample process writing that job. ``quota_used`` only moves
    forward inside the same transaction that successfully inserts a DEBUG row,
    guarded by a row lock (SELECT ... FOR UPDATE) so concurrent writers can
    never exceed the limit.
    """

    __tablename__ = "debug_sessions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    # ACTIVE | REVOKED | EXPIRED
    quota_limit: Mapped[int] = mapped_column(Integer, nullable=False)
    quota_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow
    )
    revoke_reason: Mapped[str | None] = mapped_column(String(256), nullable=True)

    __table_args__ = (
        Index("ix_debug_sessions_job_status", "job_id", "status"),
        # Hard DB guarantee: at most one ACTIVE session per job, even if two
        # open requests race past the application-level check.
        Index(
            "ux_debug_sessions_one_active",
            "job_id",
            unique=True,
            sqlite_where=text("status = 'ACTIVE'"),
            postgresql_where=text("status = 'ACTIVE'"),
        ),
    )


class LogEntry(Base):
    """One log line produced by a sample worker shard."""

    __tablename__ = "log_entries"

    id: Mapped[int] = mapped_column(BigIntPK, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    shard_id: Mapped[str] = mapped_column(String(64), nullable=False)
    level: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    # When the sample process actually generated the line. Delayed delivery is
    # legal: a line may arrive long after generated_at.
    generated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    # When the API accepted and stored it.
    stored_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    # Session that "paid" for this DEBUG line (quota provenance). NULL for INFO.
    session_id: Mapped[int | None] = mapped_column(
        Integer, nullable=True, index=True
    )

    __table_args__ = (
        Index("ix_log_entries_job_generated", "job_id", "generated_at"),
        Index("ix_log_entries_job_level", "job_id", "level"),
    )


class Correction(Base):
    """Audit record of one on-call batch correction.

    A batch of DEBUG lines was stored under the wrong job (two sample runs in
    parallel, one batch tagged with the other run's job_id), draining that
    job's DEBUG quota. A correction re-attributes the lines to the right job:
    each moved line refunds one unit of the source window's quota and charges
    one unit of the target window's. This row is written in the SAME
    transaction as the move, so it is an exact ledger of every transfer; a
    correction that fails validation writes nothing at all.
    """

    __tablename__ = "corrections"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source_job_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    target_job_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    source_session_id: Mapped[int] = mapped_column(Integer, nullable=False)
    target_session_id: Mapped[int] = mapped_column(Integer, nullable=False)
    # Unique log ids actually moved (request duplicates collapse to one).
    log_ids: Mapped[list] = mapped_column(JSON, nullable=False)
    moved_count: Mapped[int] = mapped_column(Integer, nullable=False)
    note: Mapped[str | None] = mapped_column(String(512), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )


class SampleRun(Base):
    """Bookkeeping for a sample-run launched from the API."""

    __tablename__ = "sample_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    pid: Mapped[int | None] = mapped_column(Integer, nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    # RUNNING | DONE | FAILED
    processes: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    lines_per_process: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

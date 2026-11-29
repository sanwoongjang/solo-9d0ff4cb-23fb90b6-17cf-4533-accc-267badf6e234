"""Core business logic: DEBUG session lifecycle and quota-safe log ingestion."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import or_, select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from .config import get_settings
from .models import Correction, DebugSession, LogEntry, utcnow


class ServiceError(Exception):
    """Business-level error mapped to HTTP 4xx in the API layer."""

    def __init__(self, status_code: int, detail: str):
        self.status_code = status_code
        self.detail = detail
        super().__init__(detail)


def _as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _is_sqlite(session: Session) -> bool:
    return session.bind.dialect.name == "sqlite"


def expire_due_sessions(session: Session, now: datetime | None = None) -> int:
    """Mark ACTIVE sessions whose deadline has passed as EXPIRED.

    Queued/arriving DEBUG lines afterwards find no ACTIVE session and are
    rejected (the expired window cannot collect or backfill anything).
    """
    now = now or utcnow()
    rows = session.scalars(
        select(DebugSession).where(DebugSession.status == "ACTIVE")
    ).all()
    changed = 0
    for s in rows:
        if _as_utc(s.expires_at) <= now:
            s.status = "EXPIRED"
            changed += 1
    if changed:
        session.flush()
    return changed


def open_debug(
    session: Session,
    job_id: str,
    quota_limit: int,
    expires_at: datetime | None = None,
    ttl_seconds: int | None = None,
) -> DebugSession:
    """Open a DEBUG window. Fails (409) if the job already has an ACTIVE one."""
    now = utcnow()
    expire_due_sessions(session, now)

    existing = session.scalars(
        select(DebugSession).where(
            DebugSession.job_id == job_id,
            DebugSession.status == "ACTIVE",
        )
    ).first()
    if existing is not None:
        raise ServiceError(
            409,
            f"job {job_id!r} already has ACTIVE debug session "
            f"id={existing.id} (used {existing.quota_used}/{existing.quota_limit}); "
            "revoke it before opening a new one",
        )

    if expires_at is None and ttl_seconds is None:
        raise ServiceError(422, "one of expires_at / ttl_seconds is required")
    if expires_at is not None:
        deadline = _as_utc(expires_at)
    else:
        deadline = now + timedelta(seconds=ttl_seconds)
    if deadline <= now:
        raise ServiceError(422, "expires_at must be in the future")

    ds = DebugSession(
        job_id=job_id,
        status="ACTIVE",
        quota_limit=quota_limit,
        quota_used=0,
        expires_at=deadline,
    )
    session.add(ds)
    try:
        session.commit()
    except IntegrityError:
        # Concurrent open raced past the SELECT; partial unique index wins.
        session.rollback()
        raise ServiceError(
            409,
            f"job {job_id!r} already has an ACTIVE debug session (race)",
        ) from None
    session.refresh(ds)
    return ds


def revoke_debug(session: Session, job_id: str, reason: str | None = None) -> DebugSession:
    """Revoke the ACTIVE window. Queued DEBUG for it becomes void immediately."""
    now = utcnow()
    expire_due_sessions(session, now)
    ds = session.scalars(
        select(DebugSession).where(
            DebugSession.job_id == job_id,
            DebugSession.status == "ACTIVE",
        )
    ).first()
    if ds is None:
        raise ServiceError(404, f"no ACTIVE debug session for job {job_id!r}")
    ds.status = "REVOKED"
    ds.revoke_reason = reason or "manually revoked"
    session.commit()
    session.refresh(ds)
    return ds


def list_sessions(session: Session, job_id: str | None = None) -> list[DebugSession]:
    expire_due_sessions(session)
    stmt = select(DebugSession).order_by(DebugSession.id.desc())
    if job_id:
        stmt = stmt.where(DebugSession.job_id == job_id)
    rows = session.scalars(stmt).all()
    session.commit()  # persist any expiry transitions
    return list(rows)


def get_active_session(session: Session, job_id: str) -> DebugSession | None:
    """Return the ACTIVE session for a job after expiry sweep, or None."""
    expire_due_sessions(session)
    ds = session.scalars(
        select(DebugSession).where(
            DebugSession.job_id == job_id,
            DebugSession.status == "ACTIVE",
        )
    ).first()
    session.commit()
    return ds


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------

# Fault-injection counter (test only). Every Nth *would-be-accepted* DEBUG
# insert raises, proving quota is not consumed when the insert fails.
_fail_counter = {"n": 0}


def reset_fail_counter() -> None:
    _fail_counter["n"] = 0


def _maybe_inject_insert_failure() -> None:
    nth = get_settings().fail_every_nth_debug
    if nth <= 0:
        return
    _fail_counter["n"] += 1
    if _fail_counter["n"] % nth == 0:
        raise RuntimeError(
            f"injected storage failure on DEBUG insert (attempt #{_fail_counter['n']})"
        )


def _lock_active_session(
    session: Session, job_id: str, now: datetime
) -> DebugSession | None:
    """Load the job's ACTIVE session with a writer row lock.

    PostgreSQL: SELECT ... FOR UPDATE blocks concurrent ingesters, so the
    check-then-increment of quota_used is serialized and cannot overshoot.
    SQLite: the whole database is write-locked during a write transaction,
    giving the same serialization (busy_timeout makes contenders wait).
    """
    stmt = select(DebugSession).where(
        DebugSession.job_id == job_id,
        DebugSession.status == "ACTIVE",
    )
    if not _is_sqlite(session):
        stmt = stmt.with_for_update()
    ds = session.scalars(stmt).first()
    if ds is None:
        return None
    if _as_utc(ds.expires_at) <= now:
        # Deadline crossed inside this transaction; close it and reject.
        ds.status = "EXPIRED"
        session.flush()
        return None
    return ds


def ingest_one(
    session: Session,
    job_id: str,
    shard_id: str,
    level: str,
    message: str,
    generated_at: datetime | None,
) -> tuple[bool, str, int | None]:
    """Ingest one log line. Returns (accepted, reason, session_id).

    Rules:
      * INFO/WARNING/ERROR always pass, never consume quota.
      * DEBUG requires an ACTIVE session at *arrival* time, and the line's
        generated_at must fall inside that session's window. Delayed delivery
        of a line generated while the window was open is accepted; lines
        generated before the window opened or after it closed are rejected.
      * Quota check and increment happen in the SAME transaction as the row
        insert, under a row lock. Any failure rolls the whole transaction
        back, so quota is never charged for a line that was not stored.
    """
    now = utcnow()
    gen = _as_utc(generated_at) if generated_at else now
    level = level.upper()

    try:
        if level != "DEBUG":
            entry = LogEntry(
                job_id=job_id,
                shard_id=shard_id,
                level=level,
                message=message,
                generated_at=gen,
                stored_at=now,
                session_id=None,
            )
            session.add(entry)
            session.commit()
            return True, f"{level} stored (no quota charged)", None

        # ---- DEBUG path: single serialized transaction ---------------------
        ds = _lock_active_session(session, job_id, now)
        if ds is None:
            session.rollback()
            return (
                False,
                "rejected: no ACTIVE debug session at arrival "
                "(never opened / revoked / expired)",
                None,
            )

        # Validity of the line's own generation timestamp against the window.
        if gen < _as_utc(ds.created_at):
            session.rollback()
            return (
                False,
                f"rejected: generated_at {gen.isoformat()} predates session "
                f"opened_at {_as_utc(ds.created_at).isoformat()}",
                None,
            )
        if gen > _as_utc(ds.expires_at):
            session.rollback()
            return (
                False,
                f"rejected: generated_at {gen.isoformat()} is after session "
                f"expires_at {_as_utc(ds.expires_at).isoformat()}",
                None,
            )

        remaining = ds.quota_limit - ds.quota_used
        if remaining <= 0:
            session.rollback()
            return (
                False,
                f"rejected: shared DEBUG quota exhausted "
                f"({ds.quota_used}/{ds.quota_limit})",
                None,
            )

        # Test-only fault injection happens BEFORE quota increment and inside
        # the transaction; rollback below leaves quota_used untouched.
        _maybe_inject_insert_failure()

        entry = LogEntry(
            job_id=job_id,
            shard_id=shard_id,
            level="DEBUG",
            message=message,
            generated_at=gen,
            stored_at=now,
            session_id=ds.id,
        )
        session.add(entry)
        session.flush()  # fail here (e.g. constraint) -> rollback, no charge
        ds.quota_used += 1
        session.commit()
        return (
            True,
            f"DEBUG stored under session {ds.id}; quota "
            f"{ds.quota_used}/{ds.quota_limit}",
            ds.id,
        )
    except OperationalError as exc:
        session.rollback()
        return False, f"storage error (rolled back, quota unchanged): {exc.orig}", None
    except Exception as exc:  # noqa: BLE001 - any insert failure must not charge
        session.rollback()
        return False, f"insert failed (rolled back, quota unchanged): {exc}", None


# ---------------------------------------------------------------------------
# On-call corrections: re-attribute a misassigned DEBUG batch
# ---------------------------------------------------------------------------


def correct_logs(
    session: Session,
    source_job_id: str,
    target_job_id: str,
    log_ids: list[int],
    note: str | None = None,
) -> tuple[Correction, DebugSession, DebugSession, list[int], int]:
    """Move a batch of stored DEBUG lines from one job's window to another's.

    Scenario: two transcode sample runs in parallel, one batch of DEBUG lines
    was tagged with the *other* run's job_id and drained that job's quota.
    This re-attributes the lines and repairs both quotas.

    Whole-batch rules (all must hold, otherwise nothing changes):
      * both jobs have a valid ACTIVE debug window right now;
      * every selected line exists, is a quota-charged DEBUG row, and is
        currently charged to the SOURCE window (a line already moved away —
        e.g. by an earlier correction — fails the batch);
      * every line's generated_at falls inside the TARGET window;
      * the target window has enough remaining quota for the whole batch.

    Effects (single transaction, all-or-nothing): each moved line keeps its
    id/content but is re-attributed to the target job and window; the source
    window is refunded one unit per line (immediately reusable for new DEBUG)
    and the target window is charged one unit per line. Duplicate ids in the
    request count once. An audit row is written in the same transaction.

    Concurrency: both session rows are taken under writer locks in
    deterministic job_id order (no correction-vs-correction deadlock), the
    candidate log rows are locked too, and ingestion takes the same per-job
    session lock — so a correction racing log ingestion can neither overshoot
    the target quota nor transfer the same line twice. On SQLite the
    BEGIN IMMEDIATE write lock serializes the whole critical section.
    """
    if source_job_id == target_job_id:
        raise ServiceError(422, "source_job_id and target_job_id must differ")
    # 同一个编号只计一次: duplicates in the request collapse to a single move.
    uniq_ids = list(dict.fromkeys(log_ids))
    if not uniq_ids:
        raise ServiceError(422, "log_ids must not be empty")

    now = utcnow()
    expire_due_sessions(session, now)

    # Lock BOTH ACTIVE session rows in deterministic (sorted job_id) order.
    locked: dict[str, DebugSession | None] = {}
    for jid in sorted({source_job_id, target_job_id}):
        locked[jid] = _lock_active_session(session, jid, now)
    src = locked[source_job_id]
    tgt = locked[target_job_id]
    if src is None or tgt is None:
        session.rollback()
        sides = []
        if src is None:
            sides.append(f"source job {source_job_id!r}")
        if tgt is None:
            sides.append(f"target job {target_job_id!r}")
        raise ServiceError(
            404,
            "no valid ACTIVE debug window for "
            + " and ".join(sides)
            + "; correction requires both windows to be active",
        )

    # Lock the candidate log rows as well, so two corrections cannot move the
    # same rows concurrently.
    stmt = select(LogEntry).where(LogEntry.id.in_(uniq_ids))
    if not _is_sqlite(session):
        stmt = stmt.with_for_update()
    rows = session.scalars(stmt).all()
    by_id = {r.id: r for r in rows}

    def _fail(status: int, detail: str) -> None:
        session.rollback()  # both sides' logs and quotas stay untouched
        raise ServiceError(status, detail)

    missing = [i for i in uniq_ids if i not in by_id]
    if missing:
        _fail(404, f"log ids not found: {missing}; nothing moved")

    not_debug = [r.id for r in rows if r.level != "DEBUG"]
    if not_debug:
        _fail(
            409,
            f"log ids {not_debug} are not quota-charged DEBUG lines; "
            "only DEBUG rows billed to a debug window can be moved",
        )

    foreign = [r.id for r in rows if r.job_id != source_job_id]
    if foreign:
        already = [
            r.id
            for r in rows
            if r.job_id == target_job_id and r.session_id == tgt.id
        ]
        if already:
            _fail(
                409,
                f"log ids {already} were already moved to target job "
                f"{target_job_id!r} (window {tgt.id}) by an earlier "
                "correction; nothing moved",
            )
        _fail(
            409,
            f"log ids {foreign} do not belong to source job "
            f"{source_job_id!r}; nothing moved",
        )

    other_window = [r.id for r in rows if r.session_id != src.id]
    if other_window:
        _fail(
            409,
            f"log ids {other_window} are not charged to the current source "
            f"window {src.id} (already moved or billed to an older window); "
            "nothing moved",
        )

    t0, t1 = _as_utc(tgt.created_at), _as_utc(tgt.expires_at)
    outside = [r.id for r in rows if not (t0 <= _as_utc(r.generated_at) <= t1)]
    if outside:
        _fail(
            409,
            f"log ids {outside} were generated outside the target window "
            f"[{t0.isoformat()} .. {t1.isoformat()}]; nothing moved",
        )

    n = len(uniq_ids)
    remaining = tgt.quota_limit - tgt.quota_used
    if remaining < n:
        _fail(
            409,
            f"target window quota insufficient: batch needs {n}, only "
            f"{remaining} remaining ({tgt.quota_used}/{tgt.quota_limit} "
            "used); nothing moved",
        )

    # ---- apply: re-attribute rows, refund source, charge target ------------
    for i in uniq_ids:
        row = by_id[i]
        row.job_id = target_job_id
        row.session_id = tgt.id
    src.quota_used -= n
    tgt.quota_used += n

    corr = Correction(
        source_job_id=source_job_id,
        target_job_id=target_job_id,
        source_session_id=src.id,
        target_session_id=tgt.id,
        log_ids=uniq_ids,
        moved_count=n,
        note=note,
    )
    session.add(corr)
    session.commit()
    session.refresh(corr)
    return corr, src, tgt, uniq_ids, len(log_ids)


def list_corrections(session: Session, job_id: str | None = None) -> list[Correction]:
    """Audit listing; job_id matches either side of a correction."""
    stmt = select(Correction).order_by(Correction.id.desc())
    if job_id:
        stmt = stmt.where(
            or_(
                Correction.source_job_id == job_id,
                Correction.target_job_id == job_id,
            )
        )
    return list(session.scalars(stmt).all())


def query_logs(
    session: Session,
    job_id: str,
    include_debug: bool | None = None,
    level: str | None = None,
    limit: int = 200,
    offset: int = 0,
) -> tuple[list[LogEntry], bool, bool]:
    """Query stored logs for a job.

    DEBUG filtering rule: when the job has no ACTIVE debug session, DEBUG
    lines are filtered out of the response (they remain stored in the DB and
    reappear if a session is active again). INFO and other levels always show.
    Pass include_debug=true/false to override the automatic decision.
    """
    now = utcnow()
    active = session.scalars(
        select(DebugSession).where(
            DebugSession.job_id == job_id,
            DebugSession.status == "ACTIVE",
        )
    ).first()
    debug_active = active is not None and _as_utc(active.expires_at) > now
    if include_debug is None:
        include_debug = debug_active

    stmt = select(LogEntry).where(LogEntry.job_id == job_id)
    if level:
        stmt = stmt.where(LogEntry.level == level.upper())
    if not include_debug:
        stmt = stmt.where(LogEntry.level != "DEBUG")
    stmt = stmt.order_by(LogEntry.generated_at.asc(), LogEntry.id.asc())
    stmt = stmt.limit(min(max(limit, 1), 1000)).offset(max(offset, 0))
    rows = list(session.scalars(stmt).all())
    return rows, debug_active, include_debug

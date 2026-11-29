"""SQLAlchemy engine/session management.

The engine is created lazily so tests can point DATABASE_URL at a temp file.
"""
from __future__ import annotations

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from .config import get_settings


class Base(DeclarativeBase):
    pass


_engine = None
_SessionLocal = None


def _is_sqlite(url: str) -> bool:
    return url.startswith("sqlite")


def get_engine():
    global _engine, _SessionLocal
    if _engine is None:
        url = get_settings().database_url
        connect_args = {"check_same_thread": False} if _is_sqlite(url) else {}
        _engine = create_engine(
            url,
            connect_args=connect_args,
            pool_pre_ping=True,
            future=True,
        )
        # SQLite serializes writes; a busy box retries instead of erroring,
        # which lets the row-lock quota logic survive under real concurrency.
        if _is_sqlite(url):
            from sqlalchemy import event

            @event.listens_for(_engine, "connect")
            def _sqlite_pragmas(dbapi_conn, _record):
                cur = dbapi_conn.cursor()
                cur.execute("PRAGMA journal_mode=WAL")
                cur.execute("PRAGMA busy_timeout=30000")
                cur.execute("PRAGMA foreign_keys=ON")
                cur.close()

            # Default SQLite transactions are deferred: a connection starts in
            # read mode and only upgrades to a write lock on first INSERT.
            # Concurrent quota checkers would then all read the same
            # quota_used before any of them locks, and overshoot the cap.
            # BEGIN IMMEDIATE takes the RESERVED write lock up-front, so the
            # SELECT-then-UPDATE critical section is fully serialized
            # (contenders wait on busy_timeout instead of racing).
            @event.listens_for(_engine, "begin")
            def _sqlite_begin_immediate(conn):
                conn.exec_driver_sql("BEGIN IMMEDIATE")

        _SessionLocal = sessionmaker(
            bind=_engine, autoflush=False, autocommit=False, future=True
        )
    return _engine


def get_sessionmaker():
    get_engine()
    return _SessionLocal


def init_db() -> None:
    from . import models  # noqa: F401  (register mappers)

    Base.metadata.create_all(bind=get_engine())


def reset_engine() -> None:
    """Test helper: drop cached engine after swapping DATABASE_URL."""
    global _engine, _SessionLocal
    if _engine is not None:
        _engine.dispose()
    _engine = None
    _SessionLocal = None

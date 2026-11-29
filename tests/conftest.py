"""Shared pytest fixtures: isolated SQLite DB + FastAPI TestClient."""
from __future__ import annotations

import os
import tempfile

import pytest

# Point DATABASE_URL at a fresh temp DB BEFORE importing app modules.
_tmpdir = tempfile.mkdtemp(prefix="debuglogs-test-")
_db_path = os.path.join(_tmpdir, "test.db")
os.environ["DATABASE_URL"] = f"sqlite:///{_db_path}"
os.environ["FAIL_EVERY_NTH_DEBUG"] = "0"

from fastapi.testclient import TestClient  # noqa: E402

from app import database  # noqa: E402
from app.main import app  # noqa: E402


@pytest.fixture()
def client():
    database.reset_engine()
    database.init_db()
    with TestClient(app) as c:
        yield c
    database.reset_engine()


@pytest.fixture()
def db_session():
    SessionLocal = database.get_sessionmaker()
    with SessionLocal() as s:
        yield s

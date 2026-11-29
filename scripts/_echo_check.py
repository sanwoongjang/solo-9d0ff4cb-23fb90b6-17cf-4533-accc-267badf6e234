"""Throwaway SQL echo check (run from project root with the venv interpreter)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import event

from app import services
from app.database import get_engine, get_sessionmaker, init_db

init_db()
eng = get_engine()
seen: list[str] = []


def grab(conn, cur, stmt, params, ctx, many):
    s = stmt.strip()
    seen.append(s[:24].replace("\n", " "))


event.listen(eng, "before_cursor_execute", grab)

SL = get_sessionmaker()
with SL() as s:
    services.open_debug(s, "echo-job", 3, ttl_seconds=60)
with SL() as s:
    ok, reason, sid = services.ingest_one(s, "echo-job", "shard-0", "DEBUG", "m", None)
    print("RESULT:", ok, reason)

print("SQL TRACE:")
for v in seen:
    print("  ", v)
assert any("BEGIN IMMEDIATE" in v for v in seen), "BEGIN IMMEDIATE not issued"
print("OK: DEBUG ingest runs under BEGIN IMMEDIATE")

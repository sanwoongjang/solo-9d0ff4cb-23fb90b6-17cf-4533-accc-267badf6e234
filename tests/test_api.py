"""Functional tests for session lifecycle, quota, revoke, expiry, filters."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from app import services
from app.database import get_sessionmaker
from app.models import DebugSession, LogEntry  # noqa: F401


def _open(client, job="job-a", quota=5, ttl=3600):
    return client.post(
        "/api/v1/debug/sessions",
        json={"job_id": job, "quota_limit": quota, "ttl_seconds": ttl},
    )


def test_open_and_duplicate_conflict(client):
    r = _open(client)
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["status"] == "ACTIVE"
    assert body["quota_remaining"] == 5

    r2 = _open(client)
    assert r2.status_code == 409


def test_info_always_stored_without_debug(client):
    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-x", "shard_id": "s0", "level": "INFO", "message": "hi"},
                {"job_id": "job-x", "shard_id": "s0", "level": "DEBUG", "message": "d"},
            ]
        },
    )
    assert r.status_code == 200
    data = r.json()
    assert data["accepted"] == 1 and data["rejected"] == 1
    assert data["results"][0]["accepted"] is True
    assert data["results"][1]["accepted"] is False
    assert "no ACTIVE debug session" in data["results"][1]["reason"]


def test_quota_consumed_and_capped(client):
    _open(client, "job-q", quota=3, ttl=3600)
    for i in range(5):
        r = client.post(
            "/api/v1/logs",
            json={
                "logs": [
                    {
                        "job_id": "job-q",
                        "shard_id": "shard-0",
                        "level": "DEBUG",
                        "message": f"line {i}",
                    }
                ]
            },
        )
        assert r.status_code == 200
    sess = client.get("/api/v1/debug/sessions/job-q/active").json()
    assert sess["quota_used"] == 3
    assert sess["quota_remaining"] == 0

    # exactly 3 DEBUG rows stored, each with session provenance
    with get_sessionmaker()() as db:
        rows = db.query(LogEntry).filter_by(job_id="job-q", level="DEBUG").all()
        assert len(rows) == 3
        assert all(r.session_id == sess["id"] for r in rows)


def test_revoke_voids_queued_debug_and_reopen_cannot_backfill(client):
    open_resp = _open(client, "job-r", quota=10, ttl=3600)
    first_sid = open_resp.json()["id"]
    # one DEBUG accepted before revoke
    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-r", "shard_id": "s0", "level": "DEBUG",
                 "message": "before revoke",
                 "generated_at": datetime.now(timezone.utc).isoformat()}
            ]
        },
    )
    assert r.json()["accepted"] == 1

    # A line generated while the (old) session was open, buffered and only
    # delivered AFTER revoke. Timestamp stays in the past.
    late_ts = datetime.now(timezone.utc) - timedelta(seconds=2)

    assert client.post("/api/v1/debug/sessions/job-r/revoke").status_code == 200

    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-r", "shard_id": "s0", "level": "DEBUG",
                 "message": "late after revoke", "generated_at": late_ts.isoformat()}
            ]
        },
    )
    assert r.json()["accepted"] == 0
    assert "no ACTIVE" in r.json()["results"][0]["reason"]

    # reopen: a fresh window starts; the buffered old line cannot be
    # backfilled because it predates the new session's created_at.
    r2 = _open(client, "job-r", quota=10, ttl=3600)
    assert r2.status_code == 201
    new_sid = r2.json()["id"]
    assert new_sid != first_sid

    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-r", "shard_id": "s0", "level": "DEBUG",
                 "message": "stale", "generated_at": late_ts.isoformat()}
            ]
        },
    )
    assert r.json()["accepted"] == 0
    assert "predates session" in r.json()["results"][0]["reason"]


def test_expiry_blocks_and_marks_session(client):
    _open(client, "job-e", quota=10, ttl=3600)
    # force expiry in the DB, then let the lazy sweep mark it EXPIRED
    with get_sessionmaker()() as db:
        s = db.query(DebugSession).filter_by(job_id="job-e").one()
        s.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        db.commit()

    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-e", "shard_id": "s", "level": "DEBUG",
                 "message": "after deadline"}
            ]
        },
    )
    assert r.json()["accepted"] == 0
    sessions = client.get("/api/v1/debug/sessions", params={"job_id": "job-e"}).json()
    assert sessions[0]["status"] == "EXPIRED"

    # after expiry a new window may be opened
    assert _open(client, "job-e", quota=2, ttl=60).status_code == 201


def test_debug_filter_in_query(client):
    # no session: DEBUG rejected at ingest anyway; seed one stored DEBUG row
    # via an active session, then revoke and check the filter hides it.
    _open(client, "job-f", quota=10, ttl=3600)
    client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-f", "shard_id": "s", "level": "DEBUG", "message": "d1"},
                {"job_id": "job-f", "shard_id": "s", "level": "INFO", "message": "i1"},
            ]
        },
    )
    active_view = client.get("/api/v1/logs/job-f").json()
    assert active_view["debug_active"] is True
    assert active_view["include_debug"] is True
    assert {x["level"] for x in active_view["items"]} == {"DEBUG", "INFO"}

    client.post("/api/v1/debug/sessions/job-f/revoke")
    hidden = client.get("/api/v1/logs/job-f").json()
    assert hidden["debug_active"] is False
    assert hidden["include_debug"] is False
    assert all(x["level"] != "DEBUG" for x in hidden["items"])
    assert any(x["level"] == "INFO" for x in hidden["items"])

    # stored DEBUG is not deleted: explicit override still returns it
    forced = client.get("/api/v1/logs/job-f", params={"include_debug": "true"}).json()
    assert forced["include_debug"] is True
    assert any(x["level"] == "DEBUG" for x in forced["items"])


def test_delayed_delivery_inside_window_accepted(client):
    _open(client, "job-d", quota=10, ttl=3600)
    opened = client.get("/api/v1/debug/sessions/job-d/active").json()
    # line produced 10s after session open, delivered now (slightly later)
    gen = datetime.fromisoformat(opened["created_at"]) + timedelta(seconds=10)
    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-d", "shard_id": "s", "level": "DEBUG",
                 "message": "delayed", "generated_at": gen.isoformat()}
            ]
        },
    )
    assert r.json()["accepted"] == 1


def test_insert_failure_does_not_charge_quota(client, monkeypatch):
    _open(client, "job-fail", quota=10, ttl=3600)
    # inject failure on every DEBUG insert
    monkeypatch.setenv("FAIL_EVERY_NTH_DEBUG", "1")
    from app.config import get_settings
    get_settings.cache_clear()
    services.reset_fail_counter()

    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-fail", "shard_id": "s", "level": "DEBUG",
                 "message": "boom"}
            ]
        },
    )
    data = r.json()
    assert data["accepted"] == 0
    assert "rolled back" in data["results"][0]["reason"]

    sess = client.get("/api/v1/debug/sessions/job-fail/active").json()
    assert sess["quota_used"] == 0
    assert sess["quota_remaining"] == 10
    with get_sessionmaker()() as db:
        assert db.query(LogEntry).filter_by(job_id="job-fail").count() == 0

    # switch injection off; quota fully available and DEBUG now succeeds
    monkeypatch.setenv("FAIL_EVERY_NTH_DEBUG", "0")
    get_settings.cache_clear()
    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-fail", "shard_id": "s", "level": "DEBUG",
                 "message": "ok"}
            ]
        },
    )
    assert r.json()["accepted"] == 1
    assert client.get("/api/v1/debug/sessions/job-fail/active").json()["quota_used"] == 1


def test_concurrent_open_only_one_active(client):
    """Two racing opens: app check + partial unique index -> exactly one."""
    import threading

    outcomes: list[int] = []
    barrier = threading.Barrier(2)

    def worker():
        from app.database import get_sessionmaker
        barrier.wait()
        with get_sessionmaker()() as db:
            try:
                services.open_debug(db, "job-race-open", quota_limit=5, ttl_seconds=60)
                outcomes.append(201)
            except services.ServiceError as e:
                outcomes.append(e.status_code)

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(outcomes) == [201, 409], outcomes
    with get_sessionmaker()() as db:
        active = db.query(DebugSession).filter_by(
            job_id="job-race-open", status="ACTIVE"
        ).all()
        assert len(active) == 1


def test_batch_ingest_partial_acceptance(client):
    _open(client, "job-b", quota=2, ttl=3600)
    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {"job_id": "job-b", "shard_id": "s", "level": "DEBUG", "message": str(i)}
                for i in range(4)
            ]
            + [{"job_id": "job-b", "shard_id": "s", "level": "INFO", "message": "x"}]
        },
    )
    data = r.json()
    assert data["received"] == 5
    assert data["accepted"] == 3  # 2 DEBUG within quota + 1 INFO
    assert data["rejected"] == 2

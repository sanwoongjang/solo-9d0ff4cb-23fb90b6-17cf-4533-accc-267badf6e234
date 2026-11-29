"""Functional tests for the on-call correction endpoint.

Scenario under test: two parallel sample runs, one DEBUG batch stored under
the wrong job_id. The correction entry point re-attributes the stored lines
and repairs both windows' quotas — atomically, all-or-nothing.
"""
from __future__ import annotations

import time

from app.database import get_sessionmaker  # noqa: F401
from app.models import Correction, DebugSession, LogEntry  # noqa: F401


def _open(client, job, quota, ttl=3600):
    r = client.post(
        "/api/v1/debug/sessions",
        json={"job_id": job, "quota_limit": quota, "ttl_seconds": ttl},
    )
    assert r.status_code == 201, r.text
    return r.json()


def _ingest(client, job, level="DEBUG", message="m", generated_at=None):
    item = {"job_id": job, "shard_id": "shard-0", "level": level, "message": message}
    if generated_at is not None:
        item["generated_at"] = generated_at.isoformat()
    r = client.post("/api/v1/logs", json={"logs": [item]})
    assert r.status_code == 200
    return r.json()["results"][0]


def _debug_ids(client, job):
    r = client.get(f"/api/v1/logs/{job}", params={"include_debug": "true"})
    return [x["id"] for x in r.json()["items"] if x["level"] == "DEBUG"]


def _active(client, job):
    return client.get(f"/api/v1/debug/sessions/{job}/active").json()


def _correct(client, src, dst, ids, note=None):
    body = {"source_job_id": src, "target_job_id": dst, "log_ids": ids}
    if note:
        body["note"] = note
    return client.post("/api/v1/debug/corrections", json=body)


def _corrections_for(client, job):
    """Audit rows touching this job (the SQLite file is shared per session,
    so global emptiness assertions would leak across tests)."""
    return client.get("/api/v1/debug/corrections", params={"job_id": job}).json()


def test_correction_moves_batch_and_transfers_quota(client):
    src = _open(client, "job-src", quota=10)
    dst = _open(client, "job-dst", quota=5)
    for i in range(4):
        assert _ingest(client, "job-src", message=f"misfiled {i}")["accepted"]
    ids = _debug_ids(client, "job-src")
    move = ids[:3]

    r = _correct(client, "job-src", "job-dst", move, note="wrong job tag")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["moved"] == 3 and body["requested"] == 3
    assert body["source_quota_used"] == 1 and body["source_quota_remaining"] == 9
    assert body["target_quota_used"] == 3 and body["target_quota_remaining"] == 2
    assert body["source_session_id"] == src["id"]
    assert body["target_session_id"] == dst["id"]

    # rows re-attributed; ids and content preserved
    dst_logs = client.get(
        "/api/v1/logs/job-dst", params={"include_debug": "true"}
    ).json()["items"]
    moved = [x for x in dst_logs if x["id"] in move]
    assert len(moved) == 3
    assert {x["message"] for x in moved} == {f"misfiled {i}" for i in range(3)}
    assert all(x["session_id"] == dst["id"] for x in moved)
    assert all(x["job_id"] == "job-dst" for x in moved)

    # the one unmoved line stays with the source
    src_logs = client.get(
        "/api/v1/logs/job-src", params={"include_debug": "true"}
    ).json()["items"]
    assert [x["id"] for x in src_logs if x["level"] == "DEBUG"] == ids[3:]

    # quotas on both sides
    assert _active(client, "job-src")["quota_used"] == 1
    assert _active(client, "job-dst")["quota_used"] == 3

    # audit record persisted
    recs = client.get("/api/v1/debug/corrections", params={"job_id": "job-dst"}).json()
    assert len(recs) == 1
    assert recs[0]["moved_count"] == 3
    assert sorted(recs[0]["log_ids"]) == sorted(move)
    assert recs[0]["note"] == "wrong job tag"


def test_correction_refunded_quota_reusable_by_source(client):
    _open(client, "job-full", quota=2)
    _open(client, "job-roomy", quota=10)
    assert _ingest(client, "job-full", message="a")["accepted"]
    assert _ingest(client, "job-full", message="b")["accepted"]
    # window full: third DEBUG rejected
    assert not _ingest(client, "job-full", message="c")["accepted"]

    ids = _debug_ids(client, "job-full")
    r = _correct(client, "job-full", "job-roomy", ids[:1])
    assert r.status_code == 200, r.text
    assert _active(client, "job-full")["quota_used"] == 1

    # refunded unit is immediately usable again
    assert _ingest(client, "job-full", message="c")["accepted"]
    assert _active(client, "job-full")["quota_used"] == 2
    assert not _ingest(client, "job-full", message="d")["accepted"]


def test_correction_requires_both_windows_active(client):
    _open(client, "job-only-src", quota=5)
    assert _ingest(client, "job-only-src")["accepted"]
    ids = _debug_ids(client, "job-only-src")

    # target window missing
    r = _correct(client, "job-only-src", "job-no-window", ids)
    assert r.status_code == 404
    assert "target job" in r.json()["detail"]

    # source window missing
    _open(client, "job-only-dst", quota=5)
    r = _correct(client, "job-no-window", "job-only-dst", ids)
    assert r.status_code == 404
    assert "source job" in r.json()["detail"]

    # nothing changed on either side
    assert _active(client, "job-only-src")["quota_used"] == 1
    assert _active(client, "job-only-dst")["quota_used"] == 0
    assert _debug_ids(client, "job-only-src") == ids
    assert _corrections_for(client, "job-only-src") == []


def test_correction_rejects_lines_outside_target_window(client):
    _open(client, "job-old", quota=5)
    # line generated inside the SOURCE window (so ingestion accepts it)...
    assert _ingest(client, "job-old", message="early line")["accepted"]
    ids = _debug_ids(client, "job-old")

    time.sleep(0.05)
    dst = _open(client, "job-new", quota=5)  # ...but BEFORE the target opens
    r = _correct(client, "job-old", "job-new", ids)
    assert r.status_code == 409, r.text
    assert "outside the target window" in r.json()["detail"]

    # whole batch untouched
    assert _active(client, "job-old")["quota_used"] == 1
    assert _active(client, "job-new")["quota_used"] == 0
    assert _debug_ids(client, "job-old") == ids
    assert _corrections_for(client, "job-old") == []
    assert dst["id"] != 0  # sanity


def test_correction_rejects_non_debug_and_foreign_lines(client):
    _open(client, "job-s1", quota=5)
    _open(client, "job-s2", quota=5)
    _open(client, "job-t1", quota=5)
    assert _ingest(client, "job-s1", level="INFO", message="info")["accepted"]
    assert _ingest(client, "job-s1", message="dbg")["accepted"]
    assert _ingest(client, "job-s2", message="other job")["accepted"]
    all_s1 = client.get(
        "/api/v1/logs/job-s1", params={"include_debug": "true"}
    ).json()["items"]
    info_id = next(x["id"] for x in all_s1 if x["level"] == "INFO")
    dbg_id = next(x["id"] for x in all_s1 if x["level"] == "DEBUG")
    foreign_id = _debug_ids(client, "job-s2")[0]

    # INFO line is not quota-charged -> cannot be moved
    r = _correct(client, "job-s1", "job-t1", [info_id])
    assert r.status_code == 409
    assert "not quota-charged DEBUG" in r.json()["detail"]

    # line belonging to a third job
    r = _correct(client, "job-s1", "job-t1", [dbg_id, foreign_id])
    assert r.status_code == 409
    assert "do not belong to source job" in r.json()["detail"]

    # nothing moved anywhere
    assert _active(client, "job-s1")["quota_used"] == 1
    assert _active(client, "job-s2")["quota_used"] == 1
    assert _active(client, "job-t1")["quota_used"] == 0
    assert _corrections_for(client, "job-t1") == []


def test_correction_insufficient_target_quota_rolls_back_whole_batch(client):
    _open(client, "job-mis", quota=10)
    _open(client, "job-tight", quota=2)
    for i in range(3):
        assert _ingest(client, "job-mis", message=f"x{i}")["accepted"]
    assert _ingest(client, "job-tight", message="own")["accepted"]  # 1/2 used
    ids = _debug_ids(client, "job-mis")
    own_ids = _debug_ids(client, "job-tight")

    # batch of 3 > remaining 1 -> whole batch refused
    r = _correct(client, "job-mis", "job-tight", ids)
    assert r.status_code == 409, r.text
    assert "quota insufficient" in r.json()["detail"]

    # both sides exactly as before
    assert _active(client, "job-mis")["quota_used"] == 3
    assert _active(client, "job-tight")["quota_used"] == 1
    assert _debug_ids(client, "job-mis") == ids
    assert _debug_ids(client, "job-tight") == own_ids
    assert _corrections_for(client, "job-mis") == []

    # a smaller batch that fits still succeeds afterwards
    r = _correct(client, "job-mis", "job-tight", ids[:1])
    assert r.status_code == 200, r.text
    assert _active(client, "job-tight")["quota_used"] == 2


def test_correction_duplicate_ids_counted_once(client):
    _open(client, "job-dup-src", quota=10)
    _open(client, "job-dup-dst", quota=10)
    for i in range(2):
        assert _ingest(client, "job-dup-src", message=f"m{i}")["accepted"]
    ids = _debug_ids(client, "job-dup-src")

    r = _correct(client, "job-dup-src", "job-dup-dst", [ids[0], ids[0], ids[1], ids[0]])
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["requested"] == 4
    assert body["moved"] == 2  # each id charged exactly once
    assert body["source_quota_used"] == 0
    assert body["target_quota_used"] == 2
    assert len(_debug_ids(client, "job-dup-dst")) == 2


def test_correction_already_moved_cannot_move_again(client):
    _open(client, "job-twice-a", quota=5)
    _open(client, "job-twice-b", quota=5)
    assert _ingest(client, "job-twice-a")["accepted"]
    ids = _debug_ids(client, "job-twice-a")

    assert _correct(client, "job-twice-a", "job-twice-b", ids).status_code == 200
    # same correction submitted again (retry / double click)
    r = _correct(client, "job-twice-a", "job-twice-b", ids)
    assert r.status_code == 409, r.text
    assert "already moved" in r.json()["detail"]

    # quota transferred exactly once
    assert _active(client, "job-twice-a")["quota_used"] == 0
    assert _active(client, "job-twice-b")["quota_used"] == 1
    recs = _corrections_for(client, "job-twice-b")
    assert len(recs) == 1


def test_correction_unknown_and_empty_and_same_job(client):
    _open(client, "job-u1", quota=5)
    _open(client, "job-u2", quota=5)

    r = _correct(client, "job-u1", "job-u2", [999999])
    assert r.status_code == 404
    assert "not found" in r.json()["detail"]

    r = _correct(client, "job-u1", "job-u1", [1])
    assert r.status_code == 422

    r = client.post(
        "/api/v1/debug/corrections",
        json={"source_job_id": "job-u1", "target_job_id": "job-u2", "log_ids": []},
    )
    assert r.status_code == 422  # pydantic: min_length=1

    assert _corrections_for(client, "job-u1") == []


def test_correction_rejected_when_source_window_revoked(client):
    _open(client, "job-rev-src", quota=5)
    _open(client, "job-rev-dst", quota=5)
    assert _ingest(client, "job-rev-src")["accepted"]
    ids = _debug_ids(client, "job-rev-src")
    client.post("/api/v1/debug/sessions/job-rev-src/revoke")

    r = _correct(client, "job-rev-src", "job-rev-dst", ids)
    assert r.status_code == 404
    assert "source job" in r.json()["detail"]
    # quota stays with the revoked window's record; target untouched
    assert _active(client, "job-rev-dst")["quota_used"] == 0
    sessions = client.get(
        "/api/v1/debug/sessions", params={"job_id": "job-rev-src"}
    ).json()
    assert sessions[0]["status"] == "REVOKED"
    assert sessions[0]["quota_used"] == 1

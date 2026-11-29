"""End-to-end smoke test against a running server (base URL via argv).

Scenarios:
 1. INFO works with no DEBUG session; DEBUG is rejected.
 2. Open DEBUG (deadline + cap); two sample processes share the cap.
 3. Revoke -> queued/late DEBUG void; reopen cannot backfill old lines.
 4. Query filter hides DEBUG after revoke while INFO stays visible.
 5. Expired window rejects DEBUG and is lazily marked EXPIRED.
 6. On-call correction: a DEBUG batch misfiled under the wrong job is moved
    to the right job; quota refunded/charged; failures are all-or-nothing.
"""
from __future__ import annotations

import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx

BASE = sys.argv[1].rstrip("/")
c = httpx.Client(base_url=BASE, timeout=30)


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")
    if not cond:
        sys.exit(1)


# 1. no session ----------------------------------------------------------------
r = c.post(
    "/api/v1/logs",
    json={
        "logs": [
            {"job_id": "smoke", "shard_id": "s0", "level": "INFO", "message": "boot"},
            {"job_id": "smoke", "shard_id": "s0", "level": "DEBUG", "message": "d"},
        ]
    },
)
d = r.json()
check("INFO accepted / DEBUG rejected without session",
      d["accepted"] == 1 and d["rejected"] == 1, str(d["results"]))

# 2. open session --------------------------------------------------------------
deadline = (datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat()
r = c.post("/api/v1/debug/sessions",
           json={"job_id": "smoke", "quota_limit": 5, "expires_at": deadline})
check("open DEBUG 201", r.status_code == 201, r.text)
sid = r.json()["id"]

# duplicate -> 409
r2 = c.post("/api/v1/debug/sessions",
            json={"job_id": "smoke", "quota_limit": 9, "ttl_seconds": 60})
check("duplicate open -> 409", r2.status_code == 409)

# 3. trigger sample processes via the API -------------------------------------
r = c.post("/api/v1/sample-runs",
           json={"job_id": "smoke", "processes": 2, "lines_per_process": 8,
                 "debug_ratio": 0.8, "max_delay_seconds": 0.6, "seed": 42})
check("sample run started 201", r.status_code == 201, r.text)
run_id = r.json()["id"]

for _ in range(60):
    runs = c.get("/api/v1/sample-runs", params={"job_id": "smoke"}).json()
    run = next(x for x in runs if x["id"] == run_id)
    if run["status"] in ("DONE", "FAILED"):
        break
    time.sleep(1)
check("sample run DONE", run["status"] == "DONE", run["detail"][-120:])

sess = c.get("/api/v1/debug/sessions/smoke/active").json()
check("shared quota never exceeded", sess["quota_used"] <= 5,
      f"used={sess['quota_used']}/5")
check("quota filled under contention", sess["quota_used"] == 5,
      f"used={sess['quota_used']}/5")

logs = c.get("/api/v1/logs/smoke", params={"include_debug": "true"}).json()
debug_rows = [x for x in logs["items"] if x["level"] == "DEBUG"]
session_debug = [x for x in debug_rows if x["session_id"] == sid]
check("stored DEBUG rows == charged quota",
      len(session_debug) == sess["quota_used"],
      f"rows={len(session_debug)} used={sess['quota_used']}")
shards = {x["shard_id"] for x in logs["items"]}
check("both shard processes wrote logs",
      {"shard-0", "shard-1"}.issubset(shards), str(shards))
check("INFO still present", any(x["level"] == "INFO" for x in logs["items"]))
check("every DEBUG row carries session provenance",
      all(x["session_id"] is not None for x in debug_rows))

# 4. revoke + late delivery ----------------------------------------------------
late_ts = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
c.post("/api/v1/debug/sessions/smoke/revoke", params={"reason": "incident over"})
r = c.post("/api/v1/logs",
           json={"logs": [{"job_id": "smoke", "shard_id": "s1", "level": "DEBUG",
                           "message": "late buffered line", "generated_at": late_ts}]})
check("late DEBUG after revoke rejected", r.json()["accepted"] == 0,
      r.json()["results"][0]["reason"])

view = c.get("/api/v1/logs/smoke").json()
check("query auto-filters DEBUG after revoke",
      view["include_debug"] is False and all(x["level"] != "DEBUG" for x in view["items"]))
check("INFO remains visible after revoke",
      any(x["level"] == "INFO" for x in view["items"]))

# reopen: old buffered line cannot be backfilled
r = c.post("/api/v1/debug/sessions",
           json={"job_id": "smoke", "quota_limit": 3, "ttl_seconds": 600})
check("reopen after revoke 201", r.status_code == 201)
r = c.post("/api/v1/logs",
           json={"logs": [{"job_id": "smoke", "shard_id": "s1", "level": "DEBUG",
                           "message": "stale", "generated_at": late_ts}]})
check("stale line cannot be backfilled into new window",
      r.json()["accepted"] == 0 and "predates" in r.json()["results"][0]["reason"])
c.post("/api/v1/debug/sessions/smoke/revoke")

# 5. expiry --------------------------------------------------------------------
r = c.post("/api/v1/debug/sessions",
           json={"job_id": "expiry-job", "quota_limit": 2, "ttl_seconds": 2})
check("open short-lived session", r.status_code == 201)
time.sleep(2.5)
r = c.post("/api/v1/logs",
           json={"logs": [{"job_id": "expiry-job", "shard_id": "s",
                           "level": "DEBUG", "message": "late"}]})
check("DEBUG rejected after expiry", r.json()["accepted"] == 0)
lst = c.get("/api/v1/debug/sessions", params={"job_id": "expiry-job"}).json()
check("session lazily marked EXPIRED", lst[0]["status"] == "EXPIRED", lst[0]["status"])

# 6. on-call correction of a misfiled DEBUG batch ------------------------------
# Two jobs debugged in parallel; job-B's batch was tagged with job-A's id.
r = c.post("/api/v1/debug/sessions",
           json={"job_id": "smoke-a", "quota_limit": 4, "ttl_seconds": 600})
check("open target window (smoke-a)", r.status_code == 201, r.text)
r = c.post("/api/v1/debug/sessions",
           json={"job_id": "smoke-b", "quota_limit": 6, "ttl_seconds": 600})
check("open source window (smoke-b)", r.status_code == 201, r.text)

# one line legitimately belongs to A; three of B's lines were misfiled under A
r = c.post("/api/v1/logs", json={"logs": [
    {"job_id": "smoke-a", "shard_id": "shard-0", "level": "DEBUG",
     "message": "a-own line"},
    *[{"job_id": "smoke-b", "shard_id": "shard-1", "level": "DEBUG",
       "message": f"b-batch line {i}"} for i in range(3)],
]})
check("misfiled batch stored under source job", r.json()["accepted"] == 4,
      str(r.json()["results"]))
b_ids = [x["id"] for x in c.get(
    "/api/v1/logs/smoke-b", params={"include_debug": "true"}).json()["items"]
    if x["level"] == "DEBUG"]
check("source window charged 3", len(b_ids) == 3, str(b_ids))

# whole-batch failure: moving 3 into a window with 4-1=3 remaining fits, so
# first prove all-or-nothing with an oversized batch (3 > remaining after
# we charge one more to A)
c.post("/api/v1/logs", json={"logs": [
    {"job_id": "smoke-a", "shard_id": "shard-0", "level": "DEBUG",
     "message": "a-own line 2"}]})
r = c.post("/api/v1/debug/corrections",
           json={"source_job_id": "smoke-b", "target_job_id": "smoke-a",
                 "log_ids": b_ids})
check("oversized batch -> 409, quota insufficient",
      r.status_code == 409 and "quota insufficient" in r.json()["detail"],
      r.text[:160])
sa = c.get("/api/v1/debug/sessions/smoke-a/active").json()
sb = c.get("/api/v1/debug/sessions/smoke-b/active").json()
check("failed correction changed nothing",
      sa["quota_used"] == 2 and sb["quota_used"] == 3,
      f"a={sa['quota_used']} b={sb['quota_used']}")

# successful correction of the 2 oldest misfiled lines (fits: 2 <= 2 left)
r = c.post("/api/v1/debug/corrections",
           json={"source_job_id": "smoke-b", "target_job_id": "smoke-a",
                 "log_ids": b_ids[:2], "note": "batch tagged with wrong job"})
check("correction 200", r.status_code == 200, r.text[:200])
body = r.json()
check("2 moved, quotas transferred",
      body["moved"] == 2 and body["source_quota_used"] == 1
      and body["target_quota_used"] == 4, str(body))

a_logs = c.get("/api/v1/logs/smoke-a", params={"include_debug": "true"}).json()["items"]
moved = [x for x in a_logs if x["id"] in b_ids[:2]]
check("moved lines keep ids+content, now under target job",
      len(moved) == 2 and all(x["job_id"] == "smoke-a" for x in moved)
      and {x["message"] for x in moved} == {"b-batch line 0", "b-batch line 1"},
      str(moved))

# duplicate submission of the same correction -> 409, no double transfer
r = c.post("/api/v1/debug/corrections",
           json={"source_job_id": "smoke-b", "target_job_id": "smoke-a",
                 "log_ids": b_ids[:2]})
check("re-submitted correction -> 409 already moved",
      r.status_code == 409 and "already moved" in r.json()["detail"],
      r.text[:160])
sb = c.get("/api/v1/debug/sessions/smoke-b/active").json()
check("no double transfer", sb["quota_used"] == 1, str(sb["quota_used"]))

# refunded quota is reusable by the source window
r = c.post("/api/v1/logs", json={"logs": [
    {"job_id": "smoke-b", "shard_id": "shard-1", "level": "DEBUG",
     "message": "b fresh line"}]})
check("source reuses refunded quota", r.json()["accepted"] == 1,
      r.json()["results"][0]["reason"])

recs = c.get("/api/v1/debug/corrections", params={"job_id": "smoke-a"}).json()
check("audit record persisted", len(recs) == 1 and recs[0]["moved_count"] == 2,
      str(recs))

print("\nALL SMOKE CHECKS PASSED")
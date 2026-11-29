"""End-to-end smoke test against a running server (base URL via argv).

Scenarios:
 1. INFO works with no DEBUG session; DEBUG is rejected.
 2. Open DEBUG (deadline + cap); two sample processes share the cap.
 3. Revoke -> queued/late DEBUG void; reopen cannot backfill old lines.
 4. Query filter hides DEBUG after revoke while INFO stays visible.
 5. Expired window rejects DEBUG and is lazily marked EXPIRED.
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

print("\nALL SMOKE CHECKS PASSED")

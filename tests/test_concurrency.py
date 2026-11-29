"""Concurrency test: many simultaneous writers must never exceed the quota.

Runs a real uvicorn server in a background thread (real HTTP, real connection
pool, real DB locks) and hammers one job's DEBUG quota from a thread pool.
Also covers two independent sample worker *processes* sharing one quota.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import httpx
import pytest
import uvicorn

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _ServerHandle:
    def __init__(self, base_url: str):
        self.base_url = base_url


@pytest.fixture()
def live_server(tmp_path):
    db_file = tmp_path / "conc.db"
    port = _free_port()
    base_url = f"http://127.0.0.1:{port}"
    env = os.environ.copy()
    env["DATABASE_URL"] = f"sqlite:///{db_file}"
    env["FAIL_EVERY_NTH_DEBUG"] = "0"

    config = uvicorn.Config(
        "app.main:app",
        host="127.0.0.1",
        port=port,
        log_level="warning",
        lifespan="on",
    )
    server = uvicorn.Server(config)
    import threading

    t = threading.Thread(target=server.run, daemon=True)
    t.start()

    deadline = time.time() + 20
    while time.time() < deadline:
        try:
            r = httpx.get(f"{base_url}/health", timeout=1.0)
            if r.status_code == 200:
                break
        except httpx.TransportError:
            time.sleep(0.1)
    else:
        pytest.fail("uvicorn did not start in time")

    yield _ServerHandle(base_url)

    server.should_exit = True
    t.join(timeout=10)


def test_concurrent_debug_writers_never_exceed_quota(live_server):
    base = live_server.base_url
    job = "job-concurrent"
    quota = 10
    writers = 24
    per_writer = 5  # 120 attempts for 10 slots

    r = httpx.post(
        f"{base}/api/v1/debug/sessions",
        json={"job_id": job, "quota_limit": quota, "ttl_seconds": 3600},
        timeout=10,
    )
    assert r.status_code == 201

    def send_one(i: int) -> dict:
        # small jitter so requests genuinely collide on the row lock
        time.sleep((i % 7) * 0.005)
        rr = httpx.post(
            f"{base}/api/v1/logs",
            json={
                "logs": [
                    {
                        "job_id": job,
                        "shard_id": f"shard-{i % 3}",
                        "level": "DEBUG",
                        "message": f"concurrent line {i}",
                    }
                ]
            },
            timeout=30,
        )
        return rr.json()["results"][0]

    results = []
    with ThreadPoolExecutor(max_workers=writers) as pool:
        futs = [pool.submit(send_one, i) for i in range(writers * per_writer)]
        for f in as_completed(futs):
            results.append(f.result())

    accepted = [r for r in results if r["accepted"]]
    rejected = [r for r in results if not r["accepted"]]
    assert len(accepted) == quota, (
        f"expected exactly {quota} accepts, got {len(accepted)}"
    )
    assert len(rejected) == writers * per_writer - quota

    sess = httpx.get(f"{base}/api/v1/debug/sessions/{job}/active").json()
    assert sess["quota_used"] == quota
    assert sess["quota_remaining"] == 0

    # stored rows must match the charged quota exactly (no phantom / double rows)
    logs = httpx.get(f"{base}/api/v1/logs/{job}", params={"include_debug": "true"}).json()
    debug_rows = [x for x in logs["items"] if x["level"] == "DEBUG"]
    assert len(debug_rows) == quota
    assert len({x["id"] for x in debug_rows}) == quota


def test_two_sample_processes_share_one_quota(live_server):
    """End-to-end: two real OS processes, shard-tagged lines, shared quota."""
    base = live_server.base_url
    job = "job-sample-duo"
    quota = 8
    httpx.post(
        f"{base}/api/v1/debug/sessions",
        json={"job_id": job, "quota_limit": quota, "ttl_seconds": 3600},
    ).raise_for_status()

    procs = []
    for shard in ("shard-0", "shard-1"):
        procs.append(
            subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "sample.worker",
                    "--base-url",
                    base,
                    "--job-id",
                    job,
                    "--shard",
                    shard,
                    "--lines",
                    "12",
                    "--debug-ratio",
                    "0.8",
                    "--max-delay",
                    "0.4",
                    "--seed",
                    str(abs(hash(shard)) % 10_000),
                ],
                cwd=PROJECT_ROOT,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
            )
        )
    outputs = []
    for p in procs:
        out, _ = p.communicate(timeout=120)
        outputs.append(out.decode())
        assert p.returncode == 0, out

    sess = httpx.get(f"{base}/api/v1/debug/sessions/{job}/active").json()
    assert sess["quota_used"] <= quota
    logs = httpx.get(f"{base}/api/v1/logs/{job}", params={"include_debug": "true"}).json()
    debug_rows = [x for x in logs["items"] if x["level"] == "DEBUG"]
    # every stored DEBUG is charged, never over quota
    assert len(debug_rows) == sess["quota_used"]
    assert len(debug_rows) <= quota
    # both shards present in the stored data
    assert {x["shard_id"] for x in logs["items"]} == {"shard-0", "shard-1"}
    # INFO lines came through regardless of quota
    assert any(x["level"] == "INFO" for x in logs["items"])


def test_revoke_under_concurrent_traffic(live_server):
    base = live_server.base_url
    job = "job-revoke-race"
    quota = 50
    httpx.post(
        f"{base}/api/v1/debug/sessions",
        json={"job_id": job, "quota_limit": quota, "ttl_seconds": 3600},
    ).raise_for_status()

    def writer(i):
        try:
            rr = httpx.post(
                f"{base}/api/v1/logs",
                json={
                    "logs": [
                        {"job_id": job, "shard_id": f"s{i%2}", "level": "DEBUG",
                         "message": str(i)}
                    ]
                },
                timeout=15,
            )
            return rr.json()["results"][0]["accepted"]
        except Exception:  # noqa: BLE001
            return False

    accepted_before = []
    with ThreadPoolExecutor(max_workers=16) as pool:
        futs = [pool.submit(writer, i) for i in range(20)]
        for f in as_completed(futs):
            accepted_before.append(f.result())
        # revoke while traffic continues
        httpx.post(f"{base}/api/v1/debug/sessions/{job}/revoke").raise_for_status()
        futs2 = [pool.submit(writer, i) for i in range(20, 60)]
        accepted_after = [f.result() for f in as_completed(futs2)]

    assert not any(accepted_after), "no DEBUG accepted after revoke"
    sess = httpx.get(f"{base}/api/v1/debug/sessions", params={"job_id": job}).json()
    assert sess[0]["status"] == "REVOKED"
    assert sess[0]["quota_used"] == sum(accepted_before) <= quota

"""Spawn and supervise local sample worker processes from the API."""
from __future__ import annotations

import subprocess
import sys
import threading
from pathlib import Path

from sqlalchemy.orm import Session

from .database import get_sessionmaker
from .models import SampleRun, utcnow

# project root = parent of the `app` package this module lives in
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# in-memory registry of live process groups (process state also persisted)
_locks_guard = threading.Lock()
_running: dict[int, list[subprocess.Popen]] = {}


def _reap(run_id: int, procs: list[subprocess.Popen]) -> None:
    """Background thread: wait for all workers, then persist final status."""
    outputs: list[str] = []
    ok = True
    for p in procs:
        out, _ = p.communicate()
        if p.returncode != 0:
            ok = False
        if out:
            outputs.append(out.decode(errors="replace").strip())
    SessionLocal = get_sessionmaker()
    with SessionLocal() as db:
        run = db.get(SampleRun, run_id)
        if run is not None:
            run.status = "DONE" if ok else "FAILED"
            run.finished_at = utcnow()
            run.detail = "\n".join(outputs) or ("all workers exited cleanly" if ok else "worker failure")
            db.commit()
    with _locks_guard:
        _running.pop(run_id, None)


def spawn_sample_run(
    db: Session,
    job_id: str,
    processes: int,
    lines_per_process: int,
    debug_ratio: float,
    max_delay_seconds: float,
    seed: int | None,
    base_url: str,
) -> SampleRun:
    run = SampleRun(
        job_id=job_id,
        status="RUNNING",
        processes=processes,
        lines_per_process=lines_per_process,
        detail="workers starting",
    )
    db.add(run)
    db.commit()
    db.refresh(run)

    procs: list[subprocess.Popen] = []
    for i in range(processes):
        shard = f"shard-{i}"
        cmd = [
            sys.executable,
            "-m",
            "sample.worker",
            "--base-url",
            base_url,
            "--job-id",
            job_id,
            "--shard",
            shard,
            "--lines",
            str(lines_per_process),
            "--debug-ratio",
            str(debug_ratio),
            "--max-delay",
            str(max_delay_seconds),
            "--seed",
            str((seed or 0) + i),
        ]
        procs.append(
            subprocess.Popen(
                cmd,
                cwd=PROJECT_ROOT,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
        )
    run.pid = procs[0].pid
    db.commit()

    with _locks_guard:
        _running[run.id] = procs
    threading.Thread(target=_reap, args=(run.id, procs), daemon=True).start()
    return run


def list_runs(db: Session, job_id: str | None = None) -> list[SampleRun]:
    from sqlalchemy import select

    stmt = select(SampleRun).order_by(SampleRun.id.desc())
    if job_id:
        stmt = stmt.where(SampleRun.job_id == job_id)
    return list(db.scalars(stmt).all())

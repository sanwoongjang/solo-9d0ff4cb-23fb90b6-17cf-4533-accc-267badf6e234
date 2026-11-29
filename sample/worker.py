"""Sample shard process.

Runs as an *independent OS process* (spawned via subprocess). It simulates one
transcoding shard: it emits a mix of INFO/DEBUG lines for one job, each tagged
with its shard id, buffers each line for a random delay (so lines can be
delivered after they were produced), then POSTs them to the API.

Usage:
    python -m sample.worker --base-url http://127.0.0.1:8000 \
        --job-id job-1001 --shard shard-0 --lines 10 --debug-ratio 0.5 \
        --max-delay 1.5 --seed 7
"""
from __future__ import annotations

import argparse
import random
import sys
import time
from datetime import datetime, timezone

import httpx


def main() -> int:
    p = argparse.ArgumentParser(description="sample transcoding-shard logger")
    p.add_argument("--base-url", required=True)
    p.add_argument("--job-id", required=True)
    p.add_argument("--shard", required=True)
    p.add_argument("--lines", type=int, default=10)
    p.add_argument("--debug-ratio", type=float, default=0.5)
    p.add_argument("--max-delay", type=float, default=1.5)
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--batch-size", type=int, default=1)
    args = p.parse_args()

    rng = random.Random(args.seed)
    base = args.base_url.rstrip("/")

    # 1. Produce all lines first, stamping generated_at at production time.
    pending: list[dict] = []
    for i in range(args.lines):
        level = "DEBUG" if rng.random() < args.debug_ratio else "INFO"
        pending.append(
            {
                "job_id": args.job_id,
                "shard_id": args.shard,
                "level": level,
                "message": f"[{args.shard}] frame {i:04d} {level.lower()} event",
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "_delay": rng.uniform(0.0, args.max_delay),
            }
        )

    # 2. Deliver after per-line random delay -> delayed delivery is the norm.
    accepted = rejected = 0
    client = httpx.Client(base_url=base, timeout=30.0)
    try:
        batch: list[dict] = []
        for item in pending:
            time.sleep(item["_delay"])
            batch.append({k: v for k, v in item.items() if not k.startswith("_")})
            if len(batch) >= max(1, args.batch_size):
                accepted, rejected = _post(client, batch, accepted, rejected)
                batch = []
        if batch:
            accepted, rejected = _post(client, batch, accepted, rejected)
    finally:
        client.close()

    print(
        f"worker {args.shard} done: produced={args.lines} "
        f"accepted={accepted} rejected={rejected}",
        flush=True,
    )
    return 0


def _post(client: httpx.Client, batch: list[dict], accepted: int, rejected: int):
    r = client.post("/api/v1/logs", json={"logs": batch})
    r.raise_for_status()
    for res in r.json()["results"]:
        if res["accepted"]:
            accepted += 1
        else:
            rejected += 1
    return accepted, rejected


if __name__ == "__main__":
    sys.exit(main())

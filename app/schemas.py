"""Pydantic request/response schemas."""
from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field, field_validator


class DebugOpenRequest(BaseModel):
    job_id: str = Field(..., min_length=1, max_length=128, examples=["job-1001"])
    quota_limit: int = Field(..., gt=0, le=1_000_000, examples=[20])
    # Either an absolute ISO-8601 deadline or a relative TTL in seconds.
    expires_at: datetime | None = Field(
        default=None, description="Absolute deadline (ISO-8601, UTC recommended)."
    )
    ttl_seconds: int | None = Field(
        default=None, gt=0, le=7 * 24 * 3600, description="Relative TTL in seconds."
    )

    @field_validator("job_id")
    @classmethod
    def _strip(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("job_id must not be blank")
        return v


class DebugSessionOut(BaseModel):
    id: int
    job_id: str
    status: str
    quota_limit: int
    quota_used: int
    quota_remaining: int
    expires_at: datetime
    created_at: datetime
    updated_at: datetime
    revoke_reason: str | None = None

    model_config = {"from_attributes": True}


class LogIngestItem(BaseModel):
    job_id: str = Field(..., min_length=1, max_length=128)
    shard_id: str = Field(..., min_length=1, max_length=64)
    level: str = Field(..., pattern="^(DEBUG|INFO|WARNING|ERROR)$")
    message: str = Field(..., min_length=1, max_length=8192)
    # Optional: when the line was produced. Defaults to server time on arrival.
    # A past timestamp models delayed delivery of an already-produced line.
    generated_at: datetime | None = None


class LogIngestRequest(BaseModel):
    logs: list[LogIngestItem] = Field(..., min_length=1, max_length=500)


class IngestResultItem(BaseModel):
    accepted: bool
    level: str
    reason: str
    session_id: int | None = None


class LogIngestResponse(BaseModel):
    received: int
    accepted: int
    rejected: int
    results: list[IngestResultItem]


class LogEntryOut(BaseModel):
    id: int
    job_id: str
    shard_id: str
    level: str
    message: str
    generated_at: datetime
    stored_at: datetime
    session_id: int | None = None

    model_config = {"from_attributes": True}


class LogQueryResponse(BaseModel):
    job_id: str
    debug_active: bool
    include_debug: bool
    total: int
    items: list[LogEntryOut]


class CorrectionRequest(BaseModel):
    """On-call correction: re-attribute misassigned DEBUG lines + quota."""

    source_job_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        examples=["job-2002"],
        description="Job the batch was wrongly written to (quota was drained).",
    )
    target_job_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        examples=["job-1001"],
        description="Job the batch actually belongs to.",
    )
    log_ids: list[int] = Field(
        ...,
        min_length=1,
        max_length=500,
        examples=[[101, 102, 103]],
        description="Stored log ids to move. Duplicates count once.",
    )
    note: str | None = Field(default=None, max_length=512)

    @field_validator("source_job_id", "target_job_id")
    @classmethod
    def _strip(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("job_id must not be blank")
        return v


class CorrectionOut(BaseModel):
    """Result of a successful correction, with post-move quota snapshots."""

    id: int
    source_job_id: str
    target_job_id: str
    source_session_id: int
    target_session_id: int
    requested: int  # ids in the request, duplicates included
    moved: int  # unique rows actually moved (== quota units transferred)
    log_ids: list[int]
    note: str | None = None
    created_at: datetime
    source_quota_used: int
    source_quota_remaining: int
    target_quota_used: int
    target_quota_remaining: int


class CorrectionRecordOut(BaseModel):
    """Persisted audit row (GET list)."""

    id: int
    source_job_id: str
    target_job_id: str
    source_session_id: int
    target_session_id: int
    moved_count: int
    log_ids: list[int]
    note: str | None = None
    created_at: datetime

    model_config = {"from_attributes": True}


class SampleRunRequest(BaseModel):
    job_id: str = Field(..., min_length=1, max_length=128)
    processes: int = Field(2, ge=1, le=8, description="Local sample processes.")
    lines_per_process: int = Field(10, ge=1, le=200)
    debug_ratio: float = Field(
        0.5, ge=0.0, le=1.0, description="Fraction of lines emitted at DEBUG."
    )
    # Each line is buffered for a random delay up to this many seconds before
    # delivery, exercising the "延后送达" path.
    max_delay_seconds: float = Field(1.5, ge=0.0, le=120.0)
    seed: int | None = None


class SampleRunOut(BaseModel):
    id: int
    job_id: str
    pid: int | None
    status: str
    processes: int
    lines_per_process: int
    detail: str | None
    created_at: datetime
    finished_at: datetime | None

    model_config = {"from_attributes": True}

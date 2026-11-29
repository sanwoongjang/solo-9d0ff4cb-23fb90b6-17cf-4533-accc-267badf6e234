"""Runtime configuration, driven entirely by environment variables."""
from __future__ import annotations

import os
from functools import lru_cache


class Settings:
    def __init__(self) -> None:
        # docker-compose sets DATABASE_URL=postgresql+psycopg://...
        # Local self-tests use sqlite:///./data/app.db
        self.database_url = os.getenv("DATABASE_URL", "sqlite:///./data/app.db")
        # Fail every Nth accepted DEBUG insert (0 disables). Test-only fault
        # injection, used to prove "入库失败不扣额".
        self.fail_every_nth_debug = int(os.getenv("FAIL_EVERY_NTH_DEBUG", "0"))


@lru_cache
def get_settings() -> Settings:
    return Settings()

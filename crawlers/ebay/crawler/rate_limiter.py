from __future__ import annotations

import logging
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)


class DailyBudgetExhausted(RuntimeError):
    """The persisted daily eBay request budget is no longer safe to use."""


class DailyRateLimiter:
    def __init__(self, database_path: str | Path, daily_limit: int = 5000, safety_margin: int = 50) -> None:
        self.database_path = Path(database_path)
        self.daily_limit = daily_limit
        self.safety_margin = safety_margin
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            connection.execute(
                "CREATE TABLE IF NOT EXISTS api_calls (call_date TEXT PRIMARY KEY, calls_used INTEGER NOT NULL)"
            )

    @contextmanager
    def _connect(self):
        connection = sqlite3.connect(str(self.database_path), timeout=30)
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    @property
    def today(self) -> str:
        return datetime.now(timezone.utc).date().isoformat()

    def calls_used(self) -> int:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT calls_used FROM api_calls WHERE call_date = ?", (self.today,)
            ).fetchone()
        return int(row[0]) if row else 0

    def remaining(self) -> int:
        return max(0, self.daily_limit - self.calls_used())

    def reserve(self) -> None:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT calls_used FROM api_calls WHERE call_date = ?", (self.today,)
            ).fetchone()
            used = int(row[0]) if row else 0
            if self.daily_limit - used <= self.safety_margin:
                raise DailyBudgetExhausted(
                    f"Daily eBay budget safety margin reached: {used}/{self.daily_limit} calls used."
                )
            if row:
                connection.execute(
                    "UPDATE api_calls SET calls_used = ? WHERE call_date = ?", (used + 1, self.today)
                )
            else:
                connection.execute("INSERT INTO api_calls VALUES (?, 1)", (self.today,))
        logger.debug("eBay API call reserved; %s calls remain.", self.remaining())

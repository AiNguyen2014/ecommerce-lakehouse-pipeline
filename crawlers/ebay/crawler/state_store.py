from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional


class ItemStateStore:
    """Stores revisions and the last full detail payload for incremental crawls."""

    def __init__(self, database_path: str | Path) -> None:
        self.database_path = Path(database_path)
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS item_state (
                    marketplace TEXT NOT NULL,
                    item_id TEXT NOT NULL,
                    seller_item_revision TEXT,
                    last_crawled_at TEXT NOT NULL,
                    detail_json TEXT,
                    PRIMARY KEY (marketplace, item_id)
                )
                """
            )

    @contextmanager
    def _connect(self):
        connection = sqlite3.connect(str(self.database_path), timeout=30)
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def get(self, marketplace: str, item_id: str) -> Optional[dict[str, Any]]:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT seller_item_revision, last_crawled_at, detail_json FROM item_state "
                "WHERE marketplace = ? AND item_id = ?",
                (marketplace, item_id),
            ).fetchone()
        if not row:
            return None
        return {
            "seller_item_revision": row[0],
            "last_crawled_at": row[1],
            "detail": json.loads(row[2]) if row[2] else None,
        }

    def upsert(
        self, marketplace: str, item_id: str, seller_item_revision: Optional[str], detail: dict[str, Any]
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO item_state VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(marketplace, item_id) DO UPDATE SET
                    seller_item_revision = excluded.seller_item_revision,
                    last_crawled_at = excluded.last_crawled_at,
                    detail_json = excluded.detail_json
                """,
                (marketplace, item_id, seller_item_revision, now, json.dumps(detail, ensure_ascii=False)),
            )

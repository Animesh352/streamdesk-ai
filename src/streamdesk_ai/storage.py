from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from streamdesk_ai.config import settings
from streamdesk_ai.models import TriageResult


class TriageStore:
    def __init__(self, path: Path | None = None):
        self.path = path or settings.database_path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._init()

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path)

    def _init(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS triaged_tickets (
                    ticket_id TEXT PRIMARY KEY,
                    processed_at TEXT NOT NULL,
                    priority TEXT NOT NULL,
                    routed_team TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )

    def save(self, result: TriageResult) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO triaged_tickets
                (ticket_id, processed_at, priority, routed_team, payload)
                VALUES (?, ?, ?, ?, ?)
                """,
                (result.ticket_id, result.processed_at, result.priority, result.routed_team, result.model_dump_json()),
            )

    def list_recent(self, limit: int = 25) -> list[TriageResult]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT payload FROM triaged_tickets
                ORDER BY processed_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [TriageResult(**json.loads(row[0])) for row in rows]


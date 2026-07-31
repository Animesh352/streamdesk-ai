from dataclasses import dataclass
import os
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    raw_ticket_topic: str = os.getenv("RAW_TICKET_TOPIC", "tickets.raw")
    triaged_ticket_topic: str = os.getenv("TRIAGED_TICKET_TOPIC", "tickets.triaged")
    database_path: Path = Path(os.getenv("DATABASE_PATH", "state/streamdesk.db"))
    openai_api_key: str | None = os.getenv("OPENAI_API_KEY") or None
    openai_model: str = os.getenv("OPENAI_MODEL", "gpt-4o-mini")


settings = Settings()


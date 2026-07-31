from datetime import UTC, datetime
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, Field


Priority = Literal["low", "medium", "high", "urgent"]


class TicketCreate(BaseModel):
    title: str = Field(min_length=4, max_length=160)
    body: str = Field(min_length=10, max_length=4000)
    customer_tier: str = Field(default="standard", max_length=40)
    source: str = Field(default="api", max_length=40)
    product_area: str = Field(default="unknown", max_length=80)


class TicketEvent(TicketCreate):
    ticket_id: str
    created_at: str

    @classmethod
    def from_create(cls, ticket: TicketCreate) -> "TicketEvent":
        return cls(
            ticket_id=str(uuid4()),
            created_at=datetime.now(UTC).isoformat(),
            **ticket.model_dump(),
        )


class TriageResult(BaseModel):
    ticket_id: str
    title: str
    summary: str
    priority: Priority
    category: str
    routed_team: str
    recommended_action: str
    customer_response: str
    genai_provider: str
    processed_at: str

    @classmethod
    def create(
        cls,
        ticket: TicketEvent,
        summary: str,
        priority: Priority,
        category: str,
        routed_team: str,
        recommended_action: str,
        customer_response: str,
        genai_provider: str,
    ) -> "TriageResult":
        return cls(
            ticket_id=ticket.ticket_id,
            title=ticket.title,
            summary=summary,
            priority=priority,
            category=category,
            routed_team=routed_team,
            recommended_action=recommended_action,
            customer_response=customer_response,
            genai_provider=genai_provider,
            processed_at=datetime.now(UTC).isoformat(),
        )


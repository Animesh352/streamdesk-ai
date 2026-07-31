from __future__ import annotations

import json

from openai import OpenAI

from streamdesk_ai.config import settings
from streamdesk_ai.models import TicketEvent, TriageResult


class TriageAgent:
    def triage(self, ticket: TicketEvent) -> TriageResult:
        if settings.openai_api_key:
            try:
                return self._triage_with_openai(ticket)
            except Exception as exc:
                return self._fallback(ticket, provider=f"offline_fallback_after_openai_error: {type(exc).__name__}")
        return self._fallback(ticket, provider="offline_fallback")

    def _triage_with_openai(self, ticket: TicketEvent) -> TriageResult:
        client = OpenAI(api_key=settings.openai_api_key)
        response = client.chat.completions.create(
            model=settings.openai_model,
            temperature=0.2,
            response_format={"type": "json_object"},
            messages=[
                {
                    "role": "system",
                    "content": (
                        "You are an incident triage analyst. Return strict JSON with keys: "
                        "summary, priority, category, routed_team, recommended_action, customer_response. "
                        "priority must be one of low, medium, high, urgent."
                    ),
                },
                {
                    "role": "user",
                    "content": (
                        f"Title: {ticket.title}\n"
                        f"Body: {ticket.body}\n"
                        f"Customer tier: {ticket.customer_tier}\n"
                        f"Source: {ticket.source}\n"
                        f"Product area: {ticket.product_area}"
                    ),
                },
            ],
        )
        payload = json.loads(response.choices[0].message.content or "{}")
        return TriageResult.create(
            ticket=ticket,
            summary=str(payload["summary"]),
            priority=payload["priority"],
            category=str(payload["category"]),
            routed_team=str(payload["routed_team"]),
            recommended_action=str(payload["recommended_action"]),
            customer_response=str(payload["customer_response"]),
            genai_provider=f"openai:{settings.openai_model}",
        )

    def _fallback(self, ticket: TicketEvent, provider: str) -> TriageResult:
        text = f"{ticket.title} {ticket.body} {ticket.customer_tier} {ticket.product_area}".lower()
        urgent_terms = ["down", "outage", "cannot login", "payment", "checkout", "security", "breach", "enterprise"]
        high_terms = ["timeout", "failed", "error", "blocked", "latency", "slow"]

        if any(term in text for term in urgent_terms):
            priority = "urgent"
        elif any(term in text for term in high_terms):
            priority = "high"
        elif "question" in text or "how do i" in text:
            priority = "low"
        else:
            priority = "medium"

        if "payment" in text or "checkout" in text:
            category, team = "payments", "payments engineering"
        elif "login" in text or "auth" in text or "password" in text:
            category, team = "authentication", "identity platform"
        elif "slow" in text or "latency" in text or "timeout" in text:
            category, team = "performance", "platform reliability"
        elif "security" in text or "breach" in text:
            category, team = "security", "security operations"
        else:
            category, team = ticket.product_area, "support operations"

        return TriageResult.create(
            ticket=ticket,
            summary=f"{ticket.title}: {ticket.body[:180]}".strip(),
            priority=priority,
            category=category,
            routed_team=team,
            recommended_action=f"Route to {team}, confirm impact, and post a customer-facing update with next checkpoint.",
            customer_response="Thanks for the report. We are triaging this now and will share an update after the owning team confirms impact and next steps.",
            genai_provider=provider,
        )


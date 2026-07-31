from streamdesk_ai.agent import TriageAgent
from streamdesk_ai.models import TicketCreate, TicketEvent


def test_fallback_agent_routes_payment_incident():
    ticket = TicketEvent.from_create(
        TicketCreate(
            title="Checkout failures",
            body="Enterprise users say payment attempts are timing out.",
            customer_tier="enterprise",
            product_area="payments",
        )
    )
    result = TriageAgent().triage(ticket)
    assert result.priority == "urgent"
    assert result.category == "payments"
    assert result.routed_team == "payments engineering"


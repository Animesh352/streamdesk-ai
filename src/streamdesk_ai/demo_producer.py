from __future__ import annotations

from streamdesk_ai.kafka_bus import publish_raw_ticket
from streamdesk_ai.models import TicketCreate, TicketEvent


SAMPLES = [
    TicketCreate(
        title="Enterprise checkout failures after release",
        body="Multiple enterprise accounts report payment timeouts after the latest deployment. Customer success says renewals are affected.",
        customer_tier="enterprise",
        source="slack",
        product_area="payments",
    ),
    TicketCreate(
        title="Login errors for SSO customers",
        body="Several SSO users cannot login. They see an invalid redirect error after authenticating with their identity provider.",
        customer_tier="business",
        source="zendesk",
        product_area="authentication",
    ),
]


def main() -> None:
    for sample in SAMPLES:
        event = TicketEvent.from_create(sample)
        publish_raw_ticket(event)
        print(f"published {event.ticket_id}: {event.title}")


if __name__ == "__main__":
    main()


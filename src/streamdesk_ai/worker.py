from __future__ import annotations

import json
import time

from kafka.errors import KafkaError, NoBrokersAvailable

from streamdesk_ai.agent import TriageAgent
from streamdesk_ai.kafka_bus import publish_triaged_ticket, raw_ticket_events
from streamdesk_ai.storage import TriageStore


def run() -> None:
    agent = TriageAgent()
    store = TriageStore()
    print("StreamDesk worker started. Waiting for Kafka tickets...")

    while True:
        try:
            for ticket in raw_ticket_events():
                result = agent.triage(ticket)
                store.save(result)
                publish_triaged_ticket(result)
                print(json.dumps(result.model_dump()))
        except (KafkaError, NoBrokersAvailable) as exc:
            print(f"Kafka not ready yet: {exc}. Retrying in 5 seconds.")
            time.sleep(5)


if __name__ == "__main__":
    run()


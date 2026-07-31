from __future__ import annotations

import json
from typing import Iterable

from kafka import KafkaConsumer, KafkaProducer

from streamdesk_ai.config import settings
from streamdesk_ai.models import TicketEvent, TriageResult


def producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8"),
        retries=5,
    )


def publish_raw_ticket(ticket: TicketEvent) -> None:
    kafka = producer()
    kafka.send(settings.raw_ticket_topic, key=ticket.ticket_id, value=ticket.model_dump())
    kafka.flush()


def publish_triaged_ticket(result: TriageResult) -> None:
    kafka = producer()
    kafka.send(settings.triaged_ticket_topic, key=result.ticket_id, value=result.model_dump())
    kafka.flush()


def raw_ticket_events() -> Iterable[TicketEvent]:
    consumer = KafkaConsumer(
        settings.raw_ticket_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="streamdesk-ai-worker",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    for message in consumer:
        yield TicketEvent(**message.value)


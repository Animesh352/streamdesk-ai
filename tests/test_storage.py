from pathlib import Path

from streamdesk_ai.agent import TriageAgent
from streamdesk_ai.models import TicketCreate, TicketEvent
from streamdesk_ai.storage import TriageStore


def test_store_saves_and_lists_triage_results(tmp_path: Path):
    store = TriageStore(tmp_path / "streamdesk.db")
    ticket = TicketEvent.from_create(TicketCreate(title="Slow dashboard", body="Dashboard latency is high."))
    result = TriageAgent().triage(ticket)
    store.save(result)
    recent = store.list_recent()
    assert len(recent) == 1
    assert recent[0].ticket_id == ticket.ticket_id


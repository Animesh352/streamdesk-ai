# StreamDesk AI

StreamDesk AI triages incoming support tickets and incidents. A FastAPI service accepts each ticket and publishes it to Kafka (Redpanda). A separate worker uses an LLM to summarize it, set a priority, route it to a team and draft a next action, then saves the result for a live dashboard.

## What It Does

1. A user submits a support ticket or operational incident.
2. FastAPI publishes the raw ticket to Kafka-compatible Redpanda.
3. A worker consumes the Kafka event.
4. OpenAI GenAI summarizes the ticket, assigns priority, routes it to a team, and drafts the next action.
5. The result is saved in SQLite and shown in the dashboard.

## Design

- Kafka decouples intake from triage, so the API returns as soon as a ticket is queued and slow model calls never block submissions.
- If the OpenAI call fails, or no key is set, the worker falls back to keyword rules for priority and routing, so no ticket is dropped. The stored result records which path produced it.
- Results are stored in SQLite to keep the demo self-contained.
- Docker Compose runs Redpanda, the API and the worker with one command.

## Tests

```bash
make install
make test
```

The tests cover the fallback triage logic, the API health endpoint and storage. They do not call OpenAI or need Kafka running.

## Run It

```bash
git clone https://github.com/Animesh352/streamdesk-ai.git
cd streamdesk-ai
cp .env.example .env
```

Edit `.env` with your preferred editor and add your key.

Add your key:

```env
OPENAI_API_KEY=your_key_here
OPENAI_MODEL=gpt-4o-mini
```

Start the system:

```bash
docker compose up -d --build
```

Open:

```text
http://localhost:8000
```

## Useful Commands

```bash
docker compose ps
docker compose logs -f worker
curl http://localhost:8000/health
curl http://localhost:8000/tickets/triaged
docker compose down
```



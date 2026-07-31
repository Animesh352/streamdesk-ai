# StreamDesk AI

StreamDesk AI is a real-time incident triage app that makes Kafka and GenAI easy to demonstrate.

## What It Does

1. A user submits a support ticket or operational incident.
2. FastAPI publishes the raw ticket to Kafka-compatible Redpanda.
3. A worker consumes the Kafka event.
4. OpenAI GenAI summarizes the ticket, assigns priority, routes it to a team, and drafts the next action.
5. The result is saved in SQLite and shown in the dashboard.

## Why This Project Is Useful

- Kafka shows asynchronous event-driven design.
- GenAI is the core feature, not a side note.
- Docker Compose makes the repo easy for others to run.
- The use case is realistic for support, operations, incident response, and SaaS teams.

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



from __future__ import annotations

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from kafka.errors import KafkaError

from streamdesk_ai.config import settings
from streamdesk_ai.kafka_bus import publish_raw_ticket
from streamdesk_ai.models import TicketCreate, TicketEvent, TriageResult
from streamdesk_ai.storage import TriageStore


app = FastAPI(title="StreamDesk AI", version="0.1.0")
store = TriageStore()


@app.get("/", response_class=HTMLResponse)
def dashboard() -> str:
    return """
    <!doctype html>
    <html lang="en">
      <head>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <title>StreamDesk AI</title>
        <style>
          :root { --bg:#f5f6f8; --surface:#fff; --line:#d9e0e7; --text:#18232d; --muted:#5d6b78; --blue:#155eef; --green:#067647; --amber:#b54708; --red:#b42318; --violet:#6941c6; }
          * { box-sizing: border-box; }
          body { margin:0; font-family:Inter,ui-sans-serif,system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif; background:var(--bg); color:var(--text); }
          main { max-width:1180px; margin:0 auto; padding:24px 16px 40px; }
          header { display:flex; justify-content:space-between; gap:18px; margin-bottom:18px; align-items:flex-start; }
          h1 { margin:0; font-size:30px; letter-spacing:0; line-height:1.15; }
          h2 { margin:0 0 14px; font-size:16px; letter-spacing:0; }
          h3 { margin:6px 0 8px; font-size:17px; letter-spacing:0; }
          p { color:var(--muted); line-height:1.5; margin:0; }
          button { border:0; border-radius:6px; padding:10px 13px; font:inherit; font-weight:700; cursor:pointer; }
          button.primary { background:var(--blue); color:white; }
          button.secondary, .filter, .sample-button { background:#eef2f6; color:#283745; border:1px solid var(--line); }
          button:disabled { cursor:wait; opacity:.65; }
          section, .kpi { background:var(--surface); border:1px solid var(--line); border-radius:8px; padding:16px; }
          .layout { display:grid; grid-template-columns:minmax(310px,420px) minmax(0,1fr); gap:18px; align-items:start; }
          .stack { display:grid; gap:14px; }
          .kpis { display:grid; grid-template-columns:repeat(4,minmax(0,1fr)); gap:10px; margin-bottom:18px; }
          .kpi { padding:13px; }
          .kpi span { display:block; color:var(--muted); font-size:12px; margin-bottom:6px; }
          .kpi strong { font-size:22px; }
          form { display:grid; gap:12px; }
          .row { display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:10px; }
          label { display:grid; gap:6px; font-size:13px; font-weight:700; color:#34434d; }
          input, textarea, select { width:100%; border:1px solid #c6d0da; border-radius:6px; padding:10px; font:inherit; background:white; color:var(--text); }
          textarea { min-height:134px; resize:vertical; }
          .actions, .health, .filters, .meta { display:flex; gap:8px; flex-wrap:wrap; align-items:center; }
          .toolbar, .ticket-top { display:flex; justify-content:space-between; gap:12px; align-items:flex-start; }
          .sample-button { text-align:left; margin-bottom:8px; width:100%; }
          .filter { padding:7px 10px; }
          .filter.active { background:#dbeafe; border-color:#93c5fd; color:#174ea6; }
          .status-line { min-height:46px; border:1px solid var(--line); border-radius:8px; padding:12px; background:#fbfcfd; color:var(--muted); font-size:14px; }
          .pill { display:inline-flex; align-items:center; gap:6px; border:1px solid var(--line); border-radius:999px; background:white; padding:7px 10px; color:#33424f; font-size:13px; white-space:nowrap; }
          .dot { width:8px; height:8px; border-radius:50%; background:var(--green); }
          .ticket { display:grid; gap:8px; border-top:1px solid #e6eaee; padding:16px 0; }
          .ticket:first-child { border-top:0; padding-top:0; }
          .badge { border-radius:999px; padding:5px 9px; font-size:12px; font-weight:800; white-space:nowrap; }
          .urgent { color:var(--red); background:#fee4e2; }
          .high { color:var(--amber); background:#fef0c7; }
          .medium { color:var(--blue); background:#dbeafe; }
          .low { color:var(--green); background:#dcfae6; }
          .field-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:10px; }
          .field { border-left:3px solid #b8c4cf; padding-left:10px; min-width:0; }
          .field strong { display:block; font-size:12px; color:#42515f; margin-bottom:4px; }
          .meta { justify-content:space-between; color:var(--muted); font-size:12px; }
          .empty { border:1px dashed #b8c4cf; border-radius:8px; padding:24px; text-align:center; }
          .provider-openai { color:var(--violet); font-weight:800; }
          .provider-fallback { color:var(--amber); font-weight:800; }
          @media (max-width:900px) { header,.toolbar { display:grid; } .layout,.kpis,.row,.field-grid { grid-template-columns:1fr; } }
        </style>
      </head>
      <body>
        <main>
          <header>
            <div><h1>StreamDesk AI</h1><p>Incident intake and triage queue</p></div>
            <div class="health" id="health"><span class="pill"><span class="dot"></span>Loading services</span></div>
          </header>
          <div class="kpis">
            <div class="kpi"><span>Total processed</span><strong id="total-count">0</strong></div>
            <div class="kpi"><span>Urgent</span><strong id="urgent-count">0</strong></div>
            <div class="kpi"><span>OpenAI triaged</span><strong id="openai-count">0</strong></div>
            <div class="kpi"><span>Latest route</span><strong id="latest-route">None</strong></div>
          </div>
          <div class="layout">
            <div class="stack">
              <section>
                <h2>New Ticket</h2>
                <form id="ticket-form">
                  <label>Title<input name="title" value="Checkout failures for enterprise customers"></label>
                  <label>Incident details<textarea name="body">Several enterprise customers report payment attempts timing out after the latest release. Revenue-impacting and customer success is asking for an update.</textarea></label>
                  <div class="row">
                    <label>Customer tier<select name="customer_tier"><option selected>enterprise</option><option>business</option><option>standard</option></select></label>
                    <label>Source<select name="source"><option selected>slack</option><option>zendesk</option><option>email</option><option>api</option></select></label>
                    <label>Product area<input name="product_area" value="payments"></label>
                  </div>
                  <div class="actions">
                    <button class="primary" id="submit-button" type="submit">Publish To Kafka</button>
                    <button class="secondary" id="refresh-button" type="button">Refresh Queue</button>
                  </div>
                </form>
              </section>
              <section>
                <h2>Sample Incidents</h2>
                <button class="sample-button" type="button" data-sample="payments">Payment outage affecting enterprise renewals</button>
                <button class="sample-button" type="button" data-sample="security">Suspicious admin account activity</button>
                <button class="sample-button" type="button" data-sample="performance">Dashboard latency during business hours</button>
              </section>
              <div class="status-line" id="status">Ready for intake.</div>
            </div>
            <section>
              <div class="toolbar">
                <h2>Triaged Queue</h2>
                <div class="filters">
                  <button class="filter active" type="button" data-filter="all">All</button>
                  <button class="filter" type="button" data-filter="urgent">Urgent</button>
                  <button class="filter" type="button" data-filter="high">High</button>
                  <button class="filter" type="button" data-filter="openai">OpenAI</button>
                </div>
              </div>
              <div id="tickets"></div>
            </section>
          </div>
        </main>
        <script>
          const form = document.querySelector("#ticket-form");
          const status = document.querySelector("#status");
          const tickets = document.querySelector("#tickets");
          const health = document.querySelector("#health");
          const submitButton = document.querySelector("#submit-button");
          const refreshButton = document.querySelector("#refresh-button");
          const filters = document.querySelectorAll(".filter");
          const samples = {
            payments: { title:"Checkout failures for enterprise customers", body:"Several enterprise customers report payment attempts timing out after the latest release. Revenue-impacting and customer success is asking for an update.", customer_tier:"enterprise", source:"slack", product_area:"payments" },
            security: { title:"Security alert for admin accounts", body:"Two enterprise admins reported suspicious password reset emails and failed login attempts within the last hour. Security team needs immediate triage and customer messaging.", customer_tier:"enterprise", source:"zendesk", product_area:"security" },
            performance: { title:"Dashboard latency during business hours", body:"Customers report the analytics dashboard takes more than 20 seconds to load during peak usage. Support has received multiple tickets this morning.", customer_tier:"business", source:"email", product_area:"analytics" }
          };
          let currentFilter = "all";
          let latestTickets = [];
          function escapeHTML(value) { return String(value).replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;").replaceAll('"',"&quot;").replaceAll("'","&#039;"); }
          function formatTime(value) { const date = new Date(value); return Number.isNaN(date.getTime()) ? value : date.toLocaleString([], { dateStyle:"medium", timeStyle:"short" }); }
          function providerClass(provider) { return provider.startsWith("openai:") ? "provider-openai" : "provider-fallback"; }
          function updateKpis(data) {
            document.querySelector("#total-count").textContent = data.length;
            document.querySelector("#urgent-count").textContent = data.filter(ticket => ticket.priority === "urgent").length;
            document.querySelector("#openai-count").textContent = data.filter(ticket => ticket.genai_provider.startsWith("openai:")).length;
            document.querySelector("#latest-route").textContent = data[0]?.routed_team || "None";
          }
          function visibleTickets() {
            if (currentFilter === "openai") return latestTickets.filter(ticket => ticket.genai_provider.startsWith("openai:"));
            if (currentFilter === "all") return latestTickets;
            return latestTickets.filter(ticket => ticket.priority === currentFilter);
          }
          function renderTickets() {
            const data = visibleTickets();
            tickets.innerHTML = data.map(ticket => `
              <article class="ticket">
                <div class="ticket-top"><div><span class="badge ${escapeHTML(ticket.priority)}">${escapeHTML(ticket.priority.toUpperCase())}</span><h3>${escapeHTML(ticket.title)}</h3></div><span class="pill">${escapeHTML(ticket.routed_team)}</span></div>
                <p>${escapeHTML(ticket.summary)}</p>
                <div class="field-grid">
                  <div class="field"><strong>Recommended action</strong><p>${escapeHTML(ticket.recommended_action)}</p></div>
                  <div class="field"><strong>Customer response</strong><p>${escapeHTML(ticket.customer_response)}</p></div>
                </div>
                <div class="meta"><span>Category: ${escapeHTML(ticket.category)}</span><span>GenAI: <span class="${providerClass(ticket.genai_provider)}">${escapeHTML(ticket.genai_provider)}</span></span><span>${escapeHTML(formatTime(ticket.processed_at))}</span></div>
              </article>
            `).join("") || `<div class="empty"><strong>No tickets match this view.</strong><p>Submit a ticket or choose a different filter.</p></div>`;
          }
          async function loadHealth() {
            const response = await fetch("/health");
            const data = await response.json();
            health.innerHTML = `<span class="pill"><span class="dot"></span>${escapeHTML(data.status)}</span><span class="pill">Kafka ${escapeHTML(data.raw_ticket_topic)}</span><span class="pill">GenAI ${escapeHTML(data.genai_provider)}</span>`;
          }
          async function loadTickets() {
            const response = await fetch("/tickets/triaged");
            latestTickets = await response.json();
            updateKpis(latestTickets);
            renderTickets();
          }
          form.addEventListener("submit", async (event) => {
            event.preventDefault();
            submitButton.disabled = true;
            status.textContent = "Publishing ticket to Kafka...";
            const payload = Object.fromEntries(new FormData(form).entries());
            const response = await fetch("/tickets", { method:"POST", headers:{ "Content-Type":"application/json" }, body:JSON.stringify(payload) });
            const data = await response.json();
            status.textContent = response.ok ? `Published ${data.ticket_id}. Waiting for worker triage.` : JSON.stringify(data);
            submitButton.disabled = false;
            setTimeout(async () => { await loadTickets(); status.textContent = "Queue refreshed."; }, 2500);
          });
          refreshButton.addEventListener("click", loadTickets);
          filters.forEach(button => button.addEventListener("click", () => { currentFilter = button.dataset.filter; filters.forEach(item => item.classList.toggle("active", item === button)); renderTickets(); }));
          document.querySelectorAll("[data-sample]").forEach(button => button.addEventListener("click", () => { const sample = samples[button.dataset.sample]; for (const [key, value] of Object.entries(sample)) form.elements[key].value = value; status.textContent = "Sample loaded."; }));
          loadHealth();
          loadTickets();
          setInterval(loadTickets, 5000);
        </script>
      </body>
    </html>
    """


@app.get("/health")
def health() -> dict[str, object]:
    return {
        "status": "ok",
        "kafka_bootstrap_servers": settings.kafka_bootstrap_servers,
        "raw_ticket_topic": settings.raw_ticket_topic,
        "triaged_ticket_topic": settings.triaged_ticket_topic,
        "genai_enabled": bool(settings.openai_api_key),
        "genai_provider": f"openai:{settings.openai_model}" if settings.openai_api_key else "offline_fallback",
    }


@app.post("/tickets")
def create_ticket(ticket: TicketCreate) -> dict[str, str]:
    event = TicketEvent.from_create(ticket)
    try:
        publish_raw_ticket(event)
    except KafkaError as exc:
        raise HTTPException(status_code=503, detail=f"Kafka is not reachable: {exc}") from exc
    return {"ticket_id": event.ticket_id, "status": "published_to_kafka"}


@app.get("/tickets/triaged", response_model=list[TriageResult])
def triaged_tickets(limit: int = 25) -> list[TriageResult]:
    return store.list_recent(limit=limit)


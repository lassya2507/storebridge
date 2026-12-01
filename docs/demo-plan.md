# Demo plan

What a viewer sees when StoreBridge runs. Status (2026-12-01): 1 is built and runs with one command
(README, "Run the demo"); 2 to 5 are not built yet.

1. **Store dashboard** (React + TypeScript, live over SignalR; built, ADR 016): each cooler's
   temperature against its 5 °C limit, alerts appearing as they fire, sales per half hour, and a
   data-health panel (files read, rows quarantined and why, how fresh each feed is, events waiting
   to be sent).
2. **"Break it" panel**: buttons that inject a real fault into the running demo, so the viewer
   watches the system recover:
   - drop a half-written POS file;
   - rename a column;
   - cut the agent's network: events queue, then drain;
   - kill the agent mid-send: on restart nothing is lost or doubled;
   - make the scheduling API rate-limit, or expire its token.

   The counters on the dashboard move as each happens. Every one of these faults already runs,
   unattended, in the real run (`tools/run_agent.py`); the panel would let a viewer set one off.
   Not built: a page that can stop containers needs something with access to Docker, a decision
   still to make.
3. **Cloud API with interactive docs** (OpenAPI): alerts, readings and quarantine per store, and a
   request for another store's data refused.
4. **Evals page**: alert precision, recall and time to detect against the simulator's labels, on
   held-out seeds.
5. **If time allows**: hosted on Azure, and the Store Ops Agent ("why did cooler 1 alarm at noon?").

**How it is shown**: one command (`docker compose up`) starts everything locally; a recorded
walkthrough is the backup.

**Safety**: the break-it buttons act on the simulator and the demo containers only. If the demo is
ever hosted, they sit behind sign-in.

# 019 — Azure: Event Hubs Standard in North Central US, made from a template each session

- **Date:** 2026-12-03
- **Status:** accepted

## Context

The agent sends to Kafka (ADR 011) and the cloud reads it (ADR 013). In Azure, Event Hubs has a Kafka
endpoint, so the same client code can reach it with different settings. The subscription is a student
one with a small credit, and its policy allows five regions: Canada Central, North Central US,
Belgium Central, Denmark East and Norway East. Azure bills a namespace by the hour whether it is used
or not.

## Decision

1. **Region: North Central US**, the nearest allowed region to where the agent runs for now (a laptop
   in the eastern US). The template takes the region as a parameter.
2. **Tier: Standard, one throughput unit, auto-inflate off.** One unit takes in 1 MB/s or 1,000
   events/s; with auto-inflate off the bill never grows by itself.
3. **Made from a template** (`infra/main.bicep`, Bicep) at the start of a session and deleted with
   its resource group at the end, the Log Analytics workspace first and for good (ADR 020). One
   resource group, `rg-storebridge`, holds everything; a budget
   alert ($10 a month) is the tripwire if a delete is forgotten. Two event hubs (Kafka topics):
   `store-events` and `store-events-replay` (the real run's run 5), three partitions, a day's retention.
4. **One key per role, one right each**, on the namespace: `edge-agent` can only send, `cloud-service`
   can only read. `az` writes them into `.env.azure` (git-ignored, readable by its owner only), with
   Application Insights' connection string (ADR 020); the template never outputs them, since a
   deployment's outputs stay in its history. From the repo root:

   ```
   (umask 077 && ns=$(az deployment sub show --name storebridge --query properties.outputs.namespace.value -o tsv) && ai=$(az deployment sub show --name storebridge --query properties.outputs.traces.value -o tsv) && a=$(az eventhubs namespace authorization-rule keys list -g rg-storebridge --namespace-name "$ns" --name edge-agent --query primaryConnectionString -o tsv) && c=$(az eventhubs namespace authorization-rule keys list -g rg-storebridge --namespace-name "$ns" --name cloud-service --query primaryConnectionString -o tsv) && t=$(az resource show -g rg-storebridge -n "$ai" --resource-type Microsoft.Insights/components --query properties.ConnectionString -o tsv) && test -n "$a" && test -n "$c" && test -n "$t" && printf 'EVENTHUBS_NAMESPACE=%s\nEVENTHUBS_AGENT_CONNECTION=%s\nEVENTHUBS_CLOUD_CONNECTION=%s\nAPPLICATIONINSIGHTS_CONNECTION_STRING=%s\n' "$ns" "$a" "$c" "$t" > .env.azure) && cut -d= -f1 .env.azure
   ```

   A new namespace has new keys, so this runs again after each session's create.
5. **Microsoft's client settings for Event Hubs, on every broker**: keep-alives on and metadata
   refreshed every 180 s (Azure closes a connection idle for 240 s), the consumer's session timeout
   30 s. The broker is told the agent's own ack timeout (`AckTimeoutSeconds`), so there is one wait,
   not two; 60 s for Event Hubs (it needs over 20 s), 30 s locally as before.
6. **The real run against Event Hubs**: `tools/run_agent.py "$PWD" --event-hubs .env.azure` runs every
   run but run 3, which stops and pauses its broker. Both event hubs must be new (delete them and deploy
   again). Two things differ from a local broker, both found by running it:
   - Kafka 4.4's Java consumer reads nothing from Event Hubs: Event Hubs closes the connection it opens
     to fetch. Kafka's admin tools (offsets) work. So the run reads back from the cloud's store instead:
     every offset of every partition stored once, and each event equal to the outbox's.
   - Event Hubs keeps a Kafka consumer group's committed offsets but does not list the group, so Kafka's
     tools cannot show them. Run 4c shows them instead: restarted with the same group, the cloud must
     be given nothing to read for 20 s. A new group was given all 12,217 messages in under 20 s.

## Alternatives considered

- **A European region**, near the simulated UK stores: right for a real UK customer (data residency),
  and one parameter away. Not for now: the agent runs in the US, and UK South is not allowed here.
- **Basic tier** ($0.015/hour): no Kafka endpoint. **Premium** ($1.233/hour per processing unit, about
  41 times Standard): isolation and long retention we do not need. **Kafka on a VM**: ours to patch.
- **Portal clicks**: not repeatable, and nothing in the repo shows what exists. **A script of `az`
  commands**: a half-failed rerun leaves a mess; a template describes the end state. **Terraform**:
  another tool for an Azure-only project.
- **Sign-in with Microsoft Entra ID instead of keys**: no shared secret, an identity per store that
  can be revoked. Needs a token callback in both clients and an identity per store; later.
- **An IP allow-list**: a laptop's and a store's address change; private networking comes with it later.

## Why (the short version)

Event Hubs speaks Kafka, so nothing in the code changes but settings, and Standard is the cheapest
tier that does. A template makes the same setup in one command, so deleting everything at the end of
a session costs nothing but a minute the next time.

## Real-life example

A bank gives each branch a key to the night safe's deposit slot: the branch can put money in and never
take any out. The `edge-agent` key works the same way.

## Consequences

**Prices** (Azure Retail Prices API, North Central US, checked 2026-12-02): Standard throughput unit
$0.03/hour, ingress $0.028 per million events; the API also lists a "Standard Kafka Endpoint" meter at
$0.09/hour, which the pricing page does not show. What the two sessions cost (Cost Management's query
API, actual cost by meter, read 2026-12-03 at 13:58 EST and again that night, before 23:10, with the same result):
$0.06 for 2 throughput-unit hours, $0.0024 for 85,555 ingress events, $0 for messaging operations,
and no Kafka endpoint meter billed: $0.06 in all.

**Measured** (2026-12-03, from a laptop in the eastern US):

- `az deployment sub create`: the first create took 4 min 57 s; making the two event hubs again, 8.2 s.
- `run_agent.py "$PWD" --event-hubs .env.azure` (01:36–01:41 EST): 38/38. Every one of the 12,217
  messages was stored once, each equal to the outbox's event; all are on partition 0, because the
  message key is the store and there is one store. The 3,000,060-character line arrived whole in 31
  parts. Killed mid-batch, the cloud read 500 messages again and caught up 44.3 s after its restart;
  restarted again with the same group (run 4c), it was given its partitions after 4.7 s and nothing
  to read for 20 s. Run 5's alerts came 29.4 s and 46.5 s into a 60.1 s replay.
- Again with tracing (ADR 020), on event hubs made new (02:40–02:47 EST): 42/42, the same 12,217
  messages, 500 read again after the kill, run 4c given its partitions after 5.5 s; run 5's alerts
  at 29.7 s and 46.8 s of 60.2 s.
- The same script locally (01:00–01:05 EST, 44/44): caught up 33.5 s after the restart; run 5's
  alerts at 28.5 s and 45.4 s.
- What run 4c watches, tried by hand (00:59–01:00 EST: the real cloud service on an empty database,
  for 20 s after it was given its partitions): with the real run's group, nothing stored; with a group
  never used, all 12,217, each batch logged. A group that had lost its offsets would fail run 4c.

**Known limits:** every store would share the `edge-agent` key, and the message key names the store,
so a stolen key could send events as any store; per-store identity (Entra ID) fixes that. The namespace
also has Azure's default all-rights key, never fetched. Run 3 (the broker stopped and paused) runs only
locally; a link cut between a store and Azure is not yet tested.

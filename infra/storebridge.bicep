// What goes in the resource group (ADR 019): Event Hubs, reached by Kafka clients on port 9093.
param location string

@description('Unique across Azure, and the same each time for this subscription and group, so the address in .env.azure stays right.')
param namespaceName string = 'storebridge-${uniqueString(subscription().id, resourceGroup().name)}'

// Standard: the cheapest tier with Kafka's endpoint (Basic has none). One throughput unit takes in
// 1 MB/s or 1,000 events/s; auto-inflate off, so the bill never grows by itself.
resource namespace 'Microsoft.EventHub/namespaces@2026-01-01' = {
  name: namespaceName
  location: location
  sku: { name: 'Standard', tier: 'Standard', capacity: 1 }
  properties: {
    isAutoInflateEnabled: false
    minimumTlsVersion: '1.2'
    publicNetworkAccess: 'Enabled' // a store reaches it outward over the internet; nothing ever calls into the store
    disableLocalAuth: false // Kafka clients sign in with the keys below (ADR 019: Entra ID per store later)
  }
}

// A Kafka topic is an event hub. Three partitions, as locally: a store's events share one key, so
// one partition, in order. A day's retention: the cloud reads within seconds; the outbox at the
// store is what keeps events through an outage, not the hub.
var hub = { partitionCount: 3, retentionDescription: { cleanupPolicy: 'Delete', retentionTimeInHours: 24 } }

resource events 'Microsoft.EventHub/namespaces/eventhubs@2026-01-01' = {
  parent: namespace
  name: 'store-events'
  properties: hub
}

// The real run's day replayed over time (run 5) reads from a topic of its own.
resource replay 'Microsoft.EventHub/namespaces/eventhubs@2026-01-01' = {
  parent: namespace
  name: 'store-events-replay'
  properties: hub
}

// One key per role, each with one right: a store's key can send and never read another store's
// events; the cloud's can read and never send. Fetched by `az` into .env.azure, never output here
// (a deployment's outputs are kept in its history).
resource agentKey 'Microsoft.EventHub/namespaces/authorizationRules@2026-01-01' = {
  parent: namespace
  name: 'edge-agent'
  properties: { rights: ['Send'] }
}

resource cloudKey 'Microsoft.EventHub/namespaces/authorizationRules@2026-01-01' = {
  parent: namespace
  name: 'cloud-service'
  properties: { rights: ['Listen'] }
}

// Where the traces go (ADR 020): Application Insights keeps them in a Log Analytics workspace. The
// first 5 GB a month is free; a hard daily cap of 0.1 GB means nothing can ever cost more, even a bug
// that traces in a loop: past the cap, Azure drops what arrives until the next day.
resource workspace 'Microsoft.OperationalInsights/workspaces@2025-07-01' = {
  name: 'log-${namespaceName}'
  location: location
  properties: {
    sku: { name: 'PerGB2018' }
    retentionInDays: 30
    workspaceCapping: { dailyQuotaGb: json('0.1') }
  }
}

// Its connection string can only send telemetry, not read it; fetched by `az` into .env.azure,
// never output here, like the keys above.
resource traces 'Microsoft.Insights/components@2020-02-02' = {
  name: 'appi-${namespaceName}'
  location: location
  kind: 'other'
  properties: {
    Application_Type: 'other'
    WorkspaceResourceId: workspace.id
    IngestionMode: 'LogAnalytics'
    RetentionInDays: 30
  }
}

output namespace string = namespace.name
output bootstrapServers string = '${namespace.name}.servicebus.windows.net:9093'
output traces string = traces.name

// StoreBridge in Azure (ADR 019): one resource group holding everything, made at the start of a
// session and deleted at its end (the Log Analytics workspace for good, then `az group delete`; the
// command is in CLAUDE.md), so nothing bills between sessions and no span outlives one (ADR 020).
// Preview, creating nothing:  az deployment sub what-if --location northcentralus --template-file infra/main.bicep
// Create, or bring in line:   az deployment sub create --name storebridge --location northcentralus --template-file infra/main.bicep
targetScope = 'subscription'

@description('Where everything runs: the nearest region the subscription\'s policy allows (ADR 019).')
param location string = 'northcentralus'

@description('Deleting this group deletes everything in it.')
param resourceGroupName string = 'rg-storebridge'

resource group 'Microsoft.Resources/resourceGroups@2025-04-01' = {
  name: resourceGroupName
  location: location
  tags: { project: 'storebridge' }
}

module storebridge 'storebridge.bicep' = {
  name: 'storebridge'
  scope: group
  params: { location: location }
}

output resourceGroup string = group.name
output namespace string = storebridge.outputs.namespace
output bootstrapServers string = storebridge.outputs.bootstrapServers
output traces string = storebridge.outputs.traces

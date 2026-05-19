// main.bicep — Copilot Telemetry & RL Platform
// Provisions: EventHubs, Databricks, ADLS Gen2, AKS, Redis, PostgreSQL

targetScope = 'resourceGroup'

@description('Environment name (dev, staging, prod)')
@allowed(['dev', 'staging', 'prod'])
param environment string = 'dev'

@description('Azure region for all resources')
param location string = resourceGroup().location

@description('Project prefix for resource naming')
param projectPrefix string = 'copilot-tlm'

@description('AKS node count')
param aksNodeCount int = 3

@description('AKS VM size')
param aksVmSize string = 'Standard_D4s_v3'

@description('EventHubs throughput units')
param eventhubThroughputUnits int = 5

@description('Databricks managed resource group name')
param databricksManagedRg string = 'rg-${projectPrefix}-databricks-managed-${environment}'

var tags = {
  project: 'copilot-telemetry-rl-platform'
  environment: environment
  managedBy: 'bicep'
  owner: 'data-engineering'
}

// ──────────────────────────────────────────────────────────────
// ADLS Gen2 Storage Account — Medallion Lakehouse
// ──────────────────────────────────────────────────────────────
module storage 'modules/storage.bicep' = {
  name: 'storage-deployment'
  params: {
    location: location
    projectPrefix: projectPrefix
    environment: environment
    tags: tags
  }
}

// ──────────────────────────────────────────────────────────────
// Azure EventHubs Namespace — Telemetry Ingestion
// ──────────────────────────────────────────────────────────────
module eventhub 'modules/eventhub.bicep' = {
  name: 'eventhub-deployment'
  params: {
    location: location
    projectPrefix: projectPrefix
    environment: environment
    throughputUnits: eventhubThroughputUnits
    tags: tags
  }
}

// ──────────────────────────────────────────────────────────────
// Azure Databricks Workspace — Structured Streaming
// ──────────────────────────────────────────────────────────────
module databricks 'modules/databricks.bicep' = {
  name: 'databricks-deployment'
  params: {
    location: location
    projectPrefix: projectPrefix
    environment: environment
    managedResourceGroupName: databricksManagedRg
    tags: tags
  }
}

// ──────────────────────────────────────────────────────────────
// AKS Cluster — Feature Server, OTel Collector, Producers
// ──────────────────────────────────────────────────────────────
module aks 'modules/aks.bicep' = {
  name: 'aks-deployment'
  params: {
    location: location
    projectPrefix: projectPrefix
    environment: environment
    nodeCount: aksNodeCount
    vmSize: aksVmSize
    tags: tags
  }
}

// ──────────────────────────────────────────────────────────────
// Azure Cache for Redis — Feast Online Store
// ──────────────────────────────────────────────────────────────
resource redisCache 'Microsoft.Cache/redis@2023-04-01' = {
  name: '${projectPrefix}-redis-${environment}'
  location: location
  tags: tags
  properties: {
    sku: {
      name: environment == 'prod' ? 'Premium' : 'Standard'
      family: environment == 'prod' ? 'P' : 'C'
      capacity: environment == 'prod' ? 1 : 1
    }
    enableNonSslPort: false
    minimumTlsVersion: '1.2'
    redisConfiguration: {
      maxmemoryPolicy: 'allkeys-lru'
    }
  }
}

// ──────────────────────────────────────────────────────────────
// Azure Database for PostgreSQL Flexible — pgvector
// ──────────────────────────────────────────────────────────────
resource postgresServer 'Microsoft.DBforPostgreSQL/flexibleServers@2023-03-01-preview' = {
  name: '${projectPrefix}-pg-${environment}'
  location: location
  tags: tags
  sku: {
    name: environment == 'prod' ? 'Standard_D4s_v3' : 'Standard_B2s'
    tier: environment == 'prod' ? 'GeneralPurpose' : 'Burstable'
  }
  properties: {
    version: '15'
    administratorLogin: 'pgadmin'
    administratorLoginPassword: 'REPLACE_WITH_KEY_VAULT_REF'
    storage: {
      storageSizeGB: environment == 'prod' ? 256 : 32
    }
    backup: {
      backupRetentionDays: environment == 'prod' ? 35 : 7
      geoRedundantBackup: environment == 'prod' ? 'Enabled' : 'Disabled'
    }
    highAvailability: {
      mode: environment == 'prod' ? 'ZoneRedundant' : 'Disabled'
    }
  }
}

// pgvector extension enablement
resource pgvectorExtension 'Microsoft.DBforPostgreSQL/flexibleServers/configurations@2023-03-01-preview' = {
  parent: postgresServer
  name: 'azure.extensions'
  properties: {
    value: 'vector'
    source: 'user-override'
  }
}

// ──────────────────────────────────────────────────────────────
// Outputs
// ──────────────────────────────────────────────────────────────
output storageAccountName string = storage.outputs.storageAccountName
output eventhubNamespaceName string = eventhub.outputs.namespaceName
output eventhubConnectionString string = eventhub.outputs.connectionString
output databricksWorkspaceUrl string = databricks.outputs.workspaceUrl
output aksClusterName string = aks.outputs.clusterName
output redisHostname string = redisCache.properties.hostName
output postgresServerFqdn string = postgresServer.properties.fullyQualifiedDomainName

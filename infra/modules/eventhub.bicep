// modules/eventhub.bicep — Azure EventHubs Namespace + Hubs

param location string
param projectPrefix string
param environment string
param throughputUnits int
param tags object

var namespaceName = '${projectPrefix}-ehns-${environment}'

resource eventHubNamespace 'Microsoft.EventHub/namespaces@2023-01-01-preview' = {
  name: namespaceName
  location: location
  tags: tags
  sku: {
    name: 'Standard'
    tier: 'Standard'
    capacity: throughputUnits
  }
  properties: {
    isAutoInflateEnabled: true
    maximumThroughputUnits: 20
    kafkaEnabled: true          // Kafka-compatible surface for existing Kafka producers
    minimumTlsVersion: '1.2'
    publicNetworkAccess: 'Enabled'
  }
}

// Hub 1: Raw user interaction telemetry (clicks, prompts, responses)
resource telemetryHub 'Microsoft.EventHub/namespaces/eventhubs@2023-01-01-preview' = {
  parent: eventHubNamespace
  name: 'copilot-telemetry'
  properties: {
    messageRetentionInDays: 7
    partitionCount: 32         // 32 partitions → ~10M events/day throughput
    captureDescription: {
      enabled: true
      encoding: 'Avro'
      intervalInSeconds: 300
      sizeLimitInBytes: 314572800
      destination: {
        name: 'EventHubArchive.AzureBlockBlob'
        properties: {
          storageAccountResourceId: '/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.Storage/storageAccounts/${projectPrefix}adls${environment}'
          blobContainer: 'eventhub-archive'
          archiveNameFormat: '{Namespace}/{EventHub}/{PartitionId}/{Year}/{Month}/{Day}/{Hour}/{Minute}/{Second}'
        }
      }
    }
  }
}

// Hub 2: Model feedback signals (thumbs up/down, corrections, ratings)
resource feedbackHub 'Microsoft.EventHub/namespaces/eventhubs@2023-01-01-preview' = {
  parent: eventHubNamespace
  name: 'copilot-feedback'
  properties: {
    messageRetentionInDays: 30   // Longer retention — critical for RL training
    partitionCount: 16
  }
}

// Hub 3: System anomaly signals from OpenTelemetry collector
resource anomalyHub 'Microsoft.EventHub/namespaces/eventhubs@2023-01-01-preview' = {
  parent: eventHubNamespace
  name: 'pipeline-anomalies'
  properties: {
    messageRetentionInDays: 14
    partitionCount: 8
  }
}

// Consumer group for Databricks Structured Streaming
resource databricksConsumerGroup 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2023-01-01-preview' = {
  parent: telemetryHub
  name: 'databricks-streaming-cg'
}

resource feedbackConsumerGroup 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2023-01-01-preview' = {
  parent: feedbackHub
  name: 'rl-pipeline-cg'
}

// Authorization rule for producers (send-only)
resource producerAuthRule 'Microsoft.EventHub/namespaces/authorizationRules@2023-01-01-preview' = {
  parent: eventHubNamespace
  name: 'telemetry-producer'
  properties: {
    rights: ['Send']
  }
}

// Authorization rule for Databricks consumer (listen + manage checkpoints)
resource consumerAuthRule 'Microsoft.EventHub/namespaces/authorizationRules@2023-01-01-preview' = {
  parent: eventHubNamespace
  name: 'databricks-consumer'
  properties: {
    rights: ['Listen', 'Send', 'Manage']
  }
}

output namespaceName string = eventHubNamespace.name
output telemetryHubName string = telemetryHub.name
output feedbackHubName string = feedbackHub.name
output connectionString string = eventHubNamespace.listKeys('RootManageSharedAccessKey').primaryConnectionString
output producerConnectionString string = eventHubNamespace.listKeys('telemetry-producer').primaryConnectionString

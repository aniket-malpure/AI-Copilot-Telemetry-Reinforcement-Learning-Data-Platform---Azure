// modules/aks.bicep — Azure Kubernetes Service Cluster

param location string
param projectPrefix string
param environment string
param nodeCount int
param vmSize string
param tags object

var clusterName = '${projectPrefix}-aks-${environment}'
var logAnalyticsWorkspaceName = '${projectPrefix}-law-${environment}'

resource logAnalyticsWorkspace 'Microsoft.OperationalInsights/workspaces@2022-10-01' = {
  name: logAnalyticsWorkspaceName
  location: location
  tags: tags
  properties: {
    sku: { name: 'PerGB2018' }
    retentionInDays: environment == 'prod' ? 90 : 30
  }
}

resource aksCluster 'Microsoft.ContainerService/managedClusters@2023-07-01' = {
  name: clusterName
  location: location
  tags: tags
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    kubernetesVersion: '1.28.3'
    dnsPrefix: '${projectPrefix}-${environment}'
    enableRBAC: true

    agentPoolProfiles: [
      {
        name: 'systempool'
        count: 2
        vmSize: 'Standard_D2s_v3'
        mode: 'System'
        osType: 'Linux'
        enableAutoScaling: false
      }
      {
        name: 'workerpool'
        count: nodeCount
        vmSize: vmSize
        mode: 'User'
        osType: 'Linux'
        enableAutoScaling: true
        minCount: 2
        maxCount: environment == 'prod' ? 10 : 5
        nodeLabels: {
          workload: 'data-platform'
        }
      }
    ]

    addonProfiles: {
      omsagent: {
        enabled: true
        config: {
          logAnalyticsWorkspaceResourceID: logAnalyticsWorkspace.id
        }
      }
      azurePolicy: {
        enabled: true
      }
    }

    networkProfile: {
      networkPlugin: 'azure'
      loadBalancerSku: 'standard'
    }

    autoUpgradeProfile: {
      upgradeChannel: environment == 'prod' ? 'stable' : 'patch'
    }
  }
}

output clusterName string = aksCluster.name
output clusterFqdn string = aksCluster.properties.fqdn
output kubeletIdentityObjectId string = aksCluster.properties.identityProfile.kubeletidentity.objectId

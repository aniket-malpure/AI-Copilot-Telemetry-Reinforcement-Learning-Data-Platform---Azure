// modules/databricks.bicep — Azure Databricks Workspace

param location string
param projectPrefix string
param environment string
param managedResourceGroupName string
param tags object

var workspaceName = '${projectPrefix}-dbx-${environment}'

resource databricksWorkspace 'Microsoft.Databricks/workspaces@2023-02-01' = {
  name: workspaceName
  location: location
  tags: tags
  sku: {
    name: environment == 'prod' ? 'premium' : 'standard'
  }
  properties: {
    managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', managedResourceGroupName)
    parameters: {
      enableNoPublicIp: {
        value: environment == 'prod'
      }
      requireInfrastructureEncryption: {
        value: true
      }
    }
  }
}

output workspaceName string = databricksWorkspace.name
output workspaceUrl string = databricksWorkspace.properties.workspaceUrl
output workspaceId string = databricksWorkspace.id

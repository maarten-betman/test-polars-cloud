# outputs.tf
output "resource_group" {
  value = azurerm_resource_group.this.name
}

output "storage_account" {
  value = azurerm_storage_account.data.name
}

output "adls_data_uri" {
  description = "Base abfss:// path for the TPC-H Parquet."
  value       = "abfss://${azurerm_storage_container.tpch.name}@${azurerm_storage_account.data.name}.dfs.core.windows.net/"
}

output "aks_name" {
  value = azurerm_kubernetes_cluster.this.name
}

output "aks_get_credentials" {
  description = "Run this to point kubectl/helm at the cluster."
  value       = "az aks get-credentials --resource-group ${azurerm_resource_group.this.name} --name ${azurerm_kubernetes_cluster.this.name}"
}

output "polars_identity_client_id" {
  value = azurerm_user_assigned_identity.polars.client_id
}

# main.tf
# Provisions: resource group, ADLS Gen2 (HNS) for TPC-H Parquet, an AKS cluster with
# Workload Identity + OIDC, a user-assigned managed identity federated to the Kubernetes
# service account the Polars engine uses, and the storage RBAC that lets it read ADLS.

data "azurerm_client_config" "current" {}

resource "azurerm_resource_group" "this" {
  name     = "${var.prefix}-rg"
  location = var.location
  tags     = var.tags
}

# ---------------------------------------------------------------------------
# ADLS Gen2 — single source of truth for the TPC-H Parquet that every engine reads
# ---------------------------------------------------------------------------
resource "azurerm_storage_account" "data" {
  name                     = "${var.prefix}data" # must be globally unique, <=24 chars, lowercase
  resource_group_name      = azurerm_resource_group.this.name
  location                 = azurerm_resource_group.this.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  is_hns_enabled           = true # Gen2 hierarchical namespace -> abfss://
  tags                     = var.tags
}

resource "azurerm_storage_container" "tpch" {
  name                  = "data"
  storage_account_id    = azurerm_storage_account.data.id
  container_access_type = "private"
}

resource "azurerm_storage_container" "results" {
  name                  = "results"
  storage_account_id    = azurerm_storage_account.data.id
  container_access_type = "private"
}

# ---------------------------------------------------------------------------
# AKS — hosts the Polars distributed engine (scheduler + workers)
# ---------------------------------------------------------------------------
resource "azurerm_kubernetes_cluster" "this" {
  name                = "${var.prefix}-aks"
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
  dns_prefix          = "${var.prefix}aks"
  tags                = var.tags

  # Required for the federated-identity (workload identity) flow used below.
  oidc_issuer_enabled       = true
  workload_identity_enabled = true

  default_node_pool {
    name       = "system"
    vm_size    = "Standard_D2s_v5"
    node_count = 1
  }

  identity {
    type = "SystemAssigned"
  }
}

# Dedicated, autoscaling worker pool for Polars compute. min_count=0 lets it idle to zero.
resource "azurerm_kubernetes_cluster_node_pool" "workers" {
  name                  = "polars"
  kubernetes_cluster_id = azurerm_kubernetes_cluster.this.id
  vm_size               = var.worker_vm_size
  auto_scaling_enabled  = true
  min_count             = var.worker_min_count
  max_count             = var.worker_max_count
  node_labels           = { workload = "polars" }
  tags                  = var.tags
}

# ---------------------------------------------------------------------------
# Workload Identity: managed identity <- federated -> K8s service account
# Lets Polars pods read ADLS with no static keys.
# ---------------------------------------------------------------------------
locals {
  k8s_namespace        = "default"
  k8s_service_account  = "polars"
}

resource "azurerm_user_assigned_identity" "polars" {
  name                = "${var.prefix}-polars-id"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  tags                = var.tags
}

resource "azurerm_federated_identity_credential" "polars" {
  name                = "${var.prefix}-polars-fed"
  resource_group_name = azurerm_resource_group.this.name
  parent_id           = azurerm_user_assigned_identity.polars.id
  audience            = ["api://AzureADTokenExchange"]
  issuer              = azurerm_kubernetes_cluster.this.oidc_issuer_url
  subject             = "system:serviceaccount:${local.k8s_namespace}:${local.k8s_service_account}"
}

# The identity needs to read (and optionally write results to) the storage account.
resource "azurerm_role_assignment" "polars_storage_read" {
  scope                = azurerm_storage_account.data.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.polars.principal_id
}

# The Kubernetes service account that the Helm chart's pods will run as, annotated +
# labelled for Azure Workload Identity.
resource "kubernetes_service_account" "polars" {
  metadata {
    name      = local.k8s_service_account
    namespace = local.k8s_namespace
    annotations = {
      "azure.workload.identity/client-id" = azurerm_user_assigned_identity.polars.client_id
    }
    labels = {
      "azure.workload.identity/use" = "true"
    }
  }
}

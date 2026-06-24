# polars.tf
# Installs the Polars distributed-engine Helm chart into AKS, bound to the workload-identity
# service account from main.tf. Gated by var.deploy_polars_helm so you can provision infra
# first, sign up at cloud.pola.rs, then flip this on.
#
# NOTE: This is BETA. Verify chart name/version and value keys against the live guide at
# https://cloud.pola.rs and docs/polars-cloud-aks.md before relying on it. Pin the version.

resource "helm_release" "polars" {
  count = var.deploy_polars_helm ? 1 : 0

  name       = "polars"
  repository = "https://polars-inc.github.io/helm-charts"
  chart      = "polars"
  # version  = "x.y.z"   # <-- pin once you've confirmed a working version
  namespace  = local.k8s_namespace

  set {
    name  = "license.onPrem.enabled"
    value = "true"
  }
  set_sensitive {
    name  = "license.onPrem.workspaceId"
    value = var.polars_workspace_id
  }
  set_sensitive {
    name  = "license.onPrem.clientId"
    value = var.polars_client_id
  }
  set_sensitive {
    name  = "license.onPrem.clientSecret"
    value = var.polars_client_secret
  }

  # Reuse the workload-identity service account so workers can read ADLS.
  set {
    name  = "scheduler.serviceAccount.name"
    value = local.k8s_service_account
  }
  set {
    name  = "worker.serviceAccount.name"
    value = local.k8s_service_account
  }
  # Don't let the chart create its own SA — we manage it in main.tf.
  set {
    name  = "scheduler.serviceAccount.create"
    value = "false"
  }
  set {
    name  = "worker.serviceAccount.create"
    value = "false"
  }

  depends_on = [
    kubernetes_service_account.polars,
    azurerm_kubernetes_cluster_node_pool.workers,
  ]
}

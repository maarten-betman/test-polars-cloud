# variables.tf
variable "prefix" {
  description = "Short name prefix for all resources (lowercase, no spaces)."
  type        = string
  default     = "polarsbench"
}

variable "location" {
  description = "Azure region. Keep storage + AKS co-located to avoid egress charges."
  type        = string
  default     = "westeurope"
}

# ---- AKS worker node pool (the Polars distributed engine runs here) ----
variable "worker_vm_size" {
  description = "VM size for the Polars worker node pool. Compute/memory-balanced is a good start."
  type        = string
  default     = "Standard_D8s_v5" # 8 vCPU / 32 GiB
}

variable "worker_min_count" {
  description = "Min nodes in the worker pool. Set to 0 to scale to zero when idle (saves money)."
  type        = number
  default     = 0
}

variable "worker_max_count" {
  description = "Max nodes in the worker pool. Polars free tier caps at 64 nodes / 1024 cores."
  type        = number
  default     = 4
}

# ---- Polars Cloud workspace credentials (from https://cloud.pola.rs) ----
# Put real values in terraform.tfvars (gitignored), NOT here.
variable "polars_workspace_id" {
  type      = string
  default   = ""
  sensitive = true
}
variable "polars_client_id" {
  type      = string
  default   = ""
  sensitive = true
}
variable "polars_client_secret" {
  type      = string
  default   = ""
  sensitive = true
}

variable "deploy_polars_helm" {
  description = "Install the Polars distributed-engine Helm chart. Set false to provision infra only."
  type        = bool
  default     = false
}

variable "tags" {
  type = map(string)
  default = {
    project = "engine-benchmark"
    owner   = "platform-eng"
    purpose = "knowledge-dev"
  }
}

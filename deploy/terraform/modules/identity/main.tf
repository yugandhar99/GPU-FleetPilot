terraform {
  required_providers { 
    kubernetes = { source = "hashicorp/kubernetes" }
  }
}

variable "namespace" {
  description = "Existing namespace where the scoped identity lives."
  type        = string
}

variable "name" {
  description = "Name for the service account, role, and role binding."
  type        = string
  default     = "fleetpilot-reader"
}

variable "config_map" {
  description = "Only this exact ConfigMap can be read by the identity."
  type        = string
  default     = "runtime-settings"
}

resource "kubernetes_service_account_v1" "this" {
  metadata {
    namespace = var.namespace
    name      = var.name
  }
  automount_service_account_token = false
}

resource "kubernetes_role_v1" "this" {
  metadata {
    namespace = var.namespace
    name      = var.name
  }
  rule {
    api_groups     = [""]
    resources      = ["configmaps"]
    resource_names = [var.config_map]
    verbs          = ["get"]
  }
}

resource "kubernetes_role_binding_v1" "this" {
  metadata {
    namespace = var.namespace
    name      = var.name
  }
  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = kubernetes_role_v1.this.metadata[0].name
  }
  subject {
    kind      = "ServiceAccount"
    name      = kubernetes_service_account_v1.this.metadata[0].name
    namespace = var.namespace
  }
}

output "service_account" {
  description = "Scoped service account name. No token is placed in Terraform state."
  value       = kubernetes_service_account_v1.this.metadata[0].name
}

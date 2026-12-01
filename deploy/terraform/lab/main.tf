terraform { 
  required_version = ">= 1.13.0, < 1.18.0"
  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "2.38.0"
    }
  }
}

variable "kubeconfig" {
  description = "Absolute path to the verified dedicated Kind admin kubeconfig."
  type        = string
}

provider "kubernetes" {
  config_path    = var.kubeconfig
  config_context = "kind-gpu-fleetpilot-lab"
}

module "namespace" {
  source = "../modules/namespace"
  name   = "fleetpilot-stage7-tf"
}

module "identity" {
  source    = "../modules/identity"
  namespace = module.namespace.name
}

output "namespace" {
  description = "Terraform-only workspace. Helm installs into a separate namespace."
  value       = module.namespace.name
}

output "identity" {
  description = "Read-only namespaced identity managed by Terraform."
  value       = module.identity.service_account
}

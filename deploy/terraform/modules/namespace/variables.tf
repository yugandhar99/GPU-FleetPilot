variable "name" { 
  description = "DNS-compatible namespace owned by the caller of this module."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,61}[a-z0-9]$", var.name))
    error_message = "Use a lowercase Kubernetes namespace name of 2–63 characters."
  }
}

variable "kubernetes_minor" {
  description = "Pod Security Standards version used by baseline and restricted enforcement."
  type        = string
  default     = "v1.34"
}

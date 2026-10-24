variable "subscription_id" {
  description = "Azure subscription to deploy into."
  type        = string
}

variable "environment" {
  description = "dev | staging | prod"
  type        = string
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging or prod."
  }
}

variable "location" {
  type    = string
  default = "eastus2"
}

variable "prefix" {
  type    = string
  default = "commerce"
}

variable "storage_replication" {
  description = "LRS for dev, ZRS/GZRS for prod."
  type        = string
  default     = "LRS"
}

variable "databricks_sku" {
  description = "premium is required for Unity Catalog and SQL warehouses."
  type        = string
  default     = "premium"
}

variable "log_retention_days" {
  type    = number
  default = 30
}

variable "tags" {
  type    = map(string)
  default = {}
}

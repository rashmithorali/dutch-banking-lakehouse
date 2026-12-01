variable "prefix" {
  description = "Prefix for all Azure and Databricks resources"
  type        = string
  default     = "nlbank"
}

variable "location" {
  description = "Azure region (West Europe = Netherlands)"
  type        = string
  default     = "northeurope"
}

variable "databricks_host" {
  description = "Your Databricks workspace URL"
  type        = string
}

variable "databricks_token" {
  description = "Databricks Personal Access Token (PAT)"
  type        = string
  sensitive   = true
}
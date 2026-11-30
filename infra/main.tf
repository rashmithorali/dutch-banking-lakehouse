terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.100"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.50"
    }
  }
}

provider "azurerm" {
  features {}
}

provider "databricks" {
  host  = var.databricks_host
  token = var.databricks_token
}

# 1. Azure Resource Group
resource "azurerm_resource_group" "rg" {
  name     = "rg-${var.prefix}-lakehouse"
  location = var.location
}

# 2. ADLS Gen2 Storage Account (Pay-As-You-Go, LRS for lowest cost)
resource "azurerm_storage_account" "adls" {
  name                     = "${var.prefix}adlsgen2store" # Must be globally unique, lowercase
  resource_group_name      = azurerm_resource_group.rg.name
  location                 = azurerm_resource_group.rg.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true # Enables Hierarchical Namespace (ADLS Gen2)
}

# 3. Landing Container in ADLS Gen2
resource "azurerm_storage_container" "landing" {
  name                  = "banking-landing"
  storage_account_name  = azurerm_storage_account.adls.name
  container_access_type = "private"
}

# 4. Unity Catalog Schemas in Databricks (using default 'workspace' catalog in Free Edition)
#resource "databricks_catalog" "banking" {
#  name         = "nl_banking_catalog"
#  comment      = "Catalog for Dutch Banking Lakehouse"
#  storage_root = "abfss://banking-landing@${azurerm_storage_account.adls.name}.dfs.core.windows.net/"
#}

resource "databricks_schema" "bronze" {
  catalog_name = "workspace"
  name         = "banking_bronze"
  comment      = "Raw ingested SEPA/iDEAL and KYC feeds"
}

resource "databricks_volume" "landing_zone" {
  name         = "landing_zone"
  catalog_name = databricks_schema.bronze.catalog_name
  schema_name  = databricks_schema.bronze.name
  volume_type  = "MANAGED"
  comment      = "Landing files, checkpoints, and schema logs for Dutch banking feeds"
}

resource "databricks_schema" "silver" {
  catalog_name = "workspace"
  name         = "banking_silver"
  comment      = "Deduplicated, conformed banking entities"
}

resource "databricks_schema" "gold" {
  catalog_name = "workspace"
  name         = "banking_gold"
  comment      = "Dimensional star schema for BI and AI Agents"
}
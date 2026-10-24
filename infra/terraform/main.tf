# Azure landing zone for the commerce data platform, one instance per environment:
#   ADLS Gen2 (the lake) | Databricks (+ access connector) | Data Factory | Event Hubs (Kafka endpoint)
#   Key Vault (secrets) | Log Analytics (Azure Monitor) | least-privilege role assignments

data "azurerm_client_config" "current" {}

locals {
  short = { dev = "dev", staging = "stg", prod = "prd" }[var.environment]
  name  = "${var.prefix}-${local.short}"
  tags = merge({
    project     = "commerce-data-platform"
    environment = var.environment
    managed_by  = "terraform"
  }, var.tags)
}

resource "azurerm_resource_group" "this" {
  name     = "rg-${local.name}"
  location = var.location
  tags     = local.tags
}

# ------------------------------------------------------------------ lake
resource "azurerm_storage_account" "lake" {
  name                     = "st${var.prefix}${local.short}" # e.g. stcommercestg (matches config/staging.yaml)
  resource_group_name      = azurerm_resource_group.this.name
  location                 = azurerm_resource_group.this.location
  account_tier             = "Standard"
  account_replication_type = var.storage_replication
  account_kind             = "StorageV2"
  is_hns_enabled           = true # hierarchical namespace = ADLS Gen2 (atomic renames for Delta)
  min_tls_version          = "TLS1_2"

  blob_properties {
    delete_retention_policy {
      days = 7
    }
    container_delete_retention_policy {
      days = 7
    }
  }
  tags = local.tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "lake" {
  name               = "lake" # landing/ bronze/ silver/ gold/ quality/ _checkpoints/ _state/
  storage_account_id = azurerm_storage_account.lake.id
}

# ------------------------------------------------------------------ secrets
resource "azurerm_key_vault" "this" {
  name                       = "kv-${local.name}"
  location                   = azurerm_resource_group.this.location
  resource_group_name        = azurerm_resource_group.this.name
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  enable_rbac_authorization  = true
  purge_protection_enabled   = var.environment == "prod"
  soft_delete_retention_days = 7
  tags                       = local.tags
}

# ------------------------------------------------------------------ monitoring
resource "azurerm_log_analytics_workspace" "this" {
  name                = "log-${local.name}"
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
  sku                 = "PerGB2018"
  retention_in_days   = var.log_retention_days
  tags                = local.tags
}

# ------------------------------------------------------------------ compute
resource "azurerm_databricks_workspace" "this" {
  name                        = "dbw-${local.name}"
  location                    = azurerm_resource_group.this.location
  resource_group_name         = azurerm_resource_group.this.name
  sku                         = var.databricks_sku
  managed_resource_group_name = "rg-${local.name}-dbw-managed"
  tags                        = local.tags
}

# Managed identity Databricks uses to reach the lake (no storage keys in notebooks or configs).
resource "azurerm_databricks_access_connector" "this" {
  name                = "dbac-${local.name}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  identity {
    type = "SystemAssigned"
  }
  tags = local.tags
}

# ------------------------------------------------------------------ ingestion
resource "azurerm_data_factory" "this" {
  name                = "adf-${local.name}"
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
  identity {
    type = "SystemAssigned"
  }
  tags = local.tags
}

# Kafka-compatible endpoint for clickstream and order events (Standard tier supports the Kafka protocol).
resource "azurerm_eventhub_namespace" "this" {
  name                = "evhns-${local.name}"
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
  sku                 = "Standard"
  capacity            = var.environment == "prod" ? 2 : 1
  tags                = local.tags
}

resource "azurerm_eventhub" "topics" {
  for_each          = toset(["clickstream.events", "order.events"])
  name              = each.value
  namespace_id      = azurerm_eventhub_namespace.this.id
  partition_count   = var.environment == "prod" ? 8 : 3
  message_retention = var.environment == "prod" ? 7 : 1
}

# ------------------------------------------------------------------ least-privilege access
resource "azurerm_role_assignment" "databricks_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.this.identity[0].principal_id
}

resource "azurerm_role_assignment" "adf_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_data_factory.this.identity[0].principal_id
}

resource "azurerm_role_assignment" "adf_keyvault" {
  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_data_factory.this.identity[0].principal_id
}

# ------------------------------------------------------------------ diagnostics -> Azure Monitor
resource "azurerm_monitor_diagnostic_setting" "adf" {
  name                           = "diag-adf"
  target_resource_id             = azurerm_data_factory.this.id
  log_analytics_workspace_id     = azurerm_log_analytics_workspace.this.id
  log_analytics_destination_type = "Dedicated" # pipeline/activity runs land in ADFPipelineRun etc.
  enabled_log {
    category_group = "allLogs"
  }
}

resource "azurerm_monitor_diagnostic_setting" "databricks" {
  name                       = "diag-dbw"
  target_resource_id         = azurerm_databricks_workspace.this.id
  log_analytics_workspace_id = azurerm_log_analytics_workspace.this.id
  enabled_log {
    category = "jobs"
  }
  enabled_log {
    category = "clusters"
  }
}

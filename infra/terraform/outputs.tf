output "resource_group" { value = azurerm_resource_group.this.name }
output "lake_root" { value = "abfss://lake@${azurerm_storage_account.lake.name}.dfs.core.windows.net" }
output "databricks_host" { value = "https://${azurerm_databricks_workspace.this.workspace_url}" }
output "databricks_access_connector_id" { value = azurerm_databricks_access_connector.this.id }
output "data_factory_name" { value = azurerm_data_factory.this.name }
output "key_vault_uri" { value = azurerm_key_vault.this.vault_uri }
output "eventhubs_kafka_bootstrap" { value = "${azurerm_eventhub_namespace.this.name}.servicebus.windows.net:9093" }
output "log_analytics_workspace_id" { value = azurerm_log_analytics_workspace.this.id }

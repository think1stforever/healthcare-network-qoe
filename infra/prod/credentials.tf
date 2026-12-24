data "azurerm_key_vault" "creds" {
  name                = var.key_vault_name
  resource_group_name = var.key_vault_resource_group_name
}

data "azurerm_key_vault_secret" "observe_api_token" {
  name         = var.observe_api_token_secret_name
  key_vault_id = data.azurerm_key_vault.creds.id
}

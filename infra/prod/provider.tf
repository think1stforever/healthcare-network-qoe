terraform {
  # Keep the remote state backend access-restricted to platform automation roles.
  required_version = ">= 1.9.0"

  required_providers {
    observe = {
      source  = "observeinc/observe"
      version = ">= 0.14.61, < 0.15.0"
    }
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.11.0"
    }
  }

  # Configure Azure remote state at init time via -backend-config flags or a
  # gitignored backend.hcl file (resource_group_name, storage_account_name,
  # container_name, key, subscription_id).
  backend "azurerm" {}
}

provider "azurerm" {
  features {}
  subscription_id = var.azure_subscription_id
}

provider "observe" {
  customer  = var.observe_customer_id
  domain    = "observeinc.com"
  api_token = data.azurerm_key_vault_secret.observe_api_token.value
}

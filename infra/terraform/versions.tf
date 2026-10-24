terraform {
  required_version = ">= 1.6"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
  # Remote state per environment (one state file each):
  #   terraform init -backend-config="key=commerce-${ENV}.tfstate" \
  #     -backend-config="resource_group_name=rg-tfstate" -backend-config="storage_account_name=sttfstatecommerce" \
  #     -backend-config="container_name=tfstate"
  backend "azurerm" {}
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = false
    }
  }
  subscription_id = var.subscription_id
}

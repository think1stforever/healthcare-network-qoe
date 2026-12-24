variable "observe_customer_id" {
  description = "Observe Tenant / Customer ID. Not sensitive."
  type        = string
  default     = "000000000000"
}

variable "azure_subscription_id" {
  description = "Azure subscription that hosts the Key Vault holding Terraform runtime secrets."
  type        = string
  default     = "00000000-0000-0000-0000-000000000000"
}

variable "key_vault_name" {
  description = "Azure Key Vault holding the Observe service-account credentials."
  type        = string
  default     = "<KEY_VAULT_PROD>"
}

variable "key_vault_resource_group_name" {
  description = "Resource group containing the Key Vault."
  type        = string
  default     = "rg-healthops-prod-westus2"
}

variable "observe_api_token_secret_name" {
  description = "Name of the Key Vault secret holding the Observe Terraform API token."
  type        = string
  default     = "platform-terraform-runtime-observe-token"
}

variable "environment" {
  description = "Deployment environment tag applied to custom Observe resources."
  type        = string
  default     = "prod"
}

variable "obs_sync_qoe_v2_routes_enabled" {
  description = "Whether to create the four Snowflake-to-Observe QoE v2 DEV route datasets. Disabled by default; enabling requires the nonsecret token ID."
  type        = bool
  default     = false
}

variable "obs_sync_observe_dev_token_id" {
  description = "Admin-provided nonsecret ID portion of the DEV Observe datastream token, never the full id:secret token. Null until an admin supplies the ID."
  type        = string
  default     = null
  nullable    = true
}

variable "controlup_prod_token_id" {
  description = "Nonsecret ingest token ID on the ControlUp datastream used to scope curated production datasets."
  type        = string
  default     = "dsExampleControlup01"

  validation {
    condition     = can(regex("^ds[0-9A-Za-z]{10,64}$", var.controlup_prod_token_id))
    error_message = "controlup_prod_token_id must be only the ingest token ID (for example ds...), never id:secret."
  }
}

variable "ms_teams_prod_token_id" {
  description = "Nonsecret ingest token ID on the MS Teams datastream used to scope Call Records datasets."
  type        = string
  default     = "dsExampleMsTeams01"

  validation {
    condition     = can(regex("^ds[0-9A-Za-z]{10,64}$", var.ms_teams_prod_token_id))
    error_message = "ms_teams_prod_token_id must be only the ingest token ID (for example ds...), never id:secret."
  }
}

variable "controlup_datastream_id" {
  description = "Observe datastream ID for raw ControlUp ingestion events."
  type        = string
  default     = "41000022"

  validation {
    condition     = can(regex("^[0-9]+$", var.controlup_datastream_id))
    error_message = "controlup_datastream_id must be a numeric Observe datastream ID."
  }
}

variable "velocloud_raw_dataset_oid" {
  description = "Observe dataset OID for raw VeloCloud SD-WAN inventory events."
  type        = string
  default     = "o:::dataset:41000026"

  validation {
    condition     = can(regex("^o:::dataset:[0-9]+$", var.velocloud_raw_dataset_oid))
    error_message = "velocloud_raw_dataset_oid must match ^o:::dataset:[0-9]+$."
  }
}

variable "sdwan_syslogs_dataset_oid" {
  description = "Observe dataset OID for raw SD-WAN syslog events."
  type        = string
  default     = "o:::dataset:41000025"

  validation {
    condition     = can(regex("^o:::dataset:[0-9]+$", var.sdwan_syslogs_dataset_oid))
    error_message = "sdwan_syslogs_dataset_oid must match ^o:::dataset:[0-9]+$."
  }
}

variable "sdwan_prometheus_dataset_oid" {
  description = "Observe dataset OID for raw SD-WAN Prometheus metrics."
  type        = string
  default     = "o:::dataset:41000001"

  validation {
    condition     = can(regex("^o:::dataset:[0-9]+$", var.sdwan_prometheus_dataset_oid))
    error_message = "sdwan_prometheus_dataset_oid must match ^o:::dataset:[0-9]+$."
  }
}

variable "qoe_link_thresholds_dataset_oid" {
  description = "Observe dataset OID for SD-WAN link QoE scoring thresholds."
  type        = string
  default     = "o:::dataset:41000007"

  validation {
    condition     = can(regex("^o:::dataset:[0-9]+$", var.qoe_link_thresholds_dataset_oid))
    error_message = "qoe_link_thresholds_dataset_oid must match ^o:::dataset:[0-9]+$."
  }
}

variable "qoe_path_thresholds_dataset_oid" {
  description = "Observe dataset OID for SD-WAN path QoE scoring thresholds."
  type        = string
  default     = "o:::dataset:41000008"

  validation {
    condition     = can(regex("^o:::dataset:[0-9]+$", var.qoe_path_thresholds_dataset_oid))
    error_message = "qoe_path_thresholds_dataset_oid must match ^o:::dataset:[0-9]+$."
  }
}

variable "wireless_raw_dataset_oid" {
  description = "Observe dataset OID for raw wireless telemetry ingestion."
  type        = string
  default     = "o:::dataset:41000024"

  validation {
    condition     = can(regex("^o:::dataset:[0-9]+$", var.wireless_raw_dataset_oid))
    error_message = "wireless_raw_dataset_oid must match ^o:::dataset:[0-9]+$."
  }
}

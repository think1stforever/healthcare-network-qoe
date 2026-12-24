variable "production_dataset_object_tags" {
  description = "Baseline Object Tag map applied to every Terraform-managed dataset in this module. Passed from the root dataset_object_tags.tf baseline."
  type        = map(string)
}

variable "sdwan_edge_devices_oid" {
  description = "OID of SDWAN/Edge Devices from module.sdwan."
  type        = string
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

variable "obs_sync_snowflake_publish_dataset_oid" {
  description = "OID of the Snowflake_QoE_Publish datastream-owned backing dataset."
  type        = string
}

variable "obs_sync_qoe_v2_routes_enabled" {
  description = "Whether the four gated QoE v2 DEV route datasets are created."
  type        = bool
  default     = false

  validation {
    condition     = !var.obs_sync_qoe_v2_routes_enabled || var.obs_sync_observe_dev_token_id != null
    error_message = "QoE v2 route datasets require a nonsecret Observe datastream token ID."
  }
}

variable "obs_sync_observe_dev_token_id" {
  description = "Nonsecret ID portion of the DEV Observe datastream token, never the full id:secret token."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.obs_sync_observe_dev_token_id == null || can(regex("^ds[0-9A-Za-z]{10,64}$", var.obs_sync_observe_dev_token_id))
    error_message = "The Observe datastream token ID must be the nonsecret ds-prefixed ID only; a full id:secret token or other string is invalid."
  }
}

variable "production_dataset_object_tags" {
  description = "Baseline Object Tag map applied to every Terraform-managed dataset in this module. Passed from the root dataset_object_tags.tf baseline."
  type        = map(string)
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

variable "production_dataset_object_tags" {
  description = "Baseline Object Tag map applied to every Terraform-managed dataset in this module. Passed from the root dataset_object_tags.tf baseline."
  type        = map(string)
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

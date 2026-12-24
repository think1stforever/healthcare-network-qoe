variable "production_dataset_object_tags" {
  description = "Baseline Object Tag map applied to every Terraform-managed dataset in this module. Passed from the root dataset_object_tags.tf baseline."
  type        = map(string)
}

variable "prod_token_id" {
  description = "ID part of the prod ControlUp service's Observe ingest token on the ControlUp datastream (the text before the colon, never the full token). The curated datasets keep only rows with this DATASTREAM_TOKEN_ID; dev and stage send with their own tokens. Passed from the platform module, which owns the value."
  type        = string

  validation {
    condition     = can(regex("^ds[0-9A-Za-z]{10,64}$", var.prod_token_id))
    error_message = "prod_token_id must be only the ingest token ID (for example ds1...), not the full id:secret token."
  }
}

variable "datastream_id" {
  description = "Observe datastream ID for raw ControlUp ingestion events."
  type        = string
  default     = "41000022"

  validation {
    condition     = can(regex("^[0-9]+$", var.datastream_id))
    error_message = "datastream_id must be a numeric Observe datastream ID."
  }
}

variable "sdwan_sites_dataset_id" {
  description = "Numeric Observe dataset ID of SDWAN/Sites for joining site names onto the Citrix Sessions dashboard."
  type        = string
  default     = "41000006"

  validation {
    condition     = can(regex("^[0-9]+$", var.sdwan_sites_dataset_id))
    error_message = "sdwan_sites_dataset_id must be a numeric Observe dataset ID."
  }
}

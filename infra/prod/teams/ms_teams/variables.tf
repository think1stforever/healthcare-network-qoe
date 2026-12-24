variable "production_dataset_object_tags" {
  description = "Baseline Object Tag map applied to every Terraform-managed dataset in this module. Passed from the root dataset_object_tags.tf baseline."
  type        = map(string)
}

variable "sdwan_sites_oid" {
  description = "OID of SDWAN/Sites from module.sdwan. Call Records reads that dataset by its literal ID; this value only orders the Call Records save after the SDWAN/Sites save."
  type        = string
}

variable "prod_token_id" {
  description = "ID part of the MS Teams Observe ingest token used by the prod ms-teams pod on the MS_Teams datastream (the text before the colon, never the full token). Call Records keeps only rows with this DATASTREAM_TOKEN_ID, so a future token on the same datastream cannot add rows. Passed from the platform module, which owns the value."
  type        = string

  validation {
    condition     = can(regex("^ds[0-9A-Za-z]{10,64}$", var.prod_token_id))
    error_message = "prod_token_id must be only the ingest token ID (for example ds1...), not the full id:secret token."
  }
}

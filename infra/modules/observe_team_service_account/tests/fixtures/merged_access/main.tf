terraform {
  required_version = ">= 1.9.0"

  required_providers {
    observe = {
      source  = "observeinc/observe"
      version = "= 0.14.74"
    }
  }
}

variable "everyone_group_oid" {
  type = string
}

variable "writer_group_oid" {
  type = string
}

module "svc_clinical_iot" {
  source = "../../../"

  team         = "clinical_iot"
  accounts     = { query = { daily_query_credit_limit = 5 } }
  dataset_keys = ["clinical_iot_policy_drops"]
}

module "access" {
  source = "../../../../observe_qoe_object_access"

  everyone_group_oid            = var.everyone_group_oid
  writer_group_oid              = var.writer_group_oid
  service_account_viewer_grants = module.svc_clinical_iot.dataset_viewer_grants
  managed_datasets = {
    clinical_iot_policy_drops = {
      oid         = "o:::dataset:41000030"
      object_tags = { environment = "prod" }
    }
    clinical_iot_iomt_internet_traffic = {
      oid         = "o:::dataset:41000031"
      object_tags = { environment = "prod" }
    }
  }
}

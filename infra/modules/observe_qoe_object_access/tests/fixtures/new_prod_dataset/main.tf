terraform {
  required_version = ">= 1.7.0"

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

resource "observe_dataset" "new_prod" {
  name        = "Test/New Prod Dataset"
  object_tags = { environment = "prod" }
  inputs      = { source = "o:::dataset:41000001" }

  stage {
    pipeline = "make_col test_value: 1"
  }
}

module "access" {
  source = "../../../"

  everyone_group_oid = var.everyone_group_oid
  writer_group_oid   = var.writer_group_oid
  managed_datasets = {
    new_prod_dataset = {
      oid         = observe_dataset.new_prod.oid
      object_tags = observe_dataset.new_prod.object_tags
    }
  }
}

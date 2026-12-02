terraform {
  required_version = ">= 1.3.0"

  required_providers {
    observe = {
      source  = "observeinc/observe"
      version = ">= 0.14.61, < 0.15.0"
    }
  }
}

resource "observe_dataset" "this" {
  name        = var.name
  description = var.description
  freshness   = var.freshness
  object_tags = var.object_tags

  rematerialization_mode = var.rematerialization_mode

  inputs = var.inputs

  stage {
    pipeline = var.pipeline
  }
}

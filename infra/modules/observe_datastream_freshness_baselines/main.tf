terraform {
  required_version = ">= 1.5.0"

  required_providers {
    observe = {
      source  = "observeinc/observe"
      version = ">= 0.14.61, < 0.15.0"
    }
  }
}

locals {
  columns         = ["datastream", "team", "expected_cadence_minutes", "max_lag_minutes", "min_volume_percent", "max_volume_percent"]
  numeric_columns = ["expected_cadence_minutes", "max_lag_minutes", "min_volume_percent", "max_volume_percent"]

  rows        = csvdecode(file(var.source_file))
  datastreams = [for row in local.rows : lookup(row, "datastream", "")]
  thresholds  = [for row in local.rows : { for column in local.numeric_columns : column => try(tonumber(row[column]), null) }]

  has_expected_columns = length(local.rows) > 0 && alltrue([
    for row in local.rows : length(setsubtract(keys(row), local.columns)) == 0 && length(setsubtract(local.columns, keys(row))) == 0
  ])
  has_unique_datastreams = alltrue([for name in local.datastreams : name != "" && name == trimspace(name)]) && length(distinct(local.datastreams)) == length(local.datastreams)
  has_valid_thresholds = alltrue([
    for row in local.thresholds : try(row.expected_cadence_minutes > 0 && alltrue([for value in values(row) : value >= 0]), false)
  ])

  undeclared_required_datastreams = setsubtract(var.required_datastreams, local.datastreams)
}

data "observe_datastream" "declared" {
  for_each = setsubtract(toset(compact(local.datastreams)), var.required_datastreams)
  name     = each.value
}

resource "observe_reference_table" "this" {
  label       = var.label
  description = "Declared expected cadence, maximum lag, and volume band per datastream, read by the datastream freshness alerts and dashboard."
  source_file = var.source_file
  checksum    = filemd5(var.source_file)
  primary_key = ["datastream"]
  label_field = "datastream"

  schema {
    name = "datastream"
    type = "string"
  }
  schema {
    name = "team"
    type = "string"
  }
  schema {
    name = "expected_cadence_minutes"
    type = "float64"
  }
  schema {
    name = "max_lag_minutes"
    type = "float64"
  }
  schema {
    name = "min_volume_percent"
    type = "float64"
  }
  schema {
    name = "max_volume_percent"
    type = "float64"
  }

  lifecycle {
    precondition {
      condition     = local.has_expected_columns
      error_message = "The datastream baselines CSV must have at least one row and exactly the columns ${join(", ", local.columns)}."
    }

    precondition {
      condition     = local.has_unique_datastreams
      error_message = "Every datastream baselines row must name a datastream exactly, without leading or trailing spaces, and each datastream may be declared only once."
    }

    precondition {
      condition     = local.has_valid_thresholds
      error_message = "expected_cadence_minutes must be a positive number; max_lag_minutes, min_volume_percent, and max_volume_percent must be 0 (off) or positive numbers."
    }

    precondition {
      condition     = length(local.undeclared_required_datastreams) == 0
      error_message = "Declare a baselines row for every Terraform-managed datastream before it goes live; missing: ${join(", ", sort(local.undeclared_required_datastreams))}."
    }
  }
}
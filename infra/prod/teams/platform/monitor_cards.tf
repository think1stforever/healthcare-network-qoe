# Standalone reference template (not wired into infra/prod/teams.tf in this public snapshot).
# Full root deployment also includes trend_baseline.tf, dns_health.tf, dashboards.tf, and skills_datasets.tf.

locals {
  monitor_card_columns = ["monitor_name", "channel", "title", "advice", "dashboard", "group_columns", "value_label", "unit", "kind"]
  monitor_card_rows    = csvdecode(file(var.monitor_cards_source_file))
  monitor_card_names   = [for row in local.monitor_card_rows : lookup(row, "monitor_name", "")]
}

resource "observe_reference_table" "monitor_cards" {
  label       = "Observe_Platform/Trend/Monitor_Cards"
  description = "One row per Platform monitor that the Correlation Relay relay posts: Teams channel (mc-fyi, mc-action or platform), card title, advice, dashboard id, group columns, value label, unit and kind. The relay reads it with its read-only account."
  source_file = var.monitor_cards_source_file
  checksum    = filemd5(var.monitor_cards_source_file)
  primary_key = ["monitor_name"]
  label_field = "monitor_name"

  dynamic "schema" {
    for_each = local.monitor_card_columns
    content {
      name = schema.value
      type = "string"
    }
  }

  lifecycle {
    precondition {
      condition     = length(local.monitor_card_rows) > 0 && alltrue([for row in local.monitor_card_rows : length(setsubtract(keys(row), local.monitor_card_columns)) == 0 && length(setsubtract(local.monitor_card_columns, keys(row))) == 0])
      error_message = "The monitor cards CSV must have at least one row and exactly the columns ${join(", ", local.monitor_card_columns)}."
    }

    precondition {
      condition     = alltrue([for name in local.monitor_card_names : startswith(name, "Platform/")]) && length(distinct(local.monitor_card_names)) == length(local.monitor_card_names)
      error_message = "Each monitor cards monitor_name must start with Platform/ and appear only once."
    }

    precondition {
      condition     = alltrue([for row in local.monitor_card_rows : contains(["mc-fyi", "mc-action", "platform"], row.channel)])
      error_message = "Each monitor cards channel must be mc-fyi, mc-action or platform."
    }

    precondition {
      condition     = alltrue([for row in local.monitor_card_rows : lookup(row, "kind", "") != "" || (trimspace(lookup(row, "title", "")) != "" && trimspace(lookup(row, "advice", "")) != "")])
      error_message = "A monitor cards row with an empty kind is a generic card and needs a title and advice."
    }
  }
}

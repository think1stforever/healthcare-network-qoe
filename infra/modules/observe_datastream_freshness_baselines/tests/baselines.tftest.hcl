mock_provider "observe" {}

variables {
  label                = "Observe_Platform/Datastream_Freshness_Baselines"
  source_file          = "tests/fixtures/valid.csv"
  required_datastreams = ["MS_Teams", "Voice"]
}

run "valid_baselines_publish_one_keyed_reference_table" {
  command = plan

  assert {
    condition     = observe_reference_table.this.label == "Observe_Platform/Datastream_Freshness_Baselines"
    error_message = "The reference table must use the configured label."
  }

  assert {
    condition     = observe_reference_table.this.primary_key == tolist(["datastream"])
    error_message = "Rows must be keyed by datastream name."
  }

  assert {
    condition = [for column in observe_reference_table.this.schema : column.name] == [
      "datastream",
      "team",
      "expected_cadence_minutes",
      "max_lag_minutes",
      "min_volume_percent",
      "max_volume_percent",
    ]
    error_message = "The reference table schema must match the CSV header order."
  }

  assert {
    condition     = observe_reference_table.this.checksum == filemd5("tests/fixtures/valid.csv")
    error_message = "A changed CSV must change the checksum so Terraform replaces the table data."
  }

  assert {
    condition     = keys(data.observe_datastream.declared) == ["VELO"]
    error_message = "Only datastreams Terraform does not manage are looked up, so a datastream created in the same change can be declared."
  }
}

run "looks_up_every_declared_datastream_that_terraform_does_not_manage" {
  command = plan

  variables {
    required_datastreams = []
  }

  assert {
    condition     = keys(data.observe_datastream.declared) == ["MS_Teams", "VELO", "Voice"]
    error_message = "Every declared datastream outside Terraform must be looked up so an unknown name fails the plan."
  }
}

run "accepts_a_pending_datastream_with_freshness_off" {
  command = plan

  variables {
    source_file          = "tests/fixtures/pending.csv"
    required_datastreams = ["Syslog", "Voice"]
  }

  assert {
    condition     = keys(data.observe_datastream.declared) == []
    error_message = "A Terraform-managed datastream that is not live yet must not be looked up."
  }
}

run "rejects_missing_column" {
  command = plan

  variables {
    source_file          = "tests/fixtures/missing_column.csv"
    required_datastreams = []
  }

  expect_failures = [observe_reference_table.this]
}

run "rejects_duplicate_datastream" {
  command = plan

  variables {
    source_file          = "tests/fixtures/duplicate_datastream.csv"
    required_datastreams = []
  }

  expect_failures = [observe_reference_table.this]
}

run "rejects_datastream_name_with_surrounding_spaces" {
  command = plan

  variables {
    source_file          = "tests/fixtures/padded_datastream.csv"
    required_datastreams = ["Voice"]
  }

  expect_failures = [observe_reference_table.this]
}

run "rejects_non_numeric_threshold" {
  command = plan

  variables {
    source_file          = "tests/fixtures/non_numeric.csv"
    required_datastreams = []
  }

  expect_failures = [observe_reference_table.this]
}

run "rejects_negative_threshold_that_would_silently_disable_an_alert" {
  command = plan

  variables {
    source_file          = "tests/fixtures/negative_threshold.csv"
    required_datastreams = []
  }

  expect_failures = [observe_reference_table.this]
}

run "requires_a_row_for_every_terraform_managed_datastream" {
  command = plan

  variables {
    required_datastreams = ["MS_Teams", "Syslog", "Voice"]
  }

  expect_failures = [observe_reference_table.this]
}
run "accepts_snowflake_publish_as_a_pending_datastream" {
  command = plan

  variables {
    source_file          = "tests/fixtures/snowflake_publish_pending.csv"
    required_datastreams = ["Snowflake_QoE_Publish"]
  }

  assert {
    condition     = keys(data.observe_datastream.declared) == []
    error_message = "The managed publisher stream must not be looked up before it is created."
  }
}

run "requires_a_pending_baseline_row_for_snowflake_publish" {
  command = plan

  variables {
    source_file          = "tests/fixtures/pending.csv"
    required_datastreams = ["Snowflake_QoE_Publish"]
  }

  expect_failures = [observe_reference_table.this]
}

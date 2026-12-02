mock_provider "observe" {}

variables {
  team_object_tags = {
    team    = "sdwan"
    product = "qoe"
  }
}

run "creates_the_nonprod_stream_and_exports_its_owned_dataset" {
  command = apply

  assert {
    condition     = observe_datastream.snowflake_publish.name == "Snowflake_QoE_Publish"
    error_message = "The bootstrap module must create only the dedicated nonproduction publisher stream."
  }

  assert {
    condition     = length(output.datastream_names) == 1 && output.datastream_names[0] == "Snowflake_QoE_Publish"
    error_message = "The module must expose the managed stream name for the freshness-baseline contract."
  }

  assert {
    condition     = output.datastream_id == observe_datastream.snowflake_publish.id
    error_message = "The module must expose the managed stream ID for a separately approved object ACL."
  }

  assert {
    condition     = output.datastream_dataset_oid == observe_datastream.snowflake_publish.dataset
    error_message = "The module must expose the datastream-owned backing dataset, not manage it separately."
  }
}

mock_provider "observe" {}

variables {
  production_dataset_object_tags         = { environment = "prod" }
  team_object_tags                       = { team = "sdwan", product = "qoe" }
  sdwan_edge_devices_oid                 = "o:::dataset:70002"
  obs_sync_snowflake_publish_dataset_oid = "o:::dataset:70101"
}

run "disabled_routes_need_no_token_or_rbac_additions" {
  command = plan

  assert {
    condition = (
      var.obs_sync_qoe_v2_routes_enabled == false &&
      var.obs_sync_observe_dev_token_id == null &&
      !anytrue([for key in keys(output.dataset_access_targets) : startswith(key, "sdwan_qoe_v2_")])
    )
    error_message = "The datastream-only default must need no token and add no route datasets to the access-target output."
  }
}

run "enabled_routes_require_a_nonsecret_token_id" {
  command = plan

  variables {
    obs_sync_qoe_v2_routes_enabled = true
  }

  expect_failures = [var.obs_sync_qoe_v2_routes_enabled]
}

run "rejects_a_full_datastream_token" {
  command = plan

  variables {
    obs_sync_qoe_v2_routes_enabled = true
    obs_sync_observe_dev_token_id  = "dsExampleTestToken000:synthetic"
  }

  expect_failures = [var.obs_sync_observe_dev_token_id]
}

run "rejects_opal_string_injection_in_a_token_id" {
  command = plan

  variables {
    obs_sync_qoe_v2_routes_enabled = true
    obs_sync_observe_dev_token_id  = "dsExampleTestToken000\" or true"
  }

  expect_failures = [var.obs_sync_observe_dev_token_id]
}

run "enabled_routes_export_four_typed_dev_datasets_from_the_publisher" {
  command = plan

  variables {
    obs_sync_qoe_v2_routes_enabled = true
    obs_sync_observe_dev_token_id  = "dsExampleTestToken000"
  }

  assert {
    condition = alltrue([
      for key in [
        "sdwan_qoe_v2_site_score_dev",
        "sdwan_qoe_v2_component_score_dev",
        "sdwan_qoe_v2_edge_score_dev",
        "sdwan_qoe_v2_path_score_dev",
      ] : contains(keys(output.dataset_access_targets), key)
    ])
    error_message = "Enabling the publisher must export all four score dataset IDs through the existing access-target output."
  }

  assert {
    condition = alltrue([
      for key in [
        "sdwan_qoe_v2_site_score_dev",
        "sdwan_qoe_v2_component_score_dev",
        "sdwan_qoe_v2_edge_score_dev",
        "sdwan_qoe_v2_path_score_dev",
        ] : output.dataset_access_targets[key].object_tags == tomap({
          environment = "dev"
          team        = "sdwan"
          product     = "qoe"
      })
    ])
    error_message = "Every route dataset must retain the existing sdwan/qoe owner metadata and environment=dev."
  }

  assert {
    condition = (
      observe_dataset.qoe_v2_route_datasets["site_qoe"].name == "SDWAN/QoE/V2_Site_Score/Dev" &&
      observe_dataset.qoe_v2_route_datasets["component_score"].name == "SDWAN/QoE/V2_Component_Score/Dev" &&
      observe_dataset.qoe_v2_route_datasets["edge_score"].name == "SDWAN/QoE/V2_Edge_Score/Dev" &&
      observe_dataset.qoe_v2_route_datasets["path_score"].name == "SDWAN/QoE/V2_Path_Score/Dev"
    )
    error_message = "Each S1 route must map to its fixed repository-convention DEV dataset name."
  }
  assert {
    condition = alltrue([
      for route in ["site_qoe", "component_score", "edge_score", "path_score"] :
      observe_dataset.qoe_v2_route_datasets[route].freshness == "5m0s" &&
      observe_dataset.qoe_v2_route_datasets[route].inputs == tomap({
        "Snowflake_QoE_Publish" = var.obs_sync_snowflake_publish_dataset_oid
      }) &&
      observe_dataset.qoe_v2_route_datasets[route].object_tags == tomap({
        environment = "dev"
        team        = "sdwan"
        product     = "qoe"
      })
    ])
    error_message = "Each route resource must use the S5a input, five-minute target, and DEV owner tags."
  }

  assert {
    condition = (
      var.obs_sync_snowflake_publish_dataset_oid == "o:::dataset:70101" &&
      local.obs_sync_qoe_v2_route_definitions["site_qoe"].access_target_key == "sdwan_qoe_v2_site_score_dev" &&
      local.obs_sync_qoe_v2_route_definitions["component_score"].access_target_key == "sdwan_qoe_v2_component_score_dev" &&
      local.obs_sync_qoe_v2_route_definitions["edge_score"].access_target_key == "sdwan_qoe_v2_edge_score_dev" &&
      local.obs_sync_qoe_v2_route_definitions["path_score"].access_target_key == "sdwan_qoe_v2_path_score_dev"
    )
    error_message = "The route map must preserve its four access-target keys and the S5a backing dataset fixture."
  }

  assert {
    condition = alltrue([
      for route, table in {
        site_qoe        = "NETOPS_DB.TELEMETRY_STG.QOE_V2_SITE_QOE"
        component_score = "NETOPS_DB.TELEMETRY_STG.QOE_V2_COMPONENT_SCORE"
        edge_score      = "NETOPS_DB.TELEMETRY_STG.QOE_V2_EDGE_SCORE"
        path_score      = "NETOPS_DB.TELEMETRY_STG.QOE_V2_PATH_SCORE"
      } :
      local.obs_sync_qoe_v2_route_definitions[route].source_table == table &&
      strcontains(observe_dataset.qoe_v2_route_datasets[route].description, table)
    ])
    error_message = "Each route must retain its authoritative DEV Snowflake table identity."
  }

  assert {
    condition = alltrue([
      for route, pipeline in {
        site_qoe        = observe_dataset.qoe_v2_route_datasets["site_qoe"].stage[0].pipeline
        component_score = observe_dataset.qoe_v2_route_datasets["component_score"].stage[0].pipeline
        edge_score      = observe_dataset.qoe_v2_route_datasets["edge_score"].stage[0].pipeline
        path_score      = observe_dataset.qoe_v2_route_datasets["path_score"].stage[0].pipeline
      } :
      startswith(trimspace(pipeline), "filter DATASTREAM_TOKEN_ID = \"dsExampleTestToken000\"") &&
      strcontains(pipeline, "filter environment = \"dev\" and route = \"${route}\"") &&
      strcontains(pipeline, "tick_end_utc:parse_isotime(string(EXTRA.tick_end_utc))") &&
      strcontains(pipeline, "make_event tick_end_utc") &&
      strcontains(pipeline, "set_timestamp options(max_time_diff:1h), tick_end_utc") &&
      strcontains(pipeline, "dedup event_id, payload_hash") &&
      !strcontains(pipeline, "EXTRA.path") &&
      !strcontains(pipeline, "union ")
    ])
    error_message = "Each pipeline must filter authenticated token identity first, select its body route/dev envelope, timestamp from tick_end_utc and deduplicate only exact retries."
  }


}

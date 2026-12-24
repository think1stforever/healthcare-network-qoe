output "dataset_access_targets" {
  value = merge(
    {
      sdwan_qoe_link_five_minute_grid = {
        oid         = observe_dataset.link_five_minute_grid.oid
        object_tags = observe_dataset.link_five_minute_grid.object_tags
      }
      sdwan_qoe_path_five_minute_grid = {
        oid         = observe_dataset.path_five_minute_grid.oid
        object_tags = observe_dataset.path_five_minute_grid.object_tags
      }
      sdwan_qoe_link_metrics = {
        oid         = observe_dataset.link_metrics.oid
        object_tags = observe_dataset.link_metrics.object_tags
      }
      sdwan_qoe_path_metrics = {
        oid         = observe_dataset.path_metrics.oid
        object_tags = observe_dataset.path_metrics.object_tags
      }
      sdwan_qoe_link_score_dev = {
        oid         = observe_dataset.link_score_dev.oid
        object_tags = observe_dataset.link_score_dev.object_tags
      }
      sdwan_qoe_path_score_dev = {
        oid         = observe_dataset.path_score_dev.oid
        object_tags = observe_dataset.path_score_dev.object_tags
      }
      sdwan_qoe_link_score_prod = {
        oid         = observe_dataset.link_score_prod.oid
        object_tags = observe_dataset.link_score_prod.object_tags
      }
      sdwan_qoe_path_score_prod = {
        oid         = observe_dataset.path_score_prod.oid
        object_tags = observe_dataset.path_score_prod.object_tags
      }
      sdwan_qoe_path_thresholds_dynamic = {
        oid         = observe_dataset.path_thresholds_dynamic.oid
        object_tags = observe_dataset.path_thresholds_dynamic.object_tags
      }
      sdwan_qoe_path_score_dynamic = {
        oid         = observe_dataset.path_score_dynamic.oid
        object_tags = observe_dataset.path_score_dynamic.object_tags
      }
      sdwan_qoe_path_latency_deviations = {
        oid         = observe_dataset.path_latency_deviations.oid
        object_tags = observe_dataset.path_latency_deviations.object_tags
      }
    },
    {
      for route, dataset in observe_dataset.qoe_v2_route_datasets :
      local.obs_sync_qoe_v2_route_definitions[route].access_target_key => {
        oid         = dataset.oid
        object_tags = dataset.object_tags
      }
    },
  )
}

output "portal_dataset_ids" {
  value = {
    dev = {
      OBSERVE_QOE_LINKS_DATASET_ID      = observe_dataset.link_score_dev.id
      OBSERVE_QOE_PATH_SCORE_DATASET_ID = observe_dataset.path_score_dev.id
    }
    prod = {
      OBSERVE_QOE_LINKS_DATASET_ID      = observe_dataset.link_score_prod.id
      OBSERVE_QOE_PATH_SCORE_DATASET_ID = observe_dataset.path_score_prod.id
    }
  }
}
locals {
  datastream_baselines_source_file = "${path.root}/reference-tables/datastream_freshness_baselines.csv"
}

module "datastream_freshness_baselines" {
  source = "../modules/observe_datastream_freshness_baselines"

  label       = "Observe_Platform/Datastream_Freshness_Baselines"
  source_file = local.datastream_baselines_source_file
  required_datastreams = concat(
    module.ms_teams.datastream_names,
    module.snowflake_publish.datastream_names,
  )
}

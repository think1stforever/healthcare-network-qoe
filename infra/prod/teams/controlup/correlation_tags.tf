# Dataset OIDs carry a version that changes on every dataset update; the tag binds to the dataset ID.
resource "observe_correlation_tag" "scout_id_scout" {
  name    = "controlup.scout_id"
  dataset = module.controlup_scout.dataset_oid
  column  = "scout_id"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "scout_id_alert" {
  name    = "controlup.scout_id"
  dataset = module.controlup_alert.dataset_oid
  column  = "scout_id"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "scout_id_test" {
  for_each = local.controlup_test_subtypes

  name    = "controlup.scout_id"
  dataset = module.controlup_test[each.key].dataset_oid
  column  = "scout_id"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "parent_scout_id_net_ping" {
  name    = "controlup.parent_scout_id"
  dataset = module.controlup_test["net_ping"].dataset_oid
  column  = "parent_scout_id"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "hive_id_hive" {
  name    = "controlup.hive_id"
  dataset = module.controlup_hive.dataset_oid
  column  = "hive_id"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "hive_id_alert" {
  name    = "controlup.hive_id"
  dataset = module.controlup_alert.dataset_oid
  column  = "hive_id"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "hive_id_test" {
  for_each = local.controlup_test_subtypes

  name    = "controlup.hive_id"
  dataset = module.controlup_test[each.key].dataset_oid
  column  = "hive_id"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "facility_site" {
  name    = "controlup.facility"
  dataset = module.controlup_site.dataset_oid
  column  = "facility_name"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "facility_hive" {
  name    = "controlup.facility"
  dataset = module.controlup_hive.dataset_oid
  column  = "facility_name"

  lifecycle {
    ignore_changes = [dataset]
  }
}

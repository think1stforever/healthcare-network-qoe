# Dataset OIDs carry a version that changes on every dataset update; the tag binds to the dataset ID.
resource "observe_correlation_tag" "site_code_site" {
  name    = "site_code"
  dataset = module.controlup.site_dataset_oid
  column  = "site_code"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "site_code_hive" {
  name    = "site_code"
  dataset = module.controlup.hive_dataset_oid
  column  = "site_code"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "site_code_sdwan_sites" {
  name    = "site_code"
  dataset = module.sdwan.dataset_access_targets.sdwan_sites.oid
  column  = "site_code"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "region_sdwan_sites" {
  name    = "region"
  dataset = module.sdwan.dataset_access_targets.sdwan_sites.oid
  column  = "region"

  lifecycle {
    ignore_changes = [dataset]
  }
}

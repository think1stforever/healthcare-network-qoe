# Dataset OIDs carry a version that changes on every dataset update; the tag binds to the dataset ID.
resource "observe_correlation_tag" "site_code_caller" {
  name    = "site_code"
  dataset = observe_dataset.call_records.oid
  column  = "caller_site_coded"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "site_code_callee" {
  name    = "site_code"
  dataset = observe_dataset.call_records.oid
  column  = "callee_site_coded"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "site_quality_site_code" {
  name    = "site_code"
  dataset = observe_dataset.site_quality_30m.oid
  column  = "site_code"

  lifecycle {
    ignore_changes = [dataset]
  }
}

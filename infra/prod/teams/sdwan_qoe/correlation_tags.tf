# Dataset OIDs carry a version that changes on every dataset update; the tag binds to the dataset ID.
resource "observe_correlation_tag" "edge_name_link_metrics" {
  name    = "sdwan.edge_name"
  dataset = observe_dataset.link_metrics.oid
  column  = "labels"
  path    = "edge_name"

  lifecycle {
    ignore_changes = [dataset]
  }
}

resource "observe_correlation_tag" "edge_name_link_score_prod" {
  name    = "sdwan.edge_name"
  dataset = observe_dataset.link_score_prod.oid
  column  = "labels"
  path    = "edge_name"

  lifecycle {
    ignore_changes = [dataset]
  }
}

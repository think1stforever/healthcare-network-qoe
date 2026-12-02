# Observe prepends `Reference Tables/` to each label.
resource "observe_reference_table" "call_records_qoe_thresholds" {
  label       = "MS Teams/Call Records QoE Thresholds"
  source_file = "${path.root}/reference-tables/call_records_qoe_thresholds.csv"
  checksum    = filemd5("${path.root}/reference-tables/call_records_qoe_thresholds.csv")
  description = "Enterprise-wide QoE scoring bounds, composite weights, grade bands, and RFC-3550 breach limits for MS Teams Call Records."
  primary_key = ["SiteScope"]

  schema {
    name = "SiteScope"
    type = "string"
  }
  schema {
    name = "rtt_good_ms"
    type = "float64"
  }
  schema {
    name = "rtt_critical_ms"
    type = "float64"
  }
  schema {
    name = "loss_good_pct"
    type = "float64"
  }
  schema {
    name = "loss_critical_pct"
    type = "float64"
  }
  schema {
    name = "jitter_good_ms"
    type = "float64"
  }
  schema {
    name = "jitter_critical_ms"
    type = "float64"
  }
  schema {
    name = "weight_rtt"
    type = "float64"
  }
  schema {
    name = "weight_loss"
    type = "float64"
  }
  schema {
    name = "weight_jitter"
    type = "float64"
  }
  schema {
    name = "weight_rtt_jitter_rtt"
    type = "float64"
  }
  schema {
    name = "weight_rtt_jitter_jitter"
    type = "float64"
  }
  schema {
    name = "weight_rtt_loss_rtt"
    type = "float64"
  }
  schema {
    name = "weight_rtt_loss_loss"
    type = "float64"
  }
  schema {
    name = "weight_jitter_loss_jitter"
    type = "float64"
  }
  schema {
    name = "weight_jitter_loss_loss"
    type = "float64"
  }
  schema {
    name = "grade_excellent_min"
    type = "float64"
  }
  schema {
    name = "grade_good_min"
    type = "float64"
  }
  schema {
    name = "grade_fair_min"
    type = "float64"
  }
  schema {
    name = "grade_poor_min"
    type = "float64"
  }
  schema {
    name = "breach_rtt_ms"
    type = "float64"
  }
  schema {
    name = "breach_loss_pct"
    type = "float64"
  }
  schema {
    name = "breach_jitter_ms"
    type = "float64"
  }
}

resource "observe_reference_table" "call_records_network_classification" {
  label       = "MS Teams/Call Records Network Classification"
  source_file = "${path.root}/reference-tables/call_records_network_classification.csv"
  checksum    = filemd5("${path.root}/reference-tables/call_records_network_classification.csv")
  description = "IP-prefix -> network-type map for MS Teams Call Records caller/callee classification; longest-prefix wins."
  primary_key = ["prefix"]
  label_field = "network_type"

  schema {
    name = "prefix"
    type = "string"
  }
  schema {
    name = "network_type"
    type = "string"
  }
}

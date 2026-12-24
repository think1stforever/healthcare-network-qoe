filter metric = "vceLinkTotRxBytes" or metric = "vceLinkTotTxbytes" or metric = "vceLinkCapacityBpsGaugeRx" or metric = "vceLinkCapacityBpsGaugeTx"
make_col edge_name:string(labels.edge_name), link:string(labels.vceLinkName)
filter not starts_with(edge_name, "LAB")
make_col rx:if(metric = "vceLinkTotRxBytes", value, float64_null()), tx:if(metric = "vceLinkTotTxbytes", value, float64_null())
timechart 30m, rx_max:max(rx), rx_min:min(rx), rx_first:first_not_null(rx), rx_last:last_not_null(rx),
  tx_max:max(tx), tx_min:min(tx), tx_first:first_not_null(tx), tx_last:last_not_null(tx),
  rx_start:min(if(is_null(rx), timestamp_null(), timestamp)), rx_end:max(if(is_null(rx), timestamp_null(), timestamp)),
  tx_start:min(if(is_null(tx), timestamp_null(), timestamp)), tx_end:max(if(is_null(tx), timestamp_null(), timestamp)),
  rx_capacity_bps:avg(if(metric = "vceLinkCapacityBpsGaugeRx" and value > 0, value, float64_null())),
  tx_capacity_bps:avg(if(metric = "vceLinkCapacityBpsGaugeTx" and value > 0, value, float64_null())),
  rx_samples:sum(if(is_null(rx), 0, 1)), tx_samples:sum(if(is_null(tx), 0, 1)),
  group_by(edge_name, link)
make_col rx_span_s:float64(rx_end - rx_start) / 1000000000.0, tx_span_s:float64(tx_end - tx_start) / 1000000000.0
make_col rx_pct:if(rx_span_s > 0 and rx_capacity_bps > 0, 100.0 * (rx_max - rx_min) * 8.0 / rx_span_s / rx_capacity_bps, float64_null()),
  tx_pct:if(tx_span_s > 0 and tx_capacity_bps > 0, 100.0 * (tx_max - tx_min) * 8.0 / tx_span_s / tx_capacity_bps, float64_null())
make_col util_pct:if(rx_pct > tx_pct, rx_pct, tx_pct), tests:if(rx_samples < tx_samples, rx_samples, tx_samples)
make_col no_reset:rx_first = rx_min and rx_last = rx_max and tx_first = tx_min and tx_last = tx_max
filter no_reset and not is_null(rx_pct) and not is_null(tx_pct) and util_pct >= 0 and util_pct <= 100
make_col site_code:substring(replace_regex(edge_name, /^staged_([0-9]+_)?/i, ""), 0, 7)
pick_col _c_valid_from, _c_valid_to, edge_name, link, site_code, tests, util_pct

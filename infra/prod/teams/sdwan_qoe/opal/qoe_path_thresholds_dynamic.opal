filter in(metric, "vcePathRxAveLatency", "vcePathTxAveLatency")
make_col path_id:string(hash(concat_strings(string(labels.edge_name), string(labels.vcePathPeerName), string(labels.vcePathIfIntId), string(labels.vcePathGwAddr), string(labels.vcePathIp), string(labels.instance), string(labels.logical_id))))

timechart 1h, frame(back:24h),
    samples:count(value),
    mean:avg(value),
    sigma:stddev(value),
    group_by(metric, path_id)

make_col sigma_eff:max(sigma, 2.0, 0.1 * mean)
make_col
    Fair:if(samples >= 6, mean + 2 * sigma_eff, float64_null()),
    Critical:if(samples >= 6, mean + 3 * sigma_eff, float64_null())

rename_col MetricName:metric
pick_col _c_valid_from, _c_valid_to, MetricName, path_id, samples, Fair, Critical
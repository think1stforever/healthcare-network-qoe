timechart 1h,
    value:avg(value),
    metric:any(metric),
    labels:any(labels),
    group_by(series_key)

join on(series_key=@Baseline.series_key),
    avgValue:@Baseline.avgValue,
    samples:@Baseline.samples,
    sigma:@Baseline.sigma

make_col sigma_eff:max(sigma, 2.0, 0.1 * avgValue)
make_col
    Fair:if(samples >= 6, avgValue + 2 * sigma_eff, float64_null()),
    Critical:if(samples >= 6, avgValue + 3 * sigma_eff, float64_null())

join on(string(labels.edge_name)=@EdgeDevices.Name), edgeName:@EdgeDevices.Name, hub:string(@EdgeDevices.hubOrder[0])
filter contains(labels.vcePathPeerName, hub)

filter not is_null(hub)
    and not contains(hub, "CLUSTER")
    and not is_null(Critical)
    and not contains(string(labels.vcePathPeerName), "GUEST")

make_col
    isCriticalBreech:int64(value > Critical),
    isFairBreech:int64(value > Fair)

pick_col _c_valid_from, _c_valid_to, metric, labels, value, avgValue, Fair, Critical, edgeName, hub, isCriticalBreech, isFairBreech
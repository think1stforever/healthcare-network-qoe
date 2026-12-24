filter in(metric,
    "vcePathTxLostPktGauge",
    "vcePathRxLostPktGauge",
    "vcePathTxPkt",
    "vcePathRxPkt",
    "vcePathRxAveLatency",
    "vcePathTxAveLatency",
    "vcePathRxJitterGauge",
    "vcePathTxJitterGauge")

timechart 5m,
    vcePathTxLostPct:if(sum(if(metric="vcePathTxPkt", value, 0)) = 0, 0.0,
        (sum(if(metric="vcePathTxLostPktGauge", value, 0)) / sum(if(metric="vcePathTxPkt", value, 0))) * 100),
    vcePathRxLostPct:if(sum(if(metric="vcePathRxPkt", value, 0)) = 0, 0.0,
        (sum(if(metric="vcePathRxLostPktGauge", value, 0)) / sum(if(metric="vcePathRxPkt", value, 0))) * 100),
    vcePathRxAveLatency:any_not_null(if(metric="vcePathRxAveLatency", value, float64_null())),
    vcePathTxAveLatency:any_not_null(if(metric="vcePathTxAveLatency", value, float64_null())),
    vcePathRxJitterGauge:any_not_null(if(metric="vcePathRxJitterGauge", value, float64_null())),
    vcePathTxJitterGauge:any_not_null(if(metric="vcePathTxJitterGauge", value, float64_null())),
    group_by(labels)

make_event
unpivot "metric", "value",
    vcePathRxLostPct,
    vcePathTxLostPct,
    vcePathRxAveLatency,
    vcePathTxAveLatency,
    vcePathRxJitterGauge,
    vcePathTxJitterGauge

filter not is_null(value)

pick_col _c_valid_from, _c_valid_to,
    metric,
    value,
    labels

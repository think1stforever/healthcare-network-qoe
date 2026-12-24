filter in(metric,
    "vceLinkTxJitterGauge",
    "vceLinkRxJitterGauge",
    "vceLinkTxLatencyGauge",
    "vceLinkRxLatencyGauge",
    "vceLinkTxLostPktGauge",
    "vceLinkRxLostPktGauge",
    "vceLinkTotTxPkts",
    "vceLinkTotRxPkts")

align 5m,
    vceLinkTxLostPct:((sum(m("vceLinkTxLostPktGauge")) / sum(m("vceLinkTotTxPkts"))) * 100),
    vceLinkRxLostPct:((sum(m("vceLinkRxLostPktGauge")) / sum(m("vceLinkTotRxPkts"))) * 100),
    vceLinkTxLatencyGauge:any_not_null(m("vceLinkTxLatencyGauge")),
    vceLinkRxLatencyGauge:any_not_null(m("vceLinkRxLatencyGauge")),
    vceLinkTxJitterGauge:any_not_null(m("vceLinkTxJitterGauge")),
    vceLinkRxJitterGauge:any_not_null(m("vceLinkRxJitterGauge"))

make_event
unpivot "metric", "value",
    vceLinkTxLostPct,
    vceLinkRxLostPct,
    vceLinkTxLatencyGauge,
    vceLinkRxLatencyGauge,
    vceLinkTxJitterGauge,
    vceLinkRxJitterGauge

rename_col timestamp:valid_from

filter not is_null(value)

pick_col timestamp,
    metric,
    value,
    labels

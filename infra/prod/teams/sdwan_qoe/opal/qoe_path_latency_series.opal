filter in(metric, "vcePathRxAveLatency", "vcePathTxAveLatency")
make_col series_key:concat_strings(metric, "|", string(labels))

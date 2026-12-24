timechart 1h, frame(back:6h),
    avgValue:avg(value),
    samples:count(value),
    sigma:stddev(value),
    group_by(series_key)

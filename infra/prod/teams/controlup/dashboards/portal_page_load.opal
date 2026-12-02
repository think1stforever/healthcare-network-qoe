filter starts_with(scout_name, "Vendor Portal - Site Load - ") and (hive_id = 1001 or hive_id = 1002 or hive_id = 1003) and status = "success"
make_col m:parse_json(metrics)
make_col contentful_paint_s:float64(m.contentfulPaint) / 1000.0, full_load_s:float64(m.duration) / 1000.0
timechart 15m,
  contentful_paint_p50:percentile(contentful_paint_s, 0.5),
  full_load_p50:percentile(full_load_s, 0.5),
  group_by()
pick_col _c_valid_from, _c_valid_to, "Contentful paint p50 (s)":contentful_paint_p50, "Full load p50 (s)":full_load_p50

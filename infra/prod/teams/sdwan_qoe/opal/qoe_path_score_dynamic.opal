make_col path_id:if(ends_with(metric, "Latency"), string(hash(concat_strings(string(labels.edge_name), string(labels.vcePathPeerName), string(labels.vcePathIfIntId), string(labels.vcePathGwAddr), string(labels.vcePathIp), string(labels.instance), string(labels.logical_id)))), "Static")
make_col is_latency:ends_with(metric, "Latency")

lookup on(metric=@Thresholds.MetricName and path_id=@Thresholds.path_id),
    dynamic_fair:@Thresholds.Fair,
    dynamic_critical:@Thresholds.Critical

lookup on(metric=@QoE_Scores.MetricName),
    static_voice_fair:float64(@QoE_Scores.Voice_Fair),
    static_voice_critical:float64(@QoE_Scores.Voice_Critical),
    static_video_fair:float64(@QoE_Scores.Video_Fair),
    static_video_critical:float64(@QoE_Scores.Video_Critical),
    static_transactional_fair:float64(@QoE_Scores.Transactional_Fair),
    static_transactional_critical:float64(@QoE_Scores.Transactional_Critical),
    metric_type:@QoE_Scores.Metric,
    metric_direction:@QoE_Scores.Direction

make_col
    Voice_Fair:if(is_latency, dynamic_fair, static_voice_fair),
    Voice_Critical:if(is_latency, dynamic_critical, static_voice_critical),
    Video_Fair:if(is_latency, dynamic_fair, static_video_fair),
    Video_Critical:if(is_latency, dynamic_critical, static_video_critical),
    Transactional_Fair:if(is_latency, dynamic_fair, static_transactional_fair),
    Transactional_Critical:if(is_latency, dynamic_critical, static_transactional_critical)

make_col
    VoiceScore:case(is_null(Voice_Fair) or is_null(Voice_Critical), int64_null(),
        value <= Voice_Fair, 10, value < Voice_Critical, 5, true, 0),
    VideoScore:case(is_null(Video_Fair) or is_null(Video_Critical), int64_null(),
        value <= Video_Fair, 10, value < Video_Critical, 5, true, 0),
    TransactionalScore:case(is_null(Transactional_Fair) or is_null(Transactional_Critical), int64_null(),
        value <= Transactional_Fair, 10, value < Transactional_Critical, 5, true, 0)

rename_col timestamp:_c_valid_from
pick_col timestamp,
    metric_type, metric_direction,
    value,
    VoiceScore,
    VideoScore,
    TransactionalScore,
    labels
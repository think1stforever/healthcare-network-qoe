lookup
  on (metric=@QoE_Scores.MetricName),
  Voice_Fair:@QoE_Scores.Voice_Fair,
  Voice_Critical:@QoE_Scores.Voice_Critical,
  Video_Fair:@QoE_Scores.Video_Fair,
  Video_Critical:@QoE_Scores.Video_Critical,
  Transactional_Fair:@QoE_Scores.Transactional_Fair,
  Transactional_Critical:@QoE_Scores.Transactional_Critical,
  metric_type:@QoE_Scores.Metric,
  metric_direction:@QoE_Scores.Direction

make_col
    VideoScore:case(
        value <= Video_Fair, 10,
        value < Video_Critical, 5,
        true, 0
    ),
    VoiceScore:case(
        value <= Voice_Fair, 10,
        value < Voice_Critical, 5,
        true, 0
    ),
    TransactionalScore:case(
        value <= Transactional_Fair, 10,
        value < Transactional_Critical, 5,
        true, 0
    )
pick_col timestamp,
    metric,
    value,
    Voice_Fair, Voice_Critical, VoiceScore,
    Video_Fair, Video_Critical, VideoScore,
    Transactional_Fair, Transactional_Critical, TransactionalScore,
    metric_type, metric_direction,
    labels

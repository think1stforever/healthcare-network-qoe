filter DATASTREAM_TOKEN_ID = "${prod_token_id}"

make_col records_array: FIELDS."records"

flatten_single records_array

make_col
  call_id:            string(_c_records_array_value."id"),
  call_type:          string(_c_records_array_value."type"),
  call_version:       int64(_c_records_array_value."version"),
  call_start:         parse_timestamp(_c_records_array_value."startDateTime", "YYYY-MM-DD\"T\"HH24:MI:SS.FF7\"Z\""),
  call_end:           parse_timestamp(_c_records_array_value."endDateTime", "YYYY-MM-DD\"T\"HH24:MI:SS.FF7\"Z\""),
  call_last_modified: string(_c_records_array_value."lastModifiedDateTime"),
  call_modalities:    string(_c_records_array_value."modalities"),
  sessions_raw:       _c_records_array_value."sessions"

make_col
  call_duration:      duration(call_start, call_end)

drop_col _c_records_array_path, _c_records_array_value, _c_records_array_flattenid, FIELDS

flatten_single sessions_raw

make_col
  session_id:             string(_c_sessions_raw_value."id"),
  session_start:          string(_c_sessions_raw_value."startDateTime"),
  session_end:            string(_c_sessions_raw_value."endDateTime"),
  caller_name:            string(_c_sessions_raw_value."caller"."name"),
  caller_platform:        string(_c_sessions_raw_value."caller"."userAgent"."platform"),
  caller_product_family:  string(_c_sessions_raw_value."caller"."userAgent"."productFamily"),
  caller_cpu_name:        string(_c_sessions_raw_value."caller"."cpuName"),
  caller_cpu_cores:       int64(_c_sessions_raw_value."caller"."cpuCoresCount"),
  caller_cpu_speed_mhz:   int64(_c_sessions_raw_value."caller"."cpuProcessorSpeedInMhz"),
  callee_name:            string(_c_sessions_raw_value."callee"."name"),
  callee_platform:        string(_c_sessions_raw_value."callee"."userAgent"."platform"),
  callee_product_family:  string(_c_sessions_raw_value."callee"."userAgent"."productFamily"),
  segments_raw:           _c_sessions_raw_value."segments"

drop_col _c_sessions_raw_path, _c_sessions_raw_value, _c_sessions_raw_flattenid

flatten_single segments_raw

make_col
  segment_id:    string(_c_segments_raw_value."id"),
  segment_start: string(_c_segments_raw_value."startDateTime"),
  segment_end:   string(_c_segments_raw_value."endDateTime"),
  media_raw:     _c_segments_raw_value."media"

drop_col _c_segments_raw_path, _c_segments_raw_value, _c_segments_raw_flattenid

flatten_single media_raw

make_col
  media_label:                  string(_c_media_raw_value."label"),
  streams_raw:                  _c_media_raw_value."streams",

  caller_ip_raw:                string(_c_media_raw_value."callerNetwork"."ipAddress"),
  caller_reflexive_ip:          string(_c_media_raw_value."callerNetwork"."reflexiveIPAddress"),
  caller_relay_ip:              string(_c_media_raw_value."callerNetwork"."relayIPAddress"),
  caller_subnet:                string(_c_media_raw_value."callerNetwork"."subnet"),
  caller_connection_type:       string(_c_media_raw_value."callerNetwork"."connectionType"),
  caller_transport:             string(_c_media_raw_value."callerNetwork"."networkTransportProtocol"),
  caller_link_speed_bps:        int64(_c_media_raw_value."callerNetwork"."linkSpeed"),
  caller_mac:                   string(_c_media_raw_value."callerNetwork"."macAddress"),
  caller_delay_event_ratio:            float64(_c_media_raw_value."callerNetwork"."delayEventRatio"),
  caller_received_quality_event_ratio: float64(_c_media_raw_value."callerNetwork"."receivedQualityEventRatio"),
  caller_sent_quality_event_ratio:     float64(_c_media_raw_value."callerNetwork"."sentQualityEventRatio"),
  caller_bandwidth_low_event_ratio:    float64(_c_media_raw_value."callerNetwork"."bandwidthLowEventRatio"),
  caller_wifi_signal_strength:         int64(_c_media_raw_value."callerNetwork"."wifiSignalStrength"),
  caller_wifi_band:                    string(_c_media_raw_value."callerNetwork"."wifiBand"),
  caller_wifi_channel:                 int64(_c_media_raw_value."callerNetwork"."wifiChannel"),
  caller_wifi_radio_type:              string(_c_media_raw_value."callerNetwork"."wifiRadioType"),

  callee_ip_raw:                string(_c_media_raw_value."calleeNetwork"."ipAddress"),
  callee_reflexive_ip:          string(_c_media_raw_value."calleeNetwork"."reflexiveIPAddress"),
  callee_relay_ip:              string(_c_media_raw_value."calleeNetwork"."relayIPAddress"),
  callee_subnet:                string(_c_media_raw_value."calleeNetwork"."subnet"),
  callee_connection_type:       string(_c_media_raw_value."calleeNetwork"."connectionType"),
  callee_transport:             string(_c_media_raw_value."calleeNetwork"."networkTransportProtocol"),
  callee_link_speed_bps:        int64(_c_media_raw_value."calleeNetwork"."linkSpeed"),
  callee_mac:                   string(_c_media_raw_value."calleeNetwork"."macAddress"),
  callee_delay_event_ratio:            float64(_c_media_raw_value."calleeNetwork"."delayEventRatio"),
  callee_received_quality_event_ratio: float64(_c_media_raw_value."calleeNetwork"."receivedQualityEventRatio"),
  callee_sent_quality_event_ratio:     float64(_c_media_raw_value."calleeNetwork"."sentQualityEventRatio"),
  callee_bandwidth_low_event_ratio:    float64(_c_media_raw_value."calleeNetwork"."bandwidthLowEventRatio"),
  callee_wifi_signal_strength:         int64(_c_media_raw_value."calleeNetwork"."wifiSignalStrength"),
  callee_wifi_band:                    string(_c_media_raw_value."calleeNetwork"."wifiBand"),
  callee_wifi_channel:                 int64(_c_media_raw_value."calleeNetwork"."wifiChannel"),
  callee_wifi_radio_type:              string(_c_media_raw_value."calleeNetwork"."wifiRadioType"),

  caller_capture_device:        string(_c_media_raw_value."callerDevice"."captureDeviceName"),
  caller_render_device:         string(_c_media_raw_value."callerDevice"."renderDeviceName"),
  caller_sent_signal_level:     int64(_c_media_raw_value."callerDevice"."sentSignalLevel"),
  caller_recv_signal_level:     int64(_c_media_raw_value."callerDevice"."receivedSignalLevel"),
  caller_sent_noise_level:      int64(_c_media_raw_value."callerDevice"."sentNoiseLevel"),
  caller_recv_noise_level:      int64(_c_media_raw_value."callerDevice"."receivedNoiseLevel"),

  callee_capture_device:        string(_c_media_raw_value."calleeDevice"."captureDeviceName"),
  callee_render_device:         string(_c_media_raw_value."calleeDevice"."renderDeviceName"),
  callee_sent_signal_level:     int64(_c_media_raw_value."calleeDevice"."sentSignalLevel"),
  callee_recv_signal_level:     int64(_c_media_raw_value."calleeDevice"."receivedSignalLevel"),
  callee_sent_noise_level:      int64(_c_media_raw_value."calleeDevice"."sentNoiseLevel"),
  callee_recv_noise_level:      int64(_c_media_raw_value."calleeDevice"."receivedNoiseLevel")

make_col
  caller_delay_event_pct:            caller_delay_event_ratio * 100,
  caller_received_quality_event_pct: caller_received_quality_event_ratio * 100,
  caller_sent_quality_event_pct:     caller_sent_quality_event_ratio * 100,
  caller_bandwidth_low_event_pct:    caller_bandwidth_low_event_ratio * 100,
  callee_delay_event_pct:            callee_delay_event_ratio * 100,
  callee_received_quality_event_pct: callee_received_quality_event_ratio * 100,
  callee_sent_quality_event_pct:     callee_sent_quality_event_ratio * 100,
  callee_bandwidth_low_event_pct:    callee_bandwidth_low_event_ratio * 100


leftjoin on(
    ipv4_address_in_network(ipv4(caller_ip_raw), string(@"CIDRs".cidr))
    and string(@"CIDRs".cidr) != "0.0.0.0/0"
  ),
  caller_site_coded: @"CIDRs".site_code

leftjoin on(
    ipv4_address_in_network(ipv4(callee_ip_raw), string(@"CIDRs".cidr))
    and string(@"CIDRs".cidr) != "0.0.0.0/0"
  ),
  callee_site_coded: @"CIDRs".site_code

make_col
  same_site: case(
    is_null(caller_site_coded) or is_null(callee_site_coded), false,
    caller_site_coded = callee_site_coded,                    true,
    true,                                                     false
  )

drop_col _c_media_raw_path, _c_media_raw_value, _c_media_raw_flattenid

make_col
  _caller_ip_norm: case(
    not is_null(caller_reflexive_ip) and caller_reflexive_ip != "", caller_reflexive_ip,
    not is_null(caller_relay_ip)     and caller_relay_ip != "",     caller_relay_ip,
    not is_null(caller_ip_raw)       and caller_ip_raw != "",       caller_ip_raw,
    true, string_null()
  ),
  _callee_ip_norm: case(
    not is_null(callee_reflexive_ip) and callee_reflexive_ip != "", callee_reflexive_ip,
    not is_null(callee_relay_ip)     and callee_relay_ip != "",     callee_relay_ip,
    not is_null(callee_ip_raw)       and callee_ip_raw != "",       callee_ip_raw,
    true, string_null()
  )

make_col
  _caller_p3: split_part(_caller_ip_norm, ".", 1) + "." + split_part(_caller_ip_norm, ".", 2) + "." + split_part(_caller_ip_norm, ".", 3) + ".",
  _caller_p2: split_part(_caller_ip_norm, ".", 1) + "." + split_part(_caller_ip_norm, ".", 2) + ".",
  _caller_p1: split_part(_caller_ip_norm, ".", 1) + ".",
  _caller_v6: split_part(_caller_ip_norm, ":", 1) + ":",
  _callee_p3: split_part(_callee_ip_norm, ".", 1) + "." + split_part(_callee_ip_norm, ".", 2) + "." + split_part(_callee_ip_norm, ".", 3) + ".",
  _callee_p2: split_part(_callee_ip_norm, ".", 1) + "." + split_part(_callee_ip_norm, ".", 2) + ".",
  _callee_p1: split_part(_callee_ip_norm, ".", 1) + ".",
  _callee_v6: split_part(_callee_ip_norm, ":", 1) + ":"

lookup on (_caller_p3 = @"NetClass".prefix), _caller_t3:@"NetClass".network_type
lookup on (_caller_p2 = @"NetClass".prefix), _caller_t2:@"NetClass".network_type
lookup on (_caller_p1 = @"NetClass".prefix), _caller_t1:@"NetClass".network_type
lookup on (_caller_v6 = @"NetClass".prefix), _caller_tv6:@"NetClass".network_type
lookup on (_callee_p3 = @"NetClass".prefix), _callee_t3:@"NetClass".network_type
lookup on (_callee_p2 = @"NetClass".prefix), _callee_t2:@"NetClass".network_type
lookup on (_callee_p1 = @"NetClass".prefix), _callee_t1:@"NetClass".network_type
lookup on (_callee_v6 = @"NetClass".prefix), _callee_tv6:@"NetClass".network_type

make_col
  caller_network_type: case(not is_null(_caller_t3), _caller_t3, not is_null(_caller_t2), _caller_t2, not is_null(_caller_t1), _caller_t1, not is_null(_caller_tv6), _caller_tv6, true, "External / Unknown"),
  callee_network_type: case(not is_null(_callee_t3), _callee_t3, not is_null(_callee_t2), _callee_t2, not is_null(_callee_t1), _callee_t1, not is_null(_callee_tv6), _callee_tv6, true, "External / Unknown")

drop_col _caller_p3, _caller_p2, _caller_p1, _caller_v6, _caller_t3, _caller_t2, _caller_t1, _caller_tv6, _callee_p3, _callee_p2, _callee_p1, _callee_v6, _callee_t3, _callee_t2, _callee_t1, _callee_tv6
drop_col _caller_ip_norm, _callee_ip_norm

make_col
  call_side_classification: case(
    caller_network_type = "Enterprise – VPN"
      and callee_network_type = "Enterprise – VPN",         "Enterprise to Enterprise",
    caller_network_type = "Enterprise – VPN"
      and callee_network_type = "Home – Direct",            "Enterprise to Home",
    caller_network_type = "Home – Direct"
      and callee_network_type = "Enterprise – VPN",         "Home to Enterprise",
    caller_network_type = "Home – Direct"
      and callee_network_type = "Home – Direct",            "Home to Home",
    caller_network_type = "Enterprise – Data Center"
      or  callee_network_type = "Enterprise – Data Center", "Data Center Involved",
    caller_network_type = "Microsoft Relay"
      or  callee_network_type = "Microsoft Relay",          "Microsoft Relay Involved",
    true,                                                   "External / Mixed"
  )

flatten_single streams_raw

make_col
  stream_id:                  string(_c_streams_raw_value."streamId"),
  stream_direction:           string(_c_streams_raw_value."streamDirection"),
  audio_codec:                string(_c_streams_raw_value."audioCodec"),
  video_codec:                string(_c_streams_raw_value."videoCodec"),
  packet_utilization:         int64(_c_streams_raw_value."packetUtilization"),
  avg_jitter:                 string(_c_streams_raw_value."averageJitter"),
  max_jitter:                 string(_c_streams_raw_value."maxJitter"),
  avg_rtt:                    string(_c_streams_raw_value."averageRoundTripTime"),
  max_rtt:                    string(_c_streams_raw_value."maxRoundTripTime"),
  avg_audio_network_jitter:   string(_c_streams_raw_value."averageAudioNetworkJitter"),
  avg_bandwidth_estimate_bps: int64(_c_streams_raw_value."averageBandwidthEstimate"),
  avg_packet_loss_rate:       float64(_c_streams_raw_value."averagePacketLossRate"),
  audio_degradation:          float64(_c_streams_raw_value."averageAudioDegradation"),
  max_packet_loss_rate:       float64(_c_streams_raw_value."maxPacketLossRate"),
  max_audio_network_jitter:   string(_c_streams_raw_value."maxAudioNetworkJitter"),
  concealed_ratio:            float64(_c_streams_raw_value."averageRatioOfConcealedSamples"),
  max_concealed_ratio:        float64(_c_streams_raw_value."maxRatioOfConcealedSamples"),
  fec_used:                   bool(_c_streams_raw_value."isAudioForwardErrorCorrectionUsed"),
  post_fec_loss_rate:         float64(_c_streams_raw_value."postForwardErrorCorrectionPacketLossRate")

drop_col _c_streams_raw_path, _c_streams_raw_value, _c_streams_raw_flattenid

make_col
  rtt_ms:          float64(replace(replace(avg_rtt,    "PT", ""), "S", "")) * 1000,
  max_rtt_ms:      float64(replace(replace(max_rtt,    "PT", ""), "S", "")) * 1000,
  jitter_ms:       float64(replace(replace(avg_jitter, "PT", ""), "S", "")) * 1000,
  max_jitter_ms:   float64(replace(replace(max_jitter, "PT", ""), "S", "")) * 1000,
  packet_loss_pct: avg_packet_loss_rate * 100,
  max_packet_loss_pct:         max_packet_loss_rate * 100,
  max_audio_network_jitter_ms: float64(replace(replace(max_audio_network_jitter, "PT", ""), "S", "")) * 1000,
  concealed_samples_pct:       concealed_ratio * 100,
  max_concealed_samples_pct:   max_concealed_ratio * 100,
  post_fec_loss_pct:           post_fec_loss_rate * 100

make_col _qoe_scope: "ALL"
lookup on (_qoe_scope = @"Thresholds".SiteScope),
  rtt_good_ms:               @"Thresholds".rtt_good_ms,
  rtt_critical_ms:           @"Thresholds".rtt_critical_ms,
  loss_good_pct:             @"Thresholds".loss_good_pct,
  loss_critical_pct:         @"Thresholds".loss_critical_pct,
  jitter_good_ms:            @"Thresholds".jitter_good_ms,
  jitter_critical_ms:        @"Thresholds".jitter_critical_ms,
  weight_rtt:                @"Thresholds".weight_rtt,
  weight_loss:               @"Thresholds".weight_loss,
  weight_jitter:             @"Thresholds".weight_jitter,
  weight_rtt_jitter_rtt:     @"Thresholds".weight_rtt_jitter_rtt,
  weight_rtt_jitter_jitter:  @"Thresholds".weight_rtt_jitter_jitter,
  weight_rtt_loss_rtt:       @"Thresholds".weight_rtt_loss_rtt,
  weight_rtt_loss_loss:      @"Thresholds".weight_rtt_loss_loss,
  weight_jitter_loss_jitter: @"Thresholds".weight_jitter_loss_jitter,
  weight_jitter_loss_loss:   @"Thresholds".weight_jitter_loss_loss,
  breach_rtt_ms:             @"Thresholds".breach_rtt_ms,
  breach_loss_pct:           @"Thresholds".breach_loss_pct,
  breach_jitter_ms:          @"Thresholds".breach_jitter_ms

make_col
  rtt_score: case(
    is_null(rtt_ms),          numeric_null(),
    rtt_ms < rtt_good_ms,     10.0,
    rtt_ms > rtt_critical_ms, 0.0,
    true,                     10.0 - ((rtt_ms - rtt_good_ms) / (rtt_critical_ms - rtt_good_ms) * 10.0)
  ),
  max_rtt_score: case(
    is_null(max_rtt_ms),          numeric_null(),
    max_rtt_ms < rtt_good_ms,     10.0,
    max_rtt_ms > rtt_critical_ms, 0.0,
    true,                         10.0 - ((max_rtt_ms - rtt_good_ms) / (rtt_critical_ms - rtt_good_ms) * 10.0)
  ),
  packet_loss_score: case(
    is_null(packet_loss_pct),            numeric_null(),
    packet_loss_pct < loss_good_pct,     10.0,
    packet_loss_pct > loss_critical_pct, 0.0,
    true,                                10.0 - ((packet_loss_pct - loss_good_pct) / (loss_critical_pct - loss_good_pct) * 10.0)
  ),
  jitter_score: case(
    is_null(jitter_ms),             numeric_null(),
    jitter_ms < jitter_good_ms,     10.0,
    jitter_ms > jitter_critical_ms, 0.0,
    true,                           10.0 - ((jitter_ms - jitter_good_ms) / (jitter_critical_ms - jitter_good_ms) * 10.0)
  )

make_col
  metrics_available: if(not is_null(rtt_score),        1, 0)
                   + if(not is_null(packet_loss_score), 1, 0)
                   + if(not is_null(jitter_score),      1, 0)

make_col
  qoe_score: case(
    metrics_available = 3,
      round((rtt_score * weight_rtt) + (packet_loss_score * weight_loss) + (jitter_score * weight_jitter), 1),
    metrics_available = 2 and not is_null(rtt_score) and not is_null(jitter_score),
      round((rtt_score * weight_rtt_jitter_rtt) + (jitter_score * weight_rtt_jitter_jitter), 1),
    metrics_available = 2 and not is_null(rtt_score) and not is_null(packet_loss_score),
      round((rtt_score * weight_rtt_loss_rtt) + (packet_loss_score * weight_rtt_loss_loss), 1),
    metrics_available = 2 and not is_null(jitter_score) and not is_null(packet_loss_score),
      round((jitter_score * weight_jitter_loss_jitter) + (packet_loss_score * weight_jitter_loss_loss), 1),
    true, numeric_null()
  )

make_col
  rtt_breach:         if(not is_null(rtt_ms),          rtt_ms > breach_rtt_ms,            false),
  packet_loss_breach: if(not is_null(packet_loss_pct), packet_loss_pct > breach_loss_pct, false),
  jitter_breach:      if(not is_null(jitter_ms),       jitter_ms > breach_jitter_ms,      false)

make_col
  any_breach: rtt_breach or packet_loss_breach or jitter_breach

drop_col _qoe_scope, rtt_good_ms, rtt_critical_ms, loss_good_pct, loss_critical_pct, jitter_good_ms, jitter_critical_ms, weight_rtt, weight_loss, weight_jitter, weight_rtt_jitter_rtt, weight_rtt_jitter_jitter, weight_rtt_loss_rtt, weight_rtt_loss_loss, weight_jitter_loss_jitter, weight_jitter_loss_loss, breach_rtt_ms, breach_loss_pct, breach_jitter_ms
timechart 30m,
  call_type:                  any_not_null(call_type),
  call_start:                 any_not_null(call_start),
  call_end:                   any_not_null(call_end),
  call_duration:              any_not_null(call_duration),
  call_modalities:            any_not_null(call_modalities),
  caller_name:                any_not_null(caller_name),
  callee_name:                any_not_null(callee_name),
  caller_platform:            any_not_null(caller_platform),
  callee_platform:            any_not_null(callee_platform),
  caller_ip_raw:              any_not_null(caller_ip_raw),
  caller_reflexive_ip:        any_not_null(caller_reflexive_ip),
  caller_relay_ip:            any_not_null(caller_relay_ip),
  callee_ip_raw:              any_not_null(callee_ip_raw),
  callee_reflexive_ip:        any_not_null(callee_reflexive_ip),
  callee_relay_ip:            any_not_null(callee_relay_ip),
  caller_network_type:        any_not_null(caller_network_type),
  callee_network_type:        any_not_null(callee_network_type),
  call_side_classification:   any_not_null(call_side_classification),
  caller_connection:          any_not_null(caller_connection_type),
  callee_connection:          any_not_null(callee_connection_type),
  caller_transport:           any_not_null(caller_transport),
  callee_transport:           any_not_null(callee_transport),
  caller_capture_device:      any_not_null(caller_capture_device),
  callee_capture_device:      any_not_null(callee_capture_device),
  audio_codec:                any_not_null(audio_codec),
  video_codec:                any_not_null(video_codec),
  avg_rtt_ms:                 avg(rtt_ms),
  avg_jitter_ms:              avg(jitter_ms),
  avg_packet_loss_pct:        avg(packet_loss_pct),
  avg_qoe_score:              avg(qoe_score),
  max_metrics_available:      max(metrics_available),
  rtt_breaches:               sum(if(rtt_breach, 1, 0)),
  packet_loss_breaches:       sum(if(packet_loss_breach, 1, 0)),
  jitter_breaches:            sum(if(jitter_breach, 1, 0)),
  avg_audio_degradation:      avg(audio_degradation),
  max_packet_loss_pct:        max(max_packet_loss_pct),
  max_audio_network_jitter_ms: max(max_audio_network_jitter_ms),
  avg_concealed_samples_pct:  avg(concealed_samples_pct),
  max_concealed_samples_pct:  max(max_concealed_samples_pct),
  fec_used_streams:           sum(if(coalesce(fec_used, false), 1, 0)),
  avg_post_fec_loss_pct:      avg(post_fec_loss_pct),
  total_packets:              sum(packet_utilization),
  caller_delay_event_pct:            max(caller_delay_event_pct),
  caller_received_quality_event_pct: max(caller_received_quality_event_pct),
  caller_sent_quality_event_pct:     max(caller_sent_quality_event_pct),
  caller_bandwidth_low_event_pct:    max(caller_bandwidth_low_event_pct),
  callee_delay_event_pct:            max(callee_delay_event_pct),
  callee_received_quality_event_pct: max(callee_received_quality_event_pct),
  callee_sent_quality_event_pct:     max(callee_sent_quality_event_pct),
  callee_bandwidth_low_event_pct:    max(callee_bandwidth_low_event_pct),
  caller_wifi_signal_strength:       min(caller_wifi_signal_strength),
  callee_wifi_signal_strength:       min(callee_wifi_signal_strength),
  caller_wifi_band:                  any_not_null(caller_wifi_band),
  callee_wifi_band:                  any_not_null(callee_wifi_band),
  caller_wifi_channel:               any_not_null(caller_wifi_channel),
  callee_wifi_channel:               any_not_null(callee_wifi_channel),
  caller_wifi_radio_type:            any_not_null(caller_wifi_radio_type),
  callee_wifi_radio_type:            any_not_null(callee_wifi_radio_type),
  total_streams:              count(),
  caller_site_coded:          any(caller_site_coded),
  callee_site_coded:          any(callee_site_coded),
  same_site:                  any(same_site),
  group_by(call_id)

make_col _qoe_scope: "ALL"
lookup on (_qoe_scope = @"Thresholds".SiteScope),
  grade_excellent_min: @"Thresholds".grade_excellent_min,
  grade_good_min:      @"Thresholds".grade_good_min,
  grade_fair_min:      @"Thresholds".grade_fair_min,
  grade_poor_min:      @"Thresholds".grade_poor_min

make_col
  qoe_grade: case(
    is_null(avg_qoe_score),               "Unknown",
    avg_qoe_score >= grade_excellent_min, "Excellent",
    avg_qoe_score >= grade_good_min,      "Good",
    avg_qoe_score >= grade_fair_min,      "Fair",
    avg_qoe_score >= grade_poor_min,      "Poor",
    true,                                 "Critical"
  ),
  data_completeness: case(
    max_metrics_available = 3, "Full",
    max_metrics_available = 2, "Partial",
    max_metrics_available = 1, "Minimal",
    true,                      "None"
  )

drop_col _qoe_scope, grade_excellent_min, grade_good_min, grade_fair_min, grade_poor_min, max_metrics_available

set_valid_from options(max_time_diff:16h), call_start
set_valid_to options(max_time_diff:16h), call_end
drop_col _c_valid_from, _c_valid_to

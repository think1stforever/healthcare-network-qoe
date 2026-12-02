import re
from pathlib import Path

OPAL = Path(__file__).parents[1] / "infra" / "prod" / "teams" / "ms_teams" / "opal" / "call_records_stage2_main.opal"
ROLLUP_START = "timechart 30m,"
ROLLUP_END = "group_by(call_id)"


def _text():
    return OPAL.read_text(encoding="utf-8")


def _before_rollup(text):
    return text[: text.index(ROLLUP_START)]


def _rollup(text):
    start = text.index(ROLLUP_START)
    return text[start : text.index(ROLLUP_END, start)]


def _after_rollup(text):
    start = text.index(ROLLUP_START)
    return text[text.index(ROLLUP_END, start) + len(ROLLUP_END) :]


def _case_arms(text, column):
    found = re.search(rf"\b{column}: case\((.*?)\n\s*\)", text, re.S)
    assert found, f"{column} case not found"
    return [
        (" ".join(condition.split()), label)
        for condition, label in re.findall(r"^\s*(.+?),\s+\"([A-Za-z]+)\",?\s*$", found.group(1), re.M)
    ]


def test_streams_with_fewer_than_two_metrics_get_no_score():
    before = _before_rollup(_text())
    score = re.search(r"\bqoe_score: case\((.*?)\n\s*\)", before, re.S)
    assert score
    assert "metrics_available = 1" not in score.group(1)
    assert re.search(r"^\s*true,\s+numeric_null\(\)\s*$", score.group(1), re.M)


def test_streams_are_not_graded_one_by_one():
    before = _before_rollup(_text())
    assert "qoe_grade:" not in before
    assert "data_completeness:" not in before
    assert "grade_excellent_min" not in before


def test_rollup_does_not_take_the_grade_from_a_random_stream():
    rollup = _rollup(_text())
    assert "qoe_grade" not in rollup
    assert "data_completeness" not in rollup
    assert re.search(r"^\s*avg_qoe_score:\s+avg\(qoe_score\),\s*$", rollup, re.M)
    assert re.search(r"^\s*max_metrics_available:\s+max\(metrics_available\),\s*$", rollup, re.M)


def test_call_grade_comes_from_the_call_average_score_and_the_thresholds_table():
    after = _after_rollup(_text())
    assert re.search(
        r'make_col _qoe_scope: "ALL"\s+lookup on \(_qoe_scope = @"Thresholds"\.SiteScope\),'
        r'\s+grade_excellent_min:\s+@"Thresholds"\.grade_excellent_min,'
        r'\s+grade_good_min:\s+@"Thresholds"\.grade_good_min,'
        r'\s+grade_fair_min:\s+@"Thresholds"\.grade_fair_min,'
        r'\s+grade_poor_min:\s+@"Thresholds"\.grade_poor_min\s',
        after,
    )
    assert _case_arms(after, "qoe_grade") == [
        ("is_null(avg_qoe_score)", "Unknown"),
        ("avg_qoe_score >= grade_excellent_min", "Excellent"),
        ("avg_qoe_score >= grade_good_min", "Good"),
        ("avg_qoe_score >= grade_fair_min", "Fair"),
        ("avg_qoe_score >= grade_poor_min", "Poor"),
        ("true", "Critical"),
    ]


def test_call_completeness_comes_from_the_best_stream():
    after = _after_rollup(_text())
    assert _case_arms(after, "data_completeness") == [
        ("max_metrics_available = 3", "Full"),
        ("max_metrics_available = 2", "Partial"),
        ("max_metrics_available = 1", "Minimal"),
        ("true", "None"),
    ]


def test_grade_helper_columns_are_dropped_after_the_grade():
    after = _after_rollup(_text())
    drop = re.search(r"^drop_col _qoe_scope, (.+)$", after, re.M)
    assert drop
    assert {c.strip() for c in drop.group(1).split(",")} == {
        "grade_excellent_min",
        "grade_good_min",
        "grade_fair_min",
        "grade_poor_min",
        "max_metrics_available",
    }
    assert after.index("qoe_grade: case(") < drop.start() < after.index("set_valid_from options(")


STREAM_FIELDS = {
    "audio_degradation": 'float64(_c_streams_raw_value."averageAudioDegradation")',
    "max_packet_loss_rate": 'float64(_c_streams_raw_value."maxPacketLossRate")',
    "max_audio_network_jitter": 'string(_c_streams_raw_value."maxAudioNetworkJitter")',
    "concealed_ratio": 'float64(_c_streams_raw_value."averageRatioOfConcealedSamples")',
    "max_concealed_ratio": 'float64(_c_streams_raw_value."maxRatioOfConcealedSamples")',
    "fec_used": 'bool(_c_streams_raw_value."isAudioForwardErrorCorrectionUsed")',
    "post_fec_loss_rate": 'float64(_c_streams_raw_value."postForwardErrorCorrectionPacketLossRate")',
}

NETWORK_FIELDS = {
    "delay_event_ratio": ("float64", "delayEventRatio"),
    "received_quality_event_ratio": ("float64", "receivedQualityEventRatio"),
    "sent_quality_event_ratio": ("float64", "sentQualityEventRatio"),
    "bandwidth_low_event_ratio": ("float64", "bandwidthLowEventRatio"),
    "wifi_signal_strength": ("int64", "wifiSignalStrength"),
    "wifi_band": ("string", "wifiBand"),
    "wifi_channel": ("int64", "wifiChannel"),
    "wifi_radio_type": ("string", "wifiRadioType"),
}

ROLLUP_FIELDS = {
    "avg_audio_degradation": "avg(audio_degradation)",
    "max_packet_loss_pct": "max(max_packet_loss_pct)",
    "max_audio_network_jitter_ms": "max(max_audio_network_jitter_ms)",
    "avg_concealed_samples_pct": "avg(concealed_samples_pct)",
    "max_concealed_samples_pct": "max(max_concealed_samples_pct)",
    "fec_used_streams": "sum(if(coalesce(fec_used, false), 1, 0))",
    "avg_post_fec_loss_pct": "avg(post_fec_loss_pct)",
    "total_packets": "sum(packet_utilization)",
}


def _assign(text, column, expression):
    return re.search(rf"^\s*{re.escape(column)}:\s+{re.escape(expression)},?\s*$", text, re.M)


def test_stream_quality_fields_are_read_from_the_stream():
    before = _before_rollup(_text())
    for column, expression in STREAM_FIELDS.items():
        assert _assign(before, column, expression), column


def test_network_quality_fields_are_read_for_both_sides():
    before = _before_rollup(_text())
    for side in ("caller", "callee"):
        for column, (cast, field) in NETWORK_FIELDS.items():
            expression = f'{cast}(_c_media_raw_value."{side}Network"."{field}")'
            assert _assign(before, f"{side}_{column}", expression), f"{side}_{column}"


def test_ratios_and_durations_are_converted_before_the_rollup():
    before = _before_rollup(_text())
    assert _assign(before, "max_packet_loss_pct", "max_packet_loss_rate * 100")
    assert _assign(
        before,
        "max_audio_network_jitter_ms",
        'float64(replace(replace(max_audio_network_jitter, "PT", ""), "S", "")) * 1000',
    )
    assert _assign(before, "concealed_samples_pct", "concealed_ratio * 100")
    assert _assign(before, "max_concealed_samples_pct", "max_concealed_ratio * 100")
    assert _assign(before, "post_fec_loss_pct", "post_fec_loss_rate * 100")
    for side in ("caller", "callee"):
        for event in ("delay", "received_quality", "sent_quality", "bandwidth_low"):
            assert _assign(before, f"{side}_{event}_event_pct", f"{side}_{event}_event_ratio * 100"), f"{side}_{event}"


def test_rollup_keeps_the_new_quality_columns_per_call():
    rollup = _rollup(_text())
    for column, aggregate in ROLLUP_FIELDS.items():
        assert _assign(rollup, column, aggregate), column
    for side in ("caller", "callee"):
        for event in ("delay", "received_quality", "sent_quality", "bandwidth_low"):
            column = f"{side}_{event}_event_pct"
            assert _assign(rollup, column, f"max({column})"), column
        assert _assign(rollup, f"{side}_wifi_signal_strength", f"min({side}_wifi_signal_strength)")
        for column in ("wifi_band", "wifi_channel", "wifi_radio_type"):
            assert _assign(rollup, f"{side}_{column}", f"any_not_null({side}_{column})"), f"{side}_{column}"


CALL_TIME_WINDOW = "16h"


def test_call_time_columns_keep_a_full_work_day_call():
    lines = [line.strip() for line in _after_rollup(_text()).splitlines()]
    assert f"set_valid_from options(max_time_diff:{CALL_TIME_WINDOW}), call_start" in lines
    assert f"set_valid_to options(max_time_diff:{CALL_TIME_WINDOW}), call_end" in lines
    assert "set_valid_from call_start" not in lines
    assert "set_valid_to call_end" not in lines


def test_stage_two_keeps_only_the_prod_ingest_token():
    first = next(line for line in _text().lstrip("\ufeff").splitlines() if line.strip())
    assert first == 'filter DATASTREAM_TOKEN_ID = "${prod_token_id}"'


MODULE = OPAL.parents[1]
PROD = MODULE.parents[1]


def test_stage_two_renders_the_token_id_from_the_platform_module():
    dataset = (MODULE / "datasets_call_records.tf").read_text(encoding="utf-8")
    expected = (
        'templatefile("${path.module}/opal/call_records_stage2_main.opal", '
        '{ prod_token_id = var.prod_token_id })'
    )
    assert expected in dataset
    assert "pipeline = local.call_records_stage2_pipeline" in dataset
    teams = (PROD / "teams.tf").read_text(encoding="utf-8")
    block = teams[teams.index('module "ms_teams"') :]
    block = block[: block.index("\n}")]
    assert re.search(r"^\s*prod_token_id\s*=\s*var\.ms_teams_prod_token_id\s*$", block, re.M)


def test_the_token_id_variable_rejects_a_full_token():
    variables = (MODULE / "variables.tf").read_text(encoding="utf-8")
    assert 'variable "prod_token_id"' in variables
    assert 'can(regex("^ds[0-9A-Za-z]{10,64}$", var.prod_token_id))' in variables
    root_vars = (PROD / "variables.tf").read_text(encoding="utf-8")
    assert 'variable "ms_teams_prod_token_id"' in root_vars
    token_id = re.search(r'variable "ms_teams_prod_token_id".*?default\s*=\s*"([^"]+)"', root_vars, re.S).group(1)
    assert re.fullmatch(r"ds[0-9A-Za-z]{10,64}", token_id)

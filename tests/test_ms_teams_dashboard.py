from __future__ import annotations

import json
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
DASHBOARD = ROOT / "infra/prod/teams/ms_teams/dashboards"
CALL_RECORDS = "41000023"
DEDUP = "make_col _dedup_rank: window(row_number(), group_by(call_id), order_by(desc(_c_bucket)))"
PERIOD_DEDUP = "make_col _dedup_rank: window(row_number(), group_by(call_id, period_index), order_by(desc(_c_bucket)))"


def load(name):
    return json.loads((DASHBOARD / name).read_text(encoding="utf-8"))


STAGES = {stage["id"]: stage for stage in load("ms_teams_overview.stages.json")}
LAYOUT = load("ms_teams_overview.layout.json")


def single_stat(stage):
    (manager,) = stage["layout"]["managers"]
    vega = manager["vegaVis"]
    assert vega["type"] == "SingleStat"
    return vega


def color(stage):
    vega = single_stat(stage)
    config = vega["yConfig"]["color"]
    assert config["config"]["colorConfigType"] == "Threshold"
    return vega["y"], config["field"], config["config"]["thresholds"]


def test_every_card_runs_the_declared_pipeline_in_the_ui():
    for stage in STAGES.values():
        steps = stage["layout"]["steps"]
        assert [step["type"] for step in steps] == ["InputStep", "unknown"], stage["id"]
        assert steps[1]["opal"] == stage["pipeline"].split("\n"), stage["id"]


def test_every_card_counts_each_call_once_before_it_aggregates():
    for stage in STAGES.values():
        pipeline = stage["pipeline"]
        if stage["id"] == "stage-mtvolwow":
            assert pipeline.index("timewrap 7d") < pipeline.index(PERIOD_DEDUP) < pipeline.index("statsby")
        else:
            assert pipeline.startswith(DEDUP), stage["id"]


def test_every_grid_card_is_a_stage_and_the_health_tiles_are_on_top():
    items = LAYOUT["gridLayout"]["sections"][0]["items"]
    assert {item["card"]["stageId"] for item in items} <= set(STAGES)
    assert len({(item["layout"]["x"], item["layout"]["y"]) for item in items}) == len(items)
    top = {item["card"]["stageId"] for item in items if item["layout"]["y"] == 0}
    assert top == {"stage-mtvolwow", "stage-mtfresh1"}


@pytest.mark.parametrize(
    ("stage_id", "field", "preset", "starting", "boundary", "exceeds"),
    [
        ("stage-mtvolwow", "pct_of_last_week", "PAST_4_HOURS", "Red", 24.95, "Green"),
        ("stage-mtfresh1", "minutes_since_last_call", "PAST_24_HOURS", "Green", 90.5, "Red"),
    ],
)
def test_health_tiles_have_fixed_time_and_red_thresholds(stage_id, field, preset, starting, boundary, exceeds):
    stage = STAGES[stage_id]
    layout = stage["layout"]
    assert layout["hasCustomTimeOverride"] is True
    assert layout["stageTimeRange"]["timeRangeInfo"]["presetType"] == preset
    assert [i["datasetId"] for i in layout["inputList"]] == [CALL_RECORDS]
    y, color_field, thresholds = color(stage)
    assert y == color_field == field
    assert thresholds == {"startingColor": starting, "thresholds": [{"value": boundary, "exceedsColor": exceeds}]}
    assert f"make_col {field}:" in stage["pipeline"]


@pytest.mark.parametrize(
    ("value", "colour"),
    [(0.0, "Red"), (24.9, "Red"), (25.0, "Green"), (100.0, "Green")],
)
def test_volume_boundary_is_red_only_below_25_percent(value, colour):
    _, _, thresholds = color(STAGES["stage-mtvolwow"])
    above = [t for t in thresholds["thresholds"] if value >= t["value"]]
    assert (above[-1]["exceedsColor"] if above else thresholds["startingColor"]) == colour


@pytest.mark.parametrize(
    ("value", "colour"),
    [(0.0, "Green"), (90.0, "Green"), (91.0, "Red"), (1440.0, "Red")],
)
def test_freshness_boundary_is_red_only_above_90_minutes(value, colour):
    _, _, thresholds = color(STAGES["stage-mtfresh1"])
    above = [t for t in thresholds["thresholds"] if value >= t["value"]]
    assert (above[-1]["exceedsColor"] if above else thresholds["startingColor"]) == colour


def test_health_tiles_give_a_red_value_when_there_is_no_input():
    assert "round(100.0 * calls_now / calls_last_week, 1), 0.0)" in STAGES["stage-mtvolwow"]["pipeline"]
    assert ", 1440.0)" in STAGES["stage-mtfresh1"]["pipeline"]


KPI_TILES = ("stage-x98px2f3", "stage-fjd3kr9p", "stage-w5z00oem", "stage-i2d9w089", "stage-cfgmfb9y", "stage-zy6wlozi")


def test_kpi_tiles_without_a_platform_threshold_are_neutral():
    for stage_id in KPI_TILES:
        y, color_field, thresholds = color(STAGES[stage_id])
        assert color_field == y, stage_id
        assert thresholds == {"thresholds": [], "startingColor": "Default"}, stage_id

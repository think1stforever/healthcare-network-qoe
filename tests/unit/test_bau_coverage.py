import pytest

from observe_ingest.bau_coverage import (
    EDGE_TABLES,
    build_bau_registry_coverage_sql,
    evaluate_bau_registry_coverage,
)


def _rows(counts):
    return [
        {"FEATURE_TABLE": table, "LABEL": label, "EDGE_COUNT": count}
        for table in EDGE_TABLES
        for label, count in counts.items()
    ]


FULL = {"inc": 40, **{f"bau-d{day}": 40 for day in range(1, 8)}}


def test_coverage_sql_selects_inc_and_every_bau_day_window_for_both_edge_tables():
    sql = build_bau_registry_coverage_sql()
    windows = {
        "inc": ("2026-09-15 21:15:00", "2026-09-16 04:15:00"),
        "bau-d1": ("2026-09-08 21:10:00", "2026-09-09 21:10:00"),
        "bau-d7": ("2026-09-14 21:10:00", "2026-09-15 21:10:00"),
    }
    for table in EDGE_TABLES:
        for label, (start, end) in windows.items():
            assert f"('{table}','{label}',TO_TIMESTAMP_NTZ('{start}'),TO_TIMESTAMP_NTZ('{end}'))" in sql
        assert f"COUNT(DISTINCT EDGE_ID) AS EDGE_COUNT FROM TELEMETRY_STG.{table}" in sql
    assert sql.count("TO_TIMESTAMP_NTZ(") == 2 * 8 * 2
    assert "M.STATUS='COMPLETED' AND M.REPLAY_MODE='as_of_event'" in sql
    assert not any(word in sql.upper() for word in ("INSERT", "UPDATE", "DELETE", "MERGE"))


def test_full_coverage_is_ok():
    summary = evaluate_bau_registry_coverage(_rows(FULL))
    assert summary["status"] == "OK"
    assert summary["tables"]["QOE_FEAT_SDWAN_LINK_5M"]["days"]["4"] == {"edge_count": 40, "status": "OK"}


@pytest.mark.parametrize("short", [{"bau-d3": 37}, {"inc": 41, "bau-d7": 41}, {"bau-d7": 45}])
def test_short_day_reports_registry_coverage_low_with_counts_only(short):
    summary = evaluate_bau_registry_coverage(_rows({**FULL, **short}))
    assert summary["status"] == "REGISTRY_COVERAGE_LOW"
    heartbeat = summary["tables"]["QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M"]
    low_days = [day for day, item in heartbeat["days"].items() if item["status"] == "REGISTRY_COVERAGE_LOW"]
    assert low_days
    assert set(heartbeat) == {"expected_edge_count", "day7_edge_count", "days"}


def test_missing_day_or_reference_is_incomplete():
    without_day = {label: count for label, count in FULL.items() if label != "bau-d2"}
    summary = evaluate_bau_registry_coverage(_rows(without_day))
    assert summary["status"] == "INCOMPLETE"
    assert summary["tables"]["QOE_FEAT_SDWAN_LINK_5M"]["days"]["2"] == {"edge_count": None, "status": "MISSING"}
    without_inc = {label: count for label, count in FULL.items() if label != "inc"}
    assert evaluate_bau_registry_coverage(_rows(without_inc))["status"] == "INCOMPLETE"


def test_cli_requires_credentials_in_the_environment(monkeypatch, capsys):
    from scripts.qoe_bau_registry_coverage import main

    monkeypatch.delenv("SNOWFLAKE_DEPLOY_USER", raising=False)
    monkeypatch.delenv("SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN", raising=False)
    assert main() == 2
    assert "SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN" in capsys.readouterr().err

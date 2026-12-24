import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INFRA_ROOT = ROOT / "infra" / "prod"
ROUTE_CONFIG = INFRA_ROOT / "teams" / "sdwan_qoe" / "datasets_qoe_obs_sync.dev.tf"
ROUTE_DEFINITIONS = INFRA_ROOT / "teams" / "sdwan_qoe" / "obs_sync_route_definitions.tf"
ROUTE_TEMPLATES = {
    "site_qoe": "opal/obs_sync_site_qoe.opal.tftpl",
    "component_score": "opal/obs_sync_component_score.opal.tftpl",
    "edge_score": "opal/obs_sync_edge_score.opal.tftpl",
    "path_score": "opal/obs_sync_path_score.opal.tftpl",
}
ROUTE_TABLES_AND_DATASETS = {
    "site_qoe": (
        "NETOPS_DB.TELEMETRY_STG.QOE_V2_SITE_QOE",
        "SDWAN/QoE/V2_Site_Score/Dev",
    ),
    "component_score": (
        "NETOPS_DB.TELEMETRY_STG.QOE_V2_COMPONENT_SCORE",
        "SDWAN/QoE/V2_Component_Score/Dev",
    ),
    "edge_score": (
        "NETOPS_DB.TELEMETRY_STG.QOE_V2_EDGE_SCORE",
        "SDWAN/QoE/V2_Edge_Score/Dev",
    ),
    "path_score": (
        "NETOPS_DB.TELEMETRY_STG.QOE_V2_PATH_SCORE",
        "SDWAN/QoE/V2_Path_Score/Dev",
    ),
}
EXPECTED_TYPED_FIELDS = {
    "site_qoe": (
        "site_score:float64(EXTRA.values.site_score)",
        "site_state:string(EXTRA.values.site_state)",
        "measured_component_count:int64(EXTRA.values.measured_component_count)",
        "measured_component_set_json:string(EXTRA.values.measured_component_set)",
        "component_scores_json:string(EXTRA.values.component_scores)",
    ),
    "component_score": (
        "score_value:float64(EXTRA.values.score_value)",
        "component_state:string(EXTRA.values.component_state)",
        "age_s:int64(EXTRA.values.age_s)",
        "age_is_upper_bound:bool(EXTRA.values.age_is_upper_bound)",
    ),
    "edge_score": (
        "edge_score:float64(EXTRA.values.edge_score)",
        "availability_state:string(EXTRA.values.availability_state)",
        "destination_count:int64(EXTRA.values.destination_count)",
        "confidence:float64(EXTRA.values.confidence)",
    ),
    "path_score": (
        "path_score:float64(EXTRA.values.path_score)",
        "score_coverage:string(EXTRA.values.score_coverage)",
        "b9_consecutive_ticks:int64(EXTRA.values.b9_consecutive_ticks)",
        "b9_triggered:bool(EXTRA.values.b9_triggered)",
    ),
}


def test_route_table_and_dataset_identities_are_fixed_to_dev_contract():
    definitions = ROUTE_DEFINITIONS.read_text()
    resource_config = ROUTE_CONFIG.read_text()
    for route, (source_table, dataset_name) in ROUTE_TABLES_AND_DATASETS.items():
        assert re.search(rf"(?m)^\s+{route}\s*=\s*{{", definitions)
        assert re.search(rf'(?m)^\s+source_table\s*=\s*"{re.escape(source_table)}"$', definitions)
        assert re.search(rf'(?m)^\s+dataset_name\s*=\s*"{re.escape(dataset_name)}"$', definitions)
        assert re.search(rf'(?m)^\s+pipeline_template\s*=\s*"{re.escape(ROUTE_TEMPLATES[route])}"$', definitions)
    assert 'resource "observe_dataset" "qoe_v2_route_datasets"' in resource_config
    assert 'module "' not in resource_config and "locals {" not in resource_config


def test_each_pipeline_filters_authenticated_token_before_body_route_and_environment():
    for route, relative_path in ROUTE_TEMPLATES.items():
        pipeline = (INFRA_ROOT / "teams" / "sdwan_qoe" / relative_path).read_text()
        lines = [line.strip() for line in pipeline.splitlines() if line.strip()]
        token_filter_index = next(i for i, line in enumerate(lines) if line.startswith("filter DATASTREAM_TOKEN_ID"))
        body_filter_index = next(i for i, line in enumerate(lines) if line.startswith("filter environment ="))
        assert token_filter_index == 0
        assert token_filter_index < body_filter_index
        assert f'filter environment = "dev" and route = "{route}"' in pipeline
        assert "EXTRA.path" not in pipeline


def test_each_pipeline_projects_the_event_contract_without_revision_precedence():
    for route, relative_path in ROUTE_TEMPLATES.items():
        pipeline = (INFRA_ROOT / "teams" / "sdwan_qoe" / relative_path).read_text()
        assert "tick_end_utc:parse_isotime(string(EXTRA.tick_end_utc))" in pipeline
        assert "make_event tick_end_utc" in pipeline
        assert "set_timestamp options(max_time_diff:1h), tick_end_utc" in pipeline
        assert "dedup event_id, payload_hash" in pipeline
        assert "union " not in pipeline
        assert "row_number" not in pipeline
        assert all(field in pipeline for field in EXPECTED_TYPED_FIELDS[route])


def test_token_interpolation_is_json_escaped_and_disabled_by_default():
    route_config = ROUTE_CONFIG.read_text()
    root_variables = (INFRA_ROOT / "variables.tf").read_text()
    module_variables = (INFRA_ROOT / "teams" / "sdwan_qoe" / "variables.tf").read_text()
    root_wiring = (INFRA_ROOT / "teams.tf").read_text()
    route_switch = re.search(r'(?ms)^variable "obs_sync_qoe_v2_routes_enabled"\s*\{(.*?)^\}', root_variables).group(1)
    root_token_id = re.search(r'(?ms)^variable "obs_sync_observe_dev_token_id"\s*\{(.*?)^\}', root_variables).group(1)
    module_token_id = re.search(
        r'(?ms)^variable "obs_sync_observe_dev_token_id"\s*\{(.*?)^\}', module_variables
    ).group(1)
    assert "token_id_literal = jsonencode(var.obs_sync_observe_dev_token_id)" in route_config
    assert re.search(r"\bdefault\s*=\s*false\b", route_switch)
    assert re.search(r"\bdefault\s*=\s*null\b", root_token_id)
    assert re.search(r"\bnullable\s*=\s*true\b", root_token_id)
    assert 'regex("^ds[0-9A-Za-z]{10,64}$", var.obs_sync_observe_dev_token_id)' in module_token_id
    assert re.search(r"obs_sync_qoe_v2_routes_enabled\s*=\s*var\.obs_sync_qoe_v2_routes_enabled", root_wiring)
    assert re.search(r"obs_sync_observe_dev_token_id\s*=\s*var\.obs_sync_observe_dev_token_id", root_wiring)
    assert re.search(
        r"obs_sync_snowflake_publish_dataset_oid\s*=\s*module\.snowflake_publish\.datastream_dataset_oid",
        root_wiring,
    )


def test_route_datasets_use_five_minute_freshness_and_s5a_input():
    route_config = ROUTE_CONFIG.read_text()
    resource_config = route_config.split('resource "observe_dataset" "qoe_v2_route_datasets"', 1)[1]
    assert re.search(r"for_each\s*=\s*var\.obs_sync_qoe_v2_routes_enabled", resource_config)
    assert re.search(r'freshness\s*=\s*"5m0s"', resource_config)
    assert re.search(
        r'inputs\s*=\s*\{\s*"Snowflake_QoE_Publish"\s*=\s*regex\(\s*local\.sdwan_qoe_input_oid_pattern\s*,\s*var\.obs_sync_snowflake_publish_dataset_oid\s*\)\s*\}',
        resource_config,
        re.S,
    )
    assert re.search(
        r"object_tags\s*=\s*merge\("
        r"var\.production_dataset_object_tags, var\.team_object_tags, \{\s*"
        r'environment\s*=\s*"dev"\s*\}\)',
        resource_config,
    )

from __future__ import annotations

import argparse
import csv
import importlib
import json
import math
import os
import re
import stat
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from observe_ingest.route_manifest import E2E_MANIFEST_VERSION, load_route_manifest
from observe_ingest.run_id import new_run_id
from scripts.qoe_v2_sql_check import QOE_V2_STATEMENT_KINDS

ANALYSIS_STORIES = frozenset({
    "STG0101",
    "STG0102",
    "STG0103",
    "STG0104",
    "STG0105",
})
ANALYSIS_COMMANDS = {
    "STG0101_latency_threshold_validation": (
        "--start", "{window_start}", "--end", "{window_end}", "--out", "{output}", "--report", "{report}",
    ),
    "STG0102_entity_resolution": (
        "--as-of", "2026-09-15", "--out", "{output}", "--report", "{report}",
    ),
    "STG0103_five_minute_grid": (
        "--kind", "all", "--out", "{output}", "--report", "{report}",
        "--window-start", "{window_start}", "--window-end", "{window_end}",
    ),
    "STG0104_component_registry": ("--out", "{output}", "--report", "{report}"),
    "STG0105_event_registry": ("--out", "{output}"),
}
SNOWFLAKE_STORIES = frozenset({"STG0201", "STG0202"})
ALLOWED_STORIES = ANALYSIS_STORIES | SNOWFLAKE_STORIES
RUN_MODES = frozenset({"as_known", "as_of_event"})
_datasets_env = os.environ.get("SNOWFLAKE_DATASETS", "")
SNOWFLAKE_DATASETS = (
    tuple(item.strip() for item in _datasets_env.split(",") if item.strip())
    if _datasets_env.strip()
    else (
        os.environ.get("DS_SDWAN_PROMETHEUS", "41000001"),
        os.environ.get("DS_QOE_RAW_EVENTS", "41000016"),
    )
)
SNOWFLAKE_ACCOUNT = os.environ.get("SNOWFLAKE_ACCOUNT", "orgname-accountname")
SNOWFLAKE_ROLE = os.environ.get("SNOWFLAKE_ROLE", "HEALTH_OPS_ENG_ROLE")
SNOWFLAKE_DATABASE = os.environ.get("SNOWFLAKE_DATABASE", "HEALTH_OPS_DB")
SNOWFLAKE_SCHEMA = os.environ.get("SNOWFLAKE_SCHEMA", "STG_OBSERVE")
SNOWFLAKE_SCHEMA_FQN = f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}"
SNOWFLAKE_WAREHOUSE = os.environ.get("SNOWFLAKE_WAREHOUSE", "HEALTH_OPS_WH_S")
_notebook_name = os.environ.get("SNOWFLAKE_NOTEBOOK_NAME", "OBSERVE_INGEST_QOE")
SNOWFLAKE_NOTEBOOK = f"{SNOWFLAKE_SCHEMA_FQN}.{_notebook_name}"
SNOWFLAKE_NOTEBOOK_MAIN_FILE = f"{_notebook_name}.ipynb"
SNOWFLAKE_NOTEBOOK_RUNTIME = "SYSTEM$WAREHOUSE_RUNTIME"
SNOWFLAKE_RUN_TABLE = f"{SNOWFLAKE_SCHEMA_FQN}.OBSERVE_INGEST_RUN"
SNOWFLAKE_LANDING_TABLE = f"{SNOWFLAKE_SCHEMA_FQN}.OBSERVE_RAW_LANDING"
OBSERVE_EAI = os.environ.get("OBSERVE_EAI", "QOE_OBSERVE_EAI")
OBSERVE_SECRET = f"{SNOWFLAKE_SCHEMA_FQN}.QOE_OBSERVE_API_SECRET"
OBSERVE_SECRET_ALIAS = "cred"
SNOWFLAKE_REQUIRED_GRANTS = (
    ("USAGE", "SECRET", OBSERVE_SECRET),
    ("READ", "SECRET", OBSERVE_SECRET),
    ("USAGE", "INTEGRATION", OBSERVE_EAI),
    ("OWNERSHIP", "NOTEBOOK", SNOWFLAKE_NOTEBOOK),
)
INC_REPLAY_START_UTC = datetime(2026, 9, 15, 21, 15, tzinfo=timezone.utc)
INC_REPLAY_END_UTC = datetime(2026, 9, 16, 4, 15, tzinfo=timezone.utc)
IPV4_PATTERN = re.compile(
    r"(?<![0-9.])(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])"
    r"(?:\.(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])){3}(?![0-9.])"
)
LOGICAL_ID_VALUE_PATTERN = re.compile(
    r"(?i)(?:[\"'`]?logical[_-]?id[\"'`]?|[\"'`]?canonical_edge_key[\"'`]?)"
    r"\s*[:=]\s*[\"'`]?([a-z0-9][a-z0-9_.:/-]*)"
)
UUID_PATTERN = re.compile(
    r"(?i)\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b"
)
LOGICAL_ID_COLUMNS = frozenset({"logical_id", "logicalid", "canonical_edge_key", "edge_logical_id"})
TERRAFORM_VARIABLES = (
    "azure_subscription_id",
    "observe_customer_id",
    "key_vault_name",
    "key_vault_resource_group_name",
    "observe_api_token_secret_name",
)
SNOWFLAKE_NOTEBOOK_ARGUMENTS = frozenset({
    "RUN_ID",
    "DATASET_ID",
    "WINDOW_START_UTC",
    "WINDOW_END_UTC",
    "INCIDENT_ID",
    "OPAL_PIPELINE",
    "ROW_COUNT",
    "OBSERVE_BASE_URL",
    "OBSERVE_CUSTOMER_ID",
    "QOE_REPLAY_MODE",
    "MANIFEST_VERSION",
})
ANALYSIS_COUNT_SOURCES = {
    "STG0101_latency_threshold_validation": ("dynamic_threshold_summary.csv", ("n",)),
    "STG0102_entity_resolution": ("census_by_method.csv", ("edges",)),
    "STG0103_five_minute_grid": (
        "snowflake_reconciliation_projection.csv", ("expected_rows", "observed_rows", "missing_rows", "guarded_rows"),
    ),
    "STG0104_component_registry": (
        "summary.json", ("site_count", "tick_count", "site_record_count", "component_record_count"),
    ),
    "STG0105_event_registry": (
        "primary_site_sdwan_successful_polls_5m.csv", ("successful_edge_count", "successful_metric_rows"),
    ),
}
ANALYSIS_COUNT_CSV_HEADERS = {
    "STG0101_latency_threshold_validation": frozenset({"Direction", "n"}) | {
        f"{traffic_class}_{kind}_{suffix}"
        for traffic_class in ("Voice", "Video", "Transactional")
        for kind in ("Fair", "Critical")
        for suffix in ("min", "p50", "p95", "max", "floor")
    },
    "STG0102_entity_resolution": frozenset({"join_method", "join_confidence", "edges", "pct"}),
    "STG0103_five_minute_grid": frozenset({
        "tick_utc", "source_family", "expected_rows", "observed_rows", "missing_rows", "guarded_rows",
        "guard_inputs_numerator", "guard_inputs_denominator", "projection_schema_version",
        "registry_dataset_id", "query_hash",
    }),
    "STG0105_event_registry": frozenset({
        "event_id", "registry_version", "source_dataset_id", "bucket_start_utc", "bucket_end_utc",
        "phase", "site_code", "successful_edge_count", "successful_metric_rows", "poll_outcome",
    }),
}
ARTIFACT_ANALYSIS_DIRS = frozenset({
    "STG0101_latency_threshold_validation",
    "STG0102_entity_resolution",
    "STG0103_five_minute_grid",
    "STG0104_component_registry",
    "STG0105_event_registry",
})
ARTIFACT_CSV_SCHEMAS = {
    "STG0101_latency_threshold_validation/dynamic_threshold_summary.csv": None,
    "STG0101_latency_threshold_validation/static_reference.csv": None,
    "STG0101_latency_threshold_validation/score_sample.csv": None,
    "STG0102_entity_resolution/census_by_method.csv": (
        "join_method", "join_confidence", "edges", "pct",
    ),
    "STG0102_entity_resolution/entity_resolution.csv": (
        "edge_key_hash", "facility_hash", "join_method", "join_confidence", "unresolved_reason",
    ),
    "STG0102_entity_resolution/unresolved_edges.csv": (
        "edge_key_hash", "facility_hash", "unresolved_reason", "owner_action",
    ),
    "STG0103_five_minute_grid/fleet_timeline_path.csv": (
        "bucket", "reporting", "fleet_missing_pct", "guard_fires",
    ),
    "STG0103_five_minute_grid/outage_cohort_path.csv": (
        "path_hash", "bucket", "missing", "unavailable", "samples", "consecutive_miss", "age_s",
    ),
    "STG0104_component_registry/coverage.csv": (
        "site_key_hash", "bucket", "state", "score", "confidence",
        "components_measured", "components_total", "join_confidence",
    ),
    "STG0104_component_registry/registry_snapshot.csv": (
        "component", "definition_version", "source_dataset_ids", "source_layer",
        "provenance", "readiness", "no_data_behavior",
    ),
}
ARTIFACT_RECORD_KEYS = frozenset({
    "record_version", "definition_version", "weight_profile_id", "site_key_hash", "ts_utc",
    "incident_id", "replay_run_id", "replay_phase", "replay_clock_utc",
    "source_event_time_bound_utc", "join_method", "join_confidence", "unresolved_reason",
    "overall", "components", "lineage", "state", "score", "confidence", "band",
    "gate_reason", "components_measured", "components_total", "component", "registry_ref",
    "provenance", "source_layer", "source_dataset_ids", "ingestion_run", "weight_used",
    "no_data", "evidence", "metric", "value", "value_max", "value_last", "baseline",
    "threshold", "contribution", "samples", "expected_paths", "present_paths", "missing_paths",
    "missing_path_keys", "missing", "consecutive_miss", "age_s", "fleet_guard_fired",
    "unavailable", "path_key_hash", "edge_key_hash", "ip_hash", "entity_resolution_version",
    "grid_version", "reference_table_versions", "qoe_ref_components", "qoe_ref_weight_profiles",
    "grid", "entity_resolution",
})
ARTIFACT_RECORD_NUMERIC_KEYS = frozenset({
    "score", "confidence", "components_measured", "components_total", "weight_used", "value",
    "value_max", "value_last", "baseline", "threshold", "contribution", "samples",
    "expected_paths", "present_paths", "missing_paths", "consecutive_miss", "age_s",
})


def parse_stories(value: str) -> list[str]:
    stories = []
    for raw in value.split(","):
        item = raw.strip().upper()
        if item.startswith("STG#"):
            item = "STG" + item[4:]
        if item.isdigit():
            item = "STG" + item
        if not re.fullmatch(r"STG[0-9]{4}", item) or item not in ALLOWED_STORIES:
            raise ValueError(f"unsupported story: {raw.strip() or '<empty>'}")
        if item not in stories:
            stories.append(item)
    if not stories:
        raise ValueError("at least one story must be selected")
    return stories


def parse_utc(value: str) -> datetime:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", value):
        raise ValueError("window values must use UTC Z format YYYY-MM-DDTHH:MM:SSZ")
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError as error:
        raise ValueError("window contains an invalid UTC date or time") from error


def _snowflake_manifest_window() -> tuple[str, str]:
    try:
        manifest = load_route_manifest(version=E2E_MANIFEST_VERSION)
        start = parse_utc(manifest.incident_window["start_utc"])
        end = parse_utc(manifest.incident_window["end_utc"])
    except (KeyError, OSError, TypeError, ValueError):
        raise ValueError("E2E route manifest has no valid pinned incident window") from None
    if (
        end <= start
        or start > INC_REPLAY_START_UTC
        or end < INC_REPLAY_END_UTC
        or end - start > timedelta(days=7)
    ):
        council_start = INC_REPLAY_START_UTC.strftime("%Y-%m-%dT%H:%M:%SZ")
        council_end = INC_REPLAY_END_UTC.strftime("%Y-%m-%dT%H:%M:%SZ")
        raise ValueError(
            f"pinned E2E manifest window must contain the council replay window [{council_start}, {council_end})"
        )
    return start.strftime("%Y-%m-%dT%H:%M:%SZ"), end.strftime("%Y-%m-%dT%H:%M:%SZ")


def analysis_command_args(
    directory: str, window_start: str, window_end: str, output: str, report: str,
) -> list[str]:
    if directory not in ANALYSIS_COMMANDS:
        raise ValueError(f"unsupported analysis directory: {directory}")
    values = {"window_start": window_start, "window_end": window_end, "output": output, "report": report}
    return [argument.format_map(values) for argument in ANALYSIS_COMMANDS[directory]]


def build_plan(stories: str, start: str, end: str, mode: str, analysis_root: Path) -> dict:
    selected = parse_stories(stories)
    if mode not in RUN_MODES:
        raise ValueError("mode must be as_known or as_of_event")
    start_time = parse_utc(start)
    end_time = parse_utc(end)
    if end_time <= start_time:
        raise ValueError("window end must be later than window start")
    duration = end_time - start_time
    if duration > timedelta(days=7):
        raise ValueError("analysis window must be no longer than seven days")
    snowflake_selected = any(story in SNOWFLAKE_STORIES for story in selected)
    snowflake_window_start, snowflake_window_end = (
        _snowflake_manifest_window() if snowflake_selected else (None, None)
    )
    analysis_dirs = []
    analysis_skipped = []
    for story in selected:
        if story not in ANALYSIS_STORIES:
            continue
        matches = [analysis_root / name for name in ANALYSIS_COMMANDS if name.split("_")[0] == story]
        if not matches or not matches[0].is_dir() or not (matches[0] / "run.py").is_file():
            analysis_skipped.append(story)
            continue
        analysis_dirs.append(matches[0].name)
    return {
        "story_ids": selected,
        "analysis_dirs": analysis_dirs,
        "analysis_skipped": analysis_skipped,
        "snowflake_selected": snowflake_selected,
        "window_start_utc": start,
        "window_end_utc": end,
        "snowflake_window_start_utc": snowflake_window_start,
        "snowflake_window_end_utc": snowflake_window_end,
        "mode": mode,
    }


def write_plan_outputs(plan: dict, output: Path) -> None:
    values = {
        "stories": ",".join(plan["story_ids"]),
        "analysis_dirs": ",".join(plan["analysis_dirs"]),
        "analysis_matrix": json.dumps([
            {"story_id": directory.split("_", 1)[0], "directory": directory}
            for directory in plan["analysis_dirs"]
        ], separators=(",", ":")),
        "analysis_skipped": ",".join(plan["analysis_skipped"]),
        "analysis_count": str(len(plan["analysis_dirs"])),
        "snowflake_selected": str(plan["snowflake_selected"]).lower(),
        "window_start_utc": plan["window_start_utc"],
        "window_end_utc": plan["window_end_utc"],
        "snowflake_window_start_utc": plan["snowflake_window_start_utc"] or "",
        "snowflake_window_end_utc": plan["snowflake_window_end_utc"] or "",
        "mode": plan["mode"],
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("a", encoding="utf-8") as handle:
        for name, value in values.items():
            handle.write(f"{name}={value}\n")


def _terraform_variable_defaults(variables_file: Path) -> dict[str, str]:
    text = variables_file.read_text(encoding="utf-8")
    values = {}
    block_pattern = re.compile(r'(?ms)^variable\s+"([^"]+)"\s*\{(.*?)^\}')
    default_pattern = re.compile(r'(?m)^\s*default\s*=\s*"([^"]*)"\s*$')
    for block in block_pattern.finditer(text):
        name, body = block.groups()
        match = default_pattern.search(body)
        if match:
            values[name] = match.group(1)
    return values


def _terraform_tfvars(tfvars_file: Path | None) -> dict[str, str]:
    if tfvars_file is None or not tfvars_file.is_file():
        return {}
    values = {}
    assignment = re.compile(r'^\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"([^"]*)"\s*(?:#.*)?$')
    for line in tfvars_file.read_text(encoding="utf-8").splitlines():
        if line.lstrip().startswith(("#", "//")):
            continue
        match = assignment.match(line)
        if match:
            values[match.group(1)] = match.group(2)
    return values


def terraform_settings(variables_file: Path, tfvars_file: Path | None = None) -> dict[str, str]:
    values = _terraform_variable_defaults(variables_file)
    values.update(_terraform_tfvars(tfvars_file))
    missing = [name for name in TERRAFORM_VARIABLES if not values.get(name)]
    if missing:
        raise ValueError("missing non-secret Terraform settings: " + ", ".join(missing))
    settings = {name: values[name] for name in TERRAFORM_VARIABLES}
    patterns = {
        "azure_subscription_id": r"[0-9a-fA-F-]{36}",
        "observe_customer_id": r"[0-9]{6,20}",
        "key_vault_name": r"[A-Za-z0-9-]{3,24}",
        "key_vault_resource_group_name": r"[A-Za-z0-9_.() -]{1,90}",
        "observe_api_token_secret_name": r"[0-9A-Za-z-]{1,127}",
    }
    for name, pattern in patterns.items():
        if not re.fullmatch(pattern, settings[name]):
            raise ValueError(f"invalid Terraform setting: {name}")
    return settings


def format_private_key(raw: str) -> str:
    value = raw.strip()
    begin = re.search(r"-----BEGIN ([^-]+)-----", value)
    end = re.search(r"-----END ([^-]+)-----", value)
    if not begin or not end or begin.group(1) != end.group(1) or begin.end() >= end.start():
        raise ValueError("Snowflake private-key secret is empty or not PEM-formatted")
    body = re.sub(r"\s+", "", value[begin.end():end.start()])
    if not body:
        raise ValueError("Snowflake private-key secret has no key body")
    lines = [begin.group(0)]
    lines.extend(body[index:index + 64] for index in range(0, len(body), 64))
    lines.append(end.group(0))
    return "\n".join(lines) + "\n"


def write_private_key(raw: str, output: Path) -> None:
    formatted = format_private_key(raw)
    output.parent.mkdir(parents=True, exist_ok=True)
    file_descriptor = os.open(
        output,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL,
        stat.S_IRUSR | stat.S_IWUSR,
    )
    with os.fdopen(file_descriptor, "w", encoding="utf-8") as handle:
        handle.write(formatted)


def redaction_findings(root: Path, token: str, additional_secrets: tuple[str, ...] = ()) -> list[dict[str, str]]:
    if not root.exists() or not root.is_dir():
        raise ValueError("artifact directory does not exist")
    secret_checks = {}
    for rule, secrets in [("token", (token,)), ("secret", additional_secrets)]:
        variants = set()
        for secret in secrets:
            stripped_secret = secret.strip()
            if stripped_secret:
                variants.add(stripped_secret.encode("utf-8"))
                variants.update(part.encode("utf-8") for part in stripped_secret.split() if len(part) >= 8)
        secret_checks[rule] = variants
    findings = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            findings.append({"path": path.relative_to(root).as_posix(), "rule": "symlink"})
            continue
        if not path.is_file():
            continue
        payload = path.read_bytes()
        relative = path.relative_to(root).as_posix()
        rules = []
        rules.extend(
            rule for rule, variants in secret_checks.items()
            if any(variant in payload for variant in variants)
        )
        text = payload.decode("utf-8", errors="ignore")
        if IPV4_PATTERN.search(text):
            rules.append("ipv4")
        if LOGICAL_ID_VALUE_PATTERN.search(text) or UUID_PATTERN.search(text):
            rules.append("logical_id")
        for line in text.splitlines():
            if "," not in line:
                continue
            columns = {cell.strip().strip("\"'`").lower() for cell in line.split(",")}
            if columns & LOGICAL_ID_COLUMNS:
                rules.append("logical_id")
                break
        findings.extend({"path": relative, "rule": rule} for rule in dict.fromkeys(rules))
    return findings


def _reject_duplicate_json_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def _load_artifact_json(path: Path):
    return json.loads(
        path.read_text(encoding="utf-8"),
        object_pairs_hook=_reject_duplicate_json_keys,
    )


def _valid_artifact_timestamp(value: str) -> bool:
    return bool(re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", value))


def _valid_finite_number(value: str) -> bool:
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _safe_artifact_csv_value(field: str, value: str) -> bool:
    if value == "":
        return field not in {"join_method", "join_confidence", "component", "state"}
    if field.endswith("_hash") or field in {"edge_key_hash", "facility_hash"}:
        return bool(re.fullmatch(r"[0-9a-f]{12}", value))
    if field in {"bucket", "timestamp", "_c_valid_from", "_c_valid_to"}:
        return _valid_artifact_timestamp(value) if "T" in value else bool(re.fullmatch(r"[0-9]+", value))
    if field in {"missing", "unavailable", "guard_fires", "truncated"}:
        return value.lower() in {"true", "false"}
    if field in {"join_method"}:
        return value in {"sites_site_code", "scout_site_code", "guarded_sitecode", "manual_override", "unresolved"}
    if field == "join_confidence":
        return value in {"high", "medium", "none"}
    if field == "unresolved_reason":
        return value in {"facility_absent_from_reference"}
    if field == "owner_action":
        return value == "add facility to SDWAN/Sites reference or register manual override"
    if field == "component":
        return value in {"network", "wireless", "identity", "application", "voice_teams"}
    if field == "definition_version":
        return value == "qoe-components-v0.1.0"
    if field == "source_layer":
        return value in {"raw_landing", "observe_feature", "reference_snapshot", "external_validation"}
    if field == "provenance":
        return value in {"measured", "synthetic_probe", "derived"}
    if field == "readiness":
        return value in {"build_now", "candidate", "interim", "external"}
    if field == "no_data_behavior":
        return value == "exclude_and_mark"
    if field == "state":
        return value in {"healthy", "degraded", "critical", "unavailable", "stale", "no_data", "unknown"}
    if field in {"Direction", "direction", "metric_direction"}:
        return value.casefold() in {
            "rx", "tx", "in", "out", "inbound", "outbound", "receive", "transmit",
            "wan to lan", "lan to wan",
        }
    if field in {"Metric", "MetricName", "metric_type"}:
        return value in {
            "Latency", "vcePathRxAveLatency", "vcePathTxAveLatency", "vcePathRxJitterGauge",
            "vcePathTxJitterGauge", "vcePathRxLostPct", "vcePathTxLostPct",
        }
    if field == "source_dataset_ids":
        return bool(re.fullmatch(r"[0-9]+(?:,[0-9]+)*", value))
    if field in {"path_hash", "site_key_hash", "edge_key_hash", "facility_hash"}:
        return bool(re.fullmatch(r"[0-9a-f]{12}", value))
    if field in {"weight_profile_id"}:
        return value == "balanced-v0"
    if field.endswith(("_min", "_p50", "_p95", "_max", "_floor", "_count", "_pct", "_s", "_val")):
        return _valid_finite_number(value)
    if field in {
        "edges", "pct", "reporting", "fleet_missing_pct", "samples", "consecutive_miss", "age_s",
        "score", "confidence", "components_measured", "components_total", "expected_paths",
        "present_paths", "missing_paths", "value", "avg", "max", "last", "VoiceScore",
        "VideoScore", "TransactionalScore", "Voice_Fair", "Voice_Critical", "Video_Fair",
        "Video_Critical", "Transactional_Fair", "Transactional_Critical", "n",
    }:
        return _valid_finite_number(value)
    return False


def _valid_analysis_metadata(value: object) -> bool:
    keys = {
        "workflow", "story_ids", "analysis_dirs", "analysis_skipped", "snowflake_selected",
        "window_start_utc", "window_end_utc", "snowflake_window_start_utc",
        "snowflake_window_end_utc", "mode",
    }
    if not isinstance(value, dict) or set(value) != keys:
        return False
    if value["workflow"] != "qoe_live_run" or value["mode"] not in RUN_MODES:
        return False
    if not isinstance(value["story_ids"], list) or not value["story_ids"]:
        return False
    if any(story not in ALLOWED_STORIES for story in value["story_ids"]):
        return False
    if not isinstance(value["analysis_dirs"], list) or not set(value["analysis_dirs"]) <= ARTIFACT_ANALYSIS_DIRS:
        return False
    if not isinstance(value["analysis_skipped"], list) or any(
        story not in ANALYSIS_STORIES for story in value["analysis_skipped"]
    ):
        return False
    if not isinstance(value["snowflake_selected"], bool):
        return False
    if value["snowflake_selected"]:
        try:
            snowflake_window = _snowflake_manifest_window()
        except ValueError:
            return False
        if (
            value["snowflake_window_start_utc"], value["snowflake_window_end_utc"]
        ) != snowflake_window:
            return False
    elif value["snowflake_window_start_utc"] is not None or value["snowflake_window_end_utc"] is not None:
        return False
    try:
        start = parse_utc(value["window_start_utc"])
        end = parse_utc(value["window_end_utc"])
    except (TypeError, ValueError):
        return False
    return end > start and end - start <= timedelta(days=7)


def _rr_text(pattern: str):
    compiled = re.compile(pattern)
    return lambda value: value is None or (isinstance(value, str) and compiled.fullmatch(value) is not None)


def _rr_int(value: object) -> bool:
    return value is None or (isinstance(value, int) and not isinstance(value, bool))


def _rr_bool(value: object) -> bool:
    return isinstance(value, bool)


def _rr_seconds(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0


def _rr_record(required: dict, optional: dict | None = None, pattern_fields: tuple | None = None):
    """A dict with exactly the required fields, any of the optional ones and fields named by `pattern_fields`."""
    optional = optional or {}

    def schema_of(key):
        if key in required or key in optional:
            return required.get(key) or optional[key]
        if pattern_fields and isinstance(key, str) and re.fullmatch(pattern_fields[0], key):
            return pattern_fields[1]
        return None

    return lambda value: (isinstance(value, dict) and set(required) <= set(value)
                          and all(schema_of(k) is not None and schema_of(k)(v) for k, v in value.items()))


def _rr_mapping(key, item, max_items=200):
    return lambda value: (isinstance(value, dict) and len(value) <= max_items
                          and all(key(k) and item(v) for k, v in value.items()))


def _rr_list(item, max_items):
    return lambda value: isinstance(value, list) and len(value) <= max_items and all(item(v) for v in value)


def _rr_row(*columns):
    return lambda value: (isinstance(value, list) and len(value) == len(columns)
                          and all(column(v) for column, v in zip(columns, value)))


def _rr_one_of(*schemas):
    return lambda value: any(schema(value) for schema in schemas)


# qoe_v2_real_run output fields. Summary cells are the str() of Snowflake values (None stays None).
_RR_C = _rr_text(r"[A-Z0-9_]{1,64}")  # statuses, reason/stage/metric/phase codes, SQLSTATEs
_RR_RUN_KEY = _rr_text(r"[0-9a-f]{64}")
_RR_TABLE = _rr_text(r"QOE_[A-Z0-9_]{1,60}")
_RR_PROCEDURE = _rr_text(r"QOE_V2_[A-Z0-9_]{1,57}")
_RR_SIGNATURE = _rr_text(r"QOE_V2_[A-Z0-9_]{1,57}(?:\((?:[A-Z_]+(?:, [A-Z_]+)*)?\))?")
_RR_DAY = _rr_text(r"[1-7]")
_RR_N = _rr_text(r"-?[0-9]{1,20}")
_RR_X = _rr_text(r"-?[0-9]{1,20}(?:\.[0-9]{1,20})?(?:[eE][-+]?[0-9]{1,3})?")
_RR_T = _rr_text(r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?")
_RR_B = _rr_text(r"True|False")
_RR_SUMMARY_ROWS = 20_000

_RR_PRIVILEGES = _rr_record({
    "ok": _rr_bool,
    "missing": _rr_list(_rr_text(r"(?:USAGE|SELECT|INSERT|DELETE):QOE_[A-Z0-9_]{1,60}"), 200),
    "execute_as": _rr_mapping(_RR_PROCEDURE, _rr_text(r"[A-Z ]{0,32}")),
})
_RR_PRIVILEGES_MISSING = {"ok": _rr_bool, "reason": _rr_text("CI_ROLE_PRIVILEGES_MISSING"),
                          "privileges": _RR_PRIVILEGES}
_RR_CALL_CODES = {"status": _RR_C, "reason": _RR_C, "stage": _RR_C, "sqlstate": _RR_C,
                  "seconds": _rr_seconds}

QOE_V2_REAL_RUN_MODEL_SUMMARY_COLUMNS = {
    "params_by_model": (_RR_C, _RR_N, _RR_N),
    "training_runs": (_RR_C, _RR_N),
    "series_by_metric_status": (_RR_C, _RR_C, _RR_C, _RR_N),
    "alarms_by_metric_detector": (_RR_C, _RR_C, _RR_C, _RR_N, _RR_N, _RR_T),
    "bocpd_thresholds": (_RR_C, _RR_C, _RR_C, _RR_X),
    "m1_thresholds": (_RR_C, _RR_C, _RR_C, _RR_X),
    "bocpd_state_by_metric": (_RR_C, _RR_N, _RR_X, _RR_N),
    "hmm_states": (_RR_C, _RR_C, _RR_B, _RR_N),
    "hmm_first_flag_ticks": (_RR_T, _RR_N),
    "hmm_states_by_tick": (_RR_T, _RR_C, _RR_N),
    "hmm_sites_by_flagged_edges": (_RR_N, _RR_N),
}
QOE_V2_REAL_RUN_REPLAY_SUMMARY_COLUMNS = {
    "tick_status_by_phase": (_RR_C, _RR_C, _RR_C, _RR_N),
    "ticks_and_sources": (_RR_N, _RR_T, _RR_T, _RR_N, _RR_N, _RR_T),
    "stage_status_counts": (_RR_C, _RR_C, _RR_N, _RR_N, _RR_X, _RR_X),
    "failed_sqlstates": (_RR_C, _RR_C, _RR_N),
    "per_tick_stage_statuses": (_RR_T, _RR_C, _RR_C),
    "availability_site_state_by_phase": (_RR_C, _RR_C, _RR_C, _RR_N, _RR_N),
    "component_state_by_phase": (_RR_C, _RR_C, _RR_C, _RR_N, _RR_X),
    "coverage_status_by_phase": (_RR_C, _RR_C, _RR_C, _RR_C, _RR_N),
    "site_qoe_state_by_phase": (_RR_C, _RR_C, _RR_C, _RR_C, _RR_N, _RR_N),
    "site_qoe_score_by_phase": (_RR_C, _RR_N, _RR_N, _RR_X, _RR_X, _RR_X, _RR_X, _RR_X),
    "snapshots_by_grain": (_RR_C, _RR_N, _RR_N, _RR_N, _RR_N, _RR_N),
}


def _rr_summary(columns: dict):
    return _rr_record({name: _rr_list(_rr_row(*shape), _RR_SUMMARY_ROWS) for name, shape in columns.items()})


_RR_MODEL_CHECK = _rr_one_of(_rr_record(_RR_PRIVILEGES_MISSING), _rr_record({
    "ok": _rr_bool, "privileges": _RR_PRIVILEGES, "procedures": _rr_mapping(_RR_SIGNATURE, _rr_bool),
    "bau_day_materializations": _rr_mapping(_RR_DAY, _rr_mapping(_RR_TABLE, _rr_int)),
    "inc_materializations": _rr_mapping(_RR_TABLE, _rr_int),
    "model_version_markers": _rr_list(_rr_row(_RR_C, _RR_C, _rr_int), 100), "edge_quality_pinned": _rr_bool,
}))
_RR_MODEL_CALL = _rr_record({**_RR_CALL_CODES, "run_key": _RR_RUN_KEY, "rows_written": _rr_int},
                            {"diagnostic_code": _RR_C})
_RR_MODEL_SUMMARY = _rr_summary(QOE_V2_REAL_RUN_MODEL_SUMMARY_COLUMNS)
_RR_MODEL_STEPS = _rr_record(
    {"bau_days": _rr_mapping(_RR_DAY, _RR_MODEL_CALL)},
    {**{step: _RR_MODEL_CALL for step in ("inc", "train_m1", "train_hmm", "calibrate_bocpd", "calibrate_m1", "apply_m1",
                                         "apply_hmm", "apply_bocpd")}, "summary": _RR_MODEL_SUMMARY},
    (r"train_bocpd_day[1-7]_chunk[0-9]{1,2}", _RR_MODEL_CALL))
_RR_REPLAY_CHECK = _rr_one_of(
    _rr_record({**_RR_PRIVILEGES_MISSING, "run": _rr_record({"run_key": _RR_RUN_KEY})}),
    _rr_record({
        "ok": _rr_bool, "privileges": _RR_PRIVILEGES, "procedures": _rr_mapping(_RR_PROCEDURE, _rr_bool),
        "deployed": _rr_one_of(_rr_record({}), _rr_record({
            "replay_has_lease": _rr_bool, "replay_calls_coverage_and_site_qoe": _rr_bool,
            "topology_builds_path_dim": _rr_bool})),
        "run": _rr_record({"validated_primary_runs": _rr_int, "run_key": _RR_RUN_KEY}, {
            "run_validated": _rr_bool, "selectors_by_table": _rr_mapping(_RR_TABLE, _rr_int),
            "bound_inputs": _rr_int, "event_rows_and_pairs": _rr_row(_rr_int, _rr_int),
            "replay_ticks_done": _rr_int, "live_leases_on_context": _rr_int}),
    }))
_RR_REPLAY_CALL = _rr_record({**_RR_CALL_CODES, **{field: _rr_int for field in (
    "tick_count", "ticks_done", "ticks_pending", "ticks_processed", "ticks_skipped")}})
_RR_REPLAY = _rr_record({"check": _RR_REPLAY_CHECK}, {
    "calls": _rr_list(_RR_REPLAY_CALL, 100), "summary": _rr_summary(QOE_V2_REAL_RUN_REPLAY_SUMMARY_COLUMNS)})
# model check, model run, model summary, replay check/run/summary
_RR_MODEL_RUN_NOT_VALIDATED = _rr_record(
    {"ok": _rr_bool, "reason": _rr_text("INC_RUN_NOT_VALIDATED"), "run_key": _RR_RUN_KEY})
_RR_EXCEPTION = _rr_record({"ok": _rr_bool, "reason": _rr_text("EXCEPTION"),
                            "error_type": _rr_text(r"[A-Za-z_][A-Za-z0-9_]{0,63}"), "sqlstate": _RR_C,
                            "errno": _rr_int})
_RR_RESULT = _rr_one_of(_RR_MODEL_CHECK, _rr_record({"check": _RR_MODEL_CHECK}, {"run": _RR_MODEL_STEPS}),
                        _RR_MODEL_SUMMARY, _RR_MODEL_RUN_NOT_VALIDATED, _RR_EXCEPTION, _RR_REPLAY)


def _valid_qoe_v2_real_run(value: object) -> bool:
    """qoe_v2_real_run output: only the allowlisted check/run/summary fields of the two runners, each with its value
    type, and summary rows only in the column shapes of the runners' aggregate queries. Strings must be codes,
    numbers, times or run keys, so free text such as error messages and unexpected fields or rows cannot pass."""
    return (isinstance(value, dict) and set(value) == {"workflow", "result"}
            and value["workflow"] == "qoe_v2_real_run" and _RR_RESULT(value["result"]))


def _valid_qoe_v2_sql_summary(value: object) -> bool:
    keys = {
        "workflow", "status", "suffix", "source_sha", "scripts", "fixtures", "objects_created", "table_row_counts",
        "evidence_procedure", "procedure_return_value", "durations_seconds", "error_class",
        "error_errno", "error_sqlstate", "failed_statement_index", "failed_statement_kind", "close_error",
    }
    if not isinstance(value, dict) or set(value) != keys:
        return False
    suffix = value.get("suffix")
    if (
        value.get("workflow") != "qoe_v2_sql_check"
        or value.get("status") not in {"passed", "failed"}
        or not isinstance(suffix, str)
        or not re.fullmatch(r"[a-z0-9]{1,12}", suffix)
        or not isinstance(value.get("source_sha"), str)
        or not re.fullmatch(r"[0-9a-f]{40}", value["source_sha"])
        or not isinstance(value.get("scripts"), list)
        or not isinstance(value.get("fixtures"), list)
        or not isinstance(value.get("objects_created"), list)
        or not isinstance(value.get("table_row_counts"), list)
        or not isinstance(value.get("close_error"), bool)
    ):
        return False
    script_pattern = re.compile(r"R__QOE_V2_[0-9]{2}_[A-Za-z0-9_]+\.sql\Z")
    fixture_pattern = re.compile(r"F__QOE_V2_[A-Za-z0-9_]+\.sql\Z")
    if any(not isinstance(name, str) or not script_pattern.fullmatch(name) for name in value["scripts"]):
        return False
    if any(not isinstance(name, str) or not fixture_pattern.fullmatch(name) for name in value["fixtures"]):
        return False
    prefix = f"QOE_V2_T_{suffix}_"
    seen_objects = set()
    table_names = set()
    for item in value["objects_created"]:
        if not isinstance(item, dict) or set(item) != {"kind", "name", "signature"}:
            return False
        if (
            item.get("kind") not in {"table", "procedure"}
            or not isinstance(item.get("name"), str)
            or not item["name"].startswith(prefix)
            or not re.fullmatch(re.escape(prefix) + r"[A-Z0-9_]+", item["name"])
            or not isinstance(item.get("signature"), str)
            or (
                item["signature"] != ""
                and not re.fullmatch(
                    r"[A-Z][A-Z0-9_]*(?:\([A-Z0-9_, ]+\))?"
                    r"(?:\s+(?:WITH|WITHOUT)\s+TIME\s+ZONE)?"
                    r"(?:,\s*[A-Z][A-Z0-9_]*(?:\([A-Z0-9_, ]+\))?"
                    r"(?:\s+(?:WITH|WITHOUT)\s+TIME\s+ZONE)?)*",
                    item["signature"],
                )
            )
            or (item["kind"] == "table" and item["signature"] != "")
        ):
            return False
        key = (item["kind"], item["name"], item["signature"])
        if key in seen_objects:
            return False
        seen_objects.add(key)
        if item["kind"] == "table":
            table_names.add(item["name"])
    counted = set()
    for item in value["table_row_counts"]:
        if (
            not isinstance(item, dict)
            or set(item) != {"table", "row_count"}
            or item.get("table") not in table_names
            or type(item.get("row_count")) is not int
            or item["row_count"] < 0
            or item["table"] in counted
        ):
            return False
        counted.add(item["table"])
    evidence = value.get("evidence_procedure")
    if evidence is not None and (
        not isinstance(evidence, str)
        or not any(item["kind"] == "procedure" and item["name"] == evidence for item in value["objects_created"])
    ):
        return False
    returned = value.get("procedure_return_value")
    if not (
        returned is None
        or type(returned) is bool
        or (
            isinstance(returned, str)
            and returned in {
                "SUCCESS", "SUCCEEDED", "OK", "PASS", "PASSED", "NOOP", "COMPLETED", "SKIPPED", "FAILED", "FAIL"
            }
        )
        or (
            isinstance(returned, dict)
            and set(returned) == {"redacted", "value_type"}
            and returned["redacted"] is True
            and returned["value_type"] in {
                "dict", "list", "tuple", "bytes", "bytearray", "str", "int", "float", "Decimal", "other"
            }
        )
    ):
        return False
    durations = value.get("durations_seconds")
    if not isinstance(durations, dict) or set(durations) != {"scripts", "procedure", "row_counts", "total"}:
        return False
    if any(
        type(seconds) not in {int, float} or not math.isfinite(seconds) or seconds < 0
        for seconds in durations.values()
    ):
        return False
    if value.get("status") == "passed" and (
        value.get("error_class") is not None
        or any(
            value.get(key) is not None
            for key in ("error_errno", "error_sqlstate", "failed_statement_index", "failed_statement_kind")
        )
    ):
        return False
    if value.get("status") == "failed" and (
        not isinstance(value.get("error_class"), str)
        or not re.fullmatch(r"[A-Za-z][A-Za-z0-9]{0,63}", value["error_class"])
    ):
        return False
    error_metadata = ("error_errno", "error_sqlstate", "failed_statement_index", "failed_statement_kind")
    if any(value.get(key) is not None for key in error_metadata):
        error_errno = value.get("error_errno")
        error_sqlstate = value.get("error_sqlstate")
        failed_index = value.get("failed_statement_index")
        failed_kind = value.get("failed_statement_kind")
        allowed_kinds = QOE_V2_STATEMENT_KINDS
        if (
            (error_errno is not None and (type(error_errno) is not int or error_errno < 0))
            or (
                error_sqlstate is not None
                and (not isinstance(error_sqlstate, str) or not re.fullmatch(r"[A-Z0-9]{5}", error_sqlstate))
            )
            or type(failed_index) is not int
            or failed_index < 0
            or failed_kind not in allowed_kinds
        ):
            return False
    return True


def _valid_qoe_v2_cleanup_state(value: object) -> bool:
    if not isinstance(value, dict) or set(value) != {"version", "suffix", "objects"}:
        return False
    suffix = value.get("suffix")
    if value.get("version") != 1 or not isinstance(suffix, str) or not re.fullmatch(r"[a-z0-9]{1,12}", suffix):
        return False
    if not isinstance(value.get("objects"), list):
        return False
    prefix = f"QOE_V2_T_{suffix}_"
    seen = set()
    signature_pattern = re.compile(
        r"[A-Z][A-Z0-9_]*(?:\([A-Z0-9_, ]+\))?"
        r"(?:\s+(?:WITH|WITHOUT)\s+TIME\s+ZONE)?"
        r"(?:,\s*[A-Z][A-Z0-9_]*(?:\([A-Z0-9_, ]+\))?"
        r"(?:\s+(?:WITH|WITHOUT)\s+TIME\s+ZONE)?)*\Z"
    )
    for item in value["objects"]:
        if not isinstance(item, dict) or set(item) != {"kind", "name", "signature", "status"}:
            return False
        if (
            item.get("kind") not in {"table", "procedure"}
            or not isinstance(item.get("name"), str)
            or not item["name"].startswith(prefix)
            or not re.fullmatch(re.escape(prefix) + r"[A-Z0-9_]+", item["name"])
            or not isinstance(item.get("signature"), str)
            or item["status"] not in {"pending", "created", "dropped"}
            or (item["kind"] == "table" and item["signature"] != "")
            or (
                item["kind"] == "procedure"
                and item["signature"] != ""
                and not signature_pattern.fullmatch(item["signature"])
            )
        ):
            return False
        identity = (item["kind"], item["name"], item["signature"])
        if identity in seen:
            return False
        seen.add(identity)
    return True


def _valid_analysis_manifest(value: object) -> bool:
    if not isinstance(value, dict) or set(value) != {"story", "window", "datasets"}:
        return False
    if value["story"] != "STG0101":
        return False
    window = value["window"]
    if not isinstance(window, dict) or set(window) != {"start", "end"}:
        return False
    try:
        if parse_utc(window["end"]) <= parse_utc(window["start"]):
            return False
    except (TypeError, ValueError):
        return False
    datasets = value["datasets"]
    expected = {
        "dynamic_threshold_summary": "41000013",
        "static_reference": "41000008",
        "score_sample": "41000014",
    }
    if not isinstance(datasets, dict) or set(datasets) != set(expected):
        return False
    for name, dataset_id in expected.items():
        item = datasets[name]
        count_key = "row_count" if name == "dynamic_threshold_summary" else "row_count_redacted"
        if (
            not isinstance(item, dict)
            or set(item) != {"dataset_id", count_key, "truncated"}
            or item["dataset_id"] != dataset_id
            or type(item[count_key]) is not int
            or item[count_key] < 0
            or not isinstance(item["truncated"], bool)
        ):
            return False
    return True


def _record_string_is_safe(key: str, value: str) -> bool:
    if key in {"site_key_hash", "path_key_hash", "edge_key_hash", "ip_hash"}:
        return bool(re.fullmatch(r"[0-9a-f]{12}", value))
    if key == "missing_path_keys":
        return bool(re.fullmatch(r"[0-9a-f]{12}", value))
    if key in {"ts_utc", "replay_clock_utc", "source_event_time_bound_utc", "bucket"}:
        return _valid_artifact_timestamp(value)
    if key == "record_version":
        return value == "qoe-record-v0.1.0"
    if key == "definition_version":
        return value == "qoe-components-v0.1.0"
    if key == "weight_profile_id":
        return value == "balanced-v0"
    if key == "incident_id":
        return value == "INC0010001"
    if key == "replay_run_id":
        return value == "replay-INC0010001"
    if key == "replay_phase":
        return value in {"baseline", "impact", "recovery"}
    if key == "join_method":
        return value in {"sites_site_code", "scout_site_code", "guarded_sitecode", "manual_override", "unresolved"}
    if key == "join_confidence":
        return value in {"high", "medium", "none"}
    if key == "unresolved_reason":
        return value == "facility_absent_from_reference"
    if key == "component":
        return value in {"network", "wireless", "identity", "application", "voice_teams"}
    if key == "registry_ref":
        pattern = r"qoe-components-v0\.1\.0/(?:network|wireless|identity|application|voice_teams)"
        return bool(re.fullmatch(pattern, value))
    if key == "provenance":
        return value in {"measured", "synthetic_probe", "derived"}
    if key == "source_layer":
        return value in {"raw_landing", "observe_feature", "reference_snapshot", "external_validation"}
    if key in {"state", "band"}:
        return value in {"healthy", "degraded", "critical", "unavailable", "stale", "no_data", "unknown"}
    if key == "gate_reason":
        return value == "network_gate:network=unavailable"
    if key == "metric":
        return value in {
            "vcePathRxAveLatency", "vcePathTxAveLatency", "vcePathRxJitterGauge",
            "vcePathTxJitterGauge", "vcePathRxLostPct", "vcePathTxLostPct",
            "vceLinkRxLatencyGauge", "vceLinkTxLatencyGauge", "vceLinkRxJitterGauge",
            "vceLinkTxJitterGauge", "vceLinkRxLostPct", "vceLinkTxLostPct",
        }
    if key in {"entity_resolution_version", "entity_resolution"}:
        return value == "STG0102@recorded-window"
    if key in {"grid_version", "grid"}:
        return value == "STG0103@replay-window"
    if key == "source_dataset_ids":
        return bool(re.fullmatch(r"[0-9]+", value))
    if key == "qoe_ref_components":
        return value == "qoe-components-v0.1.0"
    if key == "qoe_ref_weight_profiles":
        return value == "balanced-v0"
    return False


def _valid_record_json(value: object, key: str = "") -> bool:
    if isinstance(value, dict):
        schemas = {
            "": {
                "record_version", "definition_version", "weight_profile_id", "site_key_hash", "ts_utc",
                "incident_id", "replay_run_id", "replay_phase", "replay_clock_utc",
                "source_event_time_bound_utc", "join_method", "join_confidence", "unresolved_reason",
                "overall", "components", "lineage",
            },
            "overall": {
                "state", "score", "confidence", "band", "gate_reason", "components_measured",
                "components_total",
            },
            "components": {
                "component", "registry_ref", "provenance", "source_layer", "source_dataset_ids",
                "ingestion_run", "state", "score", "confidence", "weight_used", "no_data", "evidence",
            },
            "evidence": {
                "metric", "value", "value_max", "value_last", "baseline", "threshold", "contribution",
                "samples", "expected_paths", "present_paths", "missing_paths", "missing_path_keys",
                "missing", "consecutive_miss", "age_s", "fleet_guard_fired", "unavailable",
            },
            "lineage": {
                "entity_resolution_version", "grid_version", "reference_table_versions", "source_dataset_ids",
            },
            "reference_table_versions": {
                "qoe_ref_components", "qoe_ref_weight_profiles", "grid", "entity_resolution",
            },
        }
        expected = schemas.get(key)
        if expected is not None:
            optional_hashes = set()
            if key == "evidence":
                optional_hashes = {"path_key_hash", "site_key_hash", "edge_key_hash", "ip_hash"}
            allowed = expected | optional_hashes
            allowed |= {"ingestion_run"} if key == "lineage" else set()
            if not expected <= set(value) or not set(value) <= allowed:
                return False
        return all(
            child_key in ARTIFACT_RECORD_KEYS and _valid_record_json(child, child_key)
            for child_key, child in value.items()
        )
    if isinstance(value, list):
        return all(_valid_record_json(child, key) for child in value)
    if value is None:
        return key in {
            "site_key_hash", "unresolved_reason", "gate_reason", "score", "band", "metric", "value",
            "value_max", "value_last", "baseline", "threshold", "contribution", "samples",
            "expected_paths", "present_paths", "missing_paths", "consecutive_miss", "age_s",
            "ingestion_run",
        }
    if isinstance(value, bool):
        return key in {"no_data", "missing", "fleet_guard_fired", "unavailable"}
    if isinstance(value, (int, float)):
        return key in ARTIFACT_RECORD_NUMERIC_KEYS and math.isfinite(value)
    if isinstance(value, str):
        return _record_string_is_safe(key, value)
    return False


def _valid_analysis_csv(relative_path: str, content: str) -> bool:
    expected_fields = ARTIFACT_CSV_SCHEMAS[relative_path]
    try:
        rows = list(csv.DictReader(content.splitlines()))
    except csv.Error:
        return False
    if not rows and not content:
        return True
    header = next(csv.reader(content.splitlines()), [])
    if not header or len(header) != len(set(header)):
        return False
    if expected_fields is not None and tuple(header) != expected_fields:
        return False
    if relative_path.endswith("dynamic_threshold_summary.csv"):
        expected = {"Direction", "n"}
        for traffic_class in ("Voice", "Video", "Transactional"):
            for kind in ("Fair", "Critical"):
                for suffix in ("min", "p50", "p95", "max", "floor"):
                    expected.add(f"{traffic_class}_{kind}_{suffix}")
        if set(header) != expected:
            return False
    elif relative_path.endswith("static_reference.csv"):
        expected = {
            "Direction", "Voice_Fair", "Voice_Critical", "Video_Fair", "Video_Critical",
            "Transactional_Fair", "Transactional_Critical",
        }
        if set(header) != expected:
            return False
    elif relative_path.endswith("score_sample.csv"):
        allowed = {
            "path_hash", "Direction", "Metric", "MetricName", "metric_direction", "metric_type",
            "_c_valid_from", "_c_valid_to", "timestamp", "Voice_Fair", "Voice_Critical",
            "Video_Fair", "Video_Critical", "Transactional_Fair", "Transactional_Critical",
            "VoiceScore", "VideoScore", "TransactionalScore", "value",
        }
        if not set(header) <= allowed:
            return False
    for row in rows:
        if None in row or any(not _safe_artifact_csv_value(field, value or "") for field, value in row.items()):
            return False
    return True


def _valid_snowflake_summary(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    allowed = {
        "status", "plan_only", "stories", "mode", "window_start_utc", "window_end_utc", "database",
        "schema", "role", "warehouse", "datasets", "snowflake_context_verified", "notebook_verified",
        "required_privileges_verified", "planned_operations", "verification", "error_class",
        "error_message", "close_error",
    }
    if not set(value) <= allowed:
        return False
    if value.get("status") not in {"starting", "skipped", "plan_only", "verified", "failed"}:
        return False
    if not isinstance(value.get("plan_only"), bool):
        return False
    if not isinstance(value.get("stories"), list) or any(story not in SNOWFLAKE_STORIES for story in value["stories"]):
        return False
    if value.get("mode") not in RUN_MODES:
        return False
    try:
        start = parse_utc(value["window_start_utc"])
        end = parse_utc(value["window_end_utc"])
    except (KeyError, TypeError, ValueError):
        return False
    if end <= start or end - start > timedelta(days=7):
        return False
    if value["stories"]:
        try:
            snowflake_window = _snowflake_manifest_window()
        except ValueError:
            return False
        if (value["window_start_utc"], value["window_end_utc"]) != snowflake_window:
            return False
    if any(value.get(key) != expected for key, expected in {
        "database": SNOWFLAKE_DATABASE, "schema": SNOWFLAKE_SCHEMA,
        "role": SNOWFLAKE_ROLE, "warehouse": SNOWFLAKE_WAREHOUSE,
    }.items()):
        return False
    if not isinstance(value.get("datasets"), list):
        return False
    for item in value["datasets"]:
        if (
            not isinstance(item, dict)
            or set(item) != {
                "dataset_id", "landing_rows_before_first_run", "row_counts_verified",
                "first_run", "replay_run", "forced_failure_run",
            }
            or item.get("dataset_id") not in SNOWFLAKE_DATASETS
        ):
            return False
        if not isinstance(item.get("row_counts_verified"), bool):
            return False
        for field in ("landing_rows_before_first_run",):
            if type(item.get(field)) is not int or item[field] < 0:
                return False
        for run_key, keys in {
            "first_run": {
                "status", "rows_landed", "rows_skipped_duplicate", "source_rows",
                "landing_rows", "landing_total_after",
            },
            "replay_run": {
                "status", "rows_landed", "rows_skipped_duplicate", "landing_rows",
                "landing_total_after", "duplicate_check_passed",
            },
            "forced_failure_run": {"status", "rows_landed", "landing_rows", "watermark_unchanged"},
        }.items():
            run = item.get(run_key)
            if not isinstance(run, dict) or set(run) != keys:
                return False
            if run.get("status") not in {"success", "failure"}:
                return False
            if any(type(run.get(name)) is not int or run[name] < 0 for name in keys & {
                "rows_landed", "rows_skipped_duplicate", "source_rows", "landing_rows", "landing_total_after",
            }):
                return False
            boolean_fields = keys & {"duplicate_check_passed", "watermark_unchanged"}
            if any(not isinstance(run.get(name), bool) for name in boolean_fields):
                return False
        first = item["first_run"]
        replay = item["replay_run"]
        failure = item["forced_failure_run"]
        if first["source_rows"] != first["rows_landed"] + first["rows_skipped_duplicate"]:
            return False
        retry_safe_first_run = (
            first["rows_landed"] > 0
            or (
                first["rows_skipped_duplicate"] == first["source_rows"]
                and item["landing_rows_before_first_run"] >= first["source_rows"]
            )
        )
        if value["status"] == "verified" and (
            not item["row_counts_verified"]
            or first["status"] != "success"
            or replay["status"] != "success"
            or failure["status"] != "failure"
            or not retry_safe_first_run
            or first["source_rows"] <= 0
            or first["landing_rows"] != first["rows_landed"]
            or first["landing_total_after"] - item["landing_rows_before_first_run"] != first["rows_landed"]
            or replay["rows_landed"] != 0
            or replay["rows_skipped_duplicate"] != first["source_rows"]
            or replay["landing_rows"] != 0
            or replay["landing_total_after"] != first["landing_total_after"]
            or not replay["duplicate_check_passed"]
            or failure["rows_landed"] != 0
            or failure["landing_rows"] != 0
            or not failure["watermark_unchanged"]
        ):
            return False
    if value["status"] == "verified" and (
        len(value["datasets"]) != len(SNOWFLAKE_DATASETS)
        or {item["dataset_id"] for item in value["datasets"]} != set(SNOWFLAKE_DATASETS)
    ):
        return False
    if "verification" in value and (
        not isinstance(value["verification"], dict)
        or set(value["verification"]) != {
            "notebook_verified", "row_counts", "run_status", "duplicate_check", "watermark_unchanged",
        }
        or any(not isinstance(result, bool) for result in value["verification"].values())
    ):
        return False
    if "planned_operations" in value and value["planned_operations"] != [
        "DESCRIBE the existing OBSERVE_INGEST_QOE notebook",
        "EXECUTE the existing notebook for raw datasets 41000001 and 41000016",
        "run read-only row-count, status, duplicate, and watermark SELECTs",
    ]:
        return False
    if "snowflake_context_verified" in value and not isinstance(value["snowflake_context_verified"], bool):
        return False
    if "required_privileges_verified" in value and not isinstance(value["required_privileges_verified"], bool):
        return False
    if "notebook_verified" in value and not isinstance(value["notebook_verified"], bool):
        return False
    if value["status"] in {"plan_only", "verified"} and (
        value.get("notebook_verified") is not True
        or value.get("snowflake_context_verified") is not True
        or value.get("required_privileges_verified") is not True
    ):
        return False
    if value["status"] == "plan_only" and "planned_operations" not in value:
        return False
    if value["status"] == "verified" and (
        not isinstance(value.get("verification"), dict)
        or not all(value["verification"].values())
    ):
        return False
    if "close_error" in value and not isinstance(value["close_error"], bool):
        return False
    if "error_class" in value and value["error_class"] not in {
        "SnowflakePrivilegeError", "RuntimeError", "ValueError", "ModuleNotFoundError", "PermissionError",
    }:
        return False
    if "error_message" in value:
        required = [_grant_label(*grant) for grant in SNOWFLAKE_REQUIRED_GRANTS]
        messages = {
            "Could not verify Snowflake grants for role HEALTH_OPS_ENG_ROLE with SHOW GRANTS. Required grants: "
            + ", ".join(required)
        }
        for mask in range(1, 1 << len(required)):
            messages.add(
                "Missing required Snowflake grants for role HEALTH_OPS_ENG_ROLE: "
                + ", ".join(grant for index, grant in enumerate(required) if mask & (1 << index))
            )
        if value["error_message"] not in messages:
            return False
    return True


def _valid_count(value: object) -> bool:
    return type(value) is int and 0 <= value <= 10**15


def _valid_analysis_counts(value: object, directory: str) -> bool:
    source_file, fields = ANALYSIS_COUNT_SOURCES[directory]
    return (
        isinstance(value, dict)
        and set(value) == {"story_id", "source_file", "source_records", "counts"}
        and value["story_id"] == directory.split("_", 1)[0]
        and value["source_file"] == source_file
        and _valid_count(value["source_records"])
        and isinstance(value["counts"], dict)
        and set(value["counts"]) == set(fields)
        and all(_valid_count(count) for count in value["counts"].values())
    )


ACCEPTANCE_PRIMARY_SITES = frozenset({"MECLIN5", "MECLIN6", "MECLIN7"})
ACCEPTANCE_SECONDARY_SITES = frozenset({
    "MEHOSP1", "MECLIN1", "MEHOSP2", "MEHOSP3", "MECLIN2", "MEOFFC1", "MECLIN3", "MECLIN4",
    "MECLIN8", "MECLIN9", "MECLN10", "MECLN11", "MECLN12", "MECLN13", "MEDIAG1", "MEDIAG2",
    "MECLN14", "MECLN15",
})
ACCEPTANCE_SITE_CODES = ACCEPTANCE_PRIMARY_SITES | ACCEPTANCE_SECONDARY_SITES
ACCEPTANCE_EDGE_SCOPE_SITES = ACCEPTANCE_PRIMARY_SITES | {
    "MEHOSP1", "MECLIN1", "MEHOSP2", "MEHOSP3", "MECLIN2", "MEOFFC1", "MECLIN3", "MECLIN4",
}
ACCEPTANCE_PHASES = frozenset({"baseline", "impact", "recovery"})
ACCEPTANCE_MODES = frozenset({"as_known", "as_of_event"})
ACCEPTANCE_COMPONENTS = frozenset({"network", "wireless", "identity", "application", "voice_teams"})
ACCEPTANCE_STATES = frozenset({
    "MEASURED", "STALE", "PENDING", "UNKNOWN", "UNAVAILABLE_SUSPECTED", "SUSPECTED_UNCONFIRMED",
    "UNAVAILABLE", "NOT_INSTRUMENTED", "UNKNOWN_COLLECTOR", "HEALTHY", "DEGRADED", "CRITICAL",
    "PLANNED_DOWN", "UPSTREAM_UNRESOLVED", "UPSTREAM_UNKNOWN", "NOT_EVALUATED_SMALL_BASELINE",
    "NOT_CALIBRATED",
})
ACCEPTANCE_FRESHNESS_STATES = frozenset({"MEASURED", "STALE", "PENDING", "UNKNOWN"})


def _valid_nonnegative_number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _valid_count_map(value, allowed=None, required=None):
    return (
        isinstance(value, dict)
        and (allowed is None or set(value) <= set(allowed))
        and (required is None or set(value) == set(required))
        and all(isinstance(key, str) and _valid_count(count) for key, count in value.items())
    )


def _valid_utc_or_none(value):
    if value is None:
        return True
    if not isinstance(value, str) or not value.endswith("Z"):
        return False
    try:
        parse_utc(value)
    except ValueError:
        return False
    return True


def _parse_required_utc(value):
    if not isinstance(value, str) or not value.endswith("Z"):
        return None
    try:
        return parse_utc(value)
    except (TypeError, ValueError):
        return None


def _parse_reference_as_of(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z", value
    ):
        return None
    try:
        return datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        return None


def _valid_incident_subwindow(value):
    if not isinstance(value, dict) or set(value) != {"start_utc", "end_utc"}:
        return False
    try:
        start = parse_utc(value["start_utc"])
        end = parse_utc(value["end_utc"])
    except (TypeError, ValueError):
        return False
    start_s = int(start.timestamp())
    end_s = int(end.timestamp())
    return (
        INC_REPLAY_START_UTC <= start < end <= INC_REPLAY_END_UTC
        and start_s % 300 == 0 and end_s % 300 == 0
        and (end_s - start_s) % 300 == 0
    )


def _valid_acceptance_evidence(value, directory, metadata=None):
    if not isinstance(value, dict) or value.get("story_id") != directory.split("_", 1)[0]:
        return False
    validators = {
        "STG0101_latency_threshold_validation": _valid_latency_acceptance_evidence,
        "STG0102_entity_resolution": _valid_entity_resolution_acceptance_evidence,
        "STG0103_five_minute_grid": _valid_grid_acceptance_evidence,
        "STG0104_component_registry": _valid_component_acceptance_evidence,
        "STG0105_event_registry": _valid_event_registry_acceptance_evidence,
    }
    validator = validators.get(directory)
    if validator is None:
        return False
    if directory == "STG0103_five_minute_grid":
        return _valid_grid_acceptance_evidence(value, metadata)
    return validator(value)


def _valid_latency_acceptance_evidence(value):
    if set(value) != {"story_id", "selection", "decision_table"}:
        return False
    selection = value["selection"]
    decision = value["decision_table"]
    if not isinstance(selection, dict) or set(selection) != {
        "status", "full_fleet_path_count", "nonzero_baseline_path_count", "zero_baseline_path_count",
        "baseline_p10_ms", "baseline_p90_ms", "baseline_p95_ms", "baseline_p99_ms", "low", "high",
    }:
        return False
    if selection["status"] not in {"MET", "PARTIAL"} or any(
        not _valid_count(selection[field]) for field in (
            "full_fleet_path_count", "nonzero_baseline_path_count", "zero_baseline_path_count",
        )
    ) or any(selection[field] is not None and not _valid_nonnegative_number(selection[field])
             for field in ("baseline_p10_ms", "baseline_p90_ms", "baseline_p95_ms", "baseline_p99_ms")):
        return False
    for key in ("low", "high"):
        selected = selection[key]
        if (not isinstance(selected, dict) or set(selected) != {"selected", "baseline_p50_ms", "baseline_n"}
                or type(selected["selected"]) is not bool or not _valid_count(selected["baseline_n"])
                or selected["baseline_p50_ms"] is not None and
                not _valid_nonnegative_number(selected["baseline_p50_ms"])):
            return False
    return (
        isinstance(decision, dict) and set(decision) == {"status", "row_count", "pending_owner_count"}
        and decision["status"] == "BLOCKED-ON-OWNER" and decision["row_count"] == 4
        and decision["pending_owner_count"] == 4
    )


def _valid_entity_resolution_acceptance_evidence(value):
    expected_site_count = len(ACCEPTANCE_EDGE_SCOPE_SITES)
    if set(value) != {"story_id", "census", "incident_scope"}:
        return False
    census = value["census"]
    scope = value["incident_scope"]
    if (not isinstance(census, dict) or set(census) != {
        "as_of_date", "reference_as_of", "reference_policy", "eligible_edge_count", "resolved_edge_count",
        "unresolved_edge_count", "resolved_pct", "join_method_counts",
    } or not isinstance(scope, dict) or set(scope) != {
        "as_of_date", "expected_site_count", "resolved_site_count", "unresolved_site_codes",
        "backfill_flag_counts", "sites",
    }):
        return False
    methods = {"sites", "scout", "fallback", "manual_override", "unresolved"}
    backfills = {"backfilled", "not_backfilled"}
    reference_as_of = _parse_reference_as_of(census["reference_as_of"])
    if (census["as_of_date"] != "2026-09-15"
            or census["reference_policy"] not in {"as_of", "earliest_available_post_incident"}
            or reference_as_of is None
            or any(not _valid_count(census[field]) for field in (
                "eligible_edge_count", "resolved_edge_count", "unresolved_edge_count",
            )) or not _valid_nonnegative_number(census["resolved_pct"]) or census["resolved_pct"] > 100
            or not _valid_count_map(census["join_method_counts"], required=methods)):
        return False
    eligible_count = census["eligible_edge_count"]
    resolved_count = census["resolved_edge_count"]
    unresolved_count = census["unresolved_edge_count"]
    method_counts = census["join_method_counts"]
    expected_resolved_pct = round(100.0 * resolved_count / eligible_count, 4) if eligible_count else 0.0
    if (resolved_count + unresolved_count != eligible_count
            or sum(method_counts.values()) != eligible_count
            or method_counts["unresolved"] != unresolved_count
            or census["resolved_pct"] != expected_resolved_pct):
        return False
    if (scope["as_of_date"] != "2026-09-15" or scope["expected_site_count"] != expected_site_count
            or not _valid_count(scope["resolved_site_count"]) or scope["resolved_site_count"] > expected_site_count
            or not isinstance(scope["unresolved_site_codes"], list)
            or any(code not in ACCEPTANCE_EDGE_SCOPE_SITES for code in scope["unresolved_site_codes"])
            or len(set(scope["unresolved_site_codes"])) != len(scope["unresolved_site_codes"])
            or not _valid_count_map(scope["backfill_flag_counts"], required=backfills)
            or not isinstance(scope["sites"], list) or len(scope["sites"]) != expected_site_count):
        return False
    site_codes = []
    for site in scope["sites"]:
        if (not isinstance(site, dict) or set(site) != {
            "site_code", "edge_count", "resolved_edge_count", "backfilled_edge_count",
        } or site["site_code"] not in ACCEPTANCE_EDGE_SCOPE_SITES or any(
            not _valid_count(site[field])
            for field in ("edge_count", "resolved_edge_count", "backfilled_edge_count")
        ) or site["resolved_edge_count"] > site["edge_count"] or
                site["backfilled_edge_count"] > site["edge_count"]):
            return False
        site_codes.append(site["site_code"])
    unresolved_sites = {
        site["site_code"] for site in scope["sites"] if site["resolved_edge_count"] == 0
    }
    backfilled_edges = sum(site["backfilled_edge_count"] for site in scope["sites"])
    not_backfilled_edges = sum(
        site["edge_count"] - site["backfilled_edge_count"] for site in scope["sites"]
    )
    return (
        set(site_codes) == ACCEPTANCE_EDGE_SCOPE_SITES
        and set(scope["unresolved_site_codes"]) == unresolved_sites
        and scope["resolved_site_count"] == expected_site_count - len(unresolved_sites)
        and scope["backfill_flag_counts"]["backfilled"] == backfilled_edges
        and scope["backfill_flag_counts"]["not_backfilled"] == not_backfilled_edges
    )


def _valid_grid_acceptance_evidence(value, metadata=None):
    if set(value) != {
        "story_id", "incident_window", "consecutive_miss_by_edge_tick", "primary_site_timeline",
        "incident_guard_trips", "secondary_sdwan_state_counts", "b13_site_worst_state_counts",
        "wireless_suspected_ticks",
    }:
        return False
    window = value["incident_window"]
    if not _valid_incident_subwindow(window):
        return False
    if metadata is not None:
        if not isinstance(metadata, dict):
            return False
        try:
            evidence_start = parse_utc(window["start_utc"])
            evidence_end = parse_utc(window["end_utc"])
            metadata_start = parse_utc(metadata.get("window_start_utc"))
            metadata_end = parse_utc(metadata.get("window_end_utc"))
        except (TypeError, ValueError):
            return False
        if evidence_start != metadata_start or evidence_end != metadata_end:
            return False
    primary = value["primary_site_timeline"]
    if not isinstance(primary, dict) or set(primary) != ACCEPTANCE_PRIMARY_SITES:
        return False
    expected_timeline = {
        "first_unavailable_suspected_tick", "last_success_tick", "recovery_tick", "link_loss_first_tick",
    }
    for timeline in primary.values():
        if (not isinstance(timeline, dict) or set(timeline) != expected_timeline
                or any(not _valid_utc_or_none(timeline[field]) for field in expected_timeline)):
            return False
    guards = value["incident_guard_trips"]
    if (not isinstance(guards, dict) or set(guards) != {"count", "by_source_family"}
            or not _valid_count(guards["count"])
            or not _valid_count_map(guards["by_source_family"],
                                    allowed={"sdwan_edge", "sdwan_link", "wireless_ap_presence"})
            or sum(guards["by_source_family"].values()) != guards["count"]):
        return False
    secondary = value["secondary_sdwan_state_counts"]
    worst = value["b13_site_worst_state_counts"]
    if (not isinstance(secondary, dict) or set(secondary) != ACCEPTANCE_SECONDARY_SITES
            or not isinstance(worst, dict) or set(worst) != ACCEPTANCE_SITE_CODES):
        return False
    if any(not _valid_count_map(counts, allowed=ACCEPTANCE_STATES) for counts in secondary.values()):
        return False
    if any(not _valid_count_map(counts, allowed=ACCEPTANCE_STATES) for counts in worst.values()):
        return False
    consecutive = value["consecutive_miss_by_edge_tick"]
    if not isinstance(consecutive, list):
        return False
    window_start = parse_utc(window["start_utc"])
    window_end = parse_utc(window["end_utc"])
    seen_consecutive = set()
    for row in consecutive:
        if not isinstance(row, dict) or set(row) != {
            "edge_key_hash", "tick_utc", "consecutive_miss",
        }:
            return False
        edge_key_hash = row["edge_key_hash"]
        tick = _parse_required_utc(row["tick_utc"])
        if (not isinstance(edge_key_hash, str) or re.fullmatch(r"[0-9a-f]{12}", edge_key_hash) is None
                or tick is None or not window_start < tick <= window_end
                or tick.minute % 5 != 0 or tick.second != 0 or tick.microsecond != 0
                or not _valid_count(row["consecutive_miss"])):
            return False
        key = (edge_key_hash, tick)
        if key in seen_consecutive:
            return False
        seen_consecutive.add(key)
    wireless = value["wireless_suspected_ticks"]
    return (
        isinstance(wireless, dict) and set(wireless) == {"MEDIAG2", "MEDIAG1"}
        and all(isinstance(ticks, list) and all(_parse_required_utc(tick) is not None for tick in ticks)
                for ticks in wireless.values())
    )


def _valid_component_acceptance_evidence(value):
    if set(value) != {"story_id", "site_state_counts", "component_counts", "controlup_counts_by_mode"}:
        return False
    sites = value["site_state_counts"]
    if not isinstance(sites, dict) or set(sites) != {"MECLIN5", "MEHOSP1", "MEDIAG1"}:
        return False
    for phases in sites.values():
        if not isinstance(phases, dict) or set(phases) != ACCEPTANCE_PHASES:
            return False
        for modes in phases.values():
            if (not isinstance(modes, dict) or set(modes) != ACCEPTANCE_MODES
                    or any(not _valid_count_map(counts, allowed=ACCEPTANCE_STATES) for counts in modes.values())):
                return False
    components = value["component_counts"]
    if not isinstance(components, dict) or set(components) != ACCEPTANCE_COMPONENTS:
        return False
    component_fields = {"freshness_state_counts", "state_asof_counts", "state_final_counts"}
    for counts in components.values():
        if (not isinstance(counts, dict) or set(counts) != component_fields
                or not _valid_count_map(counts["freshness_state_counts"], allowed=ACCEPTANCE_FRESHNESS_STATES)
                or any(not _valid_count_map(counts[field], allowed=ACCEPTANCE_STATES)
                       for field in ("state_asof_counts", "state_final_counts"))):
            return False
    controlup = value["controlup_counts_by_mode"]
    if not isinstance(controlup, dict) or set(controlup) != ACCEPTANCE_MODES:
        return False
    for counts in controlup.values():
        if (not isinstance(counts, dict) or set(counts) != {"pending", "measured", "components"}
                or not _valid_count(counts["pending"]) or not _valid_count(counts["measured"])
                or not isinstance(counts["components"], dict)
                or set(counts["components"]) != {"identity", "application"}):
            return False
        if any(not isinstance(component, dict) or set(component) != {"pending", "measured"}
               or not _valid_count(component["pending"]) or not _valid_count(component["measured"])
               for component in counts["components"].values()):
            return False
        if (counts["pending"] != sum(c["pending"] for c in counts["components"].values())
                or counts["measured"] != sum(c["measured"] for c in counts["components"].values())):
            return False
    return True


def _valid_event_registry_acceptance_evidence(value):
    gaps = value.get("successful_poll_gaps_by_primary_site")
    if set(value) != {"story_id", "successful_poll_gaps_by_primary_site"} or not isinstance(gaps, dict):
        return False
    if set(gaps) != ACCEPTANCE_PRIMARY_SITES:
        return False
    for site_gaps in gaps.values():
        if not isinstance(site_gaps, list):
            return False
        previous_end = None
        for gap in site_gaps:
            if not isinstance(gap, dict) or set(gap) != {"start_utc", "end_utc", "missed_ticks"}:
                return False
            start = _parse_required_utc(gap["start_utc"])
            end = _parse_required_utc(gap["end_utc"])
            if (start is None or end is None or not _valid_count(gap["missed_ticks"])
                    or gap["missed_ticks"] <= 0 or end <= start):
                return False
            start_s = int(start.timestamp())
            end_s = int(end.timestamp())
            if (start.microsecond or end.microsecond or start_s % 300 or end_s % 300
                    or end_s - start_s != 300 * gap["missed_ticks"]
                    or not INC_REPLAY_START_UTC <= start < end <= INC_REPLAY_END_UTC
                    or previous_end is not None and start < previous_end):
                return False
            previous_end = end
    return True


def export_analysis_evidence(staging_root: Path, root: Path) -> None:
    metadata = _load_artifact_json(root / "run_metadata.json")
    if not _valid_analysis_metadata(metadata):
        raise ValueError("analysis export metadata is not approved")
    summaries = {}
    acceptance_evidence = {}
    for directory in metadata["analysis_dirs"]:
        source_file, fields = ANALYSIS_COUNT_SOURCES[directory]
        native = staging_root / directory / source_file
        if native.is_symlink() or native.parent.is_symlink() or not native.is_file():
            raise ValueError("required native analysis evidence is missing or unsafe")
        counts = dict.fromkeys(fields, 0)
        if source_file.endswith(".json"):
            value = _load_artifact_json(native)
            if not isinstance(value, dict) or any(not _valid_count(value.get(field)) for field in fields):
                raise ValueError("native analysis count fields are not approved integers")
            counts = {field: value[field] for field in fields}
            source_records = 1
        else:
            with native.open(encoding="utf-8", newline="") as handle:
                reader = csv.DictReader(handle)
                header = reader.fieldnames or []
                if len(header) != len(set(header)) or set(header) != ANALYSIS_COUNT_CSV_HEADERS[directory]:
                    raise ValueError("native analysis count columns are missing or duplicated")
                source_records = 0
                for row in reader:
                    if None in row or any(value is None for value in row.values()):
                        raise ValueError("native analysis count row is incomplete")
                    for field in fields:
                        if not re.fullmatch(r"[0-9]{1,16}", row[field]):
                            raise ValueError("native analysis count fields are not approved integers")
                        counts[field] += int(row[field])
                    source_records += 1
        summary = {
            "story_id": directory.split("_", 1)[0], "source_file": source_file,
            "source_records": source_records, "counts": counts,
        }
        if not _valid_analysis_counts(summary, directory):
            raise ValueError("analysis evidence counts exceed the approved bounds")
        summaries[directory] = summary
        acceptance_path = staging_root / directory / "acceptance-evidence.json"
        if acceptance_path.is_symlink() or acceptance_path.parent.is_symlink() or not acceptance_path.is_file():
            raise ValueError("required native acceptance evidence is missing or unsafe")
        acceptance_value = _load_artifact_json(acceptance_path)
        if not _valid_acceptance_evidence(acceptance_value, directory, metadata):
            raise ValueError("native acceptance evidence is not approved")
        acceptance_evidence[directory] = acceptance_value
    for directory, summary in summaries.items():
        output_dir = root / directory
        if output_dir.is_symlink():
            raise ValueError("analysis artifact directory is unsafe")
        output_dir.mkdir(parents=True, exist_ok=True)
        output = output_dir / "analysis-summary.json"
        if output.is_symlink():
            raise ValueError("analysis artifact file is unsafe")
        output.write_text(json.dumps(summary, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        acceptance_output = output_dir / "acceptance-evidence.json"
        if acceptance_output.is_symlink():
            raise ValueError("analysis acceptance artifact file is unsafe")
        acceptance_output.write_text(
            json.dumps(acceptance_evidence[directory], sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )


def artifact_schema_findings(root: Path) -> list[dict[str, str]]:
    if not root.exists() or not root.is_dir():
        raise ValueError("artifact directory does not exist")
    findings = []
    selected_analysis_dirs = set()
    metadata = {}
    metadata_path = root / "run_metadata.json"
    if metadata_path.is_file() and not metadata_path.is_symlink():
        try:
            metadata = _load_artifact_json(metadata_path)
        except (OSError, ValueError):
            metadata = {}
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            findings.append({"path": path.relative_to(root).as_posix(), "rule": "schema"})
            continue
        if not path.is_file():
            continue
        relative = path.relative_to(root).as_posix()
        try:
            if relative == "run_metadata.json":
                valid = _valid_analysis_metadata(metadata)
                if valid:
                    selected_analysis_dirs.update(metadata["analysis_dirs"])
            elif relative == "snowflake-summary.json":
                valid = _valid_snowflake_summary(_load_artifact_json(path))
            elif relative == "qoe-v2-sql-summary.json":
                valid = _valid_qoe_v2_sql_summary(_load_artifact_json(path))
            elif relative == "qoe-v2-sql-cleanup-state.json":
                valid = _valid_qoe_v2_cleanup_state(_load_artifact_json(path))
            elif relative == "qoe-v2-real-run.json":
                valid = _valid_qoe_v2_real_run(_load_artifact_json(path))
            elif relative.endswith("/analysis-summary.json") and relative.split("/", 1)[0] in ANALYSIS_COUNT_SOURCES:
                valid = _valid_analysis_counts(_load_artifact_json(path), relative.split("/", 1)[0])
            elif relative.endswith("/acceptance-evidence.json") and relative.split("/", 1)[0] in ARTIFACT_ANALYSIS_DIRS:
                valid = _valid_acceptance_evidence(
                    _load_artifact_json(path), relative.split("/", 1)[0], metadata
                )
            elif relative == "STG0101_latency_threshold_validation/manifest.json":
                valid = _valid_analysis_manifest(_load_artifact_json(path))
            elif relative in ARTIFACT_CSV_SCHEMAS:
                valid = _valid_analysis_csv(relative, path.read_text(encoding="utf-8"))
            elif relative == "STG0104_component_registry/records.jsonl":
                lines = path.read_text(encoding="utf-8").splitlines()
                records = [
                    json.loads(line, object_pairs_hook=_reject_duplicate_json_keys)
                    for line in lines
                ]
                valid = all(isinstance(record, dict) and _valid_record_json(record) for record in records)
            else:
                valid = False
        except (OSError, UnicodeError, csv.Error, json.JSONDecodeError, TypeError, ValueError):
            valid = False
        if not valid:
            findings.append({"path": relative, "rule": "schema"})
    required_analysis_paths = {f"{directory}/analysis-summary.json" for directory in ANALYSIS_COUNT_SOURCES}
    required_acceptance_paths = {f"{directory}/acceptance-evidence.json" for directory in ARTIFACT_ANALYSIS_DIRS}
    for relative in sorted(required_analysis_paths | required_acceptance_paths):
        if relative.split("/", 1)[0] in selected_analysis_dirs and not (root / relative).is_file():
            findings.append({"path": relative, "rule": "schema"})
    return findings


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


NOTEBOOK_REDEPLOY_MESSAGE = "redeploy OBSERVE_INGEST_QOE via notebooks/deploy_notebook.py before dispatch"


class NotebookBuildError(RuntimeError):
    pass


def _verify_notebook_build(cursor) -> None:
    try:
        cursor.execute("SHOW NOTEBOOKS LIKE 'OBSERVE_INGEST_QOE' IN SCHEMA HEALTH_OPS_DB.STG_OBSERVE")
        columns = {str(column[0]).lower(): index for index, column in enumerate(cursor.description or ())}
        rows = cursor.fetchall()
        if not {"name", "comment"} <= set(columns) or len(rows) != 1:
            raise ValueError("missing unique notebook build marker")
        row = rows[0]
        if row[columns["name"]] != "OBSERVE_INGEST_QOE":
            raise ValueError("unexpected notebook name")
        marker = json.loads(row[columns["comment"]])
        dispatched_sha = os.environ.get("GITHUB_SHA", "")
        if (
            not isinstance(marker, dict)
            or marker.get("run_id_param") is not True
            or not re.fullmatch(r"[0-9a-f]{40}", dispatched_sha)
            or marker.get("build_sha") != dispatched_sha
        ):
            raise ValueError("notebook build does not match dispatched commit")
    except Exception:
        raise NotebookBuildError(NOTEBOOK_REDEPLOY_MESSAGE) from None


def _verify_existing_notebook(cursor) -> None:
    cursor.execute(f"DESCRIBE NOTEBOOK {SNOWFLAKE_NOTEBOOK}")
    description = cursor.description or ()
    columns = {str(column[0]).lower(): index for index, column in enumerate(description)}
    required_columns = {
        "query_warehouse", "code_warehouse", "runtime_name", "main_file",
        "external_access_integrations", "external_access_secrets",
    }
    if not required_columns <= set(columns):
        raise RuntimeError("Snowflake notebook description is incomplete")
    row = cursor.fetchone()
    if row is None:
        raise RuntimeError("Snowflake notebook description returned no row")
    values = {key: row[index] for key, index in columns.items()}
    for key in ("query_warehouse", "code_warehouse"):
        if str(values.get(key, "")).upper() != SNOWFLAKE_WAREHOUSE:
            raise RuntimeError("Snowflake notebook warehouse configuration is not approved")
    if values.get("runtime_name") != SNOWFLAKE_NOTEBOOK_RUNTIME:
        raise RuntimeError("Snowflake notebook runtime is not approved")
    if values.get("main_file") != SNOWFLAKE_NOTEBOOK_MAIN_FILE:
        raise RuntimeError("Snowflake notebook entrypoint is not approved")
    integrations = set(re.findall(r"[A-Za-z_][A-Za-z0-9_$]*", str(values.get("external_access_integrations", ""))))
    if integrations != {OBSERVE_EAI}:
        raise RuntimeError("Snowflake notebook external access integration configuration is not approved")
    secret_bindings = {
        alias.upper(): secret.upper()
        for alias, secret in re.findall(
            r"[\"'`]?([A-Za-z_][A-Za-z0-9_$]*)[\"'`]?\s*=\s*[\"'`]?([A-Za-z0-9_.$]+)[\"'`]?",
            str(values.get("external_access_secrets", "")),
        )
    }
    expected_secrets = {OBSERVE_SECRET_ALIAS.upper(): OBSERVE_SECRET.upper()}
    if secret_bindings != expected_secrets:
        raise RuntimeError("Snowflake notebook secret configuration is not approved")


def build_execute_notebook_sql(parameters: dict[str, str]) -> str:
    if not parameters or any(key not in SNOWFLAKE_NOTEBOOK_ARGUMENTS for key in parameters):
        raise ValueError("notebook parameters contain an unsupported name")
    arguments = [_sql_literal(f"{key}={value}") for key, value in parameters.items()]
    return f"EXECUTE NOTEBOOK {SNOWFLAKE_NOTEBOOK}({', '.join(arguments)})"


def _window_ntz(value: str) -> datetime:
    return parse_utc(value).replace(tzinfo=None)


def _fetchone(cursor, sql: str, parameters=None):
    if parameters is None:
        cursor.execute(sql)
    else:
        cursor.execute(sql, parameters)
    return cursor.fetchone()


class SnowflakePrivilegeError(RuntimeError):
    pass


def _current_snowflake_context(cursor) -> tuple[str, str, str, str]:
    row = _fetchone(cursor, "SELECT CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE()")
    if not row:
        raise RuntimeError("Snowflake context query returned no row")
    return tuple(str(value or "").upper() for value in row)


def _grant_label(privilege: str, granted_on: str, name: str) -> str:
    return f"{privilege} ON {granted_on} {name}"


def _preflight_snowflake_privileges(cursor) -> None:
    required_text = ", ".join(_grant_label(*grant) for grant in SNOWFLAKE_REQUIRED_GRANTS)
    try:
        cursor.execute(f"SHOW GRANTS TO ROLE {SNOWFLAKE_ROLE}")
        description = cursor.description or ()
        columns = {str(column[0]).lower(): index for index, column in enumerate(description)}
        if not {"privilege", "granted_on", "name"}.issubset(columns):
            raise ValueError("SHOW GRANTS output is missing required columns")
        rows = cursor.fetchall()
    except Exception:
        raise SnowflakePrivilegeError(
            f"Could not verify Snowflake grants for role {SNOWFLAKE_ROLE} with SHOW GRANTS. "
            f"Required grants: {required_text}"
        ) from None

    granted = set()
    for row in rows:
        values = {str(key).lower(): value for key, value in row.items()} if isinstance(row, dict) else None
        if values is None:
            values = {key: row[index] for key, index in columns.items()}
        grant = tuple(
            str(values[key] or "").replace('"', "").strip().upper()
            for key in ("privilege", "granted_on", "name")
        )
        granted.add(grant)
    missing = [
        grant for grant in SNOWFLAKE_REQUIRED_GRANTS if tuple(value.upper() for value in grant) not in granted
    ]
    if missing:
        missing_text = ", ".join(_grant_label(*grant) for grant in missing)
        raise SnowflakePrivilegeError(
            f"Missing required Snowflake grants for role {SNOWFLAKE_ROLE}: {missing_text}"
        )


def _wait_for_ingest_run(
    cursor,
    dataset_id: str,
    window_start: datetime,
    window_end: datetime,
    run_id: str,
):
    deadline = time.monotonic() + 300
    query = (
        f"SELECT RUN_ID, STATUS, ROWS_LANDED, ROWS_SKIPPED_DUPLICATE, "
        f"LAST_WATERMARK_BEFORE, LAST_WATERMARK_AFTER FROM {SNOWFLAKE_RUN_TABLE} "
        "WHERE RUN_ID = %s AND SOURCE_DATASET_ID = %s AND INCIDENT_ID = %s "
        "AND REQUEST_WINDOW_START = %s AND REQUEST_WINDOW_END = %s"
    )
    parameters = (
        run_id, dataset_id, "INC0010001", window_start, window_end,
    )
    observed_run = False
    while time.monotonic() < deadline:
        cursor.execute(query, parameters)
        rows = cursor.fetchall()
        if len(rows) > 1:
            raise RuntimeError("ambiguous run correlation: multiple or unrelated new matching runs")
        if rows:
            observed_run = True
            row = rows[0]
            if str(row[0]) != run_id:
                raise RuntimeError("ambiguous run correlation: unrelated run identifier")
            result = {
                "run_id": str(row[0]),
                "status": str(row[1] or "").lower(),
                "rows_landed": int(row[2] or 0),
                "rows_skipped_duplicate": int(row[3] or 0),
                "last_watermark_before": row[4],
                "last_watermark_after": row[5],
            }
            if result["status"] != "running":
                return result
        time.sleep(2)
    if not observed_run:
        raise RuntimeError("ambiguous run correlation: no new matching run was recorded")
    raise RuntimeError("Snowflake ingest run did not reach a terminal status")


def _run_notebook(
    cursor,
    parameters: dict[str, str],
    dataset_id: str,
    start: str,
    end: str,
    expect_failure: bool = False,
):
    window_start = _window_ntz(start)
    window_end = _window_ntz(end)
    run_id = new_run_id()
    invocation_parameters = {**parameters, "RUN_ID": run_id}
    try:
        cursor.execute(build_execute_notebook_sql(invocation_parameters))
        if cursor.description is not None:
            cursor.fetchall()
    except Exception:
        if not expect_failure:
            raise RuntimeError("Snowflake notebook execution failed") from None
    result = _wait_for_ingest_run(cursor, dataset_id, window_start, window_end, run_id)
    expected_status = "failure" if expect_failure else "success"
    if result["status"] != expected_status:
        raise RuntimeError("Snowflake notebook run status did not match the expected result")
    return result


def _landing_count(cursor, dataset_id: str, start: str, end: str) -> int:
    row = _fetchone(
        cursor,
        f"SELECT COUNT(*) FROM {SNOWFLAKE_LANDING_TABLE} "
        "WHERE SOURCE_DATASET_ID = %s AND REQUEST_WINDOW_START = %s AND REQUEST_WINDOW_END = %s",
        (dataset_id, _window_ntz(start), _window_ntz(end)),
    )
    return int(row[0] or 0) if row else 0


def _run_landing_count(cursor, run_id: str) -> int:
    row = _fetchone(
        cursor,
        f"SELECT COUNT(*) FROM {SNOWFLAKE_LANDING_TABLE} WHERE RUN_ID = %s",
        (run_id,),
    )
    return int(row[0] or 0) if row else 0


def _notebook_parameters(
    dataset_id: str,
    start: str,
    end: str,
    mode: str,
    customer_id: str,
    opal_pipeline: str = "",
) -> dict[str, str]:
    return {
        "QOE_REPLAY_MODE": mode,
        "MANIFEST_VERSION": E2E_MANIFEST_VERSION,
        "DATASET_ID": dataset_id,
        "WINDOW_START_UTC": start,
        "WINDOW_END_UTC": end,
        "INCIDENT_ID": "INC0010001",
        "OPAL_PIPELINE": opal_pipeline,
        "ROW_COUNT": "100000",
        "OBSERVE_BASE_URL": f"https://{customer_id}.observeinc.com",
        "OBSERVE_CUSTOMER_ID": customer_id,
    }


def _run_dataset_verification(cursor, dataset_id: str, plan: dict, customer_id: str) -> dict:
    before = _landing_count(cursor, dataset_id, plan["window_start_utc"], plan["window_end_utc"])
    base = _notebook_parameters(
        dataset_id,
        plan["window_start_utc"],
        plan["window_end_utc"],
        plan["mode"],
        customer_id,
    )
    first = _run_notebook(cursor, base, dataset_id, plan["window_start_utc"], plan["window_end_utc"])
    first_source_rows = first["rows_landed"] + first["rows_skipped_duplicate"]
    first_rows = _run_landing_count(cursor, first["run_id"])
    after_first = _landing_count(cursor, dataset_id, plan["window_start_utc"], plan["window_end_utc"])
    first_run_count_verified = (
        first_rows == first["rows_landed"] and after_first - before == first["rows_landed"]
    )
    if not first_run_count_verified:
        raise RuntimeError("Snowflake landing row-count verification failed")
    replay = _run_notebook(cursor, base, dataset_id, plan["window_start_utc"], plan["window_end_utc"])
    replay_source_rows = replay["rows_landed"] + replay["rows_skipped_duplicate"]
    replay_rows = _run_landing_count(cursor, replay["run_id"])
    after_replay = _landing_count(cursor, dataset_id, plan["window_start_utc"], plan["window_end_utc"])
    retry_safe_first_run = (
        first["rows_landed"] > 0
        or (first["rows_skipped_duplicate"] == first_source_rows and before >= first_source_rows)
    )
    duplicate_ok = (
        retry_safe_first_run
        and first_source_rows > 0
        and replay_source_rows == first_source_rows
        and replay["rows_skipped_duplicate"] == first_source_rows
        and replay["rows_landed"] == 0
        and after_first == after_replay
    )
    failure_parameters = _notebook_parameters(
        dataset_id,
        plan["window_start_utc"],
        plan["window_end_utc"],
        plan["mode"],
        customer_id,
    )
    failure_parameters["ROW_COUNT"] = "1"
    failure = _run_notebook(
        cursor,
        failure_parameters,
        dataset_id,
        plan["window_start_utc"],
        plan["window_end_utc"],
        expect_failure=True,
    )
    failure_rows = _run_landing_count(cursor, failure["run_id"])
    row_counts_verified = (
        first_rows == first["rows_landed"]
        and after_first - before == first["rows_landed"]
        and replay_rows == replay["rows_landed"] == 0
        and after_replay == after_first
        and failure_rows == failure["rows_landed"] == 0
    )
    watermark_unchanged = (
        failure["last_watermark_before"] is not None
        and failure["last_watermark_before"] == failure["last_watermark_after"]
        and failure["last_watermark_before"] == replay["last_watermark_after"]
    )
    if not row_counts_verified:
        raise RuntimeError("Snowflake landing row-count verification failed")
    if not duplicate_ok or not watermark_unchanged:
        raise RuntimeError("Snowflake replay or watermark verification failed")
    return {
        "dataset_id": dataset_id,
        "landing_rows_before_first_run": before,
        "row_counts_verified": row_counts_verified,
        "first_run": {
            "status": first["status"],
            "rows_landed": first["rows_landed"],
            "rows_skipped_duplicate": first["rows_skipped_duplicate"],
            "source_rows": first_source_rows,
            "landing_rows": first_rows,
            "landing_total_after": after_first,
        },
        "replay_run": {
            "status": replay["status"],
            "rows_landed": replay["rows_landed"],
            "rows_skipped_duplicate": replay["rows_skipped_duplicate"],
            "landing_rows": replay_rows,
            "landing_total_after": after_replay,
            "duplicate_check_passed": duplicate_ok,
        },
        "forced_failure_run": {
            "status": failure["status"],
            "rows_landed": failure["rows_landed"],
            "landing_rows": failure_rows,
            "watermark_unchanged": watermark_unchanged,
        },
    }


def _write_summary(path: Path, summary: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def run_snowflake_workflow(
    *,
    stories: str,
    start: str,
    end: str,
    mode: str,
    plan_only: bool,
    summary_path: Path,
    variables_file: Path,
    tfvars_file: Path | None,
) -> int:
    plan = build_plan(stories, start, end, mode, Path("analysis"))
    if plan["snowflake_selected"] and (
        start != plan["snowflake_window_start_utc"] or end != plan["snowflake_window_end_utc"]
    ):
        raise ValueError("Snowflake execution window must match the E2E manifest-pinned window")
    summary = {
        "status": "starting",
        "plan_only": plan_only,
        "stories": [story for story in plan["story_ids"] if story in SNOWFLAKE_STORIES],
        "mode": mode,
        "window_start_utc": start,
        "window_end_utc": end,
        "database": SNOWFLAKE_DATABASE,
        "schema": SNOWFLAKE_SCHEMA,
        "role": SNOWFLAKE_ROLE,
        "warehouse": SNOWFLAKE_WAREHOUSE,
        "notebook_verified": False,
        "datasets": [],
    }
    connection = None
    return_code = 0
    try:
        if not plan["snowflake_selected"]:
            summary["status"] = "skipped"
            return 0
        settings = terraform_settings(variables_file, tfvars_file)
        connector = importlib.import_module("snowflake.connector")
        username = os.environ.get("SNOWFLAKE_DDL_USERNAME_NONPROD", "")
        private_key = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH", "")
        if not username or not private_key or not Path(private_key).is_file():
            raise RuntimeError("Snowflake non-production credentials are missing")
        connection = connector.connect(
            account=SNOWFLAKE_ACCOUNT,
            user=username,
            private_key_file=private_key,
            role=SNOWFLAKE_ROLE,
            database=SNOWFLAKE_DATABASE,
            schema=SNOWFLAKE_SCHEMA,
            warehouse=SNOWFLAKE_WAREHOUSE,
            application="qoe_live_run_ci",
        )
        cursor = connection.cursor()
        try:
            expected_context = (SNOWFLAKE_ROLE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, SNOWFLAKE_WAREHOUSE)
            if _current_snowflake_context(cursor) != expected_context:
                raise RuntimeError("Snowflake role or context did not match the approved DEV target")
            summary["snowflake_context_verified"] = True
            _preflight_snowflake_privileges(cursor)
            summary["required_privileges_verified"] = True
            _verify_existing_notebook(cursor)
            _verify_notebook_build(cursor)
            summary["notebook_verified"] = True
            if plan_only:
                summary["status"] = "plan_only"
                summary["planned_operations"] = [
                    "DESCRIBE the existing OBSERVE_INGEST_QOE notebook",
                    "EXECUTE the existing notebook for raw datasets 41000001 and 41000016",
                    "run read-only row-count, status, duplicate, and watermark SELECTs",
                ]
            else:
                for dataset_id in SNOWFLAKE_DATASETS:
                    summary["datasets"].append(
                        _run_dataset_verification(
                            cursor,
                            dataset_id,
                            plan,
                            settings["observe_customer_id"],
                        )
                    )
                summary["status"] = "verified"
                summary["verification"] = {
                    "notebook_verified": summary["notebook_verified"],
                    "row_counts": all(item["row_counts_verified"] for item in summary["datasets"]),
                    "run_status": True,
                    "duplicate_check": all(
                        item["replay_run"]["duplicate_check_passed"] for item in summary["datasets"]
                    ),
                    "watermark_unchanged": all(
                        item["forced_failure_run"]["watermark_unchanged"] for item in summary["datasets"]
                    ),
                }
        finally:
            cursor.close()
    except Exception as error:
        summary["status"] = "failed"
        summary["error_class"] = (
            "SnowflakePrivilegeError" if isinstance(error, SnowflakePrivilegeError) else "RuntimeError"
        )
        if isinstance(error, SnowflakePrivilegeError):
            summary["error_message"] = str(error)
            print(str(error))
        elif isinstance(error, NotebookBuildError):
            print(NOTEBOOK_REDEPLOY_MESSAGE)
        return_code = 1
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                summary.setdefault("close_error", True)
        _write_summary(summary_path, summary)
    print(f"Snowflake notebook run status: {summary['status']}")
    return return_code


def _build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    plan_parser = commands.add_parser("plan")
    plan_parser.add_argument("--stories", required=True)
    plan_parser.add_argument("--window-start-utc", required=True)
    plan_parser.add_argument("--window-end-utc", required=True)
    plan_parser.add_argument("--mode", choices=sorted(RUN_MODES), required=True)
    plan_parser.add_argument("--analysis-root", type=Path, default=Path("analysis"))
    plan_parser.add_argument("--output", type=Path)
    analysis_command_parser = commands.add_parser("analysis-command")
    analysis_command_parser.add_argument("--directory", required=True)
    analysis_command_parser.add_argument("--window-start-utc", required=True)
    analysis_command_parser.add_argument("--window-end-utc", required=True)
    analysis_command_parser.add_argument("--output", required=True)
    analysis_command_parser.add_argument("--report", required=True)
    settings_parser = commands.add_parser("terraform-settings")
    settings_parser.add_argument("--variables-file", type=Path, required=True)
    settings_parser.add_argument("--tfvars-file", type=Path)
    key_parser = commands.add_parser("write-private-key")
    key_parser.add_argument("--output", type=Path, required=True)
    metadata_parser = commands.add_parser("write-metadata")
    metadata_parser.add_argument("--stories", required=True)
    metadata_parser.add_argument("--window-start-utc", required=True)
    metadata_parser.add_argument("--window-end-utc", required=True)
    metadata_parser.add_argument("--mode", choices=sorted(RUN_MODES), required=True)
    metadata_parser.add_argument("--analysis-root", type=Path, default=Path("analysis"))
    metadata_parser.add_argument("--root", type=Path, required=True)
    export_parser = commands.add_parser("export-analysis")
    export_parser.add_argument("--staging-root", type=Path, required=True)
    export_parser.add_argument("--root", type=Path, required=True)
    redaction_parser = commands.add_parser("redaction-check")
    redaction_parser.add_argument("--root", type=Path, required=True)
    redaction_parser.add_argument("--require-token", action="store_true")
    snowflake_parser = commands.add_parser("snowflake")
    snowflake_parser.add_argument("--stories", required=True)
    snowflake_parser.add_argument("--window-start-utc", required=True)
    snowflake_parser.add_argument("--window-end-utc", required=True)
    snowflake_parser.add_argument("--mode", choices=sorted(RUN_MODES), required=True)
    snowflake_parser.add_argument("--plan-only", choices=("true", "false"), required=True)
    snowflake_parser.add_argument("--summary", type=Path, required=True)
    snowflake_parser.add_argument("--variables-file", type=Path, default=Path("infra/prod/variables.tf"))
    snowflake_parser.add_argument("--tfvars-file", type=Path, default=Path("infra/prod/terraform.tfvars"))
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_argument_parser().parse_args(argv)
    if args.command == "plan":
        plan = build_plan(args.stories, args.window_start_utc, args.window_end_utc, args.mode, args.analysis_root)
        if args.output:
            write_plan_outputs(plan, args.output)
        else:
            print(json.dumps(plan, indent=2, sort_keys=True))
        return 0
    if args.command == "analysis-command":
        command = analysis_command_args(
            args.directory, args.window_start_utc, args.window_end_utc, args.output, args.report,
        )
        print(json.dumps(command))
        return 0
    if args.command == "terraform-settings":
        print(json.dumps(terraform_settings(args.variables_file, args.tfvars_file), sort_keys=True))
        return 0
    if args.command == "write-private-key":
        raw = os.environ.get("SNOWFLAKE_DDL_PKEY_NONPROD", "")
        if not raw:
            raise ValueError("SNOWFLAKE_DDL_PKEY_NONPROD is not set")
        write_private_key(raw, args.output)
        return 0
    if args.command == "write-metadata":
        plan = build_plan(args.stories, args.window_start_utc, args.window_end_utc, args.mode, args.analysis_root)
        args.root.mkdir(parents=True, exist_ok=True)
        metadata = {"workflow": "qoe_live_run", **plan}
        metadata_path = args.root / "run_metadata.json"
        metadata_path.write_text(
            json.dumps(metadata, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return 0
    if args.command == "export-analysis":
        export_analysis_evidence(args.staging_root, args.root)
        return 0
    if args.command == "redaction-check":
        token = os.environ.get("OBSERVE_TOKEN", "")
        if args.require_token and not token:
            print("redaction gate failed: Observe token is unavailable")
            return 1
        salt = os.environ.get("QOE_ENTITY_KEY_SALT", "")
        private_key = os.environ.get("SNOWFLAKE_DDL_PKEY_NONPROD", "")
        findings = artifact_schema_findings(args.root) + redaction_findings(args.root, token, (salt, private_key))
        if findings:
            for finding in findings:
                print(f"redaction gate failed: {finding['path']} ({finding['rule']})")
            return 1
        print("redaction gate passed")
        return 0
    if args.command == "snowflake":
        return run_snowflake_workflow(
            stories=args.stories,
            start=args.window_start_utc,
            end=args.window_end_utc,
            mode=args.mode,
            plan_only=args.plan_only == "true",
            summary_path=args.summary,
            variables_file=args.variables_file,
            tfvars_file=args.tfvars_file,
        )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

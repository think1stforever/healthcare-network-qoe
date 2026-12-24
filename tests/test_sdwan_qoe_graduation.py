import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROD = ROOT / "infra/prod"
MODULE = PROD / "teams/sdwan_qoe"
OPAL = MODULE / "opal"

WIP_DATASET_IDS = ("41000010", "41000012", "41000009", "41000011", "41000014")
LINK_THRESHOLDS = '"QoE_Scores"   = var.qoe_link_thresholds_dataset_oid'
PATH_THRESHOLDS = '"QoE_Scores"   = var.qoe_path_thresholds_dataset_oid'
DEV_TAGS = 'object_tags = merge(var.production_dataset_object_tags, var.team_object_tags, { environment = "dev" })'
PROD_TAGS = "object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)\n"

LINK_SCORE_COLUMNS = [
    "timestamp",
    "metric",
    "value",
    "Voice_Fair",
    "Voice_Critical",
    "VoiceScore",
    "Video_Fair",
    "Video_Critical",
    "VideoScore",
    "Transactional_Fair",
    "Transactional_Critical",
    "TransactionalScore",
    "metric_type",
    "metric_direction",
    "labels",
]
PATH_SCORE_COLUMNS = [
    "timestamp",
    "metric_type",
    "metric_direction",
    "value",
    "VoiceScore",
    "VideoScore",
    "TransactionalScore",
    "labels",
]
SCORE_CLASSES = (("VideoScore", "Video"), ("VoiceScore", "Voice"), ("TransactionalScore", "Transactional"))
DEV_DATASETS = {
    "link_score_dev": "SDWAN/QoE/Link_Score/Dev",
    "path_score_dev": "SDWAN/QoE/Path_Score/Dev",
}
PROD_DATASETS = {
    "link_metrics": "SDWAN/QoE/Link_Metrics",
    "path_metrics": "SDWAN/QoE/Path_Metrics",
    "link_score_prod": "SDWAN/QoE/Link_Score/Prod",
    "path_score_prod": "SDWAN/QoE/Path_Score/Prod",
}
SCORE_COPIES = ("dev", "prod")


def module_sources() -> str:
    return "\n".join(path.read_text() for path in sorted(MODULE.rglob("*.tf")))


def resource_block(sources: str, kind: str, name: str) -> str:
    match = re.search(
        rf'^resource "{kind}" "{name}"\s*\{{(.*?)^\}}',
        sources,
        re.MULTILINE | re.DOTALL,
    )
    assert match, f"{kind}.{name} is not defined"
    return match.group(1)


def picked_columns(opal: str) -> list[str]:
    match = re.search(r"^pick_col\s+(.*)\Z", opal.strip(), re.MULTILINE | re.DOTALL)
    assert match, "the pipeline must end with pick_col"
    return [column.strip() for column in match.group(1).replace("\n", " ").split(",") if column.strip()]


def test_graduated_datasets_have_convention_names_and_environment_tags():
    sources = module_sources()
    for datasets, tags in ((DEV_DATASETS, DEV_TAGS), (PROD_DATASETS, PROD_TAGS)):
        for resource, name in datasets.items():
            block = re.sub(r"[ \t]+=", " =", resource_block(sources, "observe_dataset", resource))
            assert f'name = "{name}"' in block
            assert tags in block
            assert 'freshness = "2m0s"' in block
            if "_score_" in resource:
                assert 'rematerialization_mode = "must_skip_rematerialization"' in block


def test_shared_metric_datasets_are_prod_because_every_environment_reads_them():
    dev_files = "\n".join(path.read_text() for path in MODULE.glob("*.dev.tf"))
    for metrics in ("link_metrics", "path_metrics"):
        assert f'resource "observe_dataset" "{metrics}"' not in dev_files


def test_graduated_module_reads_no_wip_dataset():
    sources = module_sources() + "\n".join(path.read_text() for path in OPAL.glob("qoe_*.opal"))
    assert "WIP" not in sources
    for dataset_id in WIP_DATASET_IDS:
        assert dataset_id not in sources


def test_metric_datasets_read_the_raw_sdwan_metrics_and_scores_read_them():
    sources = module_sources()
    for metrics in ("link_metrics", "path_metrics"):
        block = resource_block(sources, "observe_dataset", metrics)
        assert "= var.sdwan_prometheus_dataset_oid" in block
    for copy in SCORE_COPIES:
        link = resource_block(sources, "observe_dataset", f"link_score_{copy}")
        assert "observe_dataset.link_metrics.oid" in link
        assert LINK_THRESHOLDS in link
        assert 'pipeline = file("${path.module}/opal/qoe_link_score.opal")' in link
        path = resource_block(sources, "observe_dataset", f"path_score_{copy}")
        assert "observe_dataset.path_metrics.oid" in path
        assert PATH_THRESHOLDS in path
        assert 'pipeline = file("${path.module}/opal/qoe_path_score.opal")' in path


def test_score_pipelines_keep_the_wip_field_contract():
    assert picked_columns((OPAL / "qoe_link_score.opal").read_text()) == LINK_SCORE_COLUMNS
    assert picked_columns((OPAL / "qoe_path_score.opal").read_text()) == PATH_SCORE_COLUMNS
    assert picked_columns((OPAL / "qoe_link_metrics.opal").read_text()) == ["timestamp", "metric", "value", "labels"]
    assert picked_columns((OPAL / "qoe_path_metrics.opal").read_text()) == [
        "_c_valid_from",
        "_c_valid_to",
        "metric",
        "value",
        "labels",
    ]


def test_score_pipelines_keep_the_static_threshold_rule():
    for name in ("qoe_link_score.opal", "qoe_path_score.opal"):
        opal = re.sub(r"\s+", " ", (OPAL / name).read_text())
        assert "lookup on (metric=@QoE_Scores.MetricName)" in opal
        for score, prefix in SCORE_CLASSES:
            rule = f"{score}:case( value <= {prefix}_Fair, 10, value < {prefix}_Critical, 5, true, 0 )"
            assert rule in opal


def test_module_exposes_the_portal_dataset_ids_per_environment():
    outputs = (MODULE / "outputs.tf").read_text()
    assert 'output "portal_dataset_ids"' in outputs
    block = re.search(r'output "portal_dataset_ids"\s*\{(.*?)^\}', outputs, re.MULTILINE | re.DOTALL).group(1)
    for copy in SCORE_COPIES:
        env = re.search(rf"\b{copy}\s*=\s*\{{(.*?)\}}", block, re.DOTALL)
        assert env, copy
        ids = env.group(1)
        assert re.search(rf"OBSERVE_QOE_LINKS_DATASET_ID\s*=\s*observe_dataset\.link_score_{copy}\.id", ids)
        assert re.search(rf"OBSERVE_QOE_PATH_SCORE_DATASET_ID\s*=\s*observe_dataset\.path_score_{copy}\.id", ids)


def test_root_exposes_the_portal_dataset_ids_for_the_helm_handoff():
    outputs = (PROD / "outputs.tf").read_text()
    assert re.search(
        r'output "sdwan_qoe_portal_dataset_ids"\s*\{\s*value\s*=\s*module\.sdwan_qoe\.portal_dataset_ids\s*\}',
        outputs,
    )

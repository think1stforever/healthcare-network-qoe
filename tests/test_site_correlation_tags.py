import re
from pathlib import Path

ROOT = Path(__file__).parents[1]
TEAMS = ROOT / "infra" / "prod" / "teams"


def _tags(path):
    text = path.read_text(encoding="utf-8")
    blocks = re.findall(r'resource "observe_correlation_tag" "([^"]+)" \{(.*?)\n\}', text, re.S)
    return {
        name: {
            key: value.strip('"')
            for key, value in re.findall(r"^\s*(name|dataset|column|path)\s*=\s*(.+?)\s*$", body, re.M)
        }
        | {"ignores_dataset": "ignore_changes = [dataset]" in body}
        for name, body in blocks
    }


def test_link_metrics_and_link_score_prod_carry_the_edge_name_tag():
    tags = _tags(TEAMS / "sdwan_qoe" / "correlation_tags.tf")
    assert {(t["name"], t["dataset"], t["column"], t["path"]) for t in tags.values()} == {
        ("sdwan.edge_name", "observe_dataset.link_metrics.oid", "labels", "edge_name"),
        ("sdwan.edge_name", "observe_dataset.link_score_prod.oid", "labels", "edge_name"),
    }
    assert all(t["ignores_dataset"] for t in tags.values())


def test_net_ping_carries_the_parent_scout_tag_only_on_its_dataset():
    tags = _tags(TEAMS / "controlup" / "correlation_tags.tf")
    parent = {key: tag for key, tag in tags.items() if tag["name"] == "controlup.parent_scout_id"}
    assert parent == {
        "parent_scout_id_net_ping": {
            "name": "controlup.parent_scout_id",
            "dataset": 'module.controlup_test["net_ping"].dataset_oid',
            "column": "parent_scout_id",
            "ignores_dataset": True,
        }
    }

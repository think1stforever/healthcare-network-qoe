import re
from pathlib import Path

ROOT = Path(__file__).parents[1]
TAGS = ROOT / "infra" / "prod" / "teams" / "ms_teams" / "correlation_tags.tf"


def _tags():
    text = TAGS.read_text(encoding="utf-8")
    blocks = re.findall(r'resource "observe_correlation_tag" "([^"]+)" \{(.*?)\n\}', text, re.S)
    return {
        name: {
            key: value
            for key, value in re.findall(r'^\s*(name|dataset|column)\s*=\s*"?([^"\n]+?)"?\s*$', body, re.M)
        }
        | {"ignores_dataset": "ignore_changes = [dataset]" in body}
        for name, body in blocks
    }


def test_call_records_carry_the_site_code_tag_on_both_sides():
    tags = _tags()
    assert {(t["name"], t["dataset"], t["column"]) for t in tags.values()} == {
        ("site_code", "observe_dataset.call_records.oid", "caller_site_coded"),
        ("site_code", "observe_dataset.call_records.oid", "callee_site_coded"),
        ("site_code", "observe_dataset.site_quality_30m.oid", "site_code"),
    }
    for tag in tags.values():
        assert tag["ignores_dataset"]

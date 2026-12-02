import re
from pathlib import Path

ROOT = Path(__file__).parents[1]
MODULE = ROOT / "infra" / "prod" / "teams" / "ms_teams"
OPAL = MODULE / "opal" / "site_quality_30m.opal"
PERSONAL_COLUMNS = (
    "call_id",
    "caller_name",
    "callee_name",
    "caller_ip_raw",
    "callee_ip_raw",
    "caller_reflexive_ip",
    "callee_reflexive_ip",
    "caller_relay_ip",
    "callee_relay_ip",
)


def _resource(text, kind, name):
    found = re.search(rf'resource "{kind}" "{name}" \{{(.*?)\n\}}', text, re.S)
    assert found, f"{kind}.{name} not found"
    return found.group(1)


def _dataset():
    return _resource(
        (MODULE / "datasets_site_quality.tf").read_text(encoding="utf-8"),
        "observe_dataset",
        "site_quality_30m",
    )


def _opal():
    return OPAL.read_text(encoding="utf-8")


def _site_rollup(text):
    return text[text.rindex("timechart 30m,") :]


def test_the_dataset_name_is_valid():
    name = re.search(r'^\s*name\s*=\s*"([^"]+)"', _dataset(), re.M).group(1)
    assert name == "MS_Teams/Site_Quality_30m"


def test_the_dataset_reads_call_records_and_the_site_master_only():
    body = _dataset()
    inputs = re.search(r"inputs = \{(.*?)\n  \}", body, re.S).group(1)
    assert re.findall(r'^\s*"([A-Za-z_/]+)"\s*=', inputs, re.M) == ["Call_Records", "Sites"]
    assert 'regex(local.site_quality_input_oid_pattern, observe_dataset.call_records.oid)' in inputs
    assert 'regex(local.site_quality_input_oid_pattern, var.sdwan_sites_oid)' in inputs
    assert 'pipeline = file("${path.module}/opal/site_quality_30m.opal")' in body
    assert "object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)" in body
    assert "depends_on = [observe_dataset.call_records, var.sdwan_sites_oid]" in body


def test_each_call_counts_once_in_the_bucket_of_its_start():
    text = _opal()
    lines = [line for line in text.splitlines() if line.strip()]
    assert lines[0] == "make_event"
    assert lines[1].startswith("timechart 30m,") and lines[1].endswith("group_by(call_id)")


def test_a_call_counts_once_at_each_distinct_site_of_its_two_ends():
    text = _opal()
    assert (
        "make_col sites:if(is_null(callee_site) or callee_site = caller_site, make_array(caller_site), "
        "if(is_null(caller_site), make_array(callee_site), make_array(caller_site, callee_site)))"
    ) in text
    assert "flatten_single sites" in text
    assert 'filter not is_null(site_code) and site_code != ""' in text


def test_poor_calls_are_poor_and_critical_grades():
    assert 'is_poor:grade = "Poor" or grade = "Critical"' in _opal()
    assert 'is_unknown:grade = "Unknown"' in _opal()


def test_the_site_rollup_keeps_only_site_counts_and_scores():
    rollup = _site_rollup(_opal())
    assert re.findall(r"group_by\(([^)]*)\)", rollup) == ["site_code"]
    for column in (
        "calls:count()",
        "caller_calls:sum(if(is_caller, 1, 0))",
        "poor_calls:sum(if(is_poor, 1, 0))",
        "unknown_calls:sum(if(is_unknown, 1, 0))",
        "avg_qoe_score:avg(call_score)",
        "poor_call_pct:100.0 * float64(poor_calls) / float64(calls)",
        "unknown_pct:100.0 * float64(unknown_calls) / float64(calls)",
        "site_region:@\"Sites\".region",
        "site_type:@\"Sites\".site_type",
    ):
        assert column in rollup, column


def test_no_personal_column_leaves_the_site_rollup():
    rollup = _site_rollup(_opal())
    for column in PERSONAL_COLUMNS:
        assert not re.search(rf"\b{column}\b", rollup), column


def test_the_region_column_does_not_collide_with_the_trend_template_lookup():
    assert not re.search(r"\bregion:", _opal())


def test_the_site_quality_dataset_carries_the_site_code_tag():
    tag = _resource(
        (MODULE / "correlation_tags.tf").read_text(encoding="utf-8"),
        "observe_correlation_tag",
        "site_quality_site_code",
    )
    assert 'name    = "site_code"' in tag
    assert "dataset = observe_dataset.site_quality_30m.oid" in tag
    assert 'column  = "site_code"' in tag
    assert "ignore_changes = [dataset]" in tag


def test_the_dataset_gets_the_authoritative_acl():
    outputs = (MODULE / "outputs.tf").read_text(encoding="utf-8")
    assert re.search(
        r"ms_teams_site_quality_30m = \{\s*oid\s*= observe_dataset\.site_quality_30m\.oid\s*"
        r"object_tags = observe_dataset\.site_quality_30m\.object_tags",
        outputs,
    )


import re
from pathlib import Path

MODULE_DIR = Path(__file__).parents[1] / "infra" / "prod" / "teams" / "controlup"
TEMPLATE = (MODULE_DIR / "opal" / "controlup_test.opal.tftpl").read_text(encoding="utf-8")
DATASETS_TF = (MODULE_DIR / "datasets_custom.tf").read_text(encoding="utf-8")
GUARDED_BLOCK = re.compile(r"^%\{ if with_fail_reason ~\}\n(?P<body>.*?)^%\{ endif ~\}\n", re.M | re.S)


def test_fail_reason_columns_are_parsed_and_kept_only_inside_the_guard():
    blocks = [match.group("body") for match in GUARDED_BLOCK.finditer(TEMPLATE)]
    assert len(blocks) == 2
    parse, keep = blocks
    assert "fail_reason:         string(_c_records_array_value.fail_reason)," in parse
    assert "fail_reason_details: string(_c_records_array_value.fail_reason_details)," in parse
    assert keep.split() == ["fail_reason,", "fail_reason_details,"]
    assert "fail_reason" not in GUARDED_BLOCK.sub("", TEMPLATE)


def test_fail_reason_blocks_sit_after_metrics_and_before_source():
    pick = TEMPLATE.index("pick_col")
    starts = [match.start() for match in GUARDED_BLOCK.finditer(TEMPLATE)]
    assert TEMPLATE.index("metrics:", 0, pick) < starts[0] < TEMPLATE.index("source:", 0, pick) < pick < starts[1]
    assert TEMPLATE.rindex("metrics,") < starts[1] < TEMPLATE.rindex("source")


def test_only_the_browser_and_http_test_datasets_get_the_fail_reason_columns():
    subtypes = re.search(r"controlup_test_fail_reason_subtypes = \[(?P<items>[^\]]*)\]", DATASETS_TF)
    assert subtypes is not None
    assert re.findall(r'"([a-z_]+)"', subtypes.group("items")) == ["net_http", "siteload", "web_transactions"]
    assert "with_fail_reason = contains(local.controlup_test_fail_reason_subtypes, each.key)" in DATASETS_TF


def test_only_the_datasets_that_get_new_columns_may_rematerialize():
    block = re.search(r'^module "controlup_test" \{(.*?)^\}', DATASETS_TF, re.M | re.S).group(1)
    expected_inputs = (
        'inputs      = { "controlup" = regex(local.controlup_input_oid_pattern, '
        'data.observe_dataset.controlup_raw.oid) }'
    )
    assert expected_inputs in block
    assert re.search(
        r'^\s+rematerialization_mode = contains\(local\.controlup_test_fail_reason_subtypes, each\.key\) '
        r'\? null : "must_skip_rematerialization"$',
        block,
        re.M,
    )
    assert re.search(r'^\s+controlup_input_oid_pattern\s+= "\^o:::dataset:\[0-9\]\+"$', DATASETS_TF, re.M)


def test_the_shared_dataset_module_passes_the_rematerialization_mode():
    module = MODULE_DIR.parents[2] / "modules" / "observe_custom_dataset"
    assert "rematerialization_mode = var.rematerialization_mode" in (module / "main.tf").read_text(encoding="utf-8")
    assert re.search(
        r'variable "rematerialization_mode" \{.*?default\s+= null',
        (module / "variables.tf").read_text(encoding="utf-8"),
        re.S,
    )

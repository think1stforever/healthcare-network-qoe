import re
from pathlib import Path

import pytest

OPAL_DIR = Path(__file__).parents[1] / "infra" / "prod" / "teams" / "controlup" / "opal"
PROD_ONLY = 'filter DATASTREAM_TOKEN_ID = "${prod_token_id}"'


@pytest.mark.parametrize(
    "name",
    [
        "controlup_alert.opal.tftpl",
        "controlup_hive.opal.tftpl",
        "controlup_scout.opal.tftpl",
        "controlup_site.opal.tftpl",
        "controlup_test.opal.tftpl",
    ],
)
def test_every_controlup_dataset_keeps_only_prod_records_before_it_reads_them(name):
    lines = (OPAL_DIR / name).read_text(encoding="utf-8").splitlines()
    code = [line for line in lines if line.strip() and not line.lstrip().startswith("//")]
    assert code[0] == "filter int64(DATASTREAM_ID) = ${datastream_id}"
    assert code[1] == PROD_ONLY


def test_every_opal_file_in_the_folder_is_covered():
    assert {path.name for path in OPAL_DIR.iterdir()} == {
        "controlup_alert.opal.tftpl",
        "controlup_citrix_attempts.opal",
        "controlup_citrix_sessions.opal",
        "controlup_citrix_unmapped_clients.opal",
        "controlup_hive.opal.tftpl",
        "controlup_scout.opal.tftpl",
        "controlup_site.opal.tftpl",
        "controlup_test.opal.tftpl",
    }


def test_test_datasets_keep_exactly_one_row_per_result():
    text = (OPAL_DIR / "controlup_test.opal.tftpl").read_text(encoding="utf-8")
    dedup = [
        "make_col _arrived: int64(BUNDLE_TIMESTAMP),",
        '_position: OBSERVATION_INDEX * 1000000 + int64(replace(replace(_c_records_array_path, "[", ""), "]", ""))',
        "make_col _first_arrival: window(min(_arrived), group_by(test_id), frame(back:1m, ahead:1m))",
        "filter is_null(test_id) or _arrived = _first_arrival",
        "make_col _first_position: window(min(_position), group_by(test_id), frame(back:1m, ahead:1m))",
        "filter is_null(test_id) or _position = _first_position",
    ]
    positions = [text.index(line) for line in dedup]
    assert positions == sorted(positions)
    assert text.index("set_valid_from options(max_time_diff:4h), test_time") < positions[0]
    assert positions[-1] < text.index("pick_col")
    assert "_arrived" not in text[text.index("pick_col") :]
    assert "_position" not in text[text.index("pick_col") :]


def test_every_controlup_dataset_passes_the_prod_token_id():
    tf = (OPAL_DIR.parent / "datasets_custom.tf").read_text(encoding="utf-8")
    assert tf.count("prod_token_id = var.prod_token_id") == 5
    assert tf.count("datastream_id = var.datastream_id") == 5
    assert '= file("${path.module}/opal/' not in tf
    teams = (OPAL_DIR.parents[2] / "teams.tf").read_text(encoding="utf-8")
    module = teams[teams.index('module "controlup"') :]
    module = module[: module.index("\n}")]
    assert re.search(r"prod_token_id\s*=\s*var\.controlup_prod_token_id", module)


def test_opal_comments_use_double_slash():
    for path in OPAL_DIR.iterdir():
        lines = path.read_text(encoding="utf-8").splitlines()
        assert not [line for line in lines if line.lstrip().startswith("#")], path.name
